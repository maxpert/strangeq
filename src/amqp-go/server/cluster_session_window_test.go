package server

import (
	"context"
	"fmt"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/maxpert/amqp-go/internal/clusterqueue"
	"github.com/maxpert/amqp-go/protocol"
	"github.com/stretchr/testify/require"
)

const windowQueue = "window"

// sessionRig is a consumer with prefetch credit holding its first deliveries.
type sessionRig struct {
	t       *testing.T
	rt      *windowRuntime
	h       *frameHarness
	tags    []uint64 // wire tags of the deliveries read so far
	bodies  []string
	session *clusterSession
}

func newSessionRig(t *testing.T, submitter func(*windowRuntime) ClusterSubmitter, prefetch uint16, published int) *sessionRig {
	t.Helper()
	rt := newWindowRuntime()
	h := newFrameHarness(t, submitter(rt), prefetch)
	h.declare(windowQueue, nil)
	for i := range published {
		h.publish(windowQueue, fmt.Sprintf("m%02d", i))
	}
	h.start()
	r := &sessionRig{t: t, rt: rt, h: h}
	h.consume(windowQueue, "reader")
	r.read(int(prefetch))
	h.b.mu.Lock()
	for _, entry := range h.b.consumers {
		r.session = entry.session
	}
	h.b.mu.Unlock()
	return r
}

func (r *sessionRig) read(n int) {
	r.t.Helper()
	for range n {
		tag, body, _ := r.h.delivery()
		r.tags = append(r.tags, tag)
		r.bodies = append(r.bodies, body)
	}
}

func (r *sessionRig) ack(i int) {
	r.h.push(encodeAckFrame(r.t, r.h.ch.ID, r.tags[i], false))
}

func (r *sessionRig) inflight(n int32) {
	r.t.Helper()
	require.Eventually(r.t, func() bool { return r.rt.inflight.Load() == n }, 2*time.Second, time.Millisecond,
		"want %d commands in flight, have %d", n, r.rt.inflight.Load())
}

func (r *sessionRig) state() (ready, unacked uint64) { return r.h.counts(windowQueue) }

func (r *sessionRig) holds() int32 { return r.session.holds.Load() }

func pickFate(fates []orderedFate, n int) orderedFate {
	if n < len(fates) {
		return fates[n]
	}
	return fateApply
}

func plainSubmitter(r *windowRuntime) ClusterSubmitter { return r }

func TestSessionWindowKeepsKCommandsInFlight(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := newSessionRig(t, plainSubmitter, 8, 40)
		release := r.rt.holdReplies()
		t.Cleanup(release)

		for i := range clusterSessionWindow {
			r.ack(i)
			r.inflight(int32(i + 1))
		}
		r.ack(clusterSessionWindow)
		synctest.Wait() // the pump is blocked on the full window
		require.EqualValues(t, clusterSessionWindow, r.rt.inflight.Load(), "a session never has more than K commands in flight")
		require.EqualValues(t, clusterSessionWindow, r.rt.maxInflight.Load())

		var claimed int
		for _, c := range r.rt.inOrder() {
			require.Equal(t, clusterqueue.AckAndClaim, c.Kind)
			claimed += int(c.ClaimLimit)
		}
		require.Equal(t, clusterSessionWindow, claimed, "each of the acks claims one message, assuming the earlier claims were granted")

		release()
		r.read(clusterSessionWindow + 1)
		require.Equal(t, []string{"m08", "m09", "m10", "m11", "m12"}, r.bodies[8:], "deliveries arrive in claim order")
		require.Eventually(t, func() bool {
			ready, unacked := r.state()
			return ready == 40-13 && unacked == 8
		}, 2*time.Second, time.Millisecond)
		require.EqualValues(t, 8, r.holds())
		for i, c := range r.rt.inOrder() {
			require.EqualValues(t, i+2, c.Sequence, "sequences go up by one after the first claim")
		}
	})
}

func TestSessionWindowNeverOverClaims(t *testing.T) {
	r := newSessionRig(t, plainSubmitter, 8, 60)
	release := r.rt.holdReplies()
	t.Cleanup(release)
	r.ack(0)
	r.inflight(1)
	for i := 1; i < 6; i++ {
		r.ack(i)
	}
	require.Eventually(t, func() bool { return r.rt.inflight.Load() >= 2 }, 2*time.Second, time.Millisecond)
	release()
	r.read(6)
	require.Eventually(t, func() bool { _, unacked := r.state(); return unacked == 8 }, 2*time.Second, time.Millisecond)
	// Whatever the batching, the claims never exceeded the credit freed by the
	// acks before them.
	granted, acked := 8, 0
	for _, c := range r.rt.inOrder() {
		acked += len(c.Attempts)
		require.LessOrEqual(t, int(c.ClaimLimit), 8-granted+acked, "command %d claims past the credit", c.Sequence)
		granted += int(c.ClaimLimit)
	}
}

func TestSessionWindowStaysOneBelowItsRequirements(t *testing.T) {
	for name, tc := range map[string]struct {
		submitter func(*windowRuntime) ClusterSubmitter
	}{
		"no ordered submit": {func(r *windowRuntime) ClusterSubmitter { return r.withoutOrder() }},
	} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				r := newSessionRig(t, tc.submitter, 8, 40)
				require.Equal(t, 1, r.session.windowLimit())
				release := r.rt.holdReplies()
				t.Cleanup(release)
				r.ack(0)
				r.inflight(1)
				r.ack(1)
				r.ack(2)
				synctest.Wait() // the pump is blocked on the one command
				require.EqualValues(t, 1, r.rt.maxInflight.Load(), "one command at a time, as before the window")
				release()
				r.read(3)
				require.Eventually(t, func() bool { _, unacked := r.state(); return unacked == 8 }, 2*time.Second, time.Millisecond)
			})
		})
	}
}

// Leader loss with three commands in flight: whichever of them committed, every
// one is replayed and ends with the outcome the model expects.
func TestSessionWindowReplaysACommittedWindowAfterLeaderLoss(t *testing.T) {
	for name, fates := range map[string][]orderedFate{
		"all committed, replies lost": {fateLoseReply, fateLoseReply, fateLoseReply},
		"first committed, rest lost":  {fateLoseReply, fateDrop, fateDrop},
		"first lost, rest refused":    {fateDrop, fateApply, fateApply},
		"all lost":                    {fateDrop, fateDrop, fateDrop},
		"middle lost":                 {fateApply, fateDrop, fateApply},
	} {
		t.Run(name, func(t *testing.T) {
			r := newSessionRig(t, plainSubmitter, 8, 40)
			release := r.rt.holdReplies()
			t.Cleanup(release)
			r.rt.setFate(func(n int, _ clusterqueue.QueueCommand) orderedFate { return pickFate(fates, n) })
			for i := range 3 {
				r.ack(i)
				r.inflight(int32(i + 1))
			}
			release()

			r.read(3)
			require.Equal(t, []string{"m08", "m09", "m10"}, r.bodies[8:], "each claim is delivered once, in order")
			require.Eventually(t, func() bool {
				ready, unacked := r.state()
				return ready == 40-11 && unacked == 8
			}, 2*time.Second, time.Millisecond)
			require.EqualValues(t, 8, r.holds(), "holds equal what the client has not acked")
			require.NoError(t, r.session.failed)
			r.session.mu.Lock()
			require.Equal(t, r.session.issued, r.session.seq)
			require.Empty(t, r.session.window)
			require.Zero(t, r.session.projected)
			r.session.mu.Unlock()
			var replayed int
			for _, c := range r.rt.replayed() {
				if c.Kind == clusterqueue.AckAndClaim {
					replayed++
				}
			}
			require.Positive(t, replayed, "the commands whose outcome was unknown were sent again")

			// The session keeps working: the next ack commits and claims.
			r.ack(3)
			r.read(1)
			require.Equal(t, "m11", r.bodies[len(r.bodies)-1])
			require.Eventually(t, func() bool {
				ready, unacked := r.state()
				return ready == 40-12 && unacked == 8
			}, 2*time.Second, time.Millisecond)
		})
	}
}

func awaitMethod(t *testing.T, h *frameHarness, class, method uint16, within time.Duration) bool {
	t.Helper()
	deadline := time.After(within)
	for {
		select {
		case frame, ok := <-h.out:
			if !ok {
				return false
			}
			if c, m, isMethod := methodIDs(frame); isMethod && c == class && m == method {
				return true
			}
		case <-deadline:
			return false
		}
	}
}

// Cancel and close both commit the commands in flight, in order, before the
// consumer's session is stopped or released, so an acked message is never
// requeued. After a cancel the channel keeps its unacked deliveries until it
// closes.
func TestSessionWindowDrainsOnCancelAndClose(t *testing.T) {
	for name, tc := range map[string]struct {
		end        func(*sessionRig)
		class, ack uint16
	}{
		"cancel": {func(r *sessionRig) { r.h.cancelConsumer("reader") }, 60, 31},
		"close":  {func(r *sessionRig) { r.h.closeChannel() }, 20, protocol.ChannelCloseOK},
	} {
		t.Run(name, func(t *testing.T) {
			r := newSessionRig(t, plainSubmitter, 8, 40)
			release := r.rt.holdReplies()
			t.Cleanup(release)
			for i := range 3 {
				r.ack(i)
				r.inflight(int32(i + 1))
			}
			tc.end(r)
			require.False(t, awaitMethod(t, r.h, tc.class, tc.ack, 100*time.Millisecond),
				"the reply waits for the commands in flight")
			release()
			require.True(t, awaitMethod(t, r.h, tc.class, tc.ack, 2*time.Second), "the reply follows once they commit")
			if name == "cancel" {
				require.Eventually(t, func() bool {
					ready, unacked := r.state()
					// 5 of the first 8 are unacked; the 3 refills stay too if
					// they reached the wire before cancel-ok.
					return ready+unacked == 40-3 && unacked >= 5
				}, 2*time.Second, time.Millisecond, "the cancel leaves the held deliveries with the channel")
				r.h.closeChannel()
				require.True(t, awaitMethod(t, r.h, 20, protocol.ChannelCloseOK, 2*time.Second))
			}

			// 8 delivered and 3 more claimed by the acks; the 3 acked are gone and
			// the 8 held ones are back in the queue.
			require.Eventually(t, func() bool {
				ready, unacked := r.state()
				return ready == 40-3 && unacked == 0
			}, 2*time.Second, time.Millisecond)
			require.Zero(t, r.h.b.QueuedSettlementsDropped())
			info, err := r.h.b.describe(context.Background(), windowQueue)
			require.NoError(t, err)
			require.EqualValues(t, 37, info.Ready)
		})
	}
}

// consumeAll publishes n messages and has a client ack each delivery as it
// arrives, then returns the session commands the broker issued.
func consumeAll(t *testing.T, rt *windowRuntime, submitter ClusterSubmitter, n int, prefetch uint16) (commands int) {
	t.Helper()
	h := newFrameHarness(t, submitter, prefetch)
	h.declare(windowQueue, nil)
	for i := range n {
		h.publish(windowQueue, fmt.Sprintf("m%04d", i))
	}
	h.start()
	h.consume(windowQueue, "reader")
	before := rt.count(clusterqueue.AckAndClaim, clusterqueue.ClaimBatch, clusterqueue.SettleBatch, clusterqueue.AckMessage)
	for range n {
		tag, _, _ := h.delivery()
		h.push(encodeAckFrame(t, h.ch.ID, tag, false))
	}
	require.Eventually(t, func() bool { ready, unacked := h.counts(windowQueue); return ready == 0 && unacked == 0 },
		5*time.Second, time.Millisecond)
	return rt.count(clusterqueue.AckAndClaim, clusterqueue.ClaimBatch, clusterqueue.SettleBatch, clusterqueue.AckMessage) - before
}

// A window sends smaller commands, more of them, because an ack no longer waits
// for the one in flight. The budget is the worst of 25 runs on darwin/arm64,
// 37 for one command at a time (35-37) and 97 for four (82-97), plus 60%:
// batching depends on timing, so a loaded runner needs the room. A change that
// makes a window send a command per ack would be about 1,000.
func TestSessionWindowCommandsPerDelivery(t *testing.T) {
	const n = 1000
	for _, tc := range []struct {
		name      string
		submitter func(*windowRuntime) ClusterSubmitter
		budget    int
		inflight  int32
	}{
		{"one at a time", func(r *windowRuntime) ClusterSubmitter { return r.withoutOrder() }, 60, 1},
		{"window of four", plainSubmitter, 155, clusterSessionWindow},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rt := newWindowRuntime()
			rt.latency = 300 * time.Microsecond
			commands := consumeAll(t, rt, tc.submitter(rt), n, 100)
			t.Logf("%d session commands for %d deliveries, at most %d in flight", commands, n, rt.maxInflight.Load())
			if !raceEnabled {
				require.LessOrEqual(t, commands, tc.budget*n/1000, "session commands per 1,000 deliveries")
			}
			require.LessOrEqual(t, rt.maxInflight.Load(), tc.inflight)
		})
	}
}

// A lone process-durability node commits without a sync or a peer, so a
// window would only split deliveries into smaller batches: one at a time.
func TestSessionWindowShutOnALocalProcessNode(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		local := func(r *windowRuntime) ClusterSubmitter { return localProcessRuntime{r} }
		r := newSessionRig(t, local, 8, 40)
		require.Equal(t, 1, r.session.windowLimit())
		release := r.rt.holdReplies()
		t.Cleanup(release)
		r.ack(0)
		r.inflight(1)
		r.ack(1)
		r.ack(2)
		synctest.Wait() // the pump is blocked on the one command
		require.EqualValues(t, 1, r.rt.maxInflight.Load(), "one command at a time")
		release()
		r.read(3)
		require.Eventually(t, func() bool { _, unacked := r.state(); return unacked == 8 }, 2*time.Second, time.Millisecond)
	})
}

// A leader that refuses before the log took nothing, so the command is sent
// again after the ones before it, with the next sequence, until it is taken.
func TestSessionWindowRunsInPlaceWhenNothingWasProposed(t *testing.T) {
	r := newSessionRig(t, plainSubmitter, 8, 40)
	r.ack(0)
	require.Eventually(t, func() bool { return r.rt.count(clusterqueue.AckAndClaim) == 1 }, 2*time.Second, time.Millisecond)
	r.rt.refuse.Store(true)
	for i := 1; i < 5; i++ {
		r.ack(i)
	}
	r.read(5)
	require.Equal(t, []string{"m08", "m09", "m10", "m11", "m12"}, r.bodies[8:])
	require.Positive(t, len(r.rt.log())-len(r.rt.inOrder())-1, "the refused commands ran through Submit, after the first")
	require.Eventually(t, func() bool { _, unacked := r.state(); return unacked == 8 }, 2*time.Second, time.Millisecond)
	require.NoError(t, r.session.failed)
	for i, c := range r.rt.log()[1:] {
		require.EqualValues(t, i+2, c.Sequence, "no sequence is skipped or repeated")
	}
}

func windowConsumer(t *testing.T, rt *windowRuntime, n int) (*frameHarness, *clusterConsumer, []clusterqueue.AttemptID) {
	t.Helper()
	h := newFrameHarness(t, rt, 100)
	h.declare(windowQueue, nil)
	for i := range n {
		h.publish(windowQueue, fmt.Sprintf("m%02d", i))
	}
	h.startManualConsumer(windowQueue, n)
	attempts := make([]clusterqueue.AttemptID, n)
	for i, tag := range h.tags {
		attempts[i] = h.attempt(tag)
	}
	return h, h.entry, attempts
}

// Draining a queue of runs of different kinds keeps up to K in flight and
// commits every run, in order.
func TestSessionWindowFlushIssuesQueuedRunsInOrder(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		rt := newWindowRuntime()
		h, entry, a := windowConsumer(t, rt, 8)
		s := entry.session
		release := rt.holdReplies()
		t.Cleanup(release)
		s.wakeSettles(s.settles.push(clusterqueue.AckMessage, a[0:2]))
		s.wakeSettles(s.settles.push(clusterqueue.DropMessage, a[2:3]))
		s.wakeSettles(s.settles.push(clusterqueue.AckMessage, a[3:5]))
		s.wakeSettles(s.settles.push(clusterqueue.DropMessage, a[5:6]))
		s.wakeSettles(s.settles.push(clusterqueue.AckMessage, a[6:8]))

		type flushed struct {
			n   int
			err error
		}
		done := make(chan flushed, 1)
		go func() {
			n, err := entry.flushQueuedSettles(entry.live)
			done <- flushed{n, err}
		}()
		require.Eventually(t, func() bool { return rt.inflight.Load() == clusterSessionWindow }, 2*time.Second, time.Millisecond)
		synctest.Wait() // the flush is blocked on the full window
		require.EqualValues(t, clusterSessionWindow, rt.maxInflight.Load(), "the fifth run waits for room")
		release()
		var got flushed
		select {
		case got = <-done:
		case <-time.After(2 * time.Second):
			t.Fatal("flush did not return")
		}
		require.NoError(t, got.err)
		require.Equal(t, 8, got.n)
		var kinds []clusterqueue.QueueCommandKind
		for _, c := range rt.inOrder() {
			kinds = append(kinds, c.Kind)
			require.Equal(t, uint64(len(kinds))+1, c.Sequence, "the initial claim took sequence 1")
		}
		require.Equal(t, []clusterqueue.QueueCommandKind{clusterqueue.SettleBatch, clusterqueue.DropMessage, clusterqueue.SettleBatch,
			clusterqueue.DropMessage, clusterqueue.SettleBatch}, kinds, "runs are sent in the order they were queued")
		require.Zero(t, s.holds.Load())
		ready, unacked := h.counts(windowQueue)
		require.Zero(t, ready+unacked, "all eight were acked or dropped")
		require.Empty(t, s.window)
		require.Zero(t, s.projected)
	})
}

func TestSessionWindowPreparesNextClaimBeforeDispatchingFirstPage(t *testing.T) {
	runtime := newWindowRuntime()
	const credit = clusterqueue.MaxClaimBatchMessages + 2
	h := newFrameHarness(t, runtime, credit)
	h.declare(windowQueue, nil)
	var bodies [credit]string
	for i := range bodies {
		bodies[i] = fmt.Sprintf("page-%d", i)
	}
	h.publish(windowQueue, bodies[:]...)
	c := &protocol.Consumer{
		ID: "prefetch-observer", Tag: "prefetch-observer", PrefetchCount: credit,
		Messages: make(chan *protocol.Delivery, credit), Cancel: make(chan struct{}),
	}
	require.NoError(t, h.b.registerConsumer(windowQueue, c.ID, c))
	t.Cleanup(func() { _ = h.b.UnregisterConsumer(c.ID) })
	h.b.mu.Lock()
	entry := h.b.consumers[c.ID]
	h.b.mu.Unlock()

	first, err := entry.nextManualClaims(t.Context())
	require.NoError(t, err)
	require.Len(t, first.Deliveries, clusterqueue.MaxClaimBatchMessages)
	ordered := runtime.inOrder()
	require.Len(t, ordered, 1, "the next claim is admitted before handing off the first page")
	require.Equal(t, clusterqueue.ClaimBatch, ordered[0].Kind)
	require.EqualValues(t, 2, ordered[0].ClaimLimit)
	require.EqualValues(t, clusterqueue.MaxClaimBatchMessages, entry.session.holds.Load())

	second, err := entry.nextManualClaims(t.Context())
	require.NoError(t, err)
	require.Len(t, second.Deliveries, 2)
	for i, delivery := range append(first.Deliveries, second.Deliveries...) {
		message, err := decodeStoredClusterMessage(delivery.Body, delivery.Packed)
		require.NoError(t, err)
		require.Equal(t, bodies[i], string(message.Body))
	}
	require.EqualValues(t, credit, entry.session.holds.Load())
}

type remoteOnlyWindowRuntime struct {
	*windowRuntime
	generalCalls atomic.Int32
	localCalls   atomic.Int32
}

func (r *remoteOnlyWindowRuntime) SubmitOrdered(ctx context.Context, queue string, request []byte) (func(context.Context) ([]byte, error), error) {
	r.generalCalls.Add(1)
	return r.windowRuntime.SubmitOrdered(ctx, queue, request)
}

func (r *remoteOnlyWindowRuntime) TrySubmitOrderedLocal(context.Context, string, []byte) (func(context.Context) ([]byte, error), error) {
	r.localCalls.Add(1)
	return nil, nil
}

func TestSessionWindowReturnsFirstPageWithoutRoutingSpeculativeClaim(t *testing.T) {
	runtime := &remoteOnlyWindowRuntime{windowRuntime: newWindowRuntime()}
	const credit = clusterqueue.MaxClaimBatchMessages + 1
	h := newFrameHarness(t, runtime, credit)
	h.declare(windowQueue, nil)
	for i := range credit {
		h.publish(windowQueue, fmt.Sprintf("remote-page-%d", i))
	}
	c := &protocol.Consumer{
		ID: "remote-prefetch-observer", Tag: "remote-prefetch-observer", PrefetchCount: credit,
		Messages: make(chan *protocol.Delivery, credit), Cancel: make(chan struct{}),
	}
	require.NoError(t, h.b.registerConsumer(windowQueue, c.ID, c))
	t.Cleanup(func() { _ = h.b.UnregisterConsumer(c.ID) })
	h.b.mu.Lock()
	entry := h.b.consumers[c.ID]
	h.b.mu.Unlock()

	first, err := entry.nextManualClaims(t.Context())
	require.NoError(t, err)
	require.Len(t, first.Deliveries, clusterqueue.MaxClaimBatchMessages)
	require.EqualValues(t, 1, runtime.localCalls.Load(), "the optional claim gets one local admission attempt")
	require.Zero(t, runtime.generalCalls.Load(), "the optional claim is not routed through general ordered submission")
	require.Empty(t, entry.session.window)
}

// A caller that stops waiting for a command's reply gets its own error back and
// changes nothing: the session keeps the command in flight, drops nothing, and
// commits it once the reply comes, as rabbit_fifo_client keeps a command
// pending until it is applied.
func TestSessionWindowKeepsTheSessionWhenACallerStopsWaiting(t *testing.T) {
	rt := newWindowRuntime()
	h, entry, a := windowConsumer(t, rt, 4)
	s := entry.session
	release := rt.holdReplies()
	t.Cleanup(release)
	s.wakeSettles(s.settles.push(clusterqueue.AckMessage, a[0:2]))

	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()
	_, err := entry.nextManualClaims(ctx)
	require.ErrorIs(t, err, context.DeadlineExceeded, "the caller's deadline is the caller's")
	require.NoError(t, s.failed)
	require.NoError(t, s.ctx.Err(), "the session lives")
	require.Zero(t, h.b.QueuedSettlementsDropped())

	release()
	_, err = entry.flushQueuedSettles(entry.live)
	require.NoError(t, err)
	s.mu.Lock()
	err = s.drainWindowLocked(entry.live)
	s.mu.Unlock()
	require.NoError(t, err)
	ready, unacked := h.counts(windowQueue)
	require.Zero(t, ready)
	require.EqualValues(t, 2, unacked, "the two acks committed once")
	require.Zero(t, h.b.QueuedSettlementsDropped())
	require.NoError(t, s.failed)
}

// A command whose reply is lost is replayed, with its sequence, for as long as
// the replays go unanswered, and the session lives meanwhile. Once a replay is
// answered the command has applied exactly once.
func TestSessionWindowReplaysALostReplyUntilAnswered(t *testing.T) {
	const bound = 20 * time.Millisecond
	rt := newWindowRuntime()
	h, entry, a := windowConsumer(t, rt, 4)
	h.b.settleAttemptBound.Store(int64(bound))
	s := entry.session
	rt.setFate(func(int, clusterqueue.QueueCommand) orderedFate { return fateLoseReply })
	s.wakeSettles(s.settles.push(clusterqueue.AckMessage, a[0:2]))

	ctx, cancel := context.WithTimeout(context.Background(), 10*bound)
	defer cancel()
	_, err := entry.nextManualClaims(ctx)
	require.ErrorIs(t, err, context.DeadlineExceeded)
	require.NoError(t, s.failed)
	require.NoError(t, s.ctx.Err(), "the session lives")
	require.Zero(t, h.b.QueuedSettlementsDropped())
	require.GreaterOrEqual(t, len(rt.replayed()), 2, "the lost command is sent again, more than once")

	rt.setFate(nil)
	s.mu.Lock()
	err = s.drainWindowLocked(entry.live)
	s.mu.Unlock()
	require.NoError(t, err)
	ready, unacked := h.counts(windowQueue)
	require.Zero(t, ready)
	require.EqualValues(t, 2, unacked, "the two acks applied once")
	require.Zero(t, h.b.QueuedSettlementsDropped())
	replays := rt.replayed()
	for i := 1; i < len(replays); i++ {
		require.LessOrEqual(t, replays[i-1].Sequence, replays[i].Sequence, "replays go in sequence order")
	}
}

// A session in pursuit never holds up its consumer's end: with every reply
// held for good, basic.cancel, channel.close and connection.close are each
// answered, and the pursuit stops with the session. That holds too when the
// pursued settlement came from outside the frame path (tx.commit, management),
// whose caller waits for it holding the session's lock. The end is proved by
// order: the pursuer leaves the broker's pursuits only once its replays have
// returned, so none left and the session done means nothing replays any more.
// Whether that happens within the teardown bound is not proved: on a fake
// clock the end waits on the session's lock behind the pursuit, which no
// bubble can see past.
func TestSessionInPursuitEndsWithItsConsumer(t *testing.T) {
	const bound = 50 * time.Millisecond
	closeConn := func(r *sessionRig) {
		payload, err := (&protocol.ConnectionCloseMethod{ReplyCode: 200, ReplyText: "bye"}).Serialize()
		require.NoError(r.t, err)
		r.h.push(protocol.EncodeMethodFrameForChannel(0, 10, protocol.ConnectionClose, payload))
	}
	for name, tc := range map[string]struct {
		end           func(*sessionRig)
		class, method uint16
	}{
		"basic.cancel":     {func(r *sessionRig) { r.h.cancelConsumer("reader") }, 60, protocol.BasicCancelOK},
		"channel.close":    {func(r *sessionRig) { r.h.closeChannel() }, 20, protocol.ChannelCloseOK},
		"connection.close": {closeConn, 10, protocol.ConnectionCloseOK},
	} {
		for how, settle := range map[string]func(*sessionRig){
			"frame ack": func(r *sessionRig) { r.ack(0) },
			"broker ack": func(r *sessionRig) {
				msgID, consumer, _, known := r.h.srv.resolveDeliveryTag(r.h.ch, r.tags[0])
				require.True(r.t, known)
				go func() { _ = r.h.b.AcknowledgeMessage(consumer, msgID, false) }()
			},
		} {
			t.Run(name+"/"+how, func(t *testing.T) {
				r := newSessionRig(t, plainSubmitter, 8, 20)
				r.h.b.settleAttemptBound.Store(int64(bound))
				release := r.rt.holdReplies()
				t.Cleanup(release)
				settle(r)
				require.Eventually(t, func() bool { n, _ := r.h.b.SessionsInPursuit(); return n == 1 }, 10*time.Second,
					time.Millisecond, "the ack's reply is late, so the session replays it")
				tc.end(r)
				require.True(t, awaitMethod(t, r.h, tc.class, tc.method, 10*time.Second), "the end is answered while every reply is held")
				if tc.class == 10 {
					// The frame loop has ended, so the server tears the connection down.
					r.h.srv.cleanupConnection(r.h.conn)
				}
				require.Eventually(t, func() bool { n, _ := r.h.b.SessionsInPursuit(); return n == 0 }, 10*time.Second,
					time.Millisecond, "the pursuit ends with its session")
				require.Error(t, r.session.ctx.Err(), "the session ended")
			})
		}
	}
}

// A command issued in place costs the session its flight record and the
// flight's slot in the window over what the cluster's own round trip costs:
// its first attempt runs on the caller's goroutine, and no context, channel or
// goroutine is made per command. The publish -> basic.get -> ack path issues
// every command this way, so each one made here is one more per message.
func TestInPlaceCommandAllocatesOnlyItsFlight(t *testing.T) {
	const queue = "in.place.allocs"
	b := NewClusterBroker(&localClusterMachine{machine: *NewClusterMachine()})
	_, err := b.DeclareQueue(queue, true, false, false, nil)
	require.NoError(t, err)
	s, err := b.openSession(t.Context(), queue, false, 1, false)
	require.NoError(t, err)
	t.Cleanup(func() { _ = s.release() })
	ctx := context.Background()

	_, err = s.run(ctx, clusterqueue.ClaimMessage, 0)
	require.ErrorIs(t, err, clusterqueue.ErrEmpty)
	direct := testing.AllocsPerRun(1000, func() {
		command := clusterqueue.QueueCommand{Kind: clusterqueue.ClaimMessage, Queue: queue, Incarnation: s.incarnation, Session: s.id, Owner: s.owner, Sequence: s.issued}
		encoded, err := clusterqueue.EncodeCommand(command)
		require.NoError(t, err)
		reply, err := b.cluster.Submit(ctx, queue, encoded)
		require.NoError(t, err)
		_, err = clusterqueue.DecodeResponse(reply)
		require.NoError(t, err)
	})
	inPlace := testing.AllocsPerRun(1000, func() {
		_, err := s.run(ctx, clusterqueue.ClaimMessage, 0)
		require.ErrorIs(t, err, clusterqueue.ErrEmpty)
	})
	require.Equal(t, direct+2, inPlace, "allocations of a command issued in place, over the cluster's round trip (%v)", direct)
}
