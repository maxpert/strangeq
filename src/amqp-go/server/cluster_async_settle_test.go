package server

import (
	"context"
	"errors"
	"fmt"
	"math/rand"
	"net"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/maxpert/amqp-go/internal/clusterqueue"
	"github.com/maxpert/amqp-go/protocol"
	amqp "github.com/rabbitmq/amqp091-go"
	"github.com/stretchr/testify/require"
)

type holdGate struct {
	once sync.Once
	ch   chan struct{}
}

func newHoldGate() *holdGate { return &holdGate{ch: make(chan struct{})} }
func (g *holdGate) release() { g.once.Do(func() { close(g.ch) }) }
func (g *holdGate) wait()    { <-g.ch }

func isSettleKind(k clusterqueue.QueueCommandKind) bool {
	return k == clusterqueue.AckMessage || k == clusterqueue.DropMessage || k == clusterqueue.SettleBatch ||
		k == clusterqueue.AckAndClaim
}

func isSettleOrClaim(k clusterqueue.QueueCommandKind) bool {
	return isSettleKind(k) || k == clusterqueue.ClaimBatch
}

func (h *frameHarness) expectQuiet(d time.Duration, msg string) {
	h.t.Helper()
	select {
	case frame := <-h.out:
		h.t.Fatalf("%s: unexpected frame type=%d channel=%d payload=%v", msg, frame.Type, frame.Channel, frame.Payload)
	case <-time.After(d):
	}
}

func (h *frameHarness) expectMethod(class, method uint16) []byte {
	h.t.Helper()
	c, m, payload := nextMethodFrame(h.t, h.out)
	require.EqualValues(h.t, class, c)
	require.EqualValues(h.t, method, m)
	return payload
}

func (h *frameHarness) closeChannel() {
	h.push(protocol.EncodeMethodFrameForChannel(h.ch.ID, 20, protocol.ChannelClose, nil))
}

func (h *frameHarness) cancelConsumer(tag string) {
	h.t.Helper()
	payload, err := (&protocol.BasicCancelMethod{ConsumerTag: tag}).Serialize()
	require.NoError(h.t, err)
	h.push(protocol.EncodeMethodFrameForChannel(h.ch.ID, 60, protocol.BasicCancel, payload))
}

// A fake that holds every settle and claim reply must not stall the frame
// processor: the ack is queued, so the next frame is handled at once.
func TestQueuedAckDoesNotBlockFrameProcessor(t *testing.T) {
	rt := &settleRuntime{applies: true}
	hold := newHoldGate()
	var armed atomic.Bool
	rt.gate = func(c clusterqueue.QueueCommand) {
		if armed.Load() && isSettleOrClaim(c.Kind) {
			hold.wait()
		}
	}
	h := newFrameHarness(t, rt, 10)
	h.declare("jobs", nil)
	h.publish("jobs", "a", "b", "c")
	h.start()
	t.Cleanup(hold.release) // runs before the harness stops, which commits queued acks
	h.consume("jobs", "reader")
	tags := h.deliveries(3)

	armed.Store(true)
	h.push(encodeAckFrame(t, h.ch.ID, tags[0], false))
	h.qos(5)
	h.expectQosOK(100 * time.Millisecond)
}

func TestQueuedAcksPiggybackOnClaim(t *testing.T) {
	for _, tc := range []struct {
		name       string
		capability bool
		want       []clusterqueue.QueueCommandKind
	}{
		{"with_capability", true, []clusterqueue.QueueCommandKind{clusterqueue.ClaimBatch, clusterqueue.ClaimBatch, clusterqueue.AckAndClaim}},
		{"without_capability", false, []clusterqueue.QueueCommandKind{clusterqueue.ClaimBatch, clusterqueue.ClaimBatch,
			clusterqueue.SettleBatch, clusterqueue.ClaimBatch}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rt := &settleRuntime{applies: tc.capability}
			hold, entered := newHoldGate(), make(chan struct{})
			t.Cleanup(hold.release)
			var claims atomic.Int32
			rt.gate = func(c clusterqueue.QueueCommand) {
				if c.Kind == clusterqueue.ClaimBatch && claims.Add(1) == 2 {
					close(entered)
					hold.wait()
				}
			}
			var submitter ClusterSubmitter = rt
			if !tc.capability {
				submitter = rt.noCapabilities()
			}
			// Credit 10 leaves room for the 6 claimed plus the 3 acked, so the
			// dispatcher never has to flush for credit.
			h := newFrameHarness(t, submitter, 10)
			h.declare("jobs", nil)
			h.publish("jobs", "1", "2", "3", "4", "5", "6")
			h.start()
			h.consume("jobs", "reader")
			tags := h.deliveries(6)
			select {
			case <-entered:
			case <-time.After(2 * time.Second):
				t.Fatal("dispatcher did not issue its second claim")
			}
			var attempts []clusterqueue.AttemptID
			for _, tag := range tags[:3] {
				attempts = append(attempts, h.attempt(tag))
				h.push(encodeAckFrame(t, h.ch.ID, tag, false))
			}
			h.qos(10)
			h.expectQosOK(time.Second)
			hold.release()

			require.Eventually(t, func() bool { return len(rt.log()) >= len(tc.want) }, 2*time.Second, time.Millisecond)
			log := rt.log()
			var got []clusterqueue.QueueCommandKind
			for _, c := range log[:len(tc.want)] {
				got = append(got, c.Kind)
			}
			require.Equal(t, tc.want, got)
			settle := log[2]
			if tc.capability {
				require.Equal(t, attempts, settle.Attempts, "exactly the three queued acks ride on the claim")
				require.EqualValues(t, 7, settle.ClaimLimit, "credit 10, holds 6, plus 3 settled")
				require.Zero(t, rt.count(clusterqueue.SettleBatch, clusterqueue.AckMessage))
			} else {
				require.Equal(t, clusterqueue.AckMessage, settle.Settlement)
				require.Equal(t, attempts, settle.Attempts)
			}
		})
	}
}

// An ack that lands while the dispatcher's claim is in flight, or that arrives
// after it parked, commits at once and with no timer.
func TestQueuedAckIdleNoTimer(t *testing.T) {
	t.Run("parked", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			rt := &settleRuntime{applies: true}
			w := newSettleWaiter(rt)
			h := newFrameHarness(t, w, 10)
			h.declare("jobs", nil)
			h.publish("jobs", "only")
			h.start()
			h.consume("jobs", "reader")
			tags := h.deliveries(1)
			var wait context.Context
			select {
			case wait = <-w.entered:
			case <-time.After(2 * time.Second):
				t.Fatal("dispatcher did not park in the readiness wait")
			}
			start := time.Now()
			h.push(encodeAckFrame(t, h.ch.ID, tags[0], false))
			select {
			case <-wait.Done():
			case <-time.After(time.Second):
				t.Fatal("the push did not cancel the parked wait")
			}
			synctest.Wait()
			require.Equal(t, 1, rt.count(clusterqueue.AckAndClaim))
			require.Zero(t, time.Since(start), "cancel and commit on a zero-latency fake, with no timer")
		})
	})
	t.Run("claim_in_flight", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			rt := &settleRuntime{applies: true}
			w := newSettleWaiter(rt)
			hold, entered := newHoldGate(), make(chan struct{})
			t.Cleanup(hold.release)
			var claims atomic.Int32
			rt.gate = func(c clusterqueue.QueueCommand) {
				if c.Kind == clusterqueue.ClaimBatch && claims.Add(1) == 2 {
					close(entered)
					hold.wait()
				}
			}
			h := newFrameHarness(t, w, 10)
			h.declare("jobs", nil)
			h.publish("jobs", "only")
			h.start()
			h.consume("jobs", "reader")
			tags := h.deliveries(1)
			<-entered
			h.push(encodeAckFrame(t, h.ch.ID, tags[0], false))
			h.qos(10)
			h.expectQosOK(time.Second)
			hold.release()
			require.Eventually(t, func() bool { return rt.count(clusterqueue.AckAndClaim) == 1 }, time.Second, time.Millisecond,
				"the ack queued during the claim is committed instead of parking behind an idle queue")
		})
	})
}

func TestUnknownTagStays406InOrder(t *testing.T) {
	for _, tc := range []struct {
		name   string
		frames func(*testing.T, *frameHarness) []*protocol.Frame
		tag    string
		acked  uint64
	}{
		{"unknown", func(t *testing.T, h *frameHarness) []*protocol.Frame {
			return []*protocol.Frame{encodeAckFrame(t, 1, h.tags[0], false), encodeAckFrame(t, 1, 99, false)}
		}, "unknown delivery tag 99", 1},
		{"duplicate_single", func(t *testing.T, h *frameHarness) []*protocol.Frame {
			return []*protocol.Frame{encodeAckFrame(t, 1, h.tags[0], false), encodeAckFrame(t, 1, h.tags[0], false)}
		}, "unknown delivery tag 1", 1},
		{"multiple_on_queued_tag", func(t *testing.T, h *frameHarness) []*protocol.Frame {
			return []*protocol.Frame{encodeAckFrame(t, 1, h.tags[0], false), encodeAckFrame(t, 1, h.tags[0], true)}
		}, "unknown delivery tag 1", 1},
		{"reject_then_unknown_nack", func(t *testing.T, h *frameHarness) []*protocol.Frame {
			return []*protocol.Frame{encodeRejectFrame(t, 1, h.tags[0], false), encodeNackFrame(t, 1, 77, false, false)}
		}, "unknown delivery tag 77", 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				rt := &settleRuntime{applies: true}
				h := newFrameHarness(t, rt, 10)
				h.declare("jobs", nil)
				h.publish("jobs", "m0", "m1", "m2")
				h.startManualConsumer("jobs", 3)
				frames := tc.frames(t, h)
				for _, f := range frames {
					h.push(f)
				}
				h.qos(1)
				method := uint16(protocol.BasicAck)
				if tc.name == "reject_then_unknown_nack" {
					method = protocol.BasicNack
				}
				h.expectChannelClose(406, "PRECONDITION_FAILED - "+tc.tag, 60, method)
				h.expectQuiet(100*time.Millisecond, "the later frame on the failed channel is not processed")
				// The earlier settlement committed before the channel's release.
				require.Eventually(t, func() bool {
					ready, unacked := h.counts("jobs")
					return unacked == 0 && ready == 2
				}, 2*time.Second, time.Millisecond, "the valid settlement before the bad tag is committed, not redelivered")
				require.Zero(t, h.b.QueuedSettlementsDropped())
			})
		})
	}
}

func TestKnownTagMissingDeliveryKeepsTodayError(t *testing.T) {
	rt := &settleRuntime{applies: true}
	h := newFrameHarness(t, rt, 10)
	h.declare("jobs", nil)
	h.publish("jobs", "m0")
	h.startManualConsumer("jobs", 1)
	ref, ok := h.ch.ResolveWireTag(h.tags[0])
	require.True(t, ok)
	h.b.mu.Lock()
	delete(h.b.deliveries, ref.MsgID)
	h.b.mu.Unlock()
	h.push(encodeAckFrame(t, h.ch.ID, h.tags[0], false))
	h.expectConnectionClose(541, 60, protocol.BasicAck)
	require.Zero(t, h.b.LateSettlesIgnored())
}

// With the commit held, a channel close, basic.cancel or connection teardown
// waits for the queued acks, and only then releases (or, for a cancel, stops)
// the session.
func TestChannelCloseCommitsQueuedAcksBeforeCloseOk(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h, rt, hold := newHeldCommitHarness(t)
		h.push(encodeAckFrame(t, h.ch.ID, h.tags[0], false))
		h.closeChannel()
		h.expectQuiet(150*time.Millisecond, "close-ok waits for the held commit")
		require.Zero(t, rt.count(clusterqueue.ReleaseQueueSession), "the release waits for the held commit")
		hold.release()
		h.expectMethod(20, 41)
		requireAckedThenReleased(t, h, rt)
	})
}

func TestBasicCancelCommitsQueuedAcks(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h, rt, hold := newHeldCommitHarness(t)
		h.push(encodeAckFrame(t, h.ch.ID, h.tags[0], false))
		h.cancelConsumer("manual")
		h.expectQuiet(150*time.Millisecond, "cancel-ok waits for the held commit")
		require.Zero(t, rt.count(clusterqueue.StopConsuming, clusterqueue.ReleaseQueueSession))
		hold.release()
		h.expectMethod(60, protocol.BasicCancelOK)
		kinds := rt.kinds()
		ack, stop := slices.IndexFunc(kinds, isSettleKind), slices.Index(kinds, clusterqueue.StopConsuming)
		require.GreaterOrEqual(t, ack, 0)
		require.Greater(t, stop, ack, "the acked message commits before the stop: %v", kinds)
		ready, unacked := h.counts("jobs")
		require.Zero(t, ready, "the cancel requeues nothing the channel holds")
		require.EqualValues(t, 1, unacked)
		h.closeChannel()
		h.expectMethod(20, 41)
		requireAckedThenReleased(t, h, rt)
	})
}

func TestConnectionCloseCommitsQueuedAcks(t *testing.T) {
	h, rt, hold := newHeldCommitHarness(t)
	h.push(encodeAckFrame(t, h.ch.ID, h.tags[0], false))
	close(h.conn.FrameQueue)
	select {
	case <-h.processed:
	case <-time.After(2 * time.Second):
		t.Fatal("frame processor did not stop")
	}
	cleaned := make(chan struct{})
	go func() {
		h.srv.cleanupConnection(h.conn)
		close(cleaned)
	}()
	select {
	case <-cleaned:
		t.Fatal("connection teardown finished before the held commit")
	case <-time.After(150 * time.Millisecond):
	}
	require.Zero(t, rt.count(clusterqueue.ReleaseQueueSession))
	hold.release()
	select {
	case <-cleaned:
	case <-time.After(2 * time.Second):
		t.Fatal("connection teardown did not finish")
	}
	requireAckedThenReleased(t, h, rt)
}

// newHeldCommitHarness has two delivered messages and no dispatcher, and holds
// every settlement commit until the returned gate is released.
func newHeldCommitHarness(t *testing.T) (*frameHarness, *settleRuntime, *holdGate) {
	t.Helper()
	rt := &settleRuntime{applies: true}
	hold := newHoldGate()
	t.Cleanup(hold.release)
	rt.gate = func(c clusterqueue.QueueCommand) {
		if isSettleKind(c.Kind) {
			hold.wait()
		}
	}
	h := newFrameHarness(t, rt, 10)
	h.declare("jobs", nil)
	h.publish("jobs", "m0", "m1")
	h.startManualConsumer("jobs", 2)
	return h, rt, hold
}

func requireAckedThenReleased(t *testing.T, h *frameHarness, rt *settleRuntime) {
	t.Helper()
	kinds := rt.kinds()
	ack, release := -1, -1
	for i, k := range kinds {
		if isSettleKind(k) && ack < 0 {
			ack = i
		}
		if k == clusterqueue.ReleaseQueueSession && release < 0 {
			release = i
		}
	}
	require.GreaterOrEqual(t, ack, 0)
	require.Greater(t, release, ack, "the acked message commits before the session release: %v", kinds)
	ready, unacked := h.counts("jobs")
	require.EqualValues(t, 1, ready, "only the unacked message returns")
	require.Zero(t, unacked)
	t.Cleanup(func() { h.b.RequeueGetDeliveries("verifier") }) // ends the get session's renewals
	message, _, _, err := h.b.GetMessageForGetOwned("jobs", true, "verifier")
	require.NoError(t, err)
	require.Equal(t, "m1", string(message.Body))
	require.True(t, message.Redelivered)
	require.Zero(t, h.b.QueuedSettlementsDropped())
}

// A run that doesn't settle completely ends that consumer, not the channel or
// the connection, and a later ack of another in-flight delivery is ignored.
func TestQueuedSettleFailureEndsConsumerNotConnection(t *testing.T) {
	setup := func(t *testing.T) (*frameHarness, []uint64) {
		rt := &settleRuntime{}
		hold, entered := newHoldGate(), make(chan struct{})
		var claims atomic.Int32
		rt.gate = func(c clusterqueue.QueueCommand) {
			if c.Kind == clusterqueue.ClaimBatch && claims.Add(1) == 2 {
				close(entered)
				hold.wait()
			}
		}
		// The machine answers ErrUnknownAttempt for the second of three.
		rt.edit = func(c *clusterqueue.QueueCommand) {
			if c.Kind == clusterqueue.SettleBatch && len(c.Attempts) == 3 {
				c.Attempts = []clusterqueue.AttemptID{c.Attempts[0], 1 << 40, c.Attempts[2]}
			}
		}
		h := newFrameHarness(t, rt.noCapabilities(), 10)
		h.declare("jobs", nil)
		h.publish("jobs", "m0", "m1", "m2", "m3")
		h.start()
		t.Cleanup(hold.release)
		h.consume("jobs", "reader")
		tags := h.deliveries(4)
		<-entered
		for _, tag := range tags[:3] {
			h.push(encodeAckFrame(t, h.ch.ID, tag, false))
		}
		h.qos(10)
		h.expectQosOK(time.Second)
		hold.release()
		return h, tags
	}

	t.Run("failed_run", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			h, tags := setup(t)
			h.expectMethod(60, protocol.BasicCancel)
			h.expectQuiet(50*time.Millisecond, "no channel or connection close follows the cancel")
			require.EqualValues(t, 2, h.b.QueuedSettlementsDropped())
			// The fourth delivery's ack arrives after the consumer ended.
			h.push(encodeAckFrame(t, h.ch.ID, tags[3], false))
			h.qos(1)
			h.expectQosOK(time.Second)
			require.EqualValues(t, 1, h.b.LateSettlesIgnored())
			require.False(t, h.conn.Closed.Load())
			_, open := h.conn.Channels.Load(h.ch.ID)
			require.True(t, open)
			ready, unacked := h.counts("jobs")
			require.EqualValues(t, 3, ready, "the unsettled messages are redelivered")
			require.Zero(t, unacked)
		})
	})

	t.Run("server_cancel_by_queue_delete", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			rt := &settleRuntime{}
			h := newFrameHarness(t, rt.noCapabilities(), 10)
			h.declare("jobs", nil)
			h.publish("jobs", "m0", "m1")
			h.start()
			h.consume("jobs", "reader")
			tags := h.deliveries(2)
			_, err := h.b.DeleteQueue("jobs", false, false)
			require.NoError(t, err)
			h.expectMethod(60, protocol.BasicCancel)
			h.push(encodeAckFrame(t, h.ch.ID, tags[0], false))
			h.qos(1)
			h.expectQosOK(time.Second)
			require.EqualValues(t, 1, h.b.LateSettlesIgnored())
			require.False(t, h.conn.Closed.Load())
		})
	})
}

// Dead-lettering through the queue records each reject once, and a run of two
// or more carries RejectedAt.
func TestQueuedDropDeadLettersOnce(t *testing.T) {
	rt := &dlSettleRuntime{}
	hold, entered := newHoldGate(), make(chan struct{})
	var claims atomic.Int32
	rt.gate = func(c clusterqueue.QueueCommand) {
		if c.Kind == clusterqueue.ClaimBatch && claims.Add(1) == 2 {
			close(entered)
			hold.wait()
		}
	}
	h := newFrameHarness(t, rt, 10)
	h.declare("source", map[string]interface{}{
		"x-dead-letter-exchange": "", "x-dead-letter-routing-key": "target",
		"x-queue-type": "quorum", "x-dead-letter-strategy": "at-least-once", "x-overflow": "reject-publish",
	})
	h.declare("target", nil)
	h.publish("source", "m0", "m1", "m2", "m3", "m4")
	h.start()
	t.Cleanup(hold.release)
	h.consume("source", "reader")
	tags := h.deliveries(5)
	<-entered
	for i, tag := range tags {
		if i%2 == 0 {
			h.push(encodeRejectFrame(t, h.ch.ID, tag, false))
		} else {
			h.push(encodeNackFrame(t, h.ch.ID, tag, false, false))
		}
	}
	h.qos(10)
	h.expectQosOK(time.Second)
	before := time.Now().UnixNano()
	hold.release()
	require.Eventually(t, func() bool { _, unacked := h.counts("source"); return unacked == 0 }, 2*time.Second, time.Millisecond)

	var batch *clusterqueue.QueueCommand
	for _, c := range rt.commands() {
		if c.Kind == clusterqueue.SettleBatch {
			batch = &c
		}
	}
	require.NotNil(t, batch, "the rejects commit as one run")
	require.Equal(t, clusterqueue.DropMessage, batch.Settlement)
	require.Len(t, batch.Attempts, 5)
	require.GreaterOrEqual(t, batch.RejectedAt, before, "RejectedAt is the commit time")

	var cursor deadLetterCursor
	for rt.machine.queues.HasDeadLetters() {
		var progressed bool
		cursor, progressed = h.b.advanceClusterDeadLetter(t.Context(), rt, 1, cursor)
		require.True(t, progressed)
	}
	for i := range 5 {
		message, _, _, err := h.b.GetMessageForGetOwned("target", true, "dlq")
		require.NoError(t, err)
		require.NotNil(t, message)
		require.Equal(t, []byte{'m', byte('0' + i)}, message.Body, "each reject dead-letters once, in order")
	}
	message, _, _, err := h.b.GetMessageForGetOwned("target", true, "dlq")
	require.NoError(t, err)
	require.Nil(t, message)
}

// dlSettleRuntime is a dead-letter worker fixture that can hold session commands.
type dlSettleRuntime struct {
	deadLetterWorkerFixture
	gate func(clusterqueue.QueueCommand)
	mu   sync.Mutex
	log  []clusterqueue.QueueCommand
}

func (r *dlSettleRuntime) Submit(ctx context.Context, key string, data []byte) ([]byte, error) {
	if command, err := clusterqueue.DecodeCommand(data); err == nil {
		if r.gate != nil {
			r.gate(command)
		}
		r.mu.Lock()
		r.log = append(r.log, command)
		r.mu.Unlock()
	}
	return r.deadLetterWorkerFixture.Submit(ctx, key, data)
}

func (r *dlSettleRuntime) commands() []clusterqueue.QueueCommand {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]clusterqueue.QueueCommand(nil), r.log...)
}

// TestSyncSettlementFlushesQueuedOnesFirst checks that a synchronous settlement flushes the
// session's queue first, so the machine sees the client's frame order.
func TestSyncSettlementFlushesQueuedOnesFirst(t *testing.T) {
	rt := &dlSettleRuntime{}
	h := newFrameHarness(t, rt, 10)
	h.declare("source", map[string]interface{}{
		"x-dead-letter-exchange": "", "x-dead-letter-routing-key": "target",
		"x-queue-type": "quorum", "x-dead-letter-strategy": "at-least-once", "x-overflow": "reject-publish",
	})
	h.declare("target", nil)
	h.publish("source", "m0", "m1", "m2", "m3", "m4")
	h.startManualConsumer("source", 5) // no dispatcher: only the flush can commit the first two
	h.push(encodeRejectFrame(t, h.ch.ID, h.tags[0], false))
	h.push(encodeRejectFrame(t, h.ch.ID, h.tags[1], false))
	h.push(encodeNackFrame(t, h.ch.ID, h.tags[4], true, false))
	h.qos(10)
	h.expectQosOK(2 * time.Second)

	var cursor deadLetterCursor
	for rt.machine.queues.HasDeadLetters() {
		var progressed bool
		cursor, progressed = h.b.advanceClusterDeadLetter(t.Context(), rt, 1, cursor)
		require.True(t, progressed)
	}
	for i := range 5 {
		message, _, _, err := h.b.GetMessageForGetOwned("target", true, "dlq")
		require.NoError(t, err)
		require.NotNil(t, message, "message %d is dead-lettered", i)
		require.Equal(t, []byte{'m', byte('0' + i)}, message.Body)
	}
}

// startSettleServer serves the broker on a real socket.
func startSettleServer(t *testing.T, b *ClusterBroker) string {
	t.Helper()
	cfg := testConfig()
	cfg.Network.Address = "127.0.0.1:0"
	cfg.Storage.Path = t.TempDir()
	srv, err := NewServerBuilder().WithConfig(cfg).WithUnifiedBroker(b).Build()
	require.NoError(t, err)
	addr := serveWire(t, srv)
	return "amqp://guest:guest@" + addr + "/"
}

func publishN(t *testing.T, b *ClusterBroker, queue string, n int) {
	t.Helper()
	for i := range n {
		require.NoError(t, b.PublishMessage("", queue, &protocol.Message{Body: []byte(fmt.Sprintf("%d", i))}))
	}
}

func requireDrained(t *testing.T, b *ClusterBroker, queue string) {
	t.Helper()
	require.Eventually(t, func() bool {
		info, err := b.describe(context.Background(), queue)
		return err == nil && info.Ready == 0 && info.Unacknowledged == 0
	}, 5*time.Second, 5*time.Millisecond, "ready and unacked both reach zero")
}

// requireSequencesConsecutive checks that each session's non-replay commands
// carry previous + 1.
func requireSequencesConsecutive(t *testing.T, log []clusterqueue.QueueCommand) {
	t.Helper()
	last := map[clusterqueue.SessionID]uint64{}
	for _, c := range log {
		if c.Sequence == 0 {
			continue
		}
		require.Equal(t, last[c.Session]+1, c.Sequence, "session %d, command kind %d", c.Session, c.Kind)
		last[c.Session] = c.Sequence
	}
}

func sessionCommands(r *settleRuntime) int {
	return len(r.log()) - r.count(clusterqueue.ReleaseQueueSession)
}

// Under a 2 ms commit, 1,000 per-message acks ride on the claims: a few dozen
// commands, none of them a settle-only command, and strictly ordered.
func TestQueuedAcksGroupCommitUnderLatency(t *testing.T) {
	rt := &settleRuntime{applies: true, latency: 2 * time.Millisecond}
	b := NewClusterBroker(rt)
	_, err := b.DeclareQueue("jobs", true, false, false, nil)
	require.NoError(t, err)
	publishN(t, b, "jobs", 1000)
	url := startSettleServer(t, b)
	conn, err := amqp.Dial(url)
	require.NoError(t, err)
	defer conn.Close()
	ch, err := conn.Channel()
	require.NoError(t, err)
	require.NoError(t, ch.Qos(100, 0, false))
	msgs, err := ch.Consume("jobs", "c", false, false, false, false, nil)
	require.NoError(t, err)
	for i := range 1000 {
		select {
		case d := <-msgs:
			require.NoError(t, d.Ack(false))
		case <-time.After(10 * time.Second):
			t.Fatalf("stalled after %d messages", i)
		}
	}
	requireDrained(t, b, "jobs")
	require.LessOrEqual(t, sessionCommands(rt), 50, "commands: %v", rt.kinds())
	require.Zero(t, rt.count(clusterqueue.SettleBatch, clusterqueue.AckMessage), "no settle-only command while messages are ready")
	requireSequencesConsecutive(t, rt.log())
}

func TestSessionSequenceStrictlyIncreasing(t *testing.T) {
	for _, applies := range []bool{true, false} {
		t.Run(fmt.Sprintf("ackclaim_%v", applies), func(t *testing.T) {
			rt := &settleRuntime{applies: applies, latency: 100 * time.Microsecond}
			b := NewClusterBroker(rt)
			_, err := b.DeclareQueue("jobs", true, false, false, nil)
			require.NoError(t, err)
			publishN(t, b, "jobs", 600)
			conn, err := amqp.Dial(startSettleServer(t, b))
			require.NoError(t, err)
			defer conn.Close()
			ch, err := conn.Channel()
			require.NoError(t, err)
			require.NoError(t, ch.Qos(20, 0, false))
			msgs, err := ch.Consume("jobs", "c", false, false, false, false, nil)
			require.NoError(t, err)
			rng := rand.New(rand.NewSource(7))
			for i := range 600 {
				d := <-msgs
				switch {
				case i%50 == 49:
					require.NoError(t, d.Ack(true)) // a synchronous settlement in the mix
				case rng.Intn(10) == 0:
					require.NoError(t, d.Nack(false, true)) // requeue is synchronous too
				default:
					require.NoError(t, d.Ack(false))
				}
			}
			require.NoError(t, ch.Cancel("c", false))
			requireSequencesConsecutive(t, rt.log())
		})
	}
}

// Credit opens when the ack commits, so the client never sees more than
// basic.qos unacked deliveries.
func TestPrefetchNeverExceededWithQueuedAcks(t *testing.T) {
	rt := &settleRuntime{applies: true, latency: 100 * time.Microsecond}
	b := NewClusterBroker(rt)
	_, err := b.DeclareQueue("jobs", true, false, false, nil)
	require.NoError(t, err)
	const prefetch, total = 5, 500
	publishN(t, b, "jobs", total)
	conn, err := amqp.Dial(startSettleServer(t, b))
	require.NoError(t, err)
	defer conn.Close()
	ch, err := conn.Channel()
	require.NoError(t, err)
	require.NoError(t, ch.Qos(prefetch, 0, false))
	msgs, err := ch.Consume("jobs", "c", false, false, false, false, nil)
	require.NoError(t, err)
	var outstanding, peak atomic.Int32
	var wg sync.WaitGroup
	rng := rand.New(rand.NewSource(11))
	for range total {
		d := <-msgs
		now := outstanding.Add(1)
		for {
			old := peak.Load()
			if now <= old || peak.CompareAndSwap(old, now) {
				break
			}
		}
		delay := time.Duration(rng.Intn(300)) * time.Microsecond
		wg.Add(1)
		go func() {
			defer wg.Done()
			time.Sleep(delay)
			outstanding.Add(-1) // the client no longer holds it once it acks
			_ = d.Ack(false)
		}()
	}
	wg.Wait()
	require.LessOrEqual(t, int(peak.Load()), prefetch)
	requireDrained(t, b, "jobs")
}

// pendingWaiter is a readiness waiter that fails the test when a wait starts
// with settlements queued and nothing cancels it.
type pendingWaiter struct {
	*settleRuntime
	b          *atomic.Pointer[ClusterBroker]
	violations atomic.Int32
	waits      atomic.Int32
}

func (w *pendingWaiter) WaitQueueReady(ctx context.Context, queue string, _ clusterqueue.QueueID) error {
	w.waits.Add(1)
	b := w.b.Load()
	queued := false
	b.mu.Lock()
	for _, entry := range b.consumers {
		queued = queued || entry.session.settles.pending()
	}
	b.mu.Unlock()
	if queued {
		// Settlements were queued before this wait began: the dispatcher
		// should have committed them instead.
		select {
		case <-ctx.Done():
		case <-time.After(50 * time.Millisecond):
			w.violations.Add(1)
		}
	}
	// Like the real wait, return once the queue has work.
	for {
		if info, err := b.describe(ctx, queue); err == nil && info.Ready != 0 {
			return nil
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(time.Millisecond):
		}
	}
}

func TestDispatcherNeverWaitsWithQueuedSettles(t *testing.T) {
	rt := &settleRuntime{applies: true, latency: 50 * time.Microsecond}
	var holder atomic.Pointer[ClusterBroker]
	w := &pendingWaiter{settleRuntime: rt, b: &holder}
	b := NewClusterBroker(w)
	holder.Store(b)
	_, err := b.DeclareQueue("jobs", true, false, false, nil)
	require.NoError(t, err)
	conn, err := amqp.Dial(startSettleServer(t, b))
	require.NoError(t, err)
	defer conn.Close()
	ch, err := conn.Channel()
	require.NoError(t, err)
	require.NoError(t, ch.Qos(10, 0, false))
	msgs, err := ch.Consume("jobs", "c", false, false, false, false, nil)
	require.NoError(t, err)
	rng := rand.New(rand.NewSource(3))
	for round := range 40 {
		// Trickle messages in so the queue keeps running empty.
		for i := range 1 + rng.Intn(3) {
			require.NoError(t, b.PublishMessage("", "jobs", &protocol.Message{Body: []byte(fmt.Sprintf("%d-%d", round, i))}))
		}
		for range 1 + 0 {
			select {
			case d := <-msgs:
				time.Sleep(time.Duration(rng.Intn(200)) * time.Microsecond)
				require.NoError(t, d.Ack(false))
			case <-time.After(5 * time.Second):
				t.Fatal("delivery stalled")
			}
		}
	}
	for {
		select {
		case d := <-msgs:
			require.NoError(t, d.Ack(false))
			continue
		case <-time.After(200 * time.Millisecond):
		}
		break
	}
	requireDrained(t, b, "jobs")
	require.Positive(t, w.waits.Load(), "the dispatcher did park")
	require.Zero(t, w.violations.Load())
}

// A refill installed by the frame-path AckAndClaim is consumed before any later
// claim, and a queued run never overwrites it.
func TestQueuedAckDoesNotClobberFrameRefill(t *testing.T) {
	rt := &settleRuntime{applies: true}
	h := newFrameHarness(t, rt, 4)
	h.declare("jobs", nil)
	h.publish("jobs", "m1", "m2", "m3", "m4", "m5", "m6")
	consumer := &protocol.Consumer{ID: "c", Tag: "c", PrefetchCount: 4, Messages: make(chan *protocol.Delivery, 10), Cancel: make(chan struct{}, 1)}
	require.NoError(t, h.b.registerConsumer("jobs", consumer.ID, consumer)) // no dispatcher
	t.Cleanup(func() { _ = h.b.UnregisterConsumer(consumer.ID) })
	h.b.mu.Lock()
	entry := h.b.consumers[consumer.ID]
	h.b.mu.Unlock()
	s := entry.session
	ctx := context.Background()

	claimed, err := entry.nextManualClaims(ctx)
	require.NoError(t, err)
	require.Len(t, claimed.Deliveries, 4)
	a := func(i int) clusterqueue.AttemptID { return claimed.Deliveries[i].Attempt }

	// The frame path acks m1 and claims m5 in one command, leaving it as refill.
	command := s.command(clusterqueue.AckAndClaim)
	command.Attempts, command.ClaimLimit, command.ClaimBytes = []clusterqueue.AttemptID{a(0)}, 1, clusterqueue.MaxClaimBatchBytes
	_, err = s.runCommand(ctx, command)
	require.NoError(t, err)
	require.True(t, s.hasRefill())
	s.wakeSettles(s.settles.push(clusterqueue.AckMessage, []clusterqueue.AttemptID{a(1)}))
	before := len(rt.log())

	first, err := entry.nextManualClaims(ctx)
	require.NoError(t, err)
	require.Len(t, first.Deliveries, 1)
	require.Equal(t, len(rt.log()), before, "the refill is returned before any command")
	message, err := decodeStoredClusterMessage(first.Deliveries[0].Body, first.Deliveries[0].Packed)
	require.NoError(t, err)
	require.Equal(t, "m5", string(message.Body))
	require.True(t, s.settles.pending(), "the queued ack waits for the next call")

	second, err := entry.nextManualClaims(ctx)
	require.NoError(t, err)
	require.Len(t, second.Deliveries, 1)
	message, err = decodeStoredClusterMessage(second.Deliveries[0].Body, second.Deliveries[0].Packed)
	require.NoError(t, err)
	require.Equal(t, "m6", string(message.Body))
	require.EqualValues(t, 4, s.holds.Load())
	require.Equal(t, clusterqueue.AckAndClaim, rt.log()[len(rt.log())-1].Kind)
}

type flagRuntime struct{ *settleRuntime }

func (flagRuntime) SupportsAckAndClaim() bool { return true }

// End to end: single and cumulative acks mixed in the experimental frame
// refill mode deliver every message once and leave nothing unacked.
func TestQueuedAcksWithFrameRefillModeLeakNoCredit(t *testing.T) {
	for _, prefetch := range []int{1, 4} {
		t.Run(fmt.Sprintf("prefetch_%d", prefetch), func(t *testing.T) {
			rt := &settleRuntime{applies: true, latency: 50 * time.Microsecond}
			b := NewClusterBroker(flagRuntime{rt})
			_, err := b.DeclareQueue("jobs", true, false, false, nil)
			require.NoError(t, err)
			const total = 300
			publishN(t, b, "jobs", total)
			conn, err := amqp.Dial(startSettleServer(t, b))
			require.NoError(t, err)
			defer conn.Close()
			ch, err := conn.Channel()
			require.NoError(t, err)
			require.NoError(t, ch.Qos(prefetch, 0, false))
			msgs, err := ch.Consume("jobs", "c", false, false, false, false, nil)
			require.NoError(t, err)
			seen := map[string]bool{}
			for i := range total {
				select {
				case d := <-msgs:
					require.False(t, seen[string(d.Body)], "message %s delivered twice", d.Body)
					seen[string(d.Body)] = true
					require.NoError(t, d.Ack(i%3 == 0))
				case <-time.After(5 * time.Second):
					t.Fatalf("stalled after %d of %d: credit leaked", i, total)
				}
			}
			requireDrained(t, b, "jobs")
		})
	}
}

// With nothing to commit and the handoff full, the dispatcher retries on its
// 1 ms timer, not in a spin. In the bubble the 50 ms is exact: a dispatcher on
// its timer makes one offer per millisecond of it, and a spinning one never
// lets the bubble's clock move at all, which the real-time watchdog reports.
func TestFullHandoffWithEmptyQueueDoesNotSpin(t *testing.T) {
	watchdog := time.AfterFunc(10*time.Second, func() {
		panic("TestFullHandoffWithEmptyQueueDoesNotSpin: the dispatcher never parked on its retry timer")
	})
	defer watchdog.Stop()
	synctest.Test(t, func(t *testing.T) {
		b := NewClusterBroker(&localClusterMachine{})
		_, err := b.DeclareQueue("jobs", true, false, false, nil)
		require.NoError(t, err)
		publishN(t, b, "jobs", 5)
		consumer := &protocol.Consumer{ID: "c", PrefetchCount: 100, Messages: make(chan *protocol.Delivery, 2), Cancel: make(chan struct{}, 1)}
		require.NoError(t, b.RegisterConsumer("jobs", consumer.ID, consumer))
		t.Cleanup(func() { _ = b.UnregisterConsumer(consumer.ID) })
		b.mu.Lock()
		s := b.consumers[consumer.ID].session
		b.mu.Unlock()
		synctest.Wait()
		require.Len(t, consumer.Messages, 2, "the handoff is full")
		before := s.flushes.Load()
		time.Sleep(50 * time.Millisecond)
		synctest.Wait()
		require.EqualValues(t, 50, s.flushes.Load()-before, "one offer per 1 ms retry in 50 ms")
	})
}

// Borrowed-body resolution retries through an outage, and queued settlements
// still commit within one backoff step.
func TestQueuedAcksCommitDuringBorrowedOutage(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := newBorrowRig(t, 8, 1<<10, packRaw, false)
		r.publish(r.envs[:5]...)
		c := r.consumer(10, false)
		wire := protocol.NewChannel(1, nil)
		var wireTags []uint64
		for i := range 5 {
			message := nextDelivery(t, c, 3*time.Second)
			require.NotNil(t, message, "delivery %d", i)
			w := wire.NextWireTag()
			wire.TrackDelivery(w, message.DeliveryTag, c.ID, false)
			wireTags = append(wireTags, w)
		}
		r.db.mu.Lock()
		session := r.db.consumers[c.ID].session
		r.db.mu.Unlock()
		require.EqualValues(t, 5, session.holds.Load())

		r.df.setFail(func(int) error { return errors.New("no leader") })
		r.publish(r.envs[5:]...)
		require.Eventually(t, func() bool { return session.holds.Load() == 8 }, 2*time.Second, 5*time.Millisecond)
		time.Sleep(1700 * time.Millisecond) // the backoff has reached its 1 s step

		for _, w := range wireTags {
			ref, ok := wire.ResolveWireTag(w)
			require.True(t, ok)
			outcome, count := r.db.queueSettle(wire, []uint64{w}, ref, clusterqueue.AckMessage, false, []int64{0})
			require.Equal(t, settleQueued, outcome)
			require.Equal(t, 1, count)
		}
		start := time.Now()
		require.Eventually(t, func() bool { return session.holds.Load() == 3 }, 1100*time.Millisecond, 10*time.Millisecond,
			"the five acks commit during the outage")
		require.Less(t, time.Since(start), 1100*time.Millisecond)
		r.df.setFail(nil)
		for i := range 3 {
			require.NotNil(t, nextDelivery(t, c, 3*time.Second), "borrowed delivery %d after recovery", i)
		}
	})
}

// TestAckedMessagesSurviveConnectionEnd checks that the acks a client sent before its connection
// ended are not lost, whether it closed cleanly or the socket just went away.
func TestAckedMessagesSurviveConnectionEnd(t *testing.T) {
	for _, mode := range []string{"clean_close", "dropped_socket"} {
		t.Run(mode, func(t *testing.T) {
			rt := &settleRuntime{applies: true, latency: 100 * time.Microsecond}
			b := NewClusterBroker(rt)
			_, err := b.DeclareQueue("jobs", true, false, false, nil)
			require.NoError(t, err)
			const total, acks, rounds = 3000, 1500, 12
			publishN(t, b, "jobs", total)
			url := startSettleServer(t, b)
			acked := map[string]bool{}
			var roundOrder []string
			for round := range rounds {
				var raw net.Conn
				conn, err := amqp.DialConfig(url, amqp.Config{Dial: func(network, addr string) (net.Conn, error) {
					c, err := net.DialTimeout(network, addr, time.Second)
					raw = c
					return c, err
				}})
				require.NoError(t, err)
				ch, err := conn.Channel()
				require.NoError(t, err)
				require.NoError(t, ch.Qos(100, 0, false))
				msgs, err := ch.Consume("jobs", fmt.Sprintf("c%d", round), false, false, false, false, nil)
				require.NoError(t, err)
				roundOrder = roundOrder[:0]
				for i := 0; i < acks/rounds; i++ {
					d := <-msgs
					roundOrder = append(roundOrder, string(d.Body))
					require.False(t, acked[string(d.Body)], "message %s was delivered again after its ack (round %d)", d.Body, round)
					require.NoError(t, d.Ack(false))
					acked[string(d.Body)] = true
				}
				if mode == "clean_close" {
					require.NoError(t, ch.Close())
					require.NoError(t, conn.Close())
				} else {
					// Half-close: everything written reaches the broker, then EOF.
					// A full close with unread deliveries would reset the socket
					// and drop the client's own unsent acks.
					require.NoError(t, raw.(*net.TCPConn).CloseWrite())
					t.Cleanup(func() { _ = raw.Close() })
				}
				// Whatever the client acked is settled once its connection is gone.
				want := uint64(total - len(acked))
				var info clusterqueue.QueueInfo
				deadline := time.Now().Add(5 * time.Second)
				for {
					var err error
					info, err = b.describe(context.Background(), "jobs")
					require.NoError(t, err)
					if info.Unacknowledged == 0 && info.Ready == want {
						break
					}
					if !time.Now().Before(deadline) {
						var again []string
						for {
							m, _, _, err := b.GetMessageForGetOwned("jobs", true, "diag")
							if err != nil || m == nil {
								break
							}
							if acked[string(m.Body)] {
								idx := -1
								for k, b := range roundOrder {
									if b == string(m.Body) {
										idx = k
									}
								}
								again = append(again, fmt.Sprintf("%s(pos %d)", m.Body, idx))
							}
						}
						t.Fatalf("round %d: acked %d, want ready %d, got ready %d unacked %d, dropped %d, late %d, acked-but-ready %v",
							round, len(acked), want, info.Ready, info.Unacknowledged, b.QueuedSettlementsDropped(), b.LateSettlesIgnored(), again)
					}
					time.Sleep(5 * time.Millisecond)
				}
			}
		})
	}
}

// The frames a client sent before its connection ended still queue their
// settlements, whether or not the reader had closed the frame queue yet. Frames
// that can't queue (a multiple ack here) are dropped, as before.
func TestSettleBufferedOnDoneQueuesSentSettlements(t *testing.T) {
	for _, closed := range []bool{true, false} {
		name := "queue_open"
		if closed {
			name = "queue_closed"
		}
		t.Run(name, func(t *testing.T) {
			rt := &settleRuntime{applies: true}
			h := newFrameHarness(t, rt, 10)
			h.declare("jobs", nil)
			h.publish("jobs", "m0", "m1", "m2", "m3")
			h.registerManualConsumer("jobs", 4)
			h.push(encodeAckFrame(t, h.ch.ID, h.tags[0], false))
			h.push(encodeAckFrame(t, h.ch.ID, h.tags[3], true))
			h.push(encodeAckFrame(t, h.ch.ID, h.tags[1], false))
			h.push(encodeNackFrame(t, h.ch.ID, h.tags[2], false, false))
			if closed {
				close(h.conn.FrameQueue)
			}
			batch := &clusterSingleSettlementBatch{broker: h.b}
			h.srv.settleBufferedOnDone(h.srv.runtimeFor(h.conn), batch)
			require.Zero(t, batch.count)
			require.Equal(t, 3, h.entry.session.settles.size())
			for _, k := range rt.kinds() {
				require.False(t, isSettleKind(k), "nothing commits before the session drains: %v", rt.kinds())
			}

			require.NoError(t, h.b.UnregisterConsumer("manual"))
			ready, unacked := h.counts("jobs")
			require.EqualValues(t, 1, ready, "only the multiple-ack frame's message returns")
			require.Zero(t, unacked)
			require.Zero(t, h.b.QueuedSettlementsDropped())
			(&Server{}).settleBufferedOnDone(nil, nil)
		})
	}
}

// Settlements that must stay synchronous do: when the frame processor answers
// the next frame, their effect is already committed.
func TestSynchronousSettlementsStaySynchronous(t *testing.T) {
	type tc struct {
		name  string
		frame func(*testing.T, *frameHarness) *protocol.Frame
		want  func(ready, unacked uint64) bool
	}
	for _, c := range []tc{
		{"multiple_ack", func(t *testing.T, h *frameHarness) *protocol.Frame { return encodeAckFrame(t, 1, h.tags[2], true) },
			func(r, u uint64) bool { return r == 0 && u == 0 }},
		{"requeue_nack", func(t *testing.T, h *frameHarness) *protocol.Frame {
			return encodeNackFrame(t, 1, h.tags[0], false, true)
		},
			func(r, u uint64) bool { return r == 1 && u == 2 }},
		{"requeue_reject", func(t *testing.T, h *frameHarness) *protocol.Frame { return encodeRejectFrame(t, 1, h.tags[0], true) },
			func(r, u uint64) bool { return r == 1 && u == 2 }},
		{"recover", func(t *testing.T, h *frameHarness) *protocol.Frame {
			payload, err := (&protocol.BasicRecoverMethod{Requeue: true}).Serialize()
			require.NoError(t, err)
			return protocol.EncodeMethodFrameForChannel(1, 60, protocol.BasicRecover, payload)
		}, func(r, u uint64) bool { return r == 3 && u == 0 }},
	} {
		t.Run(c.name, func(t *testing.T) {
			rt := &settleRuntime{applies: true}
			h := newFrameHarness(t, rt, 10)
			h.declare("jobs", nil)
			h.publish("jobs", "m0", "m1", "m2")
			h.startManualConsumer("jobs", 3)
			h.push(c.frame(t, h))
			if c.name == "recover" {
				h.expectMethod(60, 111)
			}
			h.qos(1)
			h.expectQosOK(time.Second)
			ready, unacked := h.counts("jobs")
			require.True(t, c.want(ready, unacked), "ready %d unacked %d", ready, unacked)
		})
	}
}

func TestAutoAssignSessionsKeepSynchronousSettlements(t *testing.T) {
	peer := &assignmentAckGatherPeer{localClusterMachine: localClusterMachine{machine: *NewClusterMachine()},
		acks: make(chan clusterqueue.QueueCommand, 8), commit: make(chan struct{})}
	close(peer.commit)
	b := NewClusterBroker(peer)
	_, err := b.DeclareQueue("jobs", true, false, false, nil)
	require.NoError(t, err)
	manual := &protocol.Consumer{ID: "manual", Messages: make(chan *protocol.Delivery, 10), Cancel: make(chan struct{}, 1)}
	require.NoError(t, b.registerConsumer("jobs", manual.ID, manual))
	t.Cleanup(func() { _ = b.UnregisterConsumer(manual.ID) })
	b.mu.Lock()
	session := b.consumers[manual.ID].session
	b.mu.Unlock()
	require.True(t, session.autoAssign)
	require.Nil(t, session.settles)
	noAck := &protocol.Consumer{ID: "noack", NoAck: true, Messages: make(chan *protocol.Delivery, 10), Cancel: make(chan struct{}, 1)}
	require.NoError(t, b.registerConsumer("jobs", noAck.ID, noAck))
	t.Cleanup(func() { _ = b.UnregisterConsumer(noAck.ID) })
	b.mu.Lock()
	require.Nil(t, b.consumers[noAck.ID].session.settles)
	b.mu.Unlock()
}

// On the single-delivery path: a requeue nack commits after the queued
// settlements that preceded it.
func TestRequeueNackCommitsAfterQueuedSettlements(t *testing.T) {
	rt := &settleRuntime{applies: true}
	h := newFrameHarness(t, rt, 10)
	h.declare("jobs", nil)
	h.publish("jobs", "m0", "m1")
	h.startManualConsumer("jobs", 2) // no dispatcher: only the flush commits the ack
	first := h.attempt(h.tags[0])
	second := h.attempt(h.tags[1])
	h.push(encodeAckFrame(t, h.ch.ID, h.tags[0], false))
	h.push(encodeNackFrame(t, h.ch.ID, h.tags[1], false, true))
	h.qos(1)
	h.expectQosOK(time.Second)
	var order []clusterqueue.AttemptID
	for _, c := range rt.log() {
		if c.Kind == clusterqueue.AckMessage || c.Kind == clusterqueue.RequeueMessage {
			order = append(order, c.Attempt)
		}
	}
	require.Equal(t, []clusterqueue.AttemptID{first, second}, order)
}

// Acks queued after the drain of a consumer exit or cancel, and before the
// session is cancelled, are neither committed nor lost silently: the teardown
// discards and counts them.
func TestConsumerExitCountsAcksQueuedAfterDrain(t *testing.T) {
	for _, path := range []string{"consumerExited", "unregister"} {
		t.Run(path, func(t *testing.T) {
			rt := &settleRuntime{applies: true}
			locked := make(chan struct{})
			var once sync.Once
			var h *frameHarness
			rt.gate = func(c clusterqueue.QueueCommand) {
				if isSettleKind(c.Kind) {
					// Hold the broker lock past the drain, as a frame processor that
					// has just validated an ack would.
					once.Do(func() { h.b.mu.Lock(); close(locked) })
				}
			}
			h = newFrameHarness(t, rt, 10)
			h.declare("jobs", nil)
			h.publish("jobs", "m0", "m1", "m2")
			h.startManualConsumer("jobs", 3)
			late := []clusterqueue.AttemptID{h.attempt(h.tags[1]), h.attempt(h.tags[2])}

			ref, ok := h.ch.ResolveWireTag(h.tags[0])
			require.True(t, ok)
			outcome, count := h.b.queueSettle(h.ch, h.tags[:1], ref, clusterqueue.AckMessage, false, []int64{0})
			require.Equal(t, settleQueued, outcome)
			require.Equal(t, 1, count)
			exited := make(chan struct{})
			go func() {
				if path == "consumerExited" {
					h.b.consumerExited("manual", h.entry)
				} else {
					_ = h.b.UnregisterConsumer("manual")
				}
				close(exited)
			}()
			select {
			case <-locked:
			case <-time.After(5 * time.Second):
				t.Fatal("the drain never committed")
			}
			time.Sleep(100 * time.Millisecond) // the drain is over and the exit waits for the lock
			h.entry.session.wakeSettles(h.entry.session.settles.push(clusterqueue.AckMessage, late))
			h.b.mu.Unlock()
			select {
			case <-exited:
			case <-time.After(5 * time.Second):
				t.Fatal("the consumer never exited")
			}
			require.EqualValues(t, 2, h.b.QueuedSettlementsDropped(), "the late acks are counted")
			require.Zero(t, h.entry.session.settles.size())
			ready, unacked := h.counts("jobs")
			require.EqualValues(t, 2, ready, "the late acks' messages return to the queue")
			require.Zero(t, unacked)
		})
	}
}
