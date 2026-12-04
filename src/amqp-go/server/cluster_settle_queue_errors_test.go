package server

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	"github.com/maxpert/amqp-go/internal/clusterqueue"
	"github.com/maxpert/amqp-go/protocol"
	"github.com/stretchr/testify/require"
)

// queueErrorsHarness has four messages delivered by hand to a manual consumer
// with no dispatcher, so queued settlements stay queued until the test drives
// them.
func queueErrorsHarness(t *testing.T, submitter ClusterSubmitter) *frameHarness {
	t.Helper()
	return queueErrorsHarnessWithPrefetch(t, submitter, 100)
}

// queueErrorsHarnessWithPrefetch registers the manual consumer with prefetch,
// which stays its credit for life (basic.qos never changes a live consumer's).
func queueErrorsHarnessWithPrefetch(t *testing.T, submitter ClusterSubmitter, prefetch uint16) *frameHarness {
	t.Helper()
	h := newFrameHarness(t, submitter, 10)
	h.manualPrefetch = prefetch
	h.declare("jobs", nil)
	h.publish("jobs", "m0", "m1", "m2", "m3")
	h.registerManualConsumer("jobs", 4)
	t.Cleanup(func() {
		for id := range h.b.GetConsumers() {
			require.NoError(t, h.b.UnregisterConsumer(id))
		}
	})
	return h
}

// ackClaimRunLimit decides whether a run of queued acks may ride on a claim.
// Every guard must send the dispatcher to a settle-only command, and the
// arithmetic must hand back exactly the room that the acks open.
func TestAckClaimRunLimitGuards(t *testing.T) {
	t.Run("room_is_credit_minus_holds_plus_acks", func(t *testing.T) {
		h := queueErrorsHarnessWithPrefetch(t, &settleRuntime{applies: true}, 5) // credit 5, holds 4
		require.EqualValues(t, 2, h.entry.ackClaimRunLimit(1))
		require.EqualValues(t, 3, h.entry.ackClaimRunLimit(2))
		wide := queueErrorsHarness(t, &settleRuntime{applies: true}) // credit 100, holds 4
		require.EqualValues(t, clusterqueue.MaxClaimBatchMessages, wide.entry.ackClaimRunLimit(64), "a claim never exceeds one batch")
	})

	t.Run("no_room_while_the_window_projects_claims", func(t *testing.T) {
		h := queueErrorsHarnessWithPrefetch(t, &settleRuntime{applies: true}, 4) // credit 4, holds 4
		h.entry.session.projected = 3                                            // in-flight window commands that settle and claim in full
		require.Zero(t, h.entry.ackClaimRunLimit(3), "credit 4 - holds 4 - projected 3 + 3 acks leaves nothing to claim")
		require.EqualValues(t, 1, h.entry.ackClaimRunLimit(4))
	})

	guards := []struct {
		name  string
		apply func(*testing.T, *frameHarness)
	}{
		{"runtime_without_capability", func(_ *testing.T, h *frameHarness) { h.b.cluster.(*settleRuntime).applies = false }},
		{"session_ended", func(_ *testing.T, h *frameHarness) { h.entry.session.cancel() }},
		{"consumer_cancelled", func(_ *testing.T, h *frameHarness) { close(h.entry.protocol.Cancel) }},
		{"refill_waiting", func(t *testing.T, h *frameHarness) {
			s := h.entry.session
			command := s.command(clusterqueue.AckAndClaim)
			command.Attempts = []clusterqueue.AttemptID{h.attempt(h.tags[0])}
			command.ClaimLimit, command.ClaimBytes = 1, clusterqueue.MaxClaimBatchBytes
			h.publish("jobs", "m4")
			_, err := s.runCommand(context.Background(), command)
			require.NoError(t, err)
			require.True(t, s.hasRefill())
		}},
	}
	for _, g := range guards {
		t.Run(g.name, func(t *testing.T) {
			h := queueErrorsHarnessWithPrefetch(t, &settleRuntime{applies: true}, 5)
			require.EqualValues(t, 2, h.entry.ackClaimRunLimit(1), "without the guard there is room")
			g.apply(t, h)
			require.Zero(t, h.entry.ackClaimRunLimit(1))
		})
	}

	t.Run("replaced_consumer_entry", func(t *testing.T) {
		h := queueErrorsHarnessWithPrefetch(t, &settleRuntime{applies: true}, 5)
		h.b.mu.Lock()
		delete(h.b.consumers, "manual")
		h.b.mu.Unlock()
		require.Zero(t, h.entry.ackClaimRunLimit(1), "the consumer is no longer registered under its id")
		h.b.mu.Lock()
		h.b.consumers["manual"] = h.entry
		h.b.mu.Unlock()
		require.EqualValues(t, 2, h.entry.ackClaimRunLimit(1))
	})

	t.Run("noack_consumer", func(t *testing.T) {
		h := queueErrorsHarness(t, &settleRuntime{applies: true})
		noAck := &protocol.Consumer{ID: "noack", Tag: "noack", NoAck: true, Messages: make(chan *protocol.Delivery, 10), Cancel: make(chan struct{}, 1)}
		require.NoError(t, h.b.registerConsumer("jobs", noAck.ID, noAck))
		h.b.mu.Lock()
		entry := h.b.consumers[noAck.ID]
		h.b.mu.Unlock()
		require.Zero(t, entry.ackClaimRunLimit(1))
	})

	t.Run("assignment_session", func(t *testing.T) {
		peer := &assignmentApplyingPeer{&assignmentAckGatherPeer{localClusterMachine: localClusterMachine{machine: *NewClusterMachine()},
			acks: make(chan clusterqueue.QueueCommand, 8), commit: make(chan struct{})}}
		close(peer.commit)
		b := NewClusterBroker(peer)
		_, err := b.DeclareQueue("jobs", true, false, false, nil)
		require.NoError(t, err)
		consumer := &protocol.Consumer{ID: "assigned", Messages: make(chan *protocol.Delivery, 10), Cancel: make(chan struct{}, 1)}
		require.NoError(t, b.registerConsumer("jobs", consumer.ID, consumer))
		t.Cleanup(func() { _ = b.UnregisterConsumer(consumer.ID) })
		b.mu.Lock()
		entry := b.consumers[consumer.ID]
		b.mu.Unlock()
		require.True(t, entry.session.autoAssign)
		require.True(t, b.appliesAckAndClaim(), "only the session kind keeps it from piggybacking")
		require.Zero(t, entry.ackClaimRunLimit(1))
	})
}

// ackClaimLimitLocked sizes the claim a cumulative ack carries on the frame
// path. Holds never exceed credit today, but the limit must stay 0 rather than
// wrap to ~4.29e9 if they ever do: a ClaimLimit above MaxClaimBatchMessages
// makes the AckAndClaim invalid, so the ack itself would fail.
func TestAckClaimLimitLockedNeverWraps(t *testing.T) {
	limit := func(h *frameHarness, settled int) uint32 {
		h.b.mu.Lock()
		defer h.b.mu.Unlock()
		return h.b.ackClaimLimitLocked(clusterDelivery{Session: h.entry.session, Consumer: h.entry.id}, settled)
	}
	settle := &settleRuntime{applies: true}
	frame := struct {
		ClusterSubmitter
		clusterAckClaimCommand
		clusterAckClaimSupport
	}{clusterSubmitFunc(settle.Submit), settle, frameAckClaim{}}
	h := queueErrorsHarnessWithPrefetch(t, frame, 6) // credit 6, holds 4
	require.EqualValues(t, 3, limit(h, 1), "credit 6 - holds 4 + 1 settled")
	h.entry.session.holds.Store(8) // an over-claim of credit + 2
	defer h.entry.session.holds.Store(4)
	require.Zero(t, limit(h, 1), "credit 6 - holds 8 + 1 settled is negative, so nothing is claimed")
}

// assignmentApplyingPeer is an assignments runtime that also applies AckAndClaim.
type assignmentApplyingPeer struct{ *assignmentAckGatherPeer }

func (assignmentApplyingPeer) AppliesAckAndClaim() bool { return true }

// A queued run that doesn't settle completely stops the flush: later runs stay
// queued, in order, and are counted when the drain gives up on them.
func TestFlushQueuedStopsAtFirstUnsettledRun(t *testing.T) {
	const missing = clusterqueue.AttemptID(1 << 40)

	t.Run("partial_batch", func(t *testing.T) {
		h := queueErrorsHarness(t, &settleRuntime{applies: true})
		s := h.entry.session
		s.wakeSettles(s.settles.push(clusterqueue.AckMessage, []clusterqueue.AttemptID{h.attempt(h.tags[0]), missing, h.attempt(h.tags[1])}))
		committed, err := h.entry.flushQueuedSettles(h.entry.live)
		require.ErrorIs(t, err, clusterqueue.ErrUnknownAttempt)
		require.Equal(t, 1, committed, "the prefix before the unknown attempt commits")
		require.EqualValues(t, 2, h.b.QueuedSettlementsDropped(), "the two behind it are counted")
		require.Error(t, s.ctx.Err(), "the session ends")
		require.NoError(t, h.b.UnregisterConsumer("manual"))
		ready, unacked := h.counts("jobs")
		require.EqualValues(t, 3, ready, "only the committed ack is gone")
		require.Zero(t, unacked)
	})

	t.Run("later_run_waits_then_drain_counts_it", func(t *testing.T) {
		rt := &settleRuntime{applies: true}
		h := queueErrorsHarness(t, rt)
		s := h.entry.session
		s.wakeSettles(s.settles.push(clusterqueue.AckMessage, []clusterqueue.AttemptID{missing}))
		s.wakeSettles(s.settles.push(clusterqueue.DropMessage, []clusterqueue.AttemptID{h.attempt(h.tags[2])}))
		committed, err := h.entry.flushQueuedSettles(h.entry.live)
		require.ErrorIs(t, err, clusterqueue.ErrUnknownAttempt)
		require.Zero(t, committed)
		require.Equal(t, 1, s.settles.size(), "the run behind the failed one is neither taken nor committed")
		require.Zero(t, rt.count(clusterqueue.DropMessage, clusterqueue.SettleBatch))
		require.EqualValues(t, 1, h.b.QueuedSettlementsDropped())

		s.drainSettles(context.Background())
		require.Zero(t, s.settles.size())
		require.EqualValues(t, 2, h.b.QueuedSettlementsDropped(), "the drain counts what the failed session never committed")
		require.Zero(t, rt.count(clusterqueue.DropMessage, clusterqueue.SettleBatch), "a failed session sends nothing more")
	})
}

// A push wakes the parked readiness wait once and nudges the credit wait.
func TestEnqueueSettlesWakesParkedReadinessWait(t *testing.T) {
	h := queueErrorsHarness(t, &settleRuntime{applies: true})
	s := h.entry.session
	woken := 0
	require.True(t, s.settles.park(func() { woken++ }))
	s.wakeSettles(s.settles.push(clusterqueue.AckMessage, []clusterqueue.AttemptID{h.attempt(h.tags[0])}))
	require.Equal(t, 1, woken, "the parked wait is cancelled by the push")
	require.Len(t, s.creditWake, 1, "and the credit wait is nudged")

	s.wakeSettles(s.settles.push(clusterqueue.AckMessage, []clusterqueue.AttemptID{h.attempt(h.tags[1])}))
	require.Equal(t, 1, woken, "the wake is one-shot")
	require.Equal(t, 2, s.settles.size())
}

// queueSettle keeps frame order across a synchronous run: a queueable tag waits
// for the synchronous settlements before it, or it would commit ahead of them.
func TestQueueSettleKeepsFrameOrderBehindSyncRun(t *testing.T) {
	setup := func(t *testing.T) (h *frameHarness, getTag uint64, queuedAtGetCommit, lateAtGetCommit *atomic.Int64) {
		queuedAtGetCommit, lateAtGetCommit = new(atomic.Int64), new(atomic.Int64)
		rt := &settleRuntime{applies: true}
		h = newFrameHarness(t, rt, 10)
		h.declare("jobs", nil)
		h.publish("jobs", "get", "m0", "m1")
		message, tag, _, err := h.b.GetMessageForGetOwned("jobs", false, "getter")
		require.NoError(t, err)
		require.Equal(t, "get", string(message.Body))
		getTag = h.ch.NextWireTag()
		h.ch.TrackDelivery(getTag, tag, "", true)
		h.registerManualConsumer("jobs", 2)
		t.Cleanup(func() {
			for id := range h.b.GetConsumers() {
				require.NoError(t, h.b.UnregisterConsumer(id))
			}
			h.b.RequeueGetDeliveries("getter")
		})
		// What the session sees at the moment the synchronous get ack commits.
		rt.gate = func(c clusterqueue.QueueCommand) {
			if c.Kind == clusterqueue.AckMessage && c.Session != h.entry.session.id {
				queuedAtGetCommit.Store(int64(h.entry.session.settles.size()))
				lateAtGetCommit.Store(int64(h.b.LateSettlesIgnored()))
			}
		}
		return h, getTag, queuedAtGetCommit, lateAtGetCommit
	}

	t.Run("live_session", func(t *testing.T) {
		h, getTag, queued, _ := setup(t)
		require.NoError(t, h.srv.settleClusterSingleFrames(h.conn, h.b, h.ch.ID, protocol.BasicAck, []uint64{getTag, h.tags[0]}, make([]int64, 2), false))
		require.Zero(t, queued.Load(), "the get ack commits before the consumer's tag is queued")
		require.Equal(t, 1, h.entry.session.settles.size(), "the consumer's tag queues afterwards")
		_, ok := h.ch.ResolveWireTag(h.tags[0])
		require.False(t, ok)
		ready, unacked := h.counts("jobs")
		require.Zero(t, ready)
		require.EqualValues(t, 2, unacked, "the get ack committed; both consumer messages still wait")
	})

	t.Run("ended_session", func(t *testing.T) {
		h, getTag, _, late := setup(t)
		require.NoError(t, h.b.UnregisterConsumer("manual"))
		require.NoError(t, h.srv.settleClusterSingleFrames(h.conn, h.b, h.ch.ID, protocol.BasicAck, []uint64{getTag, h.tags[0]}, make([]int64, 2), false))
		require.Zero(t, late.Load(), "the get ack commits before the ended tag is ignored")
		require.EqualValues(t, 1, h.b.LateSettlesIgnored())
		_, ok := h.ch.ResolveWireTag(h.tags[0])
		require.False(t, ok, "the ignored tag is taken")
		h.b.mu.Lock()
		require.Len(t, h.b.ended, 1, "only the other ended delivery is still remembered")
		h.b.mu.Unlock()
	})

	t.Run("session_ended_but_not_purged", func(t *testing.T) {
		h, _, _, _ := setup(t)
		h.entry.session.cancel() // the failure path ends the context before the consumer is purged
		before := len(h.b.cluster.(*settleRuntime).log())
		require.NoError(t, h.srv.settleClusterSingleFrames(h.conn, h.b, h.ch.ID, protocol.BasicAck, []uint64{h.tags[0]}, make([]int64, 1), false))
		require.EqualValues(t, 1, h.b.LateSettlesIgnored())
		require.Zero(t, h.entry.session.settles.size(), "nothing is queued on a dead session")
		_, ok := h.ch.ResolveWireTag(h.tags[0])
		require.False(t, ok, "the tag is taken")
		h.b.mu.Lock()
		ref, _ := h.ch.ResolveWireTag(h.tags[1])
		_, stillTracked := h.b.deliveries[ref.MsgID]
		h.b.mu.Unlock()
		require.True(t, stillTracked, "only the acked delivery is dropped")
		require.Len(t, h.b.cluster.(*settleRuntime).log(), before, "no command is sent")
	})
}

// emptyWaiter is a readiness waiter that answers ErrEmpty at once, like a
// healthy idle wait that releases its admission slot.
type emptyWaiter struct {
	*settleRuntime
	calls  atomic.Int32
	onCall func(n int32)
}

func (w *emptyWaiter) WaitQueueReady(context.Context, string, clusterqueue.QueueID) error {
	n := w.calls.Add(1)
	if w.onCall != nil {
		w.onCall(n)
	}
	return clusterqueue.ErrEmpty
}

func TestWaitForQueueReadyEdges(t *testing.T) {
	newTimer := func(t *testing.T) *time.Timer {
		timer := time.NewTimer(time.Hour)
		timer.Stop()
		t.Cleanup(func() { timer.Stop() })
		return timer
	}
	enteredWait := func(w *settleWaiter) bool {
		select {
		case <-w.entered:
			return true
		default:
			return false
		}
	}

	t.Run("refill_waiting_means_no_wait", func(t *testing.T) {
		w := newSettleWaiter(&settleRuntime{applies: true})
		h := queueErrorsHarness(t, w)
		s := h.entry.session
		command := s.command(clusterqueue.AckAndClaim)
		command.Attempts = []clusterqueue.AttemptID{h.attempt(h.tags[0])}
		command.ClaimLimit, command.ClaimBytes = 1, clusterqueue.MaxClaimBatchBytes
		h.publish("jobs", "m4")
		_, err := s.runCommand(context.Background(), command)
		require.NoError(t, err)
		require.True(t, s.hasRefill())

		require.True(t, h.entry.waitForQueueReady(newTimer(t), clusterqueue.ErrEmpty), "the dispatcher goes to claim the refill")
		require.False(t, enteredWait(w), "no wait starts over an installed refill")
		require.Nil(t, s.readyWait)
	})

	t.Run("settlement_queued_while_the_wait_registers", func(t *testing.T) {
		w := newSettleWaiter(&settleRuntime{applies: true})
		h := queueErrorsHarness(t, w)
		s := h.entry.session
		queued := h.attempt(h.tags[0])
		// Hold the broker lock so the wait stops inside its registration, after
		// its first look at the queue and before it parks.
		h.b.mu.Lock()
		result := make(chan bool, 1)
		go func() { result <- h.entry.waitForQueueReady(newTimer(t), clusterqueue.ErrEmpty) }()
		require.Eventually(t, func() bool {
			if s.mu.TryLock() {
				s.mu.Unlock()
				return false
			}
			return true
		}, 2*time.Second, 50*time.Microsecond, "the wait holds the session lock, blocked on the broker lock")
		s.settles.push(clusterqueue.AckMessage, []clusterqueue.AttemptID{queued})
		h.b.mu.Unlock()

		select {
		case ok := <-result:
			require.True(t, ok, "the dispatcher goes to commit the settlement instead of waiting")
		case <-time.After(2 * time.Second):
			t.Fatal("the readiness wait parked behind a queued settlement")
		}
		require.False(t, enteredWait(w))
		s.mu.Lock()
		require.Nil(t, s.readyWait, "the abandoned wait is unregistered")
		s.mu.Unlock()
		require.True(t, s.settles.pending(), "the settlement is left for the next claim")
	})

	t.Run("idle_wait_re_arms_until_the_consumer_cancels", func(t *testing.T) {
		w := &emptyWaiter{settleRuntime: &settleRuntime{applies: true}}
		h := queueErrorsHarness(t, w)
		w.onCall = func(n int32) {
			if n == 3 {
				close(h.entry.protocol.Cancel)
			}
		}
		require.False(t, h.entry.waitForQueueReady(newTimer(t), clusterqueue.ErrEmpty), "a cancelled consumer stops waiting")
		require.EqualValues(t, 3, w.calls.Load(), "an idle wait that comes back empty is renewed")
	})

	t.Run("ended_session_never_waits", func(t *testing.T) {
		w := &emptyWaiter{settleRuntime: &settleRuntime{applies: true}}
		h := queueErrorsHarness(t, w)
		h.entry.session.cancel()
		require.False(t, h.entry.waitForQueueReady(newTimer(t), clusterqueue.ErrEmpty))
		require.Zero(t, w.calls.Load())
	})
}
