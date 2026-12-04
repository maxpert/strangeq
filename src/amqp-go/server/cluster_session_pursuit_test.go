package server

import (
	"context"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/maxpert/amqp-go/internal/clusterqueue"
	"github.com/maxpert/amqp-go/internal/clusterraft"
	"github.com/maxpert/amqp-go/protocol"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap"
	"go.uber.org/zap/zaptest/observer"
)

// windowDeadLetters runs the dead-letter worker over a windowRuntime's machine.
type windowDeadLetters struct{ *windowRuntime }

func (windowDeadLetters) WorkShard(string) uint64 { return 2 }
func (windowDeadLetters) LocalWorkShards(func(clusterraft.Machine) bool) []uint64 {
	return []uint64{1}
}

func (w windowDeadLetters) ReadLocalWork(_ context.Context, _ uint64, capture func(clusterraft.Machine) (func() ([]byte, error), int, error)) ([]byte, error) {
	w.state.mu.Lock()
	defer w.state.mu.Unlock()
	encode, _, err := capture(&w.state.machine)
	if err != nil {
		return nil, err
	}
	return encode()
}

func (w windowDeadLetters) SubmitLocalWork(ctx context.Context, _ uint64, data []byte) ([]byte, error) {
	return w.state.Submit(ctx, "", data)
}

// deadLettered moves every staged dead letter to its target and returns the
// bodies target then holds, in order.
func deadLettered(t *testing.T, h *frameHarness, rt *windowRuntime, target string) []string {
	t.Helper()
	var cursor deadLetterCursor
	for {
		rt.state.mu.Lock()
		staged := rt.state.machine.queues.HasDeadLetters()
		rt.state.mu.Unlock()
		if !staged {
			break
		}
		var progressed bool
		cursor, progressed = h.b.advanceClusterDeadLetter(t.Context(), windowDeadLetters{rt}, 1, cursor)
		require.True(t, progressed)
	}
	var bodies []string
	t.Cleanup(func() { h.b.RequeueGetDeliveries("dlq") }) // ends the get session's renewals
	for {
		message, _, _, err := h.b.GetMessageForGetOwned(target, true, "dlq")
		require.NoError(t, err)
		if message == nil {
			return bodies
		}
		bodies = append(bodies, string(message.Body))
	}
}

// deadLetterSource declares source, dead-lettering to target, as a quorum
// queue does at least once.
func deadLetterSource(h *frameHarness) {
	h.declare("source", map[string]interface{}{
		"x-dead-letter-exchange": "", "x-dead-letter-routing-key": "target",
		"x-queue-type": "quorum", "x-dead-letter-strategy": "at-least-once", "x-overflow": "reject-publish",
	})
	h.declare("target", nil)
}

// firstDrop gives fate to the first command that drops a message, and applies
// every other.
func firstDrop(fate orderedFate) func(int, clusterqueue.QueueCommand) orderedFate {
	fated := false
	return func(_ int, c clusterqueue.QueueCommand) orderedFate {
		drop := c.Kind == clusterqueue.DropMessage ||
			c.Kind == clusterqueue.SettleBatch && c.Settlement == clusterqueue.DropMessage
		if drop && !fated {
			fated = true
			return fate
		}
		return fateApply
	}
}

// T2: a reject whose reply is lost, while the leader refuses every replay for
// three attempt bounds, is replayed with its sequence once the leader is back.
// The consumer keeps serving, and the message is dead-lettered exactly once.
func TestPursuitOutlastsAnOutageAndDeadLettersOnce(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const bound = 50 * time.Millisecond
		rt := newWindowRuntime()
		h := newFrameHarness(t, windowDeadLetters{rt}, 1)
		h.b.settleAttemptBound.Store(int64(bound))
		deadLetterSource(h)
		h.publish("source", "a", "b")
		h.start()
		h.consume("source", "reader")
		tag, body, _ := h.delivery()
		require.Equal(t, "a", body)

		// The leader goes away once it has committed the reject: its reply is lost
		// and every later command is refused before the log.
		lose := firstDrop(fateLoseReply)
		rt.setFate(func(n int, c clusterqueue.QueueCommand) orderedFate {
			fate := lose(n, c)
			if fate == fateLoseReply {
				rt.refuse.Store(true)
			}
			return fate
		})
		h.push(encodeRejectFrame(t, h.ch.ID, tag, false))
		require.Eventually(t, func() bool { return rt.refused.Load() >= 1 }, 2*time.Second, time.Millisecond,
			"the reject's reply is lost and its replay refused")
		h.expectQuiet(3*bound, "an outage sends the client nothing, no basic.cancel")
		rt.refuse.Store(false)

		tag, body, redelivered := h.delivery()
		require.Equal(t, "b", body, "the consumer serves once the leader is back")
		require.False(t, redelivered)
		require.GreaterOrEqual(t, len(rt.replayed()), 1, "the reject was sent again with its sequence")
		h.push(encodeAckFrame(t, h.ch.ID, tag, false))
		require.Eventually(t, func() bool {
			ready, unacked := h.counts("source")
			return ready == 0 && unacked == 0
		}, 2*time.Second, time.Millisecond)
		require.Equal(t, []string{"a"}, deadLettered(t, h, rt, "target"), "the reject dead-letters exactly once")
		require.Zero(t, h.b.QueuedSettlementsDropped())
		require.Len(t, h.b.GetConsumers(), 1)
	})
}

// T3: an ack that committed but whose reply never comes holds up the consumer
// for one attempt bound, not longer: its replay is answered from the recorded
// outcome, and the next message follows.
func TestPursuitReplaysAHungReplyWithinOneBound(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const bound = 50 * time.Millisecond
		rt := newWindowRuntime()
		h := newFrameHarness(t, rt, 1)
		h.b.settleAttemptBound.Store(int64(bound))
		h.declare(windowQueue, nil)
		h.publish(windowQueue, "a", "b")
		h.start()
		h.consume(windowQueue, "reader")
		tag, body, _ := h.delivery()
		require.Equal(t, "a", body)

		rt.setFate(func(n int, _ clusterqueue.QueueCommand) orderedFate { return pickFate([]orderedFate{fateHang}, n) })
		start := time.Now()
		h.push(encodeAckFrame(t, h.ch.ID, tag, false))
		_, body, redelivered := h.delivery()
		require.Equal(t, "b", body)
		require.False(t, redelivered)
		require.Less(t, time.Since(start), 4*bound, "b follows within one attempt bound, plus a margin")
		require.GreaterOrEqual(t, len(rt.replayed()), 1)
		require.Zero(t, h.b.QueuedSettlementsDropped())
	})
}

// T5: a settlement that is slow to commit, read from the wire as a nack with
// requeue, a basic.recover or a tx.commit, never ends the consumer or the
// connection: once the commit's reply comes, the message is settled once.
func TestPursuitOfASlowSettlementKeepsTheConnection(t *testing.T) {
	const bound = 50 * time.Millisecond
	for name, settle := range map[string]func(h *frameHarness, tag uint64){
		"nack requeue": func(h *frameHarness, tag uint64) {
			h.push(encodeNackFrame(t, h.ch.ID, tag, false, true))
		},
		"basic.recover": func(h *frameHarness, _ uint64) {
			h.sendMethod(60, protocol.BasicRecover, &protocol.BasicRecoverMethod{Requeue: true})
		},
		"tx.commit": func(h *frameHarness, tag uint64) {
			h.push(protocol.EncodeMethodFrameForChannel(h.ch.ID, 90, protocol.TxSelect, nil))
			h.expectMethod(90, protocol.TxSelectOK)
			h.push(encodeNackFrame(t, h.ch.ID, tag, false, true))
			h.push(protocol.EncodeMethodFrameForChannel(h.ch.ID, 90, protocol.TxCommit, nil))
		},
	} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				rt := newWindowRuntime()
				h := newFrameHarness(t, rt, 1)
				h.srv.TransactionManager = NewClusterTransactionManager(h.b)
				h.b.settleAttemptBound.Store(int64(bound))
				h.declare(windowQueue, nil)
				h.publish(windowQueue, "a")
				h.start()
				h.consume(windowQueue, "reader")
				tag, body, _ := h.delivery()
				require.Equal(t, "a", body)

				release := rt.holdReplies()
				t.Cleanup(release)
				settle(h, tag)
				require.Eventually(t, func() bool { n, _ := h.b.SessionsInPursuit(); return n == 1 }, 2*time.Second,
					time.Millisecond, "the requeue's reply is late, so the session replays it")
				h.expectQuiet(6*bound, "a slow commit sends the client nothing: no basic.cancel, no close")
				release()
				// The reply follows the requeue's commit. RabbitMQ sends
				// basic.recover-ok once the requeue is issued (defects.md, land-d1).
				switch name {
				case "basic.recover":
					h.expectMethod(60, 111)
				case "tx.commit":
					h.expectMethod(90, protocol.TxCommitOK)
				}
				tag, body, redelivered := h.delivery()
				require.Equal(t, "a", body)
				require.True(t, redelivered, "the requeue committed")
				h.push(encodeAckFrame(t, h.ch.ID, tag, false))
				if name == "tx.commit" {
					h.push(protocol.EncodeMethodFrameForChannel(h.ch.ID, 90, protocol.TxCommit, nil))
					h.expectMethod(90, protocol.TxCommitOK)
				}
				require.Eventually(t, func() bool {
					ready, unacked := h.counts(windowQueue)
					return ready == 0 && unacked == 0
				}, 2*time.Second, time.Millisecond, "requeued once, then acked")
				require.Zero(t, h.b.QueuedSettlementsDropped())
				require.Len(t, h.b.GetConsumers(), 1)
			})
		})
	}
}

// countMethods counts the frames of class.method h's client receives in d.
func countMethods(h *frameHarness, class, method uint16, d time.Duration) int {
	n := 0
	for deadline := time.After(d); ; {
		select {
		case frame := <-h.out:
			if c, m, isMethod := methodIDs(frame); isMethod && c == class && m == method {
				n++
			}
		case <-deadline:
			return n
		}
	}
}

// T6: a certain answer to a replay still ends the consumer, once: the machine
// released the session (its lease ran out) or the queue was deleted while the
// session pursued a lost settlement.
func TestPursuitEndsOnACertainAnswer(t *testing.T) {
	const bound = 50 * time.Millisecond
	t.Run("session released", func(t *testing.T) {
		r := newSessionRig(t, plainSubmitter, 1, 1)
		r.h.b.settleAttemptBound.Store(int64(bound))
		release := r.rt.holdReplies()
		t.Cleanup(release)
		r.rt.setFate(func(n int, _ clusterqueue.QueueCommand) orderedFate { return pickFate([]orderedFate{fateDrop}, n) })
		r.ack(0)
		r.inflight(1)
		expire, err := clusterqueue.EncodeCommand(r.session.command(clusterqueue.ReleaseQueueSession))
		require.NoError(t, err)
		_, err = r.rt.state.Submit(t.Context(), windowQueue, expire)
		require.NoError(t, err)
		require.Eventually(t, func() bool { n, _ := r.h.b.SessionsInPursuit(); return n == 1 }, 2*time.Second,
			time.Millisecond)
		release()
		require.Equal(t, 1, countMethods(r.h, 60, protocol.BasicCancel, 10*bound), "basic.cancel, once")
		ready, unacked := r.state()
		require.EqualValues(t, 1, ready, "the unacked message is requeued, once")
		require.Zero(t, unacked)
		require.Empty(t, r.h.b.GetConsumers())
		n, _ := r.h.b.SessionsInPursuit()
		require.Zero(t, n)
	})
	t.Run("queue deleted", func(t *testing.T) {
		r := newSessionRig(t, plainSubmitter, 1, 1)
		r.h.b.settleAttemptBound.Store(int64(bound))
		release := r.rt.holdReplies()
		t.Cleanup(release)
		r.ack(0)
		require.Eventually(t, func() bool { n, _ := r.h.b.SessionsInPursuit(); return n == 1 }, 2*time.Second,
			time.Millisecond)
		r.h.sendMethod(50, protocol.QueueDelete, &protocol.QueueDeleteMethod{Queue: windowQueue})
		release()
		require.Equal(t, 1, countMethods(r.h, 60, protocol.BasicCancel, 10*bound), "basic.cancel, once")
		require.Empty(t, r.h.b.GetConsumers())
		n, _ := r.h.b.SessionsInPursuit()
		require.Zero(t, n)
	})
}

// T7: with a full window, the first command never commits and the leader
// refuses the rest with a sequence gap. The session replays all of them in
// sequence order, never has more than a window of commands unresolved, and the
// rejected messages are dead-lettered once each, in the order they were
// rejected.
func TestPursuitReplaysAWindowInOrder(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const bound = 50 * time.Millisecond
		rt := newWindowRuntime()
		h := newFrameHarness(t, windowDeadLetters{rt}, 8)
		h.b.settleAttemptBound.Store(int64(bound))
		deadLetterSource(h)
		want := []string{"m0", "m1", "m2", "m3", "m4", "m5", "m6", "m7"}
		h.publish("source", want...)
		h.start()
		h.consume("source", "reader")
		tags := h.deliveries(len(want))

		release := rt.holdReplies()
		t.Cleanup(release)
		rt.setFate(firstDrop(fateDrop))
		for i, tag := range tags {
			h.push(encodeRejectFrame(t, h.ch.ID, tag, false))
			if i < clusterSessionWindow {
				// One command per reject, until the window is full.
				require.Eventually(t, func() bool { return rt.inflight.Load() > int32(i) }, 2*time.Second, time.Millisecond)
			}
		}
		require.Eventually(t, func() bool { return rt.inflight.Load() == clusterSessionWindow }, 2*time.Second,
			time.Millisecond, "the window fills")
		h.expectQuiet(2*bound, "a lost window sends the client nothing")
		release()
		require.Eventually(t, func() bool {
			ready, unacked := h.counts("source")
			return ready == 0 && unacked == 0
		}, 5*time.Second, time.Millisecond, "every reject commits")

		require.LessOrEqual(t, rt.maxInflight.Load(), int32(clusterSessionWindow), "never more than a window unresolved")
		replays := rt.replayed()
		require.NotEmpty(t, replays)
		for i := 1; i < len(replays); i++ {
			require.LessOrEqual(t, replays[i-1].Sequence, replays[i].Sequence, "replays go in sequence order")
		}
		require.Equal(t, want, deadLettered(t, h, rt, "target"), "dead-lettered once each, in reject order")
		require.Zero(t, h.b.QueuedSettlementsDropped())
		require.Len(t, h.b.GetConsumers(), 1)
	})
}

// T9: on a lone node, a local commit slower than the attempt bound keeps the
// consumer, through the claim path of a manual consumer and through an inline
// push session.
func TestPursuitOfASlowLocalCommitKeepsTheConsumer(t *testing.T) {
	const bound = 50 * time.Millisecond
	for _, tc := range []struct {
		name  string
		build func(t *testing.T) (ClusterSubmitter, *windowRuntime)
	}{
		{"claim", func(*testing.T) (ClusterSubmitter, *windowRuntime) {
			rt := newWindowRuntime()
			return localProcessRuntime{rt}, rt
		}},
		{"inline push", func(t *testing.T) (ClusterSubmitter, *windowRuntime) {
			rt := newPushRuntime(t, true)
			return localPushRuntime{rt}, rt.windowRuntime
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				submitter, rt := tc.build(t)
				h := newFrameHarness(t, submitter, 1)
				h.b.settleAttemptBound.Store(int64(bound))
				h.declare(windowQueue, nil)
				h.publish(windowQueue, "a", "b")
				h.start()
				h.consume(windowQueue, "reader")
				tag, body, _ := h.delivery()
				require.Equal(t, "a", body)

				release := rt.holdReplies()
				t.Cleanup(release)
				h.push(encodeAckFrame(t, h.ch.ID, tag, false))
				h.expectQuiet(6*bound, "a slow local commit sends the client nothing, no basic.cancel")
				release()
				tag, body, redelivered := h.delivery()
				require.Equal(t, "b", body, "the acked message is not delivered again")
				require.False(t, redelivered)
				h.push(encodeAckFrame(t, h.ch.ID, tag, false))
				require.Eventually(t, func() bool {
					ready, unacked := h.counts(windowQueue)
					return ready == 0 && unacked == 0
				}, 2*time.Second, time.Millisecond)
				require.Zero(t, h.b.QueuedSettlementsDropped())
				require.Len(t, h.b.GetConsumers(), 1)
			})
		})
	}
}

// T10: a no-ack consumer whose AckAndClaim is slow to commit is not ended, and
// nothing it was given is delivered again.
func TestPursuitOfASlowNoAckClaimKeepsTheConsumer(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const bound = 50 * time.Millisecond
		rt := newWindowRuntime()
		h := newFrameHarness(t, rt, 0)
		h.b.settleAttemptBound.Store(int64(bound))
		h.declare(windowQueue, nil)
		h.start()
		release := rt.holdReplies()
		t.Cleanup(release)
		h.sendMethod(60, protocol.BasicConsume, &protocol.BasicConsumeMethod{Queue: windowQueue, ConsumerTag: "reader", NoAck: true})
		h.expectMethod(60, 21)
		h.publish(windowQueue, "a", "b", "c")
		h.expectQuiet(6*bound, "a slow claim sends the client nothing, no basic.cancel")
		release()
		for _, want := range []string{"a", "b", "c"} {
			_, body, redelivered := h.delivery()
			require.Equal(t, want, body)
			require.False(t, redelivered)
		}
		h.expectQuiet(4*bound, "nothing is delivered twice")
		require.Eventually(t, func() bool {
			ready, unacked := h.counts(windowQueue)
			return ready == 0 && unacked == 0
		}, 2*time.Second, time.Millisecond)
		require.Zero(t, h.b.QueuedSettlementsDropped())
		require.Len(t, h.b.GetConsumers(), 1)
	})
}

// T4, broker shutdown: a session in pursuit ends with the broker, within one
// attempt bound of teardown, and leaves no pursuer or dispatcher behind.
func TestSessionInPursuitEndsWithTheBroker(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const bound = 50 * time.Millisecond
		earlier := pursuersAndDispatchers()
		r := newSessionRig(t, plainSubmitter, 8, 20)
		r.h.b.settleAttemptBound.Store(int64(bound))
		release := r.rt.holdReplies()
		t.Cleanup(release)
		r.ack(0)
		require.Eventually(t, func() bool { n, _ := r.h.b.SessionsInPursuit(); return n == 1 }, 2*time.Second,
			time.Millisecond, "the ack's reply is late, so the session replays it")
		ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
		defer cancel()
		start := time.Now()
		require.NoError(t, r.h.srv.Shutdown(ctx))
		// Shutdown closed the socket, so the frame loop ends and the server tears
		// the connection down.
		r.h.srv.cleanupConnection(r.h.conn)
		require.Less(t, time.Since(start), shutdownHandshakeGrace+4*bound, "within one attempt bound of teardown, plus a margin")
		require.Error(t, r.session.ctx.Err(), "the session ended")
		// Goroutines left by an earlier test were running before this broker
		// existed, so they are not its own; every one started since is.
		require.EventuallyWithT(t, func(c *assert.CollectT) {
			var left []string
			for id, stack := range pursuersAndDispatchers() {
				if _, before := earlier[id]; !before {
					left = append(left, stack)
				}
			}
			assert.Empty(c, left)
		}, 2*time.Second, time.Millisecond, "no pursuer or dispatcher outlives the broker")
		n, _ := r.h.b.SessionsInPursuit()
		require.Zero(t, n)
		// The harness connection never handshook, so shutdown's raw close of it
		// waits out the pre-open grace.
		time.Sleep(shutdownHandshakeGrace)
	})
}

// pursuersAndDispatchers returns the stack of every running session pursuer
// and consumer dispatcher, by goroutine header ("goroutine 42").
func pursuersAndDispatchers() map[string]string {
	found := make(map[string]string)
	for _, stack := range strings.Split(goroutineStacks(), "\n\n") {
		if strings.Contains(stack, "(*clusterSession).pursue") || strings.Contains(stack, "(*ClusterBroker).consumeManualBatch") {
			id, _, _ := strings.Cut(stack, " [")
			found[id] = stack
		}
	}
	return found
}

// R7: a queue whose session pursues an unanswered settlement is named in one
// warning a minute, however often the session replays, and each queue gets its
// own. A command sent in place for the first time is not in pursuit.
func TestPursuitWarnsOncePerQueueAndCountsOnlyPursuits(t *testing.T) {
	const bound = 20 * time.Millisecond
	t.Run("warning", func(t *testing.T) {
		r := newSessionRig(t, plainSubmitter, 8, 20)
		core, logs := observer.New(zap.WarnLevel)
		r.h.b.log = zap.New(core)
		r.h.b.settleAttemptBound.Store(int64(bound))
		release := r.rt.holdReplies()
		t.Cleanup(release)
		r.ack(0)
		require.Eventually(t, func() bool { return len(r.rt.replayed()) >= 3 }, 2*time.Second, time.Millisecond,
			"the session replays the ack again and again")
		pursued := logs.FilterMessageSnippet("queue '" + windowQueue + "' in vhost '/'")
		require.Equal(t, 1, pursued.Len(), "one warning for the queue, not one per replay")
		r.h.b.warnPursuit("other", time.Now())
		require.Equal(t, 1, logs.FilterMessageSnippet("queue 'other' in vhost '/'").Len(), "each queue is named")
		require.Equal(t, 2, logs.Len())
	})
	t.Run("in place", func(t *testing.T) {
		r := newSessionRig(t, func(rt *windowRuntime) ClusterSubmitter { return rt.withoutOrder() }, 8, 20)
		r.h.b.settleAttemptBound.Store(int64(10 * bound))
		r.rt.latency = 4 * bound
		r.ack(0)
		r.inflight(1)
		n, _ := r.h.b.SessionsInPursuit()
		require.Zero(t, n, "a first send that is still within its bound is not a pursuit")
		r.inflight(0)
	})
}
