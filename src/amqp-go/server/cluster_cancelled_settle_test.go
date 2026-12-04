package server

import (
	"encoding/binary"
	"fmt"
	"slices"
	"testing"
	"testing/synctest"
	"time"

	"github.com/maxpert/amqp-go/internal/clusterqueue"
	"github.com/maxpert/amqp-go/protocol"
	"github.com/stretchr/testify/require"
)

// A client basic.cancel of a manual-ack consumer ends its deliveries, not its
// unacked messages. RabbitMQ 4.4 rabbit_channel.erl handle_method basic.cancel
// removes the consumer and leaves the channel's unacked map alone: the
// deliveries written before cancel-ok stay unacknowledged on the channel,
// acks, nacks, rejects and basic.recover after cancel-ok settle them as usual,
// and the channel's close (or its connection's) requeues what is left. Live,
// pf4-rmq-1 (rabbitmq:4.4.0): prefetch 50, 2000 messages, cancel after 10
// delivered, ack the 50 after cancel-ok: depth 1950.

// The delivery loop is shared by every delivery mode, so the property runs on
// the pull, frame, window and push runtimes, ending with each teardown.
func TestManualCancelKeepsDeliveriesOnTheChannel(t *testing.T) {
	const total, prefetch = 10, 3
	ends := map[string]func(*frameHarness){
		"channel_close": func(h *frameHarness) {
			h.closeChannel()
			h.expectMethod(20, protocol.ChannelCloseOK)
		},
		"connection_close": func(h *frameHarness) {
			close(h.conn.FrameQueue)
			select {
			case <-h.processed:
			case <-time.After(5 * time.Second):
				h.t.Fatal("the frame processor did not stop")
			}
			h.srv.cleanupConnection(h.conn)
		},
	}
	for _, mode := range cancelOrderModes {
		for end, teardown := range ends {
			t.Run(mode+"/"+end, func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) {
					h := newFrameHarness(t, cancelOrderSubmitter(t, mode), prefetch)
					h.declare("q", nil)
					for i := range total {
						h.publish("q", fmt.Sprintf("m%d", i))
					}
					h.start()
					h.consume("q", "c1")
					tags := h.deliveries(prefetch)
					h.cancelConsumer("c1")
					h.expectMethod(60, protocol.BasicCancelOK)
					h.expectQuiet(100*time.Millisecond, "nothing follows cancel-ok")
					ready, unacked := h.counts("q")
					require.EqualValues(t, total-prefetch, ready, "the cancel requeues nothing the channel holds")
					require.EqualValues(t, prefetch, unacked)

					h.push(encodeAckFrame(t, h.ch.ID, tags[0], false))
					require.Eventually(t, func() bool {
						ready, unacked := h.counts("q")
						return ready == total-prefetch && unacked == prefetch-1
					}, 2*time.Second, time.Millisecond, "an ack after cancel-ok settles")

					// A new consumer on the channel gets the queue's next messages,
					// not the canceled consumer's.
					h.consume("q", "c2")
					for i := range prefetch {
						_, body, redelivered := h.delivery()
						require.Equal(t, fmt.Sprintf("m%d", prefetch+i), body)
						require.False(t, redelivered)
					}
					require.Zero(t, h.b.LateSettlesIgnored())

					teardown(h)
					require.Eventually(t, func() bool {
						ready, unacked := h.counts("q")
						return ready == total-1 && unacked == 0
					}, 2*time.Second, time.Millisecond, "the teardown requeues both consumers' unacked deliveries")
					h.b.mu.Lock()
					defer h.b.mu.Unlock()
					require.Empty(t, h.b.stopped, "the teardown releases the canceled consumer's session")
					require.Empty(t, h.b.ended)
				})
			})
		}
	}
}

// Every settlement method reaches a cancelled consumer's deliveries, alone or
// together with a live consumer's in one multiple frame.
func TestSettleAfterCancelSettles(t *testing.T) {
	recoverFrame := func(t *testing.T) *protocol.Frame {
		payload, err := (&protocol.BasicRecoverMethod{Requeue: true}).Serialize()
		require.NoError(t, err)
		return protocol.EncodeMethodFrameForChannel(1, 60, protocol.BasicRecover, payload)
	}
	for _, tc := range []struct {
		name string
		// frame settles old (the cancelled consumer's tags) and live (the live
		// consumer's, nil if there is none).
		frame          func(t *testing.T, old, live []uint64) *protocol.Frame
		withLive       bool
		recoverOK      bool
		ready, unacked uint64
		redelivered    int // to the live consumer
	}{
		{name: "multiple_ack", frame: func(t *testing.T, old, _ []uint64) *protocol.Frame {
			return encodeAckFrame(t, 1, old[1], true)
		}},
		{name: "multiple_ack_with_live", withLive: true, frame: func(t *testing.T, _, live []uint64) *protocol.Frame {
			return encodeAckFrame(t, 1, live[1], true)
		}},
		{name: "multiple_nack_requeue_with_live", withLive: true, frame: func(t *testing.T, _, live []uint64) *protocol.Frame {
			return encodeNackFrame(t, 1, live[1], true, true)
		}, unacked: 4, redelivered: 4},
		{name: "multiple_nack_drop", frame: func(t *testing.T, old, _ []uint64) *protocol.Frame {
			return encodeNackFrame(t, 1, old[1], true, false)
		}},
		{name: "reject_requeue", frame: func(t *testing.T, old, _ []uint64) *protocol.Frame {
			return encodeRejectFrame(t, 1, old[0], true)
		}, ready: 1, unacked: 1},
		{name: "nack_requeue", frame: func(t *testing.T, old, _ []uint64) *protocol.Frame {
			return encodeNackFrame(t, 1, old[1], false, true)
		}, ready: 1, unacked: 1},
		{name: "recover_with_live", withLive: true, recoverOK: true, frame: func(t *testing.T, _, _ []uint64) *protocol.Frame {
			return recoverFrame(t)
		}, unacked: 4, redelivered: 4},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rt := &settleRuntime{}
			h := newFrameHarness(t, rt.noCapabilities(), 10)
			h.declare("jobs", nil)
			h.publish("jobs", "m0", "m1")
			h.start()
			h.consume("jobs", "old")
			old := h.deliveries(2)
			h.cancelConsumer("old")
			h.expectMethod(60, protocol.BasicCancelOK)
			var live []uint64
			if tc.withLive {
				h.publish("jobs", "m2", "m3")
				h.consume("jobs", "live")
				live = h.deliveries(2)
			}

			h.push(tc.frame(t, old, live))
			h.qos(10)
			// Requeued deliveries come straight back to the live consumer, so
			// they can arrive before the replies.
			redelivered := 0
			for _, want := range []uint16{111, 11} {
				if want == 111 && !tc.recoverOK {
					continue
				}
				for {
					class, method, _ := nextMethodFrame(t, h.out)
					if class == 60 && method == 60 {
						redelivered++
						nextFrame(t, h.out)
						nextFrame(t, h.out)
						continue
					}
					require.Equal(t, [2]uint16{60, want}, [2]uint16{class, method})
					break
				}
			}
			for ; redelivered < tc.redelivered; redelivered++ {
				_, _, again := h.delivery()
				require.True(t, again)
			}
			require.False(t, h.conn.Closed.Load())
			_, open := h.conn.Channels.Load(h.ch.ID)
			require.True(t, open)
			require.Zero(t, h.b.LateSettlesIgnored(), "nothing is ignored: the cancelled deliveries settle")
			require.Eventually(t, func() bool {
				ready, unacked := h.counts("jobs")
				return ready == tc.ready && unacked == tc.unacked
			}, 2*time.Second, time.Millisecond)
		})
	}
}

// A failure after ignored deliveries names the live tag that failed. The
// ignored ones are a server-ended consumer's (its queue was deleted), the
// only consumers whose deliveries the server stops tracking.
func TestSettleAfterServerCancelFailureNamesLiveTag(t *testing.T) {
	rt := &settleRuntime{}
	rt.edit = func(c *clusterqueue.QueueCommand) {
		if c.Kind == clusterqueue.SettleBatch && len(c.Attempts) == 2 {
			c.Attempts = []clusterqueue.AttemptID{c.Attempts[0], 1 << 40}
		}
	}
	h := newFrameHarness(t, rt.noCapabilities(), 10)
	h.declare("gone", nil)
	h.declare("jobs", nil)
	h.publish("gone", "g0", "g1")
	h.publish("jobs", "m0", "m1")
	h.start()
	h.consume("gone", "old")
	h.deliveries(2)
	_, err := h.b.DeleteQueue("gone", false, false)
	require.NoError(t, err)
	h.expectMethod(60, protocol.BasicCancel)
	h.consume("jobs", "live")
	live := h.deliveries(2)

	h.push(encodeAckFrame(t, 1, live[1], true))
	_, _, payload := nextMethodFrame(t, h.out)
	closeMethod := &protocol.ConnectionCloseMethod{}
	require.NoError(t, closeMethod.Deserialize(payload))
	require.Contains(t, closeMethod.ReplyText, fmt.Sprintf("at delivery tag %d:", live[1]))
	require.EqualValues(t, 2, h.b.LateSettlesIgnored())
}

// The cancelled consumer no longer holds the queue: its exclusive claim ends,
// and the last cancel deletes an auto-delete queue (rabbit_amqqueue.erl
// basic_cancel/5). An ack of a delivery of the deleted queue is then ignored,
// as RabbitMQ ignores a settlement for a queue that is gone.
func TestManualCancelFreesTheQueue(t *testing.T) {
	t.Run("exclusive", func(t *testing.T) {
		h := newFrameHarness(t, (&settleRuntime{}).noCapabilities(), 10)
		h.declare("q", nil)
		h.publish("q", "m0")
		h.start()
		h.sendMethod(60, protocol.BasicConsume, &protocol.BasicConsumeMethod{Queue: "q", ConsumerTag: "c1", Exclusive: true})
		h.expectMethod(60, 21)
		h.deliveries(1)
		h.cancelConsumer("c1")
		h.expectMethod(60, protocol.BasicCancelOK)
		h.consume("q", "c2")
	})
	t.Run("auto_delete", func(t *testing.T) {
		h := newFrameHarness(t, (&settleRuntime{}).noCapabilities(), 10)
		_, err := h.b.DeclareQueue("q", true, true, false, nil)
		require.NoError(t, err)
		h.publish("q", "m0", "m1")
		h.start()
		h.consume("q", "c1")
		tags := h.deliveries(2)
		h.cancelConsumer("c1")
		h.expectMethod(60, protocol.BasicCancelOK)
		require.Eventually(t, func() bool { return !h.queueExists("q") }, 2*time.Second, time.Millisecond,
			"the last consumer's cancel deletes the auto-delete queue")
		// Live, pf4-rmq-1: ack, then nack with requeue, each followed by a
		// basic.qos round trip; no error, the connection stays open.
		h.push(encodeAckFrame(t, h.ch.ID, tags[0], false))
		h.qos(10)
		h.expectMethod(60, 11)
		h.push(encodeNackFrame(t, h.ch.ID, tags[1], false, true))
		h.qos(10)
		h.expectMethod(60, 11)
		require.False(t, h.conn.Closed.Load(), "a settlement of the deleted queue's delivery is no error")
		require.EqualValues(t, 2, h.b.LateSettlesIgnored(), "both are ignored")
		h.b.mu.Lock()
		defer h.b.mu.Unlock()
		require.Empty(t, h.b.stopped, "the session went with its deliveries")
		require.Empty(t, h.b.deliveries)
	})
}

// Once the channel holds none of a cancelled consumer's deliveries, its
// session is released without waiting for the channel to close, so a channel
// that consumes and cancels in a loop holds no session per cancel.
func TestCancelledSessionReleasedWhenItsLastDeliverySettles(t *testing.T) {
	for _, settled := range []string{"before_cancel", "after_cancel"} {
		t.Run(settled, func(t *testing.T) {
			rt := &settleRuntime{}
			h := newFrameHarness(t, rt.noCapabilities(), 10)
			h.declare("q", nil)
			h.start()
			for round := range 3 {
				h.publish("q", fmt.Sprintf("m%d", round))
				h.consume("q", "c")
				tag, _, _ := h.delivery()
				if settled == "before_cancel" {
					h.push(encodeAckFrame(t, h.ch.ID, tag, false))
				}
				h.cancelConsumer("c")
				h.expectMethod(60, protocol.BasicCancelOK)
				if settled == "after_cancel" {
					h.push(encodeAckFrame(t, h.ch.ID, tag, false))
				}
				h.qos(10)
				h.expectMethod(60, 11)
			}
			require.Equal(t, 3, rt.count(clusterqueue.ReleaseQueueSession), "one release per cancelled consumer")
			h.b.mu.Lock()
			defer h.b.mu.Unlock()
			require.Empty(t, h.b.stopped)
			require.Empty(t, h.b.deliveries)
		})
	}
}

// A cancelled consumer's session lives on, renewing its lease, until its
// channel settles or drops what it holds. Once its queue is deleted, the
// renew finds the queue gone and ends the session; a settlement after that
// is still ignored, as RabbitMQ ignores a settlement for a deleted queue.
func TestSettleAfterCancelAndQueueDeleteIsIgnoredAfterRenew(t *testing.T) {
	recoverFrame := func(t *testing.T, _ []uint64) *protocol.Frame {
		payload, err := (&protocol.BasicRecoverMethod{Requeue: true}).Serialize()
		require.NoError(t, err)
		return protocol.EncodeMethodFrameForChannel(1, 60, protocol.BasicRecover, payload)
	}
	for _, tc := range []struct {
		name  string
		tx    bool
		reply uint16 // the settlement's own reply method, 0 for none
		frame func(t *testing.T, tags []uint64) *protocol.Frame
	}{
		{name: "ack", frame: func(t *testing.T, tags []uint64) *protocol.Frame { return encodeAckFrame(t, 1, tags[0], false) }},
		{name: "nack_requeue", frame: func(t *testing.T, tags []uint64) *protocol.Frame {
			return encodeNackFrame(t, 1, tags[1], true, true)
		}},
		{name: "reject", frame: func(t *testing.T, tags []uint64) *protocol.Frame { return encodeRejectFrame(t, 1, tags[0], false) }},
		{name: "recover", reply: 111, frame: recoverFrame},
		{name: "tx_commit", tx: true, frame: func(t *testing.T, tags []uint64) *protocol.Frame { return encodeAckFrame(t, 1, tags[1], true) }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := newFrameHarness(t, (&settleRuntime{}).noCapabilities(), 10)
			h.srv.TransactionManager = NewClusterTransactionManager(h.b)
			h.declare("q", nil)
			h.publish("q", "m0", "m1")
			h.start()
			if tc.tx {
				h.push(protocol.EncodeMethodFrameForChannel(h.ch.ID, 90, protocol.TxSelect, nil))
				h.expectMethod(90, protocol.TxSelectOK)
			}
			h.consume("q", "c1")
			tags := h.deliveries(2)
			h.cancelConsumer("c1")
			h.expectMethod(60, protocol.BasicCancelOK)
			_, err := h.b.DeleteQueue("q", false, false)
			require.NoError(t, err)
			h.b.mu.Lock()
			stopped := slices.Clone(h.b.stopped[h.ch])
			h.b.mu.Unlock()
			require.Len(t, stopped, 1, "the cancelled consumer's session holds the channel's deliveries")
			require.True(t, stopped[0].renewOnce(time.Now()), "the renew finds the queue gone")

			h.push(tc.frame(t, tags))
			if tc.reply != 0 {
				h.expectMethod(60, tc.reply)
			}
			if tc.tx {
				h.push(protocol.EncodeMethodFrameForChannel(h.ch.ID, 90, protocol.TxCommit, nil))
				h.expectMethod(90, protocol.TxCommitOK)
			}
			h.qos(10)
			h.expectMethod(60, 11)
			require.False(t, h.conn.Closed.Load(), "a settlement of the deleted queue's delivery is no error")
			require.NotZero(t, h.b.LateSettlesIgnored(), "the settlement is ignored")
		})
	}
}

// The stop returns flights to the queue and may assign them to another
// consumer, so like every other command that assigns it carries the
// gateway's clock: the machine expires the queue's head before it assigns.
func TestStopConsumingCarriesTheClock(t *testing.T) {
	rt := &settleRuntime{}
	h := newFrameHarness(t, rt.noCapabilities(), 10)
	h.declare("q", nil)
	h.publish("q", "m0")
	h.start()
	h.consume("q", "c1")
	h.deliveries(1)
	before := time.Now().UnixNano()
	h.cancelConsumer("c1")
	h.expectMethod(60, protocol.BasicCancelOK)
	stops := 0
	for _, c := range rt.log() {
		if c.Kind == clusterqueue.StopConsuming {
			stops++
			require.GreaterOrEqual(t, c.NowUnixNS, before, "the stop is stamped with the gateway's clock")
		}
	}
	require.Equal(t, 1, stops)
}

// A stopped session's holds count exactly the deliveries its channel kept.
func TestStopConsumingLeavesHoldsAtTheKeptDeliveries(t *testing.T) {
	h := newFrameHarness(t, (&settleRuntime{}).noCapabilities(), 10)
	h.declare("q", nil)
	h.publish("q", "m0", "m1", "m2")
	h.start()
	h.consume("q", "c1")
	h.deliveries(3)
	h.b.mu.Lock()
	for _, entry := range h.b.consumers {
		// Two claimed deliveries the channel never received, which the stop
		// returns to the queue.
		entry.session.holds.Add(2)
	}
	h.b.mu.Unlock()
	h.cancelConsumer("c1")
	h.expectMethod(60, protocol.BasicCancelOK)
	h.b.mu.Lock()
	stopped := slices.Clone(h.b.stopped[h.ch])
	h.b.mu.Unlock()
	require.Len(t, stopped, 1)
	require.EqualValues(t, 3, stopped[0].holds.Load(), "the stop keeps the channel's three deliveries")
}

// Acks the client sent before its socket closed still commit for a cancelled
// consumer's deliveries, which settle synchronously, as they do for a running
// consumer's queued ones: the teardown requeues only what was not acked.
func TestAcksSentBeforeDisconnectSettleCancelledDeliveries(t *testing.T) {
	h := newFrameHarness(t, (&settleRuntime{}).noCapabilities(), 10)
	h.declare("q", nil)
	h.publish("q", "m0", "m1", "m2")
	h.start()
	h.consume("q", "c1")
	tags := h.deliveries(3)
	h.cancelConsumer("c1")
	h.expectMethod(60, protocol.BasicCancelOK)
	h.qos(10)
	h.expectMethod(60, 11)

	require.NoError(t, h.srv.settleClusterSingleFrames(h.conn, h.b, h.ch.ID, protocol.BasicAck, tags[:2], make([]int64, 2), true))
	ready, unacked := h.counts("q")
	require.Zero(t, ready)
	require.EqualValues(t, 1, unacked, "the two acks sent before the disconnect commit")
}

// A cancel keeps every delivery the channel holds, however many: here more
// than a settlement batch. Live, pf8-rmq (rabbitmq:4.4.0): prefetch 100, 300
// messages, cancel, ack the 100 after cancel-ok: ready 200 after the cancel,
// after the acks and after the channel's close.
func TestCancelKeepsMoreThanASettlementBatch(t *testing.T) {
	const prefetch = 100
	h := newFrameHarness(t, (&settleRuntime{}).noCapabilities(), prefetch)
	h.declare("q", nil)
	for i := range 3 * prefetch {
		h.publish("q", fmt.Sprintf("m%03d", i))
	}
	h.start()
	h.consume("q", "c1")
	tags := h.deliveries(prefetch)
	h.cancelConsumer("c1")
	h.expectMethod(60, protocol.BasicCancelOK)
	ready, unacked := h.counts("q")
	require.EqualValues(t, 2*prefetch, ready, "the cancel requeues nothing the channel holds")
	require.EqualValues(t, prefetch, unacked)

	h.push(encodeAckFrame(t, h.ch.ID, tags[len(tags)-1], true))
	h.qos(10)
	h.expectMethod(60, 11)
	ready, unacked = h.counts("q")
	require.EqualValues(t, 2*prefetch, ready)
	require.Zero(t, unacked, "the acks after cancel-ok settle")
	require.Zero(t, h.b.LateSettlesIgnored())
}

// A channel that consumes, receives and cancels without acking, in a loop,
// holds one settlement session per queue, not one per cancel: each cancel's
// kept deliveries fold into the channel's first stopped session. After every
// cancel-ok the channel holds exactly that one stopped session and every
// later cancel's session is already released, so the sessions the machine
// holds never grow with the loop (a session per cancel would reach its
// 8192-session cap). Every delivery still settles, and the channel's close
// requeues the rest.
func TestConsumeCancelLoopHoldsOneSessionPerQueue(t *testing.T) {
	const loops = 100
	rt := &settleRuntime{}
	h := newFrameHarness(t, rt.noCapabilities(), 1)
	h.declare("q", nil)
	h.declare("idle", nil)
	for i := range loops {
		h.publish("q", fmt.Sprintf("m%05d", i))
	}
	h.start()
	// A consumer that stays keeps the connection's delivery loop awake, so a
	// new consumer's first delivery does not wait for its idle poll.
	h.consume("idle", "idle")
	tags := make([]uint64, 0, loops)
	for i := range loops {
		tag := fmt.Sprintf("c%d", i)
		h.consume("q", tag)
		delivered, _, _ := h.delivery()
		tags = append(tags, delivered)
		h.cancelConsumer(tag)
		h.expectMethod(60, protocol.BasicCancelOK)
		h.b.mu.Lock()
		stopped := len(h.b.stopped[h.ch])
		h.b.mu.Unlock()
		require.Equal(t, 1, stopped, "one settlement session for the queue after cancel %d", i)
		require.Equal(t, i, rt.count(clusterqueue.ReleaseQueueSession), "cancel %d's session is released by its cancel-ok", i)
	}
	ready, unacked := h.counts("q")
	require.Zero(t, ready)
	require.EqualValues(t, loops, unacked, "every delivery stays unacked on the channel")

	h.push(encodeAckFrame(t, h.ch.ID, tags[loops/2-1], true))
	h.qos(1)
	h.expectMethod(60, 11)
	ready, unacked = h.counts("q")
	require.Zero(t, ready)
	require.EqualValues(t, loops/2, unacked, "the first half settles after the cancels")
	require.Zero(t, h.b.LateSettlesIgnored())

	h.closeChannel()
	h.expectMethod(20, protocol.ChannelCloseOK)
	ready, unacked = h.counts("q")
	require.EqualValues(t, loops/2, ready, "the channel's close requeues the other half")
	require.Zero(t, unacked)
}

// A fold whose target session the machine no longer has (its lease expired)
// is refused, and the cancel falls back to ending the consumer as a close
// would: its delivery is requeued and a later ack of it is ignored.
func TestCancelFoldIntoExpiredSessionFallsBack(t *testing.T) {
	rt := &settleRuntime{}
	h := newFrameHarness(t, rt.noCapabilities(), 1)
	h.declare("q", nil)
	h.publish("q", "m0", "m1", "m2")
	h.start()
	h.consume("q", "c1")
	first, _, _ := h.delivery()
	h.cancelConsumer("c1")
	h.expectMethod(60, protocol.BasicCancelOK)
	h.b.mu.Lock()
	stopped := slices.Clone(h.b.stopped[h.ch])
	h.b.mu.Unlock()
	require.Len(t, stopped, 1)
	target := stopped[0]
	ctx, cancel := clusterContext()
	_, err := h.b.repeatableQueue(ctx, nil, target.command(clusterqueue.ReleaseQueueSession))
	cancel()
	require.NoError(t, err, "the target's lease ends on the machine")

	h.consume("q", "c2")
	second, _, _ := h.delivery()
	h.cancelConsumer("c2")
	h.expectMethod(60, protocol.BasicCancelOK)
	folds := 0
	for _, c := range rt.log() {
		if c.Kind == clusterqueue.StopConsuming && c.Session != target.id {
			folds++
			require.Equal(t, uint64(target.id), binary.BigEndian.Uint64(c.Body), "the second cancel folds into the first's session")
		}
	}
	require.Equal(t, 1, folds)
	ref, known := h.ch.ResolveWireTag(second)
	require.True(t, known, "the channel still has the delivery's tag")
	h.b.mu.Lock()
	require.Equal(t, []*clusterSession{target}, h.b.stopped[h.ch], "the refused fold leaves no second stopped session")
	_, held := h.b.deliveries[ref.MsgID]
	_, ended := h.b.ended[ref.MsgID]
	h.b.mu.Unlock()
	require.False(t, held, "the consumer ended as a close would: its delivery is no session's")
	require.True(t, ended, "a later ack of it is ignored")
	ready, unacked := h.counts("q")
	require.EqualValues(t, 3, ready, "the expired target's delivery and the refused fold's are both back in the queue")
	require.Zero(t, unacked)

	h.push(encodeAckFrame(t, h.ch.ID, second, false))
	h.push(encodeAckFrame(t, h.ch.ID, first, false))
	h.qos(1)
	h.expectMethod(60, 11)
	require.False(t, h.conn.Closed.Load())
	require.EqualValues(t, 2, h.b.LateSettlesIgnored(), "both acks are of deliveries the queue already took back")
}

// The cancel's returned flights and the close's requeued deliveries go back
// to their places in publish order, as in a RabbitMQ classic queue. Live,
// pf8-rmq (rabbitmq:4.4.0): prefetch 50, 200 messages, receive 10, cancel,
// close: a new consumer gets 0..199 in order, 0..49 redelivered.
func TestCancelThenCloseRequeuesInPublishOrder(t *testing.T) {
	h := newFrameHarness(t, (&settleRuntime{}).noCapabilities(), 50)
	h.declare("q", nil)
	for i := range 200 {
		h.publish("q", fmt.Sprintf("m%03d", i))
	}
	h.start()
	h.consume("q", "c1")
	h.deliveries(10)
	h.cancelConsumer("c1")
	for {
		class, method, _ := nextMethodFrame(t, h.out)
		if class == 60 && method == protocol.BasicCancelOK {
			break
		}
		require.Equal(t, [2]uint16{60, 60}, [2]uint16{class, method}, "deliveries, then cancel-ok")
		nextFrame(t, h.out)
		nextFrame(t, h.out)
	}
	h.closeChannel()
	h.expectMethod(20, protocol.ChannelCloseOK)
	require.Eventually(t, func() bool { ready, unacked := h.counts("q"); return ready == 200 && unacked == 0 },
		5*time.Second, time.Millisecond)
	for i := range 200 {
		message, _, _, err := h.b.GetMessageForGet("q", true)
		require.NoError(t, err)
		require.Equal(t, fmt.Sprintf("m%03d", i), string(message.Body), "message %d is back in its place", i)
	}
}
