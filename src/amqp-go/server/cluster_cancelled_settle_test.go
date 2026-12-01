package server

import (
	"fmt"
	"testing"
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
				// not the cancelled consumer's.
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
				require.Empty(t, h.b.stopped, "the teardown releases the cancelled consumer's session")
				require.Empty(t, h.b.ended)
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
