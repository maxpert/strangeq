package server

import (
	"strconv"
	"testing"
	"testing/synctest"
	"time"

	"github.com/maxpert/amqp-go/protocol"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap"
)

// An auto-ack delivery is settled when the queue hands it to the channel, so
// a cancel must not discard what was handed over: RabbitMQ delivers every
// message its queue sent before the cancel, then cancel-ok (rabbit_channel.erl
// cancel_consumer/4 has the queue send cancel-ok after its earlier
// deliveries). Live, 20 000 messages, cancel after 10: RabbitMQ 4.4 lost 0
// (received + depth = 20 000); StrangeQ lost 32 (parity-review-3 F-2).
//
// The delivery loop is held in c1's first batch so the dispatcher fills the
// pipeline; the cancel then arrives with acked messages in every stage.
func TestNoAckCancelDeliversEveryAckedMessage(t *testing.T) {
	const total = 400
	for _, mode := range cancelOrderModes {
		t.Run(mode, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				core := newPauseCore("c1")
				gate := core.gates["c1"]
				h := newFrameHarness(t, cancelOrderSubmitter(t, mode), 10)
				h.srv.Log = zap.New(core)
				h.declare("q", nil)
				for i := range total {
					h.publish("q", "m"+strconv.Itoa(i))
				}
				h.start()
				defer gate.open()
				h.sendMethod(60, protocol.BasicConsume, &protocol.BasicConsumeMethod{Queue: "q", ConsumerTag: "c1", NoAck: true})
				require.Equal(t, "60.21", frameMethod(t, nextFrame(t, h.out)))
				gate.await(t, "c1's batch")
				synctest.Wait() // the dispatcher has filled every stage it can

				h.cancelConsumer("c1")
				gate.open()
				received := 0
				for {
					method := frameMethod(t, nextFrame(t, h.out))
					if method == "60.31" {
						break
					}
					require.Equal(t, "60.60", method, "only deliveries precede cancel-ok")
					nextFrame(t, h.out) // content header
					nextFrame(t, h.out) // body
					received++
				}
				ready, unacked := h.counts("q")
				require.Zero(t, unacked)
				require.EqualValues(t, total, uint64(received)+ready,
					"every message is either delivered before cancel-ok or still in the queue (received %d, ready %d)", received, ready)
				h.expectQuiet(100*time.Millisecond, "nothing follows cancel-ok")
			})
		})
	}
}

// A cancel never waits on the client: with channel.flow off the cancelled
// consumer's deliveries still drain ahead of cancel-ok, and an idle consumer
// whose dispatcher waits for the queue answers at once.
func TestNoAckCancelNeverWaitsOnTheClient(t *testing.T) {
	for _, mode := range cancelOrderModes {
		t.Run(mode+"/flow_off", func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				h := newFrameHarness(t, cancelOrderSubmitter(t, mode), 10)
				h.declare("q", nil)
				h.start()
				h.sendMethod(60, protocol.BasicConsume, &protocol.BasicConsumeMethod{Queue: "q", ConsumerTag: "c1", NoAck: true})
				require.Equal(t, "60.21", frameMethod(t, nextFrame(t, h.out)))
				h.ch.FlowActive.Store(false)
				h.publish("q", "m0", "m1", "m2")
				synctest.Wait() // the dispatcher has filled every stage it can
				h.cancelConsumer("c1")
				received := 0
				for {
					method := frameMethod(t, nextFrame(t, h.out))
					if method == "60.31" {
						break
					}
					require.Equal(t, "60.60", method)
					nextFrame(t, h.out)
					nextFrame(t, h.out)
					received++
				}
				ready, _ := h.counts("q")
				require.EqualValues(t, 3, uint64(received)+ready)
			})
		})
		t.Run(mode+"/idle", func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				h := newFrameHarness(t, cancelOrderSubmitter(t, mode), 10)
				h.declare("q", nil)
				h.start()
				h.sendMethod(60, protocol.BasicConsume, &protocol.BasicConsumeMethod{Queue: "q", ConsumerTag: "c1", NoAck: true})
				require.Equal(t, "60.21", frameMethod(t, nextFrame(t, h.out)))
				synctest.Wait() // the dispatcher parks on the empty queue
				start := time.Now()
				h.cancelConsumer("c1")
				require.Equal(t, "60.31", frameMethod(t, nextFrame(t, h.out)))
				// The dispatcher's wait has no clock, so a cancel it ignored would
				// never answer. cancel-ok costs at most the delivery loop's idle
				// poll (consumer_delivery.go, 10 ms with no consumer left).
				require.LessOrEqual(t, time.Since(start), 10*time.Millisecond, "an idle dispatcher stops at once")
			})
		})
	}
}

// An idle auto-ack dispatcher waiting for the queue to fill is woken by the
// cancel; the wait does not hold cancel-ok.
func TestNoAckCancelWakesAnIdleQueueWait(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		rt := newNoAckRuntime(true)
		h := newFrameHarness(t, rt, 10)
		rt.b = h.b
		h.declare("q", nil)
		h.start()
		h.sendMethod(60, protocol.BasicConsume, &protocol.BasicConsumeMethod{Queue: "q", ConsumerTag: "c1", NoAck: true})
		require.Equal(t, "60.21", frameMethod(t, nextFrame(t, h.out)))
		synctest.Wait()
		require.True(t, goroutineIn("(*noAckRuntime).WaitQueueReady"), "the dispatcher waits for the queue to fill")
		start := time.Now()
		h.cancelConsumer("c1")
		require.Equal(t, "60.31", frameMethod(t, nextFrame(t, h.out)))
		// The fake wait has no clock: only the cancel ends it. cancel-ok costs at
		// most the delivery loop's idle poll (10 ms with no consumer left).
		require.LessOrEqual(t, time.Since(start), 10*time.Millisecond, "the idle wait is cut short")
	})
}

// With an unbuffered channel the dispatcher blocks in the handoff of a page it
// already acked; a cancel arriving then still hands the page over.
func TestNoAckCancelHandsOverTheAckedPage(t *testing.T) {
	rt := newNoAckRuntime(true)
	b := newNoAckBroker(t, rt, 5)
	rt.b = b
	c := newNoAckConsumer(0)
	startNoAckConsumer(t, b, c)
	require.Equal(t, "m000", string(receiveNoAck(t, c, 1, 5*time.Second)[0].Message.Body))
	requireQueueCounts(t, b, 2, 1) // m001 acked and held in the handoff, m002 claimed
	close(c.Cancel)
	require.Equal(t, "m001", string(receiveNoAck(t, c, 1, 2*time.Second)[0].Message.Body), "the acked message is handed over")
}
