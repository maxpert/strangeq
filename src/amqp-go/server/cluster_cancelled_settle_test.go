package server

import (
	"fmt"
	"testing"
	"time"

	"github.com/maxpert/amqp-go/internal/clusterqueue"
	"github.com/maxpert/amqp-go/protocol"
	"github.com/stretchr/testify/require"
)

// TestSettleAfterCancelIgnoresEndedDeliveries checks that, after basic.cancel, a multiple ack or
// nack, a requeue reject or nack, or basic.recover that reaches the cancelled consumer's deliveries
// ignores and counts each of them and drops its ended record. The connection stays open and the live
// deliveries the same frame covers settle as usual.
func TestSettleAfterCancelIgnoresEndedDeliveries(t *testing.T) {
	recoverFrame := func(t *testing.T) *protocol.Frame {
		payload, err := (&protocol.BasicRecoverMethod{Requeue: true}).Serialize()
		require.NoError(t, err)
		return protocol.EncodeMethodFrameForChannel(1, 60, protocol.BasicRecover, payload)
	}
	for _, tc := range []struct {
		name string
		// frame settles old (the cancelled consumer's tags) and live (the
		// redeliveries to a second consumer, nil if there is none).
		frame          func(t *testing.T, old, live []uint64) *protocol.Frame
		withLive       bool
		recoverOK      bool
		ignored        int
		ready, unacked uint64
	}{
		{name: "multiple_ack", frame: func(t *testing.T, old, _ []uint64) *protocol.Frame {
			return encodeAckFrame(t, 1, old[1], true)
		}, ignored: 2, ready: 2},
		{name: "multiple_ack_with_live", withLive: true, frame: func(t *testing.T, _, live []uint64) *protocol.Frame {
			return encodeAckFrame(t, 1, live[1], true)
		}, ignored: 2},
		{name: "multiple_nack_requeue_with_live", withLive: true, frame: func(t *testing.T, _, live []uint64) *protocol.Frame {
			return encodeNackFrame(t, 1, live[1], true, true)
		}, ignored: 2, unacked: 2},
		{name: "multiple_nack_drop", frame: func(t *testing.T, old, _ []uint64) *protocol.Frame {
			return encodeNackFrame(t, 1, old[1], true, false)
		}, ignored: 2, ready: 2},
		{name: "reject_requeue", frame: func(t *testing.T, old, _ []uint64) *protocol.Frame {
			return encodeRejectFrame(t, 1, old[0], true)
		}, ignored: 1, ready: 2},
		{name: "nack_requeue", frame: func(t *testing.T, old, _ []uint64) *protocol.Frame {
			return encodeNackFrame(t, 1, old[1], false, true)
		}, ignored: 1, ready: 2},
		{name: "recover_with_live", withLive: true, recoverOK: true, frame: func(t *testing.T, _, _ []uint64) *protocol.Frame {
			return recoverFrame(t)
		}, ignored: 2, unacked: 2},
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
				h.consume("jobs", "live")
				live = h.deliveries(2)
			}

			h.push(tc.frame(t, old, live))
			h.qos(10)
			// Requeued live deliveries come straight back to the live consumer,
			// so they can arrive before the replies.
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
			require.False(t, h.conn.Closed.Load())
			_, open := h.conn.Channels.Load(h.ch.ID)
			require.True(t, open)
			require.EqualValues(t, tc.ignored, h.b.LateSettlesIgnored())
			h.b.mu.Lock()
			ended := len(h.b.ended)
			h.b.mu.Unlock()
			require.Equal(t, 2-tc.ignored, ended, "an ignored delivery's record is dropped")
			require.Eventually(t, func() bool {
				ready, unacked := h.counts("jobs")
				return ready == tc.ready && unacked == tc.unacked
			}, 2*time.Second, time.Millisecond)
			for ; redelivered < int(tc.unacked); redelivered++ {
				_, _, again := h.delivery()
				require.True(t, again)
			}
		})
	}
}

// A failure after ignored deliveries names the live tag that failed.
func TestSettleAfterCancelFailureNamesLiveTag(t *testing.T) {
	rt := &settleRuntime{}
	rt.edit = func(c *clusterqueue.QueueCommand) {
		if c.Kind == clusterqueue.SettleBatch && len(c.Attempts) == 2 {
			c.Attempts = []clusterqueue.AttemptID{c.Attempts[0], 1 << 40}
		}
	}
	h := newFrameHarness(t, rt.noCapabilities(), 10)
	h.declare("jobs", nil)
	h.publish("jobs", "m0", "m1")
	h.start()
	h.consume("jobs", "old")
	h.deliveries(2)
	h.cancelConsumer("old")
	h.expectMethod(60, protocol.BasicCancelOK)
	h.consume("jobs", "live")
	live := h.deliveries(2)

	h.push(encodeAckFrame(t, 1, live[1], true))
	_, _, payload := nextMethodFrame(t, h.out)
	closeMethod := &protocol.ConnectionCloseMethod{}
	require.NoError(t, closeMethod.Deserialize(payload))
	require.Contains(t, closeMethod.ReplyText, fmt.Sprintf("at delivery tag %d:", live[1]))
	require.EqualValues(t, 2, h.b.LateSettlesIgnored())
}
