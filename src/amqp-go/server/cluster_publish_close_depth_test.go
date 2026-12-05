package server

import (
	"testing"
	"testing/synctest"
	"time"

	"github.com/maxpert/amqp-go/protocol"
	"github.com/stretchr/testify/require"
)

// closeDepthCase is one way a publisher closes while its burst waits on depth.
type closeDepthCase struct {
	name    string
	confirm bool
	conn    bool // connection.close instead of channel.close
}

var closeDepthCases = []closeDepthCase{
	{"channel close", false, false},
	{"channel close, confirms", true, false},
	{"connection close", false, true},
	{"connection close, confirms", true, true},
}

// newDepthHeldRig is a window rig whose queue sits over its depth mark with a
// consumer draining it, on a frozen depth clock, so a pure publisher's burst
// waits for room until something else ends the wait.
func newDepthHeldRig(t *testing.T, tc closeDepthCase, bodies []string) *windowRig {
	t.Helper()
	w := newWindowRig(t, nil)
	w.ch.ConfirmMode.Store(tc.confirm)
	w.b.depth.clock = (&depthClock{}).now
	require.True(t, w.b.depth.observePublish(w.queue, depthOf(clusterDepthHWMMessages*2, 1), 100, 1))
	require.False(t, w.b.depth.reserve(w.queue, len(bodies), 3*len(bodies), false),
		"anti-vacuity: the queue's depth must hold the burst back")
	return w
}

// sendClose queues the close frame and signals it, as the reader does when it
// reads the frame.
func (w *windowRig) sendClose(tc closeDepthCase) {
	w.t.Helper()
	rt := w.srv.runtimeFor(w.conn)
	if tc.conn {
		payload, err := (&protocol.ConnectionCloseMethod{ReplyCode: 200, ReplyText: "bye"}).Serialize()
		require.NoError(w.t, err)
		w.enqueue(protocol.EncodeMethodFrameForChannel(0, 10, protocol.ConnectionClose, payload))
		rt.requestClose()
		return
	}
	w.enqueue(protocol.EncodeMethodFrameForChannel(w.ch.ID, 20, protocol.ChannelClose, nil))
	rt.abortChannel(w.ch.ID)
}

// requireStoredBeforeCloseOK reads the confirms, if any, then the close-ok,
// and checks that the burst was stored exactly, in order.
func (w *windowRig) requireStoredBeforeCloseOK(tc closeDepthCase, bodies []string) {
	w.t.Helper()
	if tc.confirm {
		w.requireAcked(len(bodies))
	}
	class, method, _ := nextMethodFrame(w.t, w.output)
	if tc.conn {
		require.EqualValues(w.t, 10, class)
		require.EqualValues(w.t, protocol.ConnectionCloseOK, method)
	} else {
		require.EqualValues(w.t, 20, class)
		require.EqualValues(w.t, protocol.ChannelCloseOK, method)
	}
	require.Equal(w.t, bodies, w.drain(), "every publish read before the close is stored, in order")
}

// A publish the broker read before a close is stored, even when its burst
// waits for the queue's depth to drain. RabbitMQ handles a channel's frames in
// order: rabbit_channel routes every basic.publish it was handed before it
// handles channel.close, and rabbit_reader hands a channel every frame it read
// before connection.close, so a graceful close never loses an earlier publish.
//
// The reader saw the close behind the burst and signalled it before the
// processor reached the burst, as it does when the processor lags the socket.
// The burst must be stored, exactly, before the close completes, with confirms
// or without.
func TestPublishBurstWaitingOnDepthIsStoredBeforeAClose(t *testing.T) {
	for _, tc := range closeDepthCases {
		t.Run(tc.name, func(t *testing.T) {
			bodies := numbered("m", 0, 3)
			w := newDepthHeldRig(t, tc, bodies)
			for _, body := range bodies {
				w.enqueueMessage("", w.queue, body, false)
			}
			w.sendClose(tc)
			w.start()
			w.requireStoredBeforeCloseOK(tc, bodies)
		})
	}
}

// The same, when the close arrives while the burst already waits. The stall
// window and the estimate's refresh are an hour away on the depth clock, so
// only the close can end the wait before the test reads its frames: the wait
// must wake on the close signal, not on its next retry.
func TestPublishBurstWaitingOnDepthIsStoredWhenACloseArrivesDuringTheWait(t *testing.T) {
	for _, tc := range closeDepthCases {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				bodies := numbered("m", 0, 3)
				w := newDepthHeldRig(t, tc, bodies)
				w.b.SetDepthStallWindow(time.Hour)
				w.b.depth.mu.Lock()
				entry := w.b.depth.queues[w.queue]
				entry.updated = entry.updated.Add(time.Hour)
				w.b.depth.mu.Unlock()

				for _, body := range bodies {
					w.enqueueMessage("", w.queue, body, false)
				}
				w.start()
				synctest.Wait()
				require.True(t, w.conn.DepthBackpressure.Load(), "the burst waits on the depth gate")
				require.Equal(t, 0, len(w.output), "nothing is answered while the burst waits")

				w.sendClose(tc)
				w.requireStoredBeforeCloseOK(tc, bodies)
			})
		})
	}
}
