package server

import (
	"context"
	"testing"
	"time"

	"github.com/maxpert/amqp-go/protocol"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap"
)

// TestClusterAckThenCloseOrders drives each order in which a client's acks
// and its closes can reach the frame processor, one frame queue per order, so
// every interleaving runs exactly instead of being sampled by repeated rounds
// of a live client (cmd/amqp-server TestAckThenCloseChannelAndConnection).
// Four messages are delivered on channel 1 as wire tags 1-4, and the client
// acks tags 1 and 2. After the processor and the connection teardown, the
// acked messages are gone for good and exactly the others are ready again.
// An ack the server reads only after the channel's close settles nothing, and
// all four come back.
func TestClusterAckThenCloseOrders(t *testing.T) {
	singles := []acf{ackFrame(1, false), ackFrame(2, false)}
	for _, order := range []struct {
		name   string
		frames []acf
		// ready is the bodies the queue holds again at the end, in order.
		ready []string
	}{
		{"ack committed before close", append(append([]acf{}, singles...), passiveDeclareFrame, channelCloseFrame, connectionCloseFrame),
			[]string{"third", "fourth"}},
		{"acks gathered at channel close", append(append([]acf{}, singles...), channelCloseFrame, connectionCloseFrame),
			[]string{"third", "fourth"}},
		{"multiple ack at channel close", []acf{ackFrame(2, true), channelCloseFrame, connectionCloseFrame},
			[]string{"third", "fourth"}},
		{"acks gathered at connection close", append(append([]acf{}, singles...), connectionCloseFrame),
			[]string{"third", "fourth"}},
		{"acks gathered when the frames end", singles,
			[]string{"third", "fourth"}},
		{"channel close before the acks", append([]acf{channelCloseFrame}, append(append([]acf{}, singles...), connectionCloseFrame)...),
			[]string{"first", "second", "third", "fourth"}},
	} {
		t.Run(order.name, func(t *testing.T) {
			const queue = "jobs"
			b := NewClusterBroker(&localClusterMachine{})
			_, err := b.DeclareQueue(queue, true, false, false, nil)
			require.NoError(t, err)
			srv := &Server{Broker: b, Log: zap.NewNop(), Config: testConfig()}
			conn, _ := newPipeConnWithFrames(t)
			ch := protocol.NewChannel(1, conn)
			conn.Channels.Store(ch.ID, ch)
			conn.ChannelCount.Add(1)
			t.Cleanup(func() { b.RequeueGetDeliveries("drain") })

			for i, body := range []string{"first", "second", "third", "fourth"} {
				require.NoError(t, b.PublishMessage("", queue, &protocol.Message{Body: []byte(body)}))
				delivered, brokerTag, _, err := b.getMessageForChannel(queue, false, conn.ID, ch.ID, nil)
				require.NoError(t, err)
				require.Equal(t, body, string(delivered.Body))
				ch.TrackDelivery(uint64(i+1), brokerTag, "", true)
			}
			for _, frame := range order.frames {
				f := frame(t)
				conn.FrameQueueBytes.Add(frameCost(f))
				conn.FrameQueue <- f
			}
			close(conn.FrameQueue)

			rt := srv.runtimeFor(conn)
			done := make(chan struct{})
			go srv.processFrames(rt, done)
			select {
			case <-done:
			case <-time.After(10 * time.Second):
				t.Fatal("the frame processor did not finish the queued frames")
			}
			close(conn.Done)
			if timer := rt.closeTimer.Load(); timer != nil {
				timer.Stop()
			}
			srv.cleanupConnection(conn)

			info, err := b.describe(context.Background(), queue)
			require.NoError(t, err)
			require.Zero(t, info.Unacknowledged, "the teardown returned every unacked delivery")
			require.EqualValues(t, len(order.ready), info.Ready)
			var got []string
			for range order.ready {
				message, _, _, err := b.GetMessageForGetOwned(queue, true, "drain")
				require.NoError(t, err)
				require.NotNil(t, message)
				got = append(got, string(message.Body))
			}
			require.Equal(t, order.ready, got, "exactly the unacked messages are ready again")
		})
	}
}

// acf builds one frame the client sends.
type acf func(*testing.T) *protocol.Frame

func ackFrame(tag uint64, multiple bool) acf {
	return func(t *testing.T) *protocol.Frame { return encodeAckFrame(t, 1, tag, multiple) }
}

func passiveDeclareFrame(t *testing.T) *protocol.Frame {
	payload, err := (&protocol.QueueDeclareMethod{Queue: "jobs", Passive: true}).Serialize()
	require.NoError(t, err)
	return protocol.EncodeMethodFrameForChannel(1, 50, protocol.QueueDeclare, payload)
}

func channelCloseFrame(t *testing.T) *protocol.Frame {
	payload, err := (&protocol.ChannelCloseMethod{ReplyCode: 200, ReplyText: "bye"}).Serialize()
	require.NoError(t, err)
	return protocol.EncodeMethodFrameForChannel(1, 20, protocol.ChannelClose, payload)
}

func connectionCloseFrame(t *testing.T) *protocol.Frame {
	payload, err := (&protocol.ConnectionCloseMethod{ReplyCode: 200, ReplyText: "bye"}).Serialize()
	require.NoError(t, err)
	return protocol.EncodeMethodFrameForChannel(0, 10, protocol.ConnectionClose, payload)
}
