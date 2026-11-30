package server

// A channel-only close (channel.close with the connection still
// open) unregisters the channel's consumers from the broker but never refreshed
// amqp_consumers_total, so the gauge kept counting a consumer that no longer
// existed. teardownChannel must refresh it after unregistering.

import (
	"testing"
	"time"

	"github.com/maxpert/amqp-go/broker"
	"github.com/maxpert/amqp-go/protocol"
	"github.com/stretchr/testify/require"
)

func TestChannelCloseOnly_ResetsConsumersGauge(t *testing.T) {
	spy := &spyMetricsCollector{}
	srv := newServerWithSpy(t, spy)
	conn, frameCh := newPipeConnWithFrames(t)
	setupQueueAndChannel(t, srv, conn, frameCh, "chan-close-q")

	require.NoError(t, srv.handleBasicConsume(conn, 1,
		encodeBasicConsume(t, "chan-close-q", "chan-close-tag", false)))
	drainFrame(t, frameCh) // basic.consume-ok
	require.Equal(t, int64(1), spy.consumersTotal.Load(),
		"the consumer gauge must be 1 after basic.consume")

	// Channel-only close: the connection stays registered and open.
	srv.teardownChannel(conn, 1)

	require.Equal(t, int64(0), spy.consumersTotal.Load(),
		"closing only the channel must drop amqp_consumers_total to 0")

	// The channel is gone but the connection is still present.
	_, ok := conn.Channels.Load(uint16(1))
	require.False(t, ok, "the channel must be removed from the connection")
}

// A server-initiated channel close has two distinct lifetimes: active broker
// resources end as soon as the processor classifies the error, while the
// channel identity remains observable until the peer replies close-ok.
func TestServerChannelError_ReleasesConsumersBeforeCloseOK(t *testing.T) {
	spy := &spyMetricsCollector{}
	srv := newServerWithSpy(t, spy)
	conn, frameCh := newPipeConnWithFrames(t)
	setupQueueAndChannel(t, srv, conn, frameCh, "closing-consumer-q")
	// setupQueueAndChannel installs the protocol channel directly for handler
	// tests; mirror the production channel.open count for this lifecycle check.
	conn.ChannelCount.Store(1)

	require.NoError(t, srv.handleBasicConsume(conn, 1,
		encodeBasicConsume(t, "closing-consumer-q", "closing-consumer", false)))
	drainFrame(t, frameCh) // basic.consume-ok
	require.Equal(t, int64(1), spy.consumersTotal.Load())

	rt := srv.runtimeFor(conn)
	processorDone := make(chan struct{})
	go srv.processFrames(rt, processorDone)
	t.Cleanup(func() {
		close(conn.FrameQueue)
		<-processorDone
	})
	err := srv.unknownDeliveryTag(conn, 1, 999, protocol.BasicAck)
	require.Error(t, err)
	require.False(t, srv.handleFrameError(rt,
		frameCtx{channel: 1, classID: 60, methodID: protocol.BasicAck}, err, false))
	drainFrame(t, frameCh) // channel.close

	value, ok := conn.Channels.Load(uint16(1))
	require.True(t, ok, "closing channel identity must remain until close-ok")
	channel := value.(*protocol.Channel)
	require.Eventually(t, func() bool {
		channel.Mutex.RLock()
		closed, consumers := channel.Closed, len(channel.Consumers)
		channel.Mutex.RUnlock()
		_, released := rt.releasedChannelResources.Load(uint16(1))
		views := srv.Broker.(interface{ ConsumerViews() []broker.ConsumerView }).ConsumerViews()
		return closed && consumers == 0 && released &&
			spy.consumersTotal.Load() == 0 && len(views) == 0
	}, time.Second, time.Millisecond,
		"ack-worker errors must release channel and broker consumers on the processor")
	require.Equal(t, int32(1), conn.ChannelCount.Load(), "identity remains live during handshake")

	require.NoError(t, srv.processChannelSpecificMethod(conn, 1, protocol.ChannelCloseOK, nil))
	_, ok = conn.Channels.Load(uint16(1))
	require.False(t, ok, "close-ok completes registry teardown")
	_, released := rt.releasedChannelResources.Load(uint16(1))
	require.False(t, released)
	require.Equal(t, int32(0), conn.ChannelCount.Load())
}
