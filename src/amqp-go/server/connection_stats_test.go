package server

import (
	"errors"
	"net"
	"testing"

	"github.com/maxpert/amqp-go/protocol"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestIsListenerClosedErr: Shutdown and Stop treat the error a closed
// listener returns as expected, and nothing else.
func TestIsListenerClosedErr(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	require.NoError(t, ln.Close())
	_, acceptErr := ln.Accept()
	assert.True(t, isListenerClosedErr(acceptErr), "Accept on a closed listener: %v", acceptErr)
	assert.True(t, isListenerClosedErr(ln.Close()), "closing a closed listener")
	assert.False(t, isListenerClosedErr(nil))
	assert.False(t, isListenerClosedErr(errors.New("connection reset by peer")))
}

func TestConnectionMetadataFields(t *testing.T) {
	conn := protocol.NewConnection(nil)
	assert.False(t, conn.ConnectedAt.IsZero())
	assert.True(t, conn.GetLastActivity().UnixNano() > 0)
}

func TestThroughputCountersIncrementedOnPublish(t *testing.T) {
	srv := newTransactionTestServer(t)
	conn, frameCh := newPipeConnWithFrames(t)
	setupQueueAndChannel(t, srv, conn, frameCh, "stats-pub-q")

	body := "throughput-publish"
	err := srv.processCompleteMessage(conn, 1, makePendingMessage("", "stats-pub-q", body))
	require.NoError(t, err)

	assert.Equal(t, int64(1), srv.messagesPublished.Load(), "messagesPublished must increment on publish")
	assert.Equal(t, int64(len(body)), srv.bytesReceived.Load(), "bytesReceived must increment by body size on publish")
}

func TestThroughputCountersIncrementedOnBasicGet(t *testing.T) {
	srv := newTransactionTestServer(t)
	conn, frameCh := newPipeConnWithFrames(t)
	setupQueueAndChannel(t, srv, conn, frameCh, "stats-get-q")

	body := "throughput-get"
	publishMessageToQueue(t, srv, "stats-get-q", body)

	err := srv.handleBasicGet(conn, 1, encodeBasicGet(t, "stats-get-q", true))
	require.NoError(t, err)

	nextMethodFrame(t, frameCh)
	drainFrame(t, frameCh)
	drainFrame(t, frameCh)

	assert.Equal(t, int64(1), srv.messagesDelivered.Load(), "messagesDelivered must increment on basic.get delivery")
	assert.Equal(t, int64(len(body)), srv.bytesSent.Load(), "bytesSent must increment by body size on basic.get delivery")
}

func TestThroughputCountersIncrementedOnBatchDelivery(t *testing.T) {
	srv := newTransactionTestServer(t)
	conn, _ := newPipeConnWithFrames(t)

	ch := protocol.NewChannel(1, conn)
	conn.Channels.Store(uint16(1), ch)

	body := "throughput-batch"
	deliveries := []*protocol.Delivery{
		{
			DeliveryTag: 1,
			Message: &protocol.Message{
				Body:       []byte(body),
				Exchange:   "",
				RoutingKey: "stats-batch-q",
			},
			ConsumerID: "batch-consumer",
		},
	}

	err := srv.sendBatchedDeliveries(conn, 1, "batch-consumer", deliveries)
	require.NoError(t, err)

	assert.Equal(t, int64(1), srv.messagesDelivered.Load(), "messagesDelivered must increment on batch delivery")
	assert.Equal(t, int64(len(body)), srv.bytesSent.Load(), "bytesSent must increment by body size on batch delivery")
}
