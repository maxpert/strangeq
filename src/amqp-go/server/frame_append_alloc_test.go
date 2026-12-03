package server

import (
	"testing"

	"github.com/maxpert/amqp-go/protocol"
	"github.com/maxpert/amqp-go/transaction"
	"github.com/stretchr/testify/require"
)

func allocPinMessage() *protocol.Message {
	return &protocol.Message{
		Body: make([]byte, 1024), Exchange: "orders", RoutingKey: "orders.created",
		ContentType: "application/octet-stream", DeliveryMode: 2,
	}
}

// A delivery's method and content-header frames are appended to the
// connection's write buffer in place: a buffer with room allocates nothing.
func TestDeliveryFramesAllocateNothingInABufferWithRoom(t *testing.T) {
	if raceEnabled {
		t.Skip("allocation counts include the race runtime's")
	}
	srv := makeTestServer()
	msg := allocPinMessage()
	buf := make([]byte, 0, 4096)
	allocs := testing.AllocsPerRun(1000, func() {
		buf = buf[:0]
		require.NoError(t, srv.serializeDeliveryInto(&buf, 1, "amq.ctag-alloc-pin", 7, false,
			msg.Exchange, msg.RoutingKey, msg, uint32(srv.Config.Server.MaxFrameSize)))
	})
	require.Zero(t, allocs, "allocations of a 1 KiB delivery's frames")
}

// A cluster publish's envelope is one allocation: its content header is
// written into it, not built apart and copied.
func TestClusterEnvelopeIsOneAllocation(t *testing.T) {
	if raceEnabled {
		t.Skip("allocation counts include the race runtime's")
	}
	msg := allocPinMessage()
	allocs := testing.AllocsPerRun(1000, func() {
		_, err := encodeClusterMessageHeader(msg)
		require.NoError(t, err)
	})
	require.Equal(t, float64(1), allocs, "allocations of a cluster envelope")
}

// The publish and settlement paths ask whether a channel is transactional on
// every frame. Asking makes no connection view, and the answer stays scoped to
// the connection: AMQP numbers channels per connection.
func TestTransactionalCheckIsScopedAndMakesNoView(t *testing.T) {
	srv := makeTestServer()
	tm := transaction.NewTransactionManager()
	srv.TransactionManager = tm
	inTx, other := protocol.NewConnection(nil), protocol.NewConnection(nil)
	inTx.ID, other.ID = "conn-tx", "conn-other"
	require.NoError(t, tm.SelectForConnection(inTx.ID, 1))
	require.True(t, srv.transactional(inTx, 1))
	require.False(t, srv.transactional(other, 1), "channel 1 of another connection")
	require.False(t, srv.transactional(inTx, 2))
	if raceEnabled {
		return
	}
	require.Zero(t, testing.AllocsPerRun(1000, func() { srv.transactional(inTx, 1) }), "allocations of a tx check")
}
