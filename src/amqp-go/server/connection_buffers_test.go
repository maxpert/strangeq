package server

import (
	"testing"

	"github.com/maxpert/amqp-go/protocol"
	"github.com/stretchr/testify/require"
)

// Connections past protocol.FullBufferConnections get the compact queues; the
// ones before keep the full sizes.
func TestHandleConnectionSizesBuffersByLiveConnections(t *testing.T) {
	srv, _ := startWireServer(t, nil, nil)
	total := protocol.FullBufferConnections + 2
	for i := 0; i < total; i++ {
		c := dialRawPipe(t, srv)
		c.handshake("guest", "guest", 4, 0)
	}

	srv.Mutex.RLock()
	defer srv.Mutex.RUnlock()
	require.Len(t, srv.Connections, total)
	full, compact := 0, 0
	for _, conn := range srv.Connections {
		switch cap(conn.FrameQueue) {
		case protocol.DefaultFrameQueueSlots:
			full++
			require.Equal(t, protocol.DefaultAckQueueSlots, cap(conn.AckQueue))
		case protocol.CompactFrameQueueSlots:
			compact++
			require.Equal(t, protocol.CompactAckQueueSlots, cap(conn.AckQueue))
		default:
			t.Fatalf("unexpected frame queue cap %d", cap(conn.FrameQueue))
		}
	}
	require.Equal(t, protocol.FullBufferConnections, full)
	require.Equal(t, 2, compact)
}
