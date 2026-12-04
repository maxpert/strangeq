package server

import (
	"testing"
	"testing/synctest"
	"time"

	"github.com/maxpert/amqp-go/config"
	"github.com/stretchr/testify/require"
)

// TestWire_Teardown_JoinsAllGoroutinesBeforeCleanup checks that, when a connection with a running
// consumer dies abruptly, EVERY per-connection goroutine must have exited before cleanupConnection
// runs (teardown must join the heartbeat sender and the delivery loop, or they race
// UnregisterConsumer and its requeue).
func TestWire_Teardown_JoinsAllGoroutinesBeforeCleanup(t *testing.T) {
	liveCh := make(chan int32, 32)
	_, addr := startWireServer(t, nil, func(s *Server) {
		s.onConnTornDown = func(rt *connRuntime) {
			liveCh <- rt.liveGoroutines.Load()
		}
	})

	for i := 0; i < 20; i++ {
		r := dialRaw(t, addr)
		r.handshake("guest", "guest", 0, 0)
		r.openChannel(1)
		r.declareQueue(1, "td-q")
		r.consume(1, "td-q", "c1")
		// Abrupt close: no close handshake, the reader hits EOF with the
		// delivery loop and forwarders still live.
		require.NoError(t, r.c.Close())

		select {
		case v := <-liveCh:
			require.Equal(t, int32(0), v, "all per-connection goroutines must be joined before cleanup (iter %d)", i)
		case <-time.After(2 * time.Second):
			t.Fatalf("onConnTornDown not called within 2s (iter %d)", i)
		}
	}
}

// TestWire_Teardown_HeartbeatGoroutineExitsOnDone checks that, with heartbeats enabled, the
// heartbeat sender must exit on conn.Done at teardown, it must not linger until its next tick (the old
// sender selected only on its own done channel, which only it could close). It runs in a synctest
// bubble over a pipe: a sender that waited for its tick would advance the bubble's clock to it.
func TestWire_Teardown_HeartbeatGoroutineExitsOnDone(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		liveCh := make(chan int32, 1)
		srv := pipeServer(t, NewClusterBroker(&localClusterMachine{}), func(cfg *config.AMQPConfig) {
			cfg.Network.HeartbeatIntervalMS = 2000
		})
		srv.onConnTornDown = func(rt *connRuntime) {
			liveCh <- rt.liveGoroutines.Load()
		}

		conn := dialPipeAMQP(t, srv, 2*time.Second)
		start := time.Now()
		require.NoError(t, conn.Close())
		require.Equal(t, int32(0), <-liveCh)
		require.Less(t, time.Since(start), time.Second,
			"teardown must not wait for the heartbeat tick (1s at hb=2s)")
	})
}
