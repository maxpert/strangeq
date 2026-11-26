package clusterwire

import (
	"context"
	"net"
	"net/http"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"go.etcd.io/raft/v3/raftpb"
)

// TestRaftClientReusesConnectionsUnderLaneConcurrency drives 16 concurrent
// senders, more than the idle cap of 8. A surplus connection that was closed
// after its request and dialed again would cost thousands of new connections
// per second on a busy cluster, so surplus connections must be reused.
func TestRaftClientReusesConnectionsUnderLaneConcurrency(t *testing.T) {
	t.Parallel()
	const senders, warmup, rounds = 16, 64, 125
	client, address := startPeer(t, Config{
		Listen: "127.0.0.1:0", ClusterID: testCluster, Token: token(7), AllowInsecure: true,
	}, handlerFunc{
		raft: func(context.Context, uint64, []*raftpb.Message) error {
			time.Sleep(time.Millisecond)
			return nil
		},
	})
	var dials atomic.Int64
	transport := client.raft.Transport.(*http.Transport)
	dial := transport.DialContext
	transport.DialContext = func(ctx context.Context, network, addr string) (net.Conn, error) {
		dials.Add(1)
		return dial(ctx, network, addr)
	}
	msg := []*raftpb.Message{{Type: raftpb.MsgHeartbeat.Enum(), From: new(uint64(1)), To: new(uint64(2))}}
	// Every round fires all senders together, so all connections go idle at
	// once and any idle cap below the sender count closes the surplus.
	run := func(rounds int) {
		for range rounds {
			var wg sync.WaitGroup
			for g := range senders {
				wg.Add(1)
				go func() {
					defer wg.Done()
					if err := client.Raft(context.Background(), address, uint64(g+1), msg); err != nil {
						t.Error(err)
					}
				}()
			}
			wg.Wait()
		}
	}
	run(warmup / senders)
	dials.Store(0)
	run(rounds)
	requests := int64(senders * rounds)
	if per1000 := dials.Load() * 1000 / requests; per1000 > 16 {
		t.Fatalf("%d new connections for %d requests (%d per 1,000), want <= 16", dials.Load(), requests, per1000)
	}
}
