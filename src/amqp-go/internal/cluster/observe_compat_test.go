package cluster

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"sync/atomic"
	"testing"
	"time"

	"github.com/maxpert/amqp-go/internal/clusterraft"
	"github.com/maxpert/amqp-go/internal/clusterwire"
	"github.com/stretchr/testify/require"
)

func TestSubmitEachShardParallelOrderingBoundedConcurrencyAndCancellation(t *testing.T) {
	t.Parallel()

	t.Run("deterministic shard order with bounded concurrency", func(t *testing.T) {
		const totalShards uint64 = 64
		var inFlight, peak atomic.Int32
		replies, err := submitEachShard(context.Background(), totalShards, func(_ context.Context, id uint64) ([]byte, error) {
			cur := inFlight.Add(1)
			for {
				prev := peak.Load()
				if cur <= prev || peak.CompareAndSwap(prev, cur) {
					break
				}
			}
			// Vary latency inversely with shard ID so later shards finish earlier.
			time.Sleep(time.Duration(4-(id%4)) * time.Millisecond)
			inFlight.Add(-1)
			return []byte(fmt.Sprintf("shard-%d", id)), nil
		})
		require.NoError(t, err)
		require.Len(t, replies, int(totalShards))
		for id := uint64(1); id <= totalShards; id++ {
			require.Equal(t, fmt.Sprintf("shard-%d", id), string(replies[id-1]))
		}
		require.Greater(t, peak.Load(), int32(1), "submitEachShard must execute shards concurrently")
		require.LessOrEqual(t, peak.Load(), int32(maxSubmitShardWorkers), "submitEachShard must bound worker concurrency")
	})

	t.Run("error cancels sibling workers", func(t *testing.T) {
		sentinel := errors.New("shard 3 failed")
		var cancelled atomic.Int32
		_, err := submitEachShard(context.Background(), 32, func(ctx context.Context, id uint64) ([]byte, error) {
			if id == 3 {
				return nil, sentinel
			}
			<-ctx.Done()
			cancelled.Add(1)
			return nil, ctx.Err()
		})
		require.ErrorIs(t, err, sentinel)
		require.Greater(t, cancelled.Load(), int32(0), "sibling workers must observe cancellation on error")
	})

	t.Run("caller context cancellation", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		started := make(chan struct{}, 32)
		done := make(chan error, 1)
		go func() {
			_, err := submitEachShard(ctx, 32, func(ctx context.Context, _ uint64) ([]byte, error) {
				started <- struct{}{}
				<-ctx.Done()
				return nil, ctx.Err()
			})
			done <- err
		}()
		<-started
		cancel()
		select {
		case err := <-done:
			require.ErrorIs(t, err, context.Canceled)
		case <-time.After(2 * time.Second):
			t.Fatal("submitEachShard did not return promptly after context cancellation")
		}
	})
}

func TestNodeProtocolRangeAndNNMinusOneAcceptance(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	address := listener.Addr().String()
	require.NoError(t, listener.Close())

	cfg := Config{
		ClusterID:          "compat-proto-node",
		Peer:               Peer{ID: 1, Address: address},
		Seeds:              []Peer{{ID: 1, Address: address}},
		Listen:             address,
		Directory:          t.TempDir(),
		Shards:             2,
		AllowInsecure:      true,
		Token:              base64.RawURLEncoding.EncodeToString(bytes.Repeat([]byte{5}, 32)),
		MinProtocolVersion: peerProtocolBase,
		MaxProtocolVersion: peerProtocolBase + 1,
		NewMachine:         func(uint64) clusterraft.Machine { return &testMachine{} },
	}
	require.NoError(t, Initialize(cfg))
	node, err := Open(cfg)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, node.Close()) })

	require.Equal(t, ProtocolRange{
		Current: peerProtocolBase,
		Min:     peerProtocolBase,
		Max:     peerProtocolBase + 1,
	}, node.ProtocolRange())

	// Peer on N+1 authenticates and can query /status cleanly.
	clientNPlus1, err := clusterwire.NewClient(clusterwire.Config{
		ClusterID:       cfg.ClusterID,
		Token:           cfg.Token,
		AllowInsecure:   true,
		ProtocolVersion: peerProtocolBase + 1,
	})
	require.NoError(t, err)
	t.Cleanup(clientNPlus1.Close)
	raw, err := clientNPlus1.Status(t.Context(), address)
	require.NoError(t, err)
	var pv PeerVersion
	require.NoError(t, json.Unmarshal(raw, &pv))
	require.Equal(t, uint64(1), pv.NodeID)
	require.Equal(t, node.ProtocolRange(), pv.Protocol)
	require.Equal(t, DrainStateActive, pv.DrainState)

	// Peer on N-1 (outside [N, N+1]) is rejected with 401.
	clientNMinus1, err := clusterwire.NewClient(clusterwire.Config{
		ClusterID:       cfg.ClusterID,
		Token:           cfg.Token,
		AllowInsecure:   true,
		ProtocolVersion: peerProtocolBase - 1,
	})
	require.NoError(t, err)
	t.Cleanup(clientNMinus1.Close)
	_, err = clientNMinus1.Status(t.Context(), address)
	require.ErrorContains(t, err, "HTTP status 401")
}

func TestObserveLivePeersDrainStateAndUnreachableTimeout(t *testing.T) {
	// Start a real peer 1 and peer 2, plus reserve an unreachable address for peer 3
	// (a blackholed TCP listener that accepts connections and never replies).
	allocAddr := func() string {
		ln, err := net.Listen("tcp", "127.0.0.1:0")
		require.NoError(t, err)
		addr := ln.Addr().String()
		require.NoError(t, ln.Close())
		return addr
	}
	addr1 := allocAddr()
	addr2 := allocAddr()

	blackholeLn, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	t.Cleanup(func() { _ = blackholeLn.Close() })
	go func() {
		for {
			conn, err := blackholeLn.Accept()
			if err != nil {
				return
			}
			// Hold connection open without responding until test ends.
			t.Cleanup(func() { _ = conn.Close() })
		}
	}()
	addr3 := blackholeLn.Addr().String()

	token := base64.RawURLEncoding.EncodeToString(bytes.Repeat([]byte{9}, 32))
	openSingle := func(id uint64, addr string) *Node {
		cfg := Config{
			ClusterID:     "observe-fanout",
			Peer:          Peer{ID: id, Address: addr},
			Seeds:         []Peer{{ID: id, Address: addr}},
			Listen:        addr,
			Directory:     t.TempDir(),
			Shards:        1,
			AllowInsecure: true,
			Token:         token,
			NewMachine:    func(uint64) clusterraft.Machine { return &testMachine{} },
		}
		require.NoError(t, Initialize(cfg))
		n, err := Open(cfg)
		require.NoError(t, err)
		t.Cleanup(func() { require.NoError(t, n.Close()) })
		return n
	}

	node1 := openSingle(1, addr1)
	node2 := openSingle(2, addr2)
	// Drain node2 as ActionDrainForUpgrade does: commit DrainNode, then set the
	// local state. A view install that does not mark the node draining resets
	// the local state, so the committed mark is what keeps it.
	_, err = node2.catalogWriteChecked(t.Context(), catalogCommand{DrainNode: 2})
	require.NoError(t, err)
	node2.SetDrainState(DrainStateDraining)

	// Enroll live peer 2 (draining) and blackholed peer 3 in node1's catalog
	// the way a joining node does: a committed Join. node1's view is then its
	// committed catalog, which a leader's later catalog writes (reconcile
	// reports) only extend. Peer 2 stays its own cluster: it has no route to
	// node1 and refuses node1's Raft traffic, so only its live status is seen.
	for i, peer := range []Peer{{ID: 2, Address: addr2}, {ID: 3, Address: addr3}} {
		nonce := fmt.Sprintf("%032x", i+1)
		_, err := node1.catalogWriteChecked(t.Context(), catalogCommand{Join: &peer, Nonce: nonce})
		require.NoError(t, err)
	}
	require.Equal(t, []Peer{{ID: 1, Address: addr1}, {ID: 2, Address: addr2}, {ID: 3, Address: addr3}},
		node1.catalog.view().Nodes, "the observed membership must be node1's committed catalog")

	start := time.Now()
	status, err := node1.Observe(t.Context())
	elapsed := time.Since(start)
	require.NoError(t, err)
	require.Less(t, elapsed, 2*time.Second, "Observe must bound per-peer timeout so unreachable peers do not block")
	require.Len(t, status.Nodes, 3)

	// Peer 1 (local): running.
	require.Equal(t, "1", status.Nodes[0].ID)
	require.Equal(t, "running", status.Nodes[0].State)
	require.NotNil(t, status.Nodes[0].Ready)
	require.Contains(t, status.Nodes[0].Detail, fmt.Sprintf("protocol=%d", peerProtocolBase))

	// Peer 2 (live remote, draining): draining with protocol detail.
	require.Equal(t, "2", status.Nodes[1].ID)
	require.Equal(t, "draining", status.Nodes[1].State)
	require.NotNil(t, status.Nodes[1].Ready)
	require.Contains(t, status.Nodes[1].Detail, "drain=draining")

	// Peer 3 (blackholed remote): unreachable.
	require.Equal(t, "3", status.Nodes[2].ID)
	require.Equal(t, "unreachable", status.Nodes[2].State)
	require.Nil(t, status.Nodes[2].Ready)

	// Structured ObservePeers helper exposes typed PeerVersion/ProtocolRange/DrainState.
	obs := node1.ObservePeers(t.Context())
	require.Len(t, obs, 3)
	require.True(t, obs[0].Reachable)
	require.Equal(t, DrainStateActive, obs[0].Version.DrainState)
	require.True(t, obs[1].Reachable)
	require.Equal(t, DrainStateDraining, obs[1].Version.DrainState)
	require.Equal(t, node2.ProtocolRange(), obs[1].Version.Protocol)
	require.False(t, obs[2].Reachable)
	require.Error(t, obs[2].Err)
}
