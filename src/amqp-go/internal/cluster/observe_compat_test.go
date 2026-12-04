package cluster

import (
	"bufio"
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/maxpert/amqp-go/internal/clusteradmin"
	"github.com/maxpert/amqp-go/internal/clusterraft"
	"github.com/maxpert/amqp-go/internal/clusterwire"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestSubmitEachShardParallelOrderingBoundedConcurrencyAndCancellation(t *testing.T) {
	t.Parallel()

	t.Run("deterministic shard order with bounded concurrency", func(t *testing.T) {
		const totalShards uint64 = 64
		var inFlight, peak atomic.Int32
		// The first maxSubmitShardWorkers shards hold until all of them are in
		// flight at once, then finish in reverse ID order: shard i waits for
		// shard i+1, so later shards finish earlier.
		full := make(chan struct{})
		var fullOnce sync.Once
		finished := make([]chan struct{}, maxSubmitShardWorkers+2)
		for i := range finished {
			finished[i] = make(chan struct{})
		}
		hold := func(ch <-chan struct{}, what string) {
			select {
			case <-ch:
			case <-time.After(10 * time.Second):
				t.Error(what)
			}
		}
		replies, err := submitEachShard(context.Background(), totalShards, func(_ context.Context, id uint64) ([]byte, error) {
			cur := inFlight.Add(1)
			for {
				prev := peak.Load()
				if cur <= prev || peak.CompareAndSwap(prev, cur) {
					break
				}
			}
			if cur == maxSubmitShardWorkers {
				fullOnce.Do(func() { close(full) })
			}
			if id <= maxSubmitShardWorkers {
				hold(full, "the first shards never ran all at once")
				if id < maxSubmitShardWorkers {
					hold(finished[id+1], "a later shard never finished")
				}
			}
			inFlight.Add(-1)
			if id <= maxSubmitShardWorkers {
				close(finished[id])
			}
			return []byte(fmt.Sprintf("shard-%d", id)), nil
		})
		require.NoError(t, err)
		require.Len(t, replies, int(totalShards))
		for id := uint64(1); id <= totalShards; id++ {
			require.Equal(t, fmt.Sprintf("shard-%d", id), string(replies[id-1]))
		}
		require.Equal(t, int32(maxSubmitShardWorkers), peak.Load(), "submitEachShard runs maxSubmitShardWorkers shards at once and no more")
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
		case <-time.After(10 * time.Second): // a hang guard: only the cancellation ends the workers
			t.Fatal("submitEachShard did not return after context cancellation")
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
	// asked receives once per status request the blackhole has read, whatever
	// connection carried it: a pooled connection reused for a later query
	// brings no new accept, and node1's other traffic to the peer (a watch)
	// is not a status query.
	asked := make(chan struct{}, 16)
	go func() {
		for {
			conn, err := blackholeLn.Accept()
			if err != nil {
				return
			}
			// Hold connection open without responding until test ends.
			t.Cleanup(func() { _ = conn.Close() })
			go func() {
				req, err := http.ReadRequest(bufio.NewReader(conn))
				if err == nil && strings.HasSuffix(req.URL.Path, "/status") {
					asked <- struct{}{}
				}
			}()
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

	// Only the per-peer bound ends a query to the blackholed peer: it fires
	// once the blackhole holds the query's request, and never for the live
	// peer. Without the bound the query would wait out the client's own
	// request timeout and fail with that instead.
	node1.observeDeadline = func(ctx context.Context, peer Peer) (context.Context, context.CancelFunc) {
		ctx, cancel := context.WithCancel(ctx)
		if peer.ID == 3 {
			go func() {
				select {
				case <-asked:
					cancel()
				case <-ctx.Done():
				}
			}()
		}
		return ctx, cancel
	}
	observed := make(chan clusteradmin.Status, 1)
	go func() {
		status, err := node1.Observe(t.Context())
		assert.NoError(t, err)
		observed <- status
	}()
	var status clusteradmin.Status
	select {
	case status = <-observed:
	case <-time.After(10 * time.Second):
		t.Fatal("Observe waited on the unreachable peer")
	}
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
	require.ErrorIs(t, obs[2].Err, context.Canceled, "the per-peer bound ended the query")
}
