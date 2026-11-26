package cluster

import (
	"context"
	"encoding/base64"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/maxpert/amqp-go/internal/clusterraft"
	"github.com/maxpert/amqp-go/internal/clusterwire"
	"github.com/stretchr/testify/require"
)

func shardRouteConfig(name string) clusterwire.Config {
	return clusterwire.Config{
		ClusterID: name, Listen: "127.0.0.1:0", Timeout: time.Second,
		Token: base64.RawURLEncoding.EncodeToString(make([]byte, 32)), AllowInsecure: true,
	}
}

func startShardPeer(t *testing.T, cfg clusterwire.Config, command, read routingPeer) string {
	t.Helper()
	server, err := clusterwire.NewServer(cfg, readRoutingPeer{routingPeer: command, read: read})
	require.NoError(t, err)
	require.NoError(t, server.Start())
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		require.NoError(t, server.Close(ctx))
	})
	return server.Addr().String()
}

func shardRouteNode(t *testing.T, cfg clusterwire.Config, shards uint64, peers ...Peer) *Node {
	t.Helper()
	client, err := clusterwire.NewClient(cfg)
	require.NoError(t, err)
	t.Cleanup(client.Close)
	voters := make([]uint64, len(peers))
	for i, p := range peers {
		voters[i] = p.ID
	}
	node := &Node{client: client, routes: make(map[uint64]uint64)}
	node.cfg.Shards = shards
	node.current.Store(&view{Nodes: peers, Placements: []placement{{Group: 1, Voters: voters}}})
	return node
}

// SubmitShard and QueryShard take a caller-computed shard, so they refuse ids
// that are not data shards before any peer sees the request.
func TestShardRouteRejectsInvalidGroups(t *testing.T) {
	cfg := shardRouteConfig("shard-route-invalid")
	var calls atomic.Int32
	peer := func() ([]byte, error) {
		calls.Add(1)
		return encodeReply(reply{body: []byte("x")}), nil
	}
	addr := startShardPeer(t, cfg, peer, peer)
	node := shardRouteNode(t, cfg, 2, Peer{ID: 1, Address: addr})
	for _, id := range []uint64{0, 3, catalogID} {
		_, err := node.SubmitShard(context.Background(), id, []byte("cmd"))
		require.Error(t, err, "submit %d", id)
		require.False(t, errors.Is(err, ErrUnavailable), "an invalid id is a caller bug, not a retryable refusal")
		_, err = node.QueryShard(context.Background(), id, []byte("read"))
		require.Error(t, err, "query %d", id)
		require.False(t, errors.Is(err, ErrUnavailable))
	}
	require.Zero(t, calls.Load(), "no peer may see a request for an invalid shard")
}

func TestShardRouteReachesRemoteLeaderAndFollowsRedirect(t *testing.T) {
	cfg := shardRouteConfig("shard-route-redirect")
	var staleCommands, staleReads, leaderCommands, leaderReads atomic.Int32
	leader := startShardPeer(t, cfg,
		func() ([]byte, error) {
			leaderCommands.Add(1)
			return encodeReply(reply{body: []byte("committed")}), nil
		},
		func() ([]byte, error) { leaderReads.Add(1); return encodeReply(reply{body: []byte("fenced")}), nil })
	stale := startShardPeer(t, cfg,
		func() ([]byte, error) {
			staleCommands.Add(1)
			return encodeReply(reply{code: redirect, leader: 2}), nil
		},
		func() ([]byte, error) { staleReads.Add(1); return encodeReply(reply{code: redirect, leader: 2}), nil })
	node := shardRouteNode(t, cfg, 1, Peer{ID: 1, Address: stale}, Peer{ID: 2, Address: leader})

	body, err := node.SubmitShard(context.Background(), 1, []byte("cmd"))
	require.NoError(t, err)
	require.Equal(t, "committed", string(body))
	require.EqualValues(t, 1, staleCommands.Load())
	require.EqualValues(t, 1, leaderCommands.Load())
	require.Equal(t, uint64(2), node.routes[1], "the redirect target is remembered")

	body, err = node.QueryShard(context.Background(), 1, []byte("read"))
	require.NoError(t, err)
	require.Equal(t, "fenced", string(body))
	require.EqualValues(t, 1, leaderReads.Load())
	require.Zero(t, staleReads.Load(), "a remembered leader gets the read first")
	require.EqualValues(t, 1, leaderCommands.Load(), "a read never submits a command")
}

// TestSubmitShardKeepsQuotaPressure checks that a remote leader's pressure
// refusal survives the shard-addressed route, because the dead-letter worker
// backs off only on ErrQuotaPressure.
func TestSubmitShardKeepsQuotaPressure(t *testing.T) {
	for _, tc := range []struct {
		name     string
		code     byte
		pressure bool
	}{
		{"quota pressure", quotaPressure, true},
		{"plain busy", busy, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := shardRouteConfig("shard-route-pressure")
			addr := startShardPeer(t, cfg,
				func() ([]byte, error) { return encodeReply(reply{code: tc.code}), nil }, nil)
			node := shardRouteNode(t, cfg, 1, Peer{ID: 1, Address: addr})
			start := time.Now()
			_, err := node.SubmitShard(context.Background(), 1, []byte("command"))
			require.ErrorIs(t, err, ErrUnavailable)
			require.ErrorIs(t, err, clusterraft.ErrBusy)
			require.Equal(t, tc.pressure, errors.Is(err, clusterraft.ErrQuotaPressure))
			require.Less(t, time.Since(start), 30*time.Millisecond, "a refusal returns at once")
		})
	}
}
