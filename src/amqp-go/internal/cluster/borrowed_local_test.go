package cluster

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	"github.com/maxpert/amqp-go/internal/clusterqueue"
	"github.com/maxpert/amqp-go/internal/clusterraft"
	"github.com/stretchr/testify/require"
)

// A follower answers a borrowed-body read from its own replica: the leader
// captures nothing, the encoder runs off Group.mu, and the read needs no
// quorum, so it still works after the leader is gone.
func TestReadBorrowedBodiesLocalServesFollowerWithoutFence(t *testing.T) {
	c, probes := probeCluster(t)
	leaderIndex := c.leader()
	followerIndex := 1 - leaderIndex
	follower := c.nodes[followerIndex]
	request := borrowedRequest(t)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	body, err := follower.ReadBorrowedBodiesLocal(ctx, 1, request)
	require.NoError(t, err)
	require.Equal(t, append([]byte("served:"), request...), body)
	require.EqualValues(t, 1, probes[followerIndex].captures.Load(), "the follower captures from its own replica")
	require.Zero(t, probes[leaderIndex].captures.Load(), "the leader is not asked")
	require.True(t, probes[followerIndex].offLock.Load(), "the encoder must run without Group.mu")
	require.Zero(t, probes[0].queries.Load()+probes[1].queries.Load(), "a borrowed read never takes the Query path")

	c.stop(leaderIndex)
	short, stop := context.WithTimeout(context.Background(), 600*time.Millisecond)
	defer stop()
	_, err = follower.QueryShard(short, 1, request)
	require.Error(t, err, "the fenced read has no quorum")
	body, err = follower.ReadBorrowedBodiesLocal(ctx, 1, request)
	require.NoError(t, err, "the local read needs no quorum")
	require.Equal(t, append([]byte("served:"), request...), body)
}

// The real machine: an item the replica doesn't hold is not found, which a
// caller must treat as lag, not loss.
func TestReadBorrowedBodiesLocalServesRealMachine(t *testing.T) {
	c := newQueueCluster(t, 2, 2, 256<<20)
	for i := range c.nodes {
		c.start(i)
	}
	c.leader()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	for _, n := range c.nodes {
		reply, err := n.ReadBorrowedBodiesLocal(ctx, 1, borrowedRequest(t))
		require.NoError(t, err)
		bodies, err := clusterqueue.DecodeBorrowedBodies(reply, 1)
		require.NoError(t, err)
		require.Len(t, bodies, 1)
		require.False(t, bodies[0].Found)
	}
}

func TestReadBorrowedBodiesLocalRefusals(t *testing.T) {
	c, _ := probeCluster(t)
	n := c.nodes[c.leader()]
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	request := borrowedRequest(t)

	for _, shard := range []uint64{0, catalogID, 99} {
		_, err := n.ReadBorrowedBodiesLocal(ctx, shard, request)
		require.ErrorIs(t, err, errInvalidRead, "shard %d", shard)
	}
	_, err := n.ReadBorrowedBodiesLocal(ctx, 1, []byte("plain query"))
	require.ErrorIs(t, err, errInvalidRead, "only a borrowed-body request is served")

	n.groupsMu.Lock()
	group := n.groups[1]
	delete(n.groups, 1)
	n.groupsMu.Unlock()
	_, err = n.ReadBorrowedBodiesLocal(ctx, 1, request)
	require.ErrorIs(t, err, ErrUnavailable, "a node with no replica of the shard")
	n.groupsMu.Lock()
	n.groups[1] = group
	n.groupsMu.Unlock()

	other := c.nodes[1-c.leader()]
	c.stop(1 - c.leader())
	_, err = other.ReadBorrowedBodiesLocal(ctx, 1, request)
	require.ErrorIs(t, err, ErrUnavailable, "a closed node")
}

// A machine without the capture refuses the read instead of misreading it.
func TestReadBorrowedBodiesLocalNeverFallsBackToQuery(t *testing.T) {
	c := newQueueCluster(t, 2, 2, 256<<20)
	var queries atomic.Int32
	for i := range c.cfgs {
		c.cfgs[i].NewMachine = func(uint64) clusterraft.Machine {
			return queryOnlyMachine{Machine: queueMachine{&clusterqueue.Machine{}}, queries: &queries}
		}
		c.start(i)
	}
	leader := c.nodes[c.leader()]
	openQueueSession(t, leader, "settle")
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	_, err := leader.ReadBorrowedBodiesLocal(ctx, 1, borrowedRequest(t))
	require.ErrorIs(t, err, errInvalidRead)
	require.Zero(t, queries.Load())
}
