package server

import (
	"slices"
	"testing"

	"github.com/maxpert/amqp-go/internal/cluster"
	"github.com/maxpert/amqp-go/internal/clusterqueue"
	"github.com/maxpert/amqp-go/internal/clusterraft"
	"github.com/stretchr/testify/require"
)

// openQueueListNode is a real local node with several data shards, so a
// listing that proposed would append to each of them.
func openQueueListNode(t *testing.T) *cluster.Node {
	t.Helper()
	node, err := cluster.OpenLocal(cluster.Config{
		Directory: t.TempDir(), Shards: 4,
		NewMachine: func(uint64) clusterraft.Machine { return NewClusterMachine() },
	})
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, node.Close()) })
	return node
}

func appliedQueueEntries(t *testing.T, node *cluster.Node) [clusterqueue.QueueKindSlots]uint64 {
	t.Helper()
	telemetry, ok := node.Telemetry()
	require.True(t, ok)
	return telemetry.Queue.AppliedEntries
}

// GetQueues is a fenced read, as RabbitMQ lists queues without a consensus
// write: listing appends no entry to any shard and returns every queue.
func TestClusterGetQueuesAppendsNoEntry(t *testing.T) {
	node := openQueueListNode(t)
	b := NewClusterBroker(node)
	names := []string{"list.a", "list.b", "list.c", "list.d", "list.e"}
	for _, name := range names {
		_, err := b.DeclareQueue(name, true, false, false, nil)
		require.NoError(t, err)
	}
	before := appliedQueueEntries(t, node)
	queues := b.GetQueues()
	count, err := b.clusterQueueCount()
	require.NoError(t, err)
	require.Equal(t, before, appliedQueueEntries(t, node), "listing queues must not append to any shard's log")
	got := make([]string, 0, len(queues))
	for name := range queues {
		got = append(got, name)
	}
	slices.Sort(got)
	require.Equal(t, names, got)
	require.Equal(t, len(names), count)
}

// The statistics poll lists from the node's own replicas: the names match the
// fenced listing and no shard applies anything.
func TestClusterLocalQueueNamesReadReplicas(t *testing.T) {
	node := openQueueListNode(t)
	b := NewClusterBroker(node)
	names := []string{"local.a", "local.b", "local.c"}
	for _, name := range names {
		_, err := b.DeclareQueue(name, true, false, false, nil)
		require.NoError(t, err)
	}
	before := appliedQueueEntries(t, node)
	got := b.LocalQueueNames()
	require.Equal(t, before, appliedQueueEntries(t, node))
	slices.Sort(got)
	require.Equal(t, names, got)
}
