package server

import (
	"testing"
	"time"

	"github.com/maxpert/amqp-go/interfaces"
	"github.com/maxpert/amqp-go/internal/cluster"
	"github.com/maxpert/amqp-go/internal/clusterraft"
	"github.com/stretchr/testify/require"
)

// A standalone node that stops without closing its connections (a crash, as
// far as its queues can tell) reopens without the exclusive and non-durable
// queues, and with its durable ones. RabbitMQ deletes them at boot:
// rabbit_khepri.erl init/1 -> rabbit_amqqueue:delete_transient_queues_on_node/1,
// whose filter takes non-durable classic queues and dead exclusive ones
// (is_dead_exclusive/1).
func TestStandaloneReopenDeletesExclusiveAndTransientQueues(t *testing.T) {
	dir := t.TempDir()
	open := func() (*cluster.Node, *ClusterBroker) {
		t.Helper()
		node, err := cluster.OpenLocal(cluster.Config{Directory: dir, Shards: 2, RecoverStandaloneMessages: true,
			NewMachine: func(uint64) clusterraft.Machine { return NewClusterMachine() }})
		require.NoError(t, err)
		require.Eventually(t, func() bool { return node.Ready() == nil }, 10*time.Second, 10*time.Millisecond)
		b := NewClusterBroker(node)
		b.setPermitTransientNonexclQueues(true)
		return node, b
	}
	node, b := open()
	_, _, _, err := b.DeclareQueueWithOwner("exclusive-durable", true, false, true, nil, "conn-1")
	require.NoError(t, err)
	_, err = b.DeclareQueue("transient", false, false, false, nil)
	require.NoError(t, err)
	_, err = b.DeclareQueue("durable", true, false, false, nil)
	require.NoError(t, err)
	require.NoError(t, node.Close())

	node, b = open()
	t.Cleanup(func() { _ = node.Close() })
	for _, name := range []string{"exclusive-durable", "transient"} {
		_, _, _, err := b.QueueDeclarePassiveWithCounts(name)
		require.ErrorIs(t, err, interfaces.ErrQueueNotFound, "%s is deleted when the node reopens", name)
	}
	_, _, _, err = b.QueueDeclarePassiveWithCounts("durable")
	require.NoError(t, err, "the durable queue survives")
}
