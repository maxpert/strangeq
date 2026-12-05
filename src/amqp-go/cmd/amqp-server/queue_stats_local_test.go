package main

import (
	"testing"

	"github.com/maxpert/amqp-go/internal/cluster"
	"github.com/maxpert/amqp-go/internal/clusterqueue"
	"github.com/maxpert/amqp-go/internal/clusterraft"
	"github.com/maxpert/amqp-go/protocol"
	"github.com/maxpert/amqp-go/server"
	"github.com/stretchr/testify/require"
)

// localOnlyLister offers the node-local listing; GetQueues fails the test.
type localOnlyLister struct {
	fakeQueueLister
	t     *testing.T
	calls *int
}

func (l localOnlyLister) LocalQueueNames() []string {
	*l.calls++
	return []string{"a", "b"}
}

func (l localOnlyLister) GetQueues() map[string]*protocol.Queue {
	l.t.Fatal("the stats poll must list from the local seam, not GetQueues")
	return nil
}

// A poll lists the queues once, from the node-local seam when the broker has it.
func TestQueueStatsListOnceFromTheLocalSeam(t *testing.T) {
	var calls int
	stats := queueStatsFrom(localOnlyLister{t: t, calls: &calls})
	require.Equal(t, 1, calls)
	require.Len(t, stats, 2)
	require.Equal(t, "a", stats[0].Name)
	require.Equal(t, "b", stats[1].Name)
}

// The poll the server wires (brokerQueueStats over the cluster broker) proposes
// no queue listing on any shard. Its per-queue depth reads still go through the
// queue machine (two DescribeQueue entries per queue), which also expire TTL
// heads until a per-queue expiry timer replaces that side effect.
func TestQueueStatsPollOverClusterBrokerProposesNoListing(t *testing.T) {
	const shards = 4
	node, err := cluster.OpenLocal(cluster.Config{
		Directory: t.TempDir(), Shards: shards,
		NewMachine: func(uint64) clusterraft.Machine { return server.NewClusterMachine() },
	})
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, node.Close()) })
	b := server.NewClusterBroker(node)
	_, err = b.DeclareQueue("polled", true, false, false, nil)
	require.NoError(t, err)
	applied := func() [clusterqueue.QueueKindSlots]uint64 {
		telemetry, ok := node.Telemetry()
		require.True(t, ok)
		return telemetry.Queue.AppliedEntries
	}
	before := applied()
	stats := brokerQueueStats{b: b}.QueueStats()
	after := applied()
	require.Len(t, stats, 1)
	require.Equal(t, "polled", stats[0].Name)
	require.Zero(t, after[clusterqueue.ListQueues]-before[clusterqueue.ListQueues], "one poll must not propose ListQueues")
	require.Equal(t, uint64(2), after[clusterqueue.DescribeQueue]-before[clusterqueue.DescribeQueue])
}
