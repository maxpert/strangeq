package cluster

import (
	"testing"
	"time"

	"github.com/maxpert/amqp-go/internal/clusterqueue"
	"github.com/stretchr/testify/require"
)

// hotCharge is node i's hot payload charge, the gauge it exports as
// amqp_cluster_hot_payload_bytes.
func (c *queueCluster) hotCharge(i int) uint64 {
	c.t.Helper()
	tel, ok := c.nodes[i].Telemetry()
	require.True(c.t, ok)
	return tel.HotPayloadBytes
}

// requireHotCharge waits until every running node has applied what the leader
// has, then checks each node's hot payload charge.
func (c *queueCluster) requireHotCharge(leader int, held bool, what string) {
	c.t.Helper()
	for i := range c.nodes {
		if i != leader {
			c.waitCaughtUp(i, leader)
		}
	}
	for i := range c.nodes {
		charge := c.hotCharge(i)
		if held {
			require.Positive(c.t, charge, "node %d holds the %s bodies in memory", i, what)
		} else {
			require.Zero(c.t, charge, "node %d still charges hot payload bytes after %s", i, what)
		}
	}
}

// Every node admits what it applies, leader and followers alike, so every
// node must give the whole charge back however the bodies leave: settled,
// purged, deleted, settled on a new leader, or replaced by a snapshot. A leak
// would shrink the node's budget for good, since a full node refuses its
// newest bodies instead of evicting old ones.
func TestBarrierClusterHotPayloadChargeReturnsToZero(t *testing.T) {
	c, leader := hotCluster(t)
	n := c.nodes[leader]
	const bodySize = 64 << 10

	drained := openQueueSession(t, n, "drained")
	drained.publish(n, queueBodies(0, 4, bodySize))
	c.requireHotCharge(leader, true, "published")
	drained.consumeBatched(n, 4)
	c.requireHotCharge(leader, false, "a drain")

	purged := openQueueSession(t, n, "purged")
	purged.publish(n, queueBodies(10, 4, bodySize))
	c.requireHotCharge(leader, true, "published")
	submitCommand(t, n, clusterqueue.QueueCommand{Kind: clusterqueue.PurgeQueue,
		Queue: purged.queue, Incarnation: purged.inc})
	c.requireHotCharge(leader, false, "a purge")

	deleted := openQueueSession(t, n, "deleted")
	deleted.publish(n, queueBodies(20, 4, bodySize))
	c.requireHotCharge(leader, true, "published")
	submitCommand(t, n, clusterqueue.QueueCommand{Kind: clusterqueue.DeleteQueue,
		Queue: deleted.queue, Incarnation: deleted.inc})
	c.requireHotCharge(leader, false, "a queue delete")

	moved := openQueueSession(t, n, "moved")
	moved.publish(n, queueBodies(30, 4, bodySize))
	c.requireHotCharge(leader, true, "published")
	leader = (leader + 1) % 3
	c.leadTo(leader)
	n = c.nodes[leader]
	moved.consumeBatched(n, 4)
	c.requireHotCharge(leader, false, "a drain on a new leader")

	// A follower that held bodies stops; its group gives them back on close.
	// The others settle them, publish more and compact, so the follower can
	// only return through a snapshot, which installs bodies as journal refs.
	installed := openQueueSession(t, n, "installed")
	installed.publish(n, queueBodies(40, 4, bodySize))
	c.requireHotCharge(leader, true, "published")
	follower := (leader + 1) % 3
	c.stop(follower)
	installed.consumeBatched(n, 4)
	installed.publish(n, queueBodies(50, 2, bodySize))
	c.compactRunning()
	restarted := c.start(follower)
	require.Eventually(t, func() bool { return restarted.Ready() == nil && restarted.group(1) != nil },
		40*time.Second, 50*time.Millisecond)
	leader = c.leader()
	n = c.nodes[leader]
	c.waitCaughtUp(follower, leader)
	// The sender counts a stream only after the follower applied it, so the
	// count can trail the catch-up.
	require.Eventually(t, func() bool {
		var streamed int64
		for _, node := range c.nodes {
			streamed += node.snapshotsStreamed.Load()
		}
		return streamed > 0
	}, 10*time.Second, 20*time.Millisecond, "the follower returned through a snapshot")
	require.Zero(t, c.hotCharge(follower), "installed bodies are journal refs, not hot")
	installed.consumeBatched(n, 2)
	c.requireHotCharge(leader, false, "a snapshot install")
}
