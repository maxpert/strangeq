package cluster

import (
	"fmt"
	"testing"
	"time"

	"github.com/maxpert/amqp-go/internal/clusterqueue"
	"github.com/stretchr/testify/require"
)

// queueOnShard finds a queue name that routes to the shard.
func queueOnShard(t *testing.T, shard, shards uint64) string {
	t.Helper()
	for i := range 10000 {
		if name := fmt.Sprintf("q%d", i); groupFor(name, shards) == shard {
			return name
		}
	}
	t.Fatalf("no queue routes to shard %d", shard)
	return ""
}

func upgradeShard(t *testing.T, n *Node, queue string, version uint8) {
	t.Helper()
	command, err := clusterqueue.EncodeUpgradeMachine(version)
	require.NoError(t, err)
	submitData(t, n, queue, command)
}

func requireVersionEverywhere(t *testing.T, c *queueCluster, want uint32) {
	t.Helper()
	require.Eventually(t, func() bool {
		for _, n := range c.nodes {
			if n.MachineVersion() != want {
				return false
			}
		}
		return true
	}, 30*time.Second, 25*time.Millisecond)
}

// MachineVersion is the lowest version over every data shard on this node, so
// it only reaches 5 once the last shard has applied the V5 upgrade, on every
// replica. It never goes down on the way.
func TestNodeMachineVersionTracksTheLowestShardThroughTheUpgrade(t *testing.T) {
	c := newQueueClusterShards(t, 3, 3, 128<<20, 2)
	for i := range c.nodes {
		c.start(i)
	}
	q1, q2 := queueOnShard(t, 1, 2), queueOnShard(t, 2, 2)
	submitter := c.nodes[0]
	requireVersionEverywhere(t, c, clusterqueue.MachineVersionIndexed)

	steps := []struct {
		first, second uint8
	}{{clusterqueue.MachineVersionPublishDedup, clusterqueue.MachineVersionPublishDedup}, {clusterqueue.MachineVersionPipelines, clusterqueue.MachineVersionPipelines}}
	floor := uint32(clusterqueue.MachineVersionIndexed)
	for _, step := range steps {
		upgradeShard(t, submitter, q1, step.first)
		// Never may leave its last check running after it returns, so the check
		// reads a copy that the floor update below doesn't touch.
		want := floor
		require.Never(t, func() bool {
			for _, n := range c.nodes {
				if n.MachineVersion() != want {
					return true
				}
			}
			return false
		}, 300*time.Millisecond, 25*time.Millisecond, "shard 2 is still at %d, so the node reports it", want)
		upgradeShard(t, submitter, q2, step.second)
		floor = uint32(step.second)
		requireVersionEverywhere(t, c, floor)
	}
	for _, n := range c.nodes {
		require.EqualValues(t, clusterqueue.MachineVersionPipelines, n.machineVersion.Load(), "the pipelines version is cached")
	}
}

func TestNodeMachineVersionIsUnknownWithoutAShard(t *testing.T) {
	require.Zero(t, (&Node{cfg: Config{Shards: 2}}).MachineVersion(), "no group is open")
	require.Zero(t, (&Node{}).MachineVersion(), "no data shards")
}
