package cluster

import (
	"context"
	"testing"
	"time"

	"github.com/maxpert/amqp-go/internal/clusterqueue"
	"github.com/maxpert/amqp-go/internal/clusterraft"
	"github.com/stretchr/testify/require"
)

// useHotPayloads gives every node the production shard machine: a queue
// machine over the node's own sharded hot payload cache of budget bytes, as
// the server wires it. Its clock is pinned, so a body these tests see refused
// is never evicted as idle, however long a test takes.
func (c *queueCluster) useHotPayloads(budget int) {
	for i := range c.cfgs {
		cache := clusterqueue.NewShardedHotPayloadCache(budget)
		cache.PinClock(time.Unix(1, 0))
		c.cfgs[i].HotPayloads = cache
		c.cfgs[i].NewMachine = func(shard uint64) clusterraft.Machine {
			m := clusterqueue.NewHotPayloadMachine(cache.ForShard(shard))
			c.mu.Lock()
			c.machines[i] = &m
			c.mu.Unlock()
			return queueMachine{&m}
		}
	}
}

// hotCluster starts three voters in barrier durability over one data shard,
// each node with its own hot payload cache, and returns the leader's index.
func hotCluster(t *testing.T) (c *queueCluster, leader int) {
	t.Helper()
	return hotClusterBudget(t, clusterqueue.NodeHotPayloadBytes)
}

// hotClusterBudget is hotCluster with a node hot payload budget of budget bytes.
func hotClusterBudget(t *testing.T, budget int) (c *queueCluster, leader int) {
	t.Helper()
	c = newQueueClusterShards(t, 3, 3, 0, 1)
	c.useHotPayloads(budget)
	for i := range c.nodes {
		require.False(t, c.cfgs[i].ProcessDurability, "a multi-node cluster runs in barrier durability")
		c.start(i)
	}
	leader = c.leader()
	return c, leader
}

// deliveryStats sums every node's queue machine counters. Only the node that
// leads the shard when a claim applies encodes its reply, and leadership can
// move during a test (an early re-election), so one node's counters can hold
// part of the deliveries. Every node applies the same entries into its own
// cache, so the sum counts each delivery exactly once wherever it was served.
func (c *queueCluster) deliveryStats() clusterqueue.QueueStats {
	var sum clusterqueue.QueueStats
	for i := range c.nodes {
		sum = sum.Add(c.machine(i).QueueStats())
	}
	return sum
}

// leadTo makes node i the leader of shard 1. It asks whichever node leads to
// hand over until i itself reports that it leads: a transfer that completes
// inside its own call can still answer ErrNotLeader, so the outcome is read
// from i's status, never from the call.
func (c *queueCluster) leadTo(i int) {
	c.t.Helper()
	want := c.cfgs[i].Peer.ID
	require.Eventually(c.t, func() bool {
		if c.nodes[i].group(1).Status().Leader == want {
			return true
		}
		for j, n := range c.nodes {
			if j != i && n.group(1).Status().Leader == c.cfgs[j].Peer.ID {
				ctx, cancel := context.WithTimeout(c.t.Context(), time.Second)
				_ = n.group(1).TransferLeadership(ctx, want)
				cancel()
			}
		}
		return false
	}, 20*time.Second, 20*time.Millisecond, "node %d never became leader", i)
}

// A quorum queue delivers a committed message from memory, as RabbitMQ's does
// from the Ra memtable: apply runs only after a quorum of journals synced the
// entry, so the journal copy is not read back to deliver it.
func TestBarrierClusterDeliversACommittedLargeBodyFromMemory(t *testing.T) {
	c, leader := hotCluster(t)
	n := c.nodes[leader]
	s := openQueueSession(t, n, "hot")
	want := queueBodies(0, 1, 64<<10)
	s.publish(n, want)

	require.Equal(t, want, s.consume(n, 1))
	stats := c.deliveryStats()
	require.Equal(t, clusterqueue.ReadCount{Bodies: 1, Bytes: 64 << 10}, stats.DeliveryHot, "the committed body is delivered from memory")
	require.Zero(t, stats.DeliveryCold.Bodies, "nothing is read back from the journal")
}

// A body the bounded cache refused is read back from its journal range, which
// a checkpoint in between does not release: the bytes are exact, and the
// oldest bodies, the next to be delivered, stay in memory.
func TestBarrierClusterReadsARefusedBodyBackAfterACheckpoint(t *testing.T) {
	const (
		bodySize = 64 << 10
		batch    = 10
		batches  = 8 // 5 MiB after the first body: more than the node's 4 MiB budget.
	)
	c, leader := hotClusterBudget(t, 4<<20)
	n := c.nodes[leader]
	s := openQueueSession(t, n, "refused")
	want := queueBodies(0, 1, bodySize)
	s.publish(n, want)
	for i := range batches {
		bodies := queueBodies(1+i*batch, batch, bodySize)
		s.publish(n, bodies)
		want = append(want, bodies...)
	}
	c.compactRunning()

	require.Equal(t, want[:1], s.consume(n, 1))
	stats := c.deliveryStats()
	require.Equal(t, clusterqueue.ReadCount{Bodies: 1, Bytes: bodySize}, stats.DeliveryHot, "the head of the queue stays in memory")
	require.Zero(t, stats.DeliveryCold.Bodies)

	require.Equal(t, want[1:], s.consumeBatched(n, len(want)-1), "every body is exact, wherever it was read from")
	stats = c.deliveryStats()
	require.EqualValues(t, len(want), stats.DeliveryHot.Bodies+stats.DeliveryCold.Bodies)
	require.GreaterOrEqual(t, stats.DeliveryCold.Bodies, uint64(batch), "the newest batch over the budget is read back after the checkpoint")
	require.GreaterOrEqual(t, stats.DeliveryHot.Bodies, uint64(1+3*batch), "the oldest batches are still in memory after the checkpoint")
}

// The delivery counters these tests read must not depend on which node led
// when each claim applied. Leadership moves between two deliveries here, so
// no single node served both; the summed counters see both.
func TestBarrierClusterDeliveryStatsSurviveALeaderMove(t *testing.T) {
	c, first := hotCluster(t)
	s := openQueueSession(t, c.nodes[first], "moved")
	want := queueBodies(0, 2, 64<<10)
	s.publish(c.nodes[first], want)
	for i := range c.nodes {
		if i != first {
			c.waitCaughtUp(i, first)
		}
	}

	require.Equal(t, want[:1], s.consume(c.nodes[first], 1))
	second := (first + 1) % 3
	c.leadTo(second)
	require.Equal(t, want[1:], s.consume(c.nodes[second], 1))

	stats := c.deliveryStats()
	require.Equal(t, clusterqueue.ReadCount{Bodies: 2, Bytes: 2 * 64 << 10}, stats.DeliveryHot, "the sum counts every delivery once")
	require.Zero(t, stats.DeliveryCold.Bodies)
}

// Followers admit what they apply, so a new leader after a failover delivers
// from its own memory, and the bytes it hands out are the ones committed.
func TestBarrierClusterNewLeaderDeliversFromItsOwnMemory(t *testing.T) {
	c, old := hotCluster(t)
	s := openQueueSession(t, c.nodes[old], "failover")
	want := queueBodies(0, 5, 64<<10)
	s.publish(c.nodes[old], want)
	target := (old + 1) % 3
	for i := range c.nodes {
		if i != old {
			c.waitCaughtUp(i, old)
		}
	}
	c.leadTo(target)

	require.Equal(t, want, s.consumeBatched(c.nodes[target], len(want)))
	stats := c.deliveryStats()
	require.EqualValues(t, len(want), stats.DeliveryHot.Bodies, "the new leader delivers what it applied as a follower from memory")
	require.Zero(t, stats.DeliveryCold.Bodies)
}

// A leader cut off from its followers appends a publish it can never commit.
// Its machine never applies it, so the body never reaches the hot cache, which
// admits only during apply. The new leader's entry replaces it, and when the
// old leader leads again it serves only what was committed.
func TestBarrierClusterUncommittedPublishIsNeverApplied(t *testing.T) {
	c, old := hotCluster(t)
	leader := c.nodes[old]
	oldID := c.cfgs[old].Peer.ID
	s := openQueueSession(t, leader, "uncommitted")
	for i := range c.nodes {
		if i != old {
			c.waitCaughtUp(i, old)
		}
	}
	published := func(i int) uint64 {
		return c.machine(i).QueueStats().AppliedEntries[clusterqueue.PublishMessage]
	}
	before := published(old)
	heal := func() {
		for i, n := range c.nodes {
			if i != old {
				n.dropFrom.Store(0)
			}
		}
	}
	t.Cleanup(heal)
	for i, n := range c.nodes {
		if i != old {
			n.dropFrom.Store(oldID)
		}
	}

	lost := queueBodies(100, 1, 64<<10)[0]
	command, err := clusterqueue.EncodePublishCommand(s.queue, 0, clusterqueue.PublishRecord{Body: lost})
	require.NoError(t, err)
	answered := make(chan error, 1)
	go func() {
		_, err := leader.Submit(t.Context(), s.queue, command)
		answered <- err
	}()
	g := leader.group(1)
	require.Eventually(t, func() bool {
		st := g.Status()
		return st.Progress[oldID].Match > st.Commit
	}, 10*time.Second, 5*time.Millisecond, "the cut-off leader never appended the publish")
	require.Equal(t, before, published(old), "an appended but uncommitted publish was applied")
	require.Less(t, g.Status().Applied, g.Status().Progress[oldID].Match)

	next := -1
	require.Eventually(t, func() bool {
		for i, n := range c.nodes {
			if i != old && n.group(1).Status().Leader == c.cfgs[i].Peer.ID {
				next = i
				return true
			}
		}
		return false
	}, 30*time.Second, 20*time.Millisecond, "the followers never elected a new leader")
	heal()
	c.waitCaughtUp(old, next)
	// Read the answer before giving up on it: the old leader stepped down when
	// it caught up, so it has already failed its pending publish as uncertain
	// (or the submit's own deadline passed first, which is uncertain too). A
	// cancelled submit errors whatever happened to the publish.
	select {
	case err := <-answered:
		require.ErrorIs(t, err, ErrUncertain, "the replaced publish must not report success")
	case <-time.After(10 * time.Second):
		t.Fatal("the replaced publish was never answered after its leader stepped down")
	}
	for i := range c.nodes {
		require.Equal(t, before, published(i), "node %d applied the replaced publish", i)
	}

	c.leadTo(old)
	kept := queueBodies(200, 1, 64<<10)
	s.publishOne(leader, kept[0])
	require.Equal(t, kept, s.consume(leader, 1), "the old leader serves the committed body, never the replaced one")
	require.Equal(t, before+1, published(old))
}
