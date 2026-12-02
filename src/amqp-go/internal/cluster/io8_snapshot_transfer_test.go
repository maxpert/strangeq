package cluster

import (
	"context"
	"testing"
	"time"

	"github.com/maxpert/amqp-go/internal/clusterraft"
	"github.com/stretchr/testify/require"
)

// A follower that missed more than 8 MiB of dictionary batches, behind a leader that has
// checkpointed past it, can only catch up by snapshot transfer. The re-packed refs put some heads
// and bodies in different spans. The follower must install, report a split, lead, and deliver every
// unacked message once with its full envelope. The dictionary counters only count at apply, and a
// restarted follower replays its own log, so they are checked on the leader; the split count is
// what shows the install restored headed messages.
func TestIO8DictSnapshotTransfer(t *testing.T) {
	if testing.Short() {
		t.Skip("soak: transfers a 9 MiB snapshot between three nodes")
	}
	const perBatch, acked = 64, 100
	// 64 KiB per batch: 140 batches are 8.75 MiB, past the 8 MiB that makes three 4 MiB packs.
	const batches = 140
	prefix := io8DictPrefix("io8.transfer")
	c := newQueueCluster(t, 3, 3, 0)
	for i := range c.nodes {
		c.start(i)
	}
	leaderIndex := c.leader()
	followerIndex := (leaderIndex + 1) % 3
	leader, followerID := c.nodes[leaderIndex], c.cfgs[followerIndex].Peer.ID
	s := openQueueSession(t, leader, "dict-transfer")
	total := io8DictBatches(t, s, leader, 0, 1, perBatch, prefix)
	c.waitCaughtUp(followerIndex, leaderIndex)
	lastSeen := c.nodes[followerIndex].group(1).Status().Applied

	c.stop(followerIndex)
	total = io8DictBatches(t, s, leader, total, batches, perBatch, prefix)
	requireEnvelopes(t, s, leader, prefix, 0, acked)
	require.Greater(t, int64(total)*1024, int64(8<<20))

	leaderIndex = c.leader()
	leader = c.nodes[leaderIndex]
	stats := io8QueueStats(t, leader)
	require.Positive(t, stats.DictBatches, "the batches must have taken the dictionary encoding")
	require.Positive(t, stats.DictHeadedRecords)
	require.NoError(t, leader.group(1).Snapshot(t.Context()))
	require.Greater(t, leader.group(1).Status().Applied, lastSeen, "the checkpoint must be past the follower's last index")

	follower := c.start(followerIndex)
	require.Eventually(t, func() bool { return follower.Ready() == nil && follower.group(1) != nil }, 60*time.Second, 50*time.Millisecond)
	c.waitCaughtUp(followerIndex, leaderIndex)
	require.Eventually(t, func() bool {
		var streamed int64
		for _, n := range c.nodes {
			streamed += n.snapshotsStreamed.Load()
		}
		return streamed > 0
	}, 10*time.Second, 20*time.Millisecond, "the follower must have been caught up by a snapshot transfer")

	var splits int
	require.NoError(t, follower.group(1).ObserveMachine(func(m clusterraft.Machine) { splits = m.(queueMachine).HeadLeaseSplits() }))
	require.Positive(t, splits, "no split produced: every restored head shares its body's span")

	if current := c.leader(); current != followerIndex {
		ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
		require.NoError(t, c.nodes[current].group(1).TransferLeadership(ctx, followerID))
		cancel()
	}
	require.Eventually(t, func() bool { return follower.group(1).Status().Leader == followerID },
		30*time.Second, 50*time.Millisecond, "the follower never became leader")
	requireEnvelopes(t, s, follower, prefix, acked, total-acked)
}
