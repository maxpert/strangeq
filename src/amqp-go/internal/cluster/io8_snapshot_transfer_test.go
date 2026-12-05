package cluster

import (
	"context"
	"testing"
	"time"

	"github.com/maxpert/amqp-go/internal/clusterraft"
	"github.com/stretchr/testify/require"
)

// A follower that missed dictionary batches, behind a leader that has checkpointed past it, can
// only catch up by snapshot transfer. It stages the received bodies in 64 KiB records instead of
// 4 MiB ones, so the 8 batches (512 KiB) install across several records, as more than 8 MiB would
// at the default: the re-packed refs put some heads and bodies in different spans. The follower
// must install, report a split, lead, and deliver every unacked message once with its full
// envelope. The dictionary counters only count at apply, and a restarted follower replays its own
// log, so they are checked on the leader; the split count is what shows the install restored
// headed messages.
//
// Leadership can move while the follower is down, as reconcile moves it to the preferred node, so
// the follower may return to a node other than the one that led the batches. The follower here is
// the preferred node, which leaves reconcile no caught-up target while it is down, and the test
// moves leadership to the other running node itself before the follower returns.
func TestIO8DictSnapshotTransfer(t *testing.T) {
	const perBatch, acked, batches = 64, 100, 8
	prefix := io8DictPrefix("io8.transfer")
	c := newQueueCluster(t, 3, 3, 0)
	for i := range c.cfgs {
		c.cfgs[i].transferPackBytes = 64 << 10
	}
	for i := range c.nodes {
		c.start(i)
	}
	followerID := desiredMembers(c.nodes[0].view(), 1)[0]
	followerIndex := int(followerID - 1)
	leaderIndex := c.leader()
	leader := c.nodes[leaderIndex]
	s := openQueueSession(t, leader, "dict-transfer")
	total := io8DictBatches(t, s, leader, 0, 1, perBatch, prefix)
	c.waitCaughtUp(followerIndex, leaderIndex)
	lastSeen := c.nodes[followerIndex].group(1).Status().Applied

	c.stop(followerIndex)
	leaderIndex = c.leader()
	leader = c.nodes[leaderIndex]
	total = io8DictBatches(t, s, leader, total, batches, perBatch, prefix)
	requireEnvelopes(t, s, leader, prefix, 0, acked)

	stats := io8QueueStats(t, c.nodes[c.leader()])
	require.Positive(t, stats.DictBatches, "the batches must have taken the dictionary encoding")
	require.Positive(t, stats.DictHeadedRecords)
	require.Greater(t, c.compactRunning(), lastSeen, "the checkpoints must be past the follower's last index")
	leaderIndex = c.leader()
	other := 3 - followerIndex - leaderIndex
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	require.NoError(t, c.nodes[leaderIndex].group(1).TransferLeadership(ctx, c.cfgs[other].Peer.ID))
	cancel()
	require.Eventually(t, func() bool { return c.leader() == other }, 10*time.Second, 20*time.Millisecond)
	leaderIndex = other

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
	// The restored leader delivers one message by a single claim, then the
	// rest by batch claims: both reply encodings rebuild the envelopes.
	requireEnvelopes(t, s, follower, prefix, acked, 1)
	requireEnvelopeBodies(t, s.consumeBatched(follower, total-acked-1), prefix, acked+1)
}
