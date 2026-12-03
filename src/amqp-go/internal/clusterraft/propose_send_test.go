package clusterraft

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	pb "go.etcd.io/raft/v3/raftpb"
)

func TestLatencyBucketBoundsAreInclusive(t *testing.T) {
	require.Equal(t, 0, latencyBucket(0))
	require.Equal(t, 0, latencyBucket(LatencyBounds[0]))
	require.Equal(t, 1, latencyBucket(LatencyBounds[0]+1))
	require.Equal(t, 4, latencyBucket(300*time.Microsecond), "300 us is the Step 0 premise line and must close its bucket")
	last := len(LatencyBounds) - 1
	require.Equal(t, last, latencyBucket(LatencyBounds[last]))
	require.Equal(t, len(LatencyBounds), latencyBucket(LatencyBounds[last]+1))
}

// Each command the leader's RawNode accepts is recorded once, when a Ready
// takes its entry, including commands proposed while an append is held.
// Followers propose nothing and record nothing.
func TestProposeSendCountsEachLeaderProposalOnce(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	c := openApplyAheadCluster(t, ctx, 0)
	leader := c.groups[1]
	sent := func(id uint64) uint64 { return c.groups[id].store.node.writer.stats.proposeSend.snapshot().Count() }
	for _, id := range []uint64{1, 2, 3} {
		require.Zero(t, sent(id), "node %d: an election proposes no command", id)
	}

	first := startJournalGatherProposal(ctx, leader, "e1")
	c.settle(ctx)
	require.NoError(t, awaitTestReadResult(t, ctx, first).err)
	require.EqualValues(t, 1, sent(1))

	c.files[1].hold()
	replies := []<-chan response{startJournalGatherProposal(ctx, leader, "e2")}
	c.files[1].waitBlocked(t)
	// Propose e3 and e4 one after the other so their log order is fixed;
	// started together, either could reach RawNode first.
	for i, name := range []string{"e3", "e4"} {
		replies = append(replies, startJournalGatherProposal(ctx, leader, name))
		require.Eventually(t, func() bool {
			leader.mu.Lock()
			defer leader.mu.Unlock()
			return len(leader.pending) == 2+i
		}, 5*time.Second, time.Millisecond, "%s never reached RawNode behind the held append", name)
	}
	c.files[1].release()
	c.settle(ctx)
	for _, reply := range replies {
		require.NoError(t, awaitTestReadResult(t, ctx, reply).err)
	}
	require.EqualValues(t, 4, sent(1), "e3 and e4 are two proposals")
	require.Zero(t, sent(2), "a follower's appends are not its proposals")
	require.Zero(t, sent(3), "a follower's appends are not its proposals")
	require.Equal(t, []string{"e1", "e2", "e3", "e4"}, applyAheadMachine(t, ctx, leader))
}

// A leader deposed while a command waits behind its held append drops that
// stamp: the Ready that next takes the entry belongs to a follower, and a new
// leader can replace the entry.
func TestProposeSendDropsTheStampsOfADeposedLeader(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	c := openApplyAheadCluster(t, ctx, 0)
	leader := c.groups[1]
	sent := func() uint64 { return leader.store.node.writer.stats.proposeSend.snapshot().Count() }
	term := leader.Status().Term

	c.files[1].hold()
	held := startJournalGatherProposal(ctx, leader, "held")
	c.files[1].waitBlocked(t)
	// Past the tick guard no early take sends the next command, so it waits
	// in RawNode behind the held append.
	for range earlyTakeTicks {
		require.NoError(t, leader.Tick(ctx))
	}
	waiting := startJournalGatherProposal(ctx, leader, "waiting")
	require.Eventually(t, func() bool {
		leader.mu.Lock()
		defer leader.mu.Unlock()
		return len(leader.pending) == 2 && len(leader.proposedAt) == 1
	}, 5*time.Second, time.Millisecond, "the second command never reached RawNode behind the held append")
	require.EqualValues(t, 1, sent())

	// A transfer request makes node 2 campaign past the lease; its vote
	// request deposes node 1 while node 1's append is still held.
	c.step(&pb.Message{Type: pb.MsgTimeoutNow.Enum(), From: new(uint64(1)), To: new(uint64(2)), Term: new(term)})
	c.step(c.take(func(message *pb.Message) bool {
		return message.GetType() == pb.MsgVote && message.GetFrom() == 2 && message.GetTo() == 1
	}))
	require.NotEqual(t, uint64(1), leader.Leader())
	c.files[1].release()
	require.Eventually(t, func() bool {
		leader.mu.Lock()
		defer leader.mu.Unlock()
		return leader.appending == nil && !leader.node.HasReady()
	}, 5*time.Second, time.Millisecond, "the deposed leader never took its follower Ready")
	leader.mu.Lock()
	stamps := len(leader.proposedAt)
	leader.mu.Unlock()
	require.Zero(t, stamps, "a follower Ready that takes the entry must drop its stamp")
	require.EqualValues(t, 1, sent(), "a command whose entry a follower Ready took was never sent by a leader")
	c.settle(ctx)
	require.EqualValues(t, 1, sent())
	_, _ = applyAheadReply(t, held, 0)
	_, _ = applyAheadReply(t, waiting, 0)
}
