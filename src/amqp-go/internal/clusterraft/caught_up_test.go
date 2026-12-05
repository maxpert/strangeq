package clusterraft

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.etcd.io/raft/v3"
	"go.etcd.io/raft/v3/raftpb"
	"go.etcd.io/raft/v3/tracker"
)

// caughtUpCluster is three groups with group 1 leading and an entry committed
// on all of them, every message delivered.
func caughtUpCluster(t *testing.T) (*testCluster, *Group, context.Context) {
	t.Helper()
	cluster := newTestCluster(t)
	for _, id := range []uint64{1, 2, 3} {
		cluster.open(id, []uint64{1, 2, 3})
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	t.Cleanup(cancel)
	leader := cluster.groups[1]
	require.NoError(t, leader.Campaign(ctx))
	cluster.drain()
	require.NoError(t, cluster.commit(func() error { _, err := leader.Propose(ctx, []byte("entry")); return err }))
	return cluster, leader, ctx
}

func matchOf(g *Group, id uint64) (match, commit uint64) {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.node.WithProgress(func(peer uint64, _ raft.ProgressType, progress tracker.Progress) {
		if peer == id {
			match = progress.Match
		}
	})
	return match, g.node.BasicStatus().GetCommit()
}

// CheckQuorum clears every peer's RecentActive at each election timeout, and
// a live peer sets it again only with its next response. A transfer asked for
// in that window still goes to a peer that holds every committed entry and
// was heard within the last election timeout.
func TestTransferLeadershipToAPeerHeardWithinAnElectionTimeout(t *testing.T) {
	cluster, leader, ctx := caughtUpCluster(t)
	match, commit := matchOf(leader, 2)
	require.Equal(t, commit, match, "peer 2 holds every committed entry")
	for range electionTick {
		require.NoError(t, leader.Tick(ctx))
	}
	require.NoError(t, leader.TransferLeadership(ctx, 2), "a caught-up peer heard one election timeout ago")
	cluster.drain()
	require.Equal(t, uint64(2), cluster.groups[2].Leader())
}

// A peer silent for more than one election timeout is refused, while the
// quorum the leader hears from keeps it leading.
func TestTransferLeadershipRefusesAPeerSilentPastAnElectionTimeout(t *testing.T) {
	cluster, leader, ctx := caughtUpCluster(t)
	for range electionTick + 1 {
		require.NoError(t, leader.Tick(ctx))
		for {
			var message *raftpb.Message
			select {
			case message = <-cluster.out:
			default:
			}
			if message == nil {
				break
			}
			if message.GetFrom() != 2 && message.GetTo() != 2 {
				cluster.deliver(message)
			}
		}
	}
	require.Equal(t, uint64(1), leader.Leader(), "peer 3 keeps the quorum")
	match, commit := matchOf(leader, 2)
	require.Equal(t, commit, match, "peer 2 holds every committed entry")
	require.ErrorIs(t, leader.TransferLeadership(ctx, 2), ErrLearnerNotReady, "a peer silent past an election timeout")
}
