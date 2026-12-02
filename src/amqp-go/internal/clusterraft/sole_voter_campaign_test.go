package clusterraft

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.etcd.io/raft/v3/raftpb"
)

// clockedCluster runs an election clock that never fires within a test, so
// leadership at open can only come from the open itself.
func clockedCluster(t *testing.T) *testCluster {
	cluster := newTestCluster(t)
	cluster.tick = time.Hour
	return cluster
}

func TestSoleVoterLeadsAtOpenWithoutATick(t *testing.T) {
	cluster := clockedCluster(t)
	group := cluster.open(1, []uint64{1})
	require.Equal(t, uint64(1), group.Leader(), "bootstrapped sole voter")

	_, err := group.Propose(context.Background(), []byte("before restart"))
	require.NoError(t, err)
	require.NoError(t, group.Close())
	group = cluster.open(1, nil)
	require.Equal(t, uint64(1), group.Leader(), "restarted sole voter")
	snapshot, err := group.MachineSnapshot(context.Background())
	require.NoError(t, err)
	require.JSONEq(t, `["before restart"]`, string(snapshot))
}

func TestMultiVoterDoesNotCampaignAtOpen(t *testing.T) {
	cluster := clockedCluster(t)
	group := cluster.open(1, []uint64{1, 2, 3})
	require.Zero(t, group.Leader())
	require.Zero(t, len(cluster.out), "an open that campaigns sends pre-votes")
}

func TestSoleVoterWithLearnerDoesNotCampaignAtOpen(t *testing.T) {
	cluster := clockedCluster(t)
	group := cluster.open(1, []uint64{1})
	require.NoError(t, cluster.commit(func() error { return group.AddLearner(context.Background(), 2) }))
	require.NoError(t, group.Close())
	group = cluster.open(1, nil)
	require.Equal(t, []uint64{2}, group.Status().Learners)
	require.Zero(t, group.Leader())
}

// A group without an election clock leaves every campaign to its driver.
func TestSoleVoterWithoutAClockDoesNotCampaignAtOpen(t *testing.T) {
	cluster := newTestCluster(t)
	group := cluster.open(1, []uint64{1})
	require.Zero(t, group.Leader())
	require.NoError(t, group.Campaign(context.Background()))
	require.Equal(t, uint64(1), group.Leader())
}

func TestSoleVoterRequiresTheWholeConfiguration(t *testing.T) {
	for _, tc := range []struct {
		name string
		conf *raftpb.ConfState
		want bool
	}{
		{"only voter", &raftpb.ConfState{Voters: []uint64{1}}, true},
		{"empty", &raftpb.ConfState{}, false},
		{"another voter", &raftpb.ConfState{Voters: []uint64{2}}, false},
		{"two voters", &raftpb.ConfState{Voters: []uint64{1, 2}}, false},
		{"joint", &raftpb.ConfState{Voters: []uint64{1}, VotersOutgoing: []uint64{1}}, false},
		{"learner", &raftpb.ConfState{Voters: []uint64{1}, Learners: []uint64{2}}, false},
		{"pending learner", &raftpb.ConfState{Voters: []uint64{1}, LearnersNext: []uint64{2}}, false},
		{"auto leave", &raftpb.ConfState{Voters: []uint64{1}, AutoLeave: new(true)}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			g := &Group{cfg: Config{ID: 1}, conf: tc.conf}
			require.Equal(t, tc.want, g.soleVoter())
		})
	}
}
