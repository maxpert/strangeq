package cluster

import (
	"errors"
	"testing"

	"github.com/maxpert/amqp-go/internal/clusterraft"
	"github.com/stretchr/testify/require"
)

type busyCountingOwner struct {
	nodeJournalOwner
	refusals int
}

func (o *busyCountingOwner) NoteBusyRefusal() { o.refusals++ }

func TestProposalReplyCountsOnlyBusyRefusals(t *testing.T) {
	owner := &busyCountingOwner{}
	node := &Node{journal: owner}
	status := func() clusterraft.Status { return clusterraft.Status{Leader: 3} }
	for _, err := range []error{
		clusterraft.ErrQuotaPressure, clusterraft.ErrNotLeader, clusterraft.ErrNotProposed, clusterraft.ErrTooLarge,
		errors.Join(clusterraft.ErrLeadershipLost, clusterraft.ErrBusy), errors.New("other"),
	} {
		require.Equal(t, proposalErrorReply(err, status), node.proposalReply(err, status))
	}
	require.Zero(t, owner.refusals)
	require.Equal(t, reply{code: busy}, node.proposalReply(clusterraft.ErrBusy, status))
	require.Equal(t, 1, owner.refusals)
	require.Equal(t, reply{code: busy}, (&Node{}).proposalReply(clusterraft.ErrBusy, status), "a node without a journal still answers busy")
}

func TestNodeJournalWriteStatsReportsTheJournalWriter(t *testing.T) {
	_, ok := (&Node{}).JournalWriteStats()
	require.False(t, ok)

	node, err := OpenLocal(localTestConfig(t))
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, node.Close()) })
	submitEventually(t, node, "q", "counted", `["counted"]`)
	stats, ok := node.JournalWriteStats()
	require.True(t, ok)
	require.NotZero(t, stats.Frames)
	require.NotZero(t, stats.Records)
	require.NotZero(t, stats.Entries)
	require.NotZero(t, stats.Bytes)
	require.NotZero(t, stats.Syncs)
}
