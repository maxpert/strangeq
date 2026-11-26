package cluster

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestNodeRetentionStatsReportsTheJournalQuota(t *testing.T) {
	_, ok := (&Node{}).RetentionStats()
	require.False(t, ok)

	node, err := OpenLocal(localTestConfig(t))
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, node.Close()) })
	submitEventually(t, node, "q", "retained", `["retained"]`)
	stats, ok := node.RetentionStats()
	require.True(t, ok)
	_, limit, ok := node.JournalRetainedBytes()
	require.True(t, ok)
	require.NotZero(t, stats.Used)
	require.Equal(t, uint64(limit), stats.Limit)
	require.NotZero(t, stats.Extents)
	require.NotZero(t, stats.ActiveBytes)
}
