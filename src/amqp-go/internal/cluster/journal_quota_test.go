package cluster

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestJournalQuotaConfigPlumbed(t *testing.T) {
	for _, tc := range []struct {
		name string
		open func(*testing.T) *Node
	}{
		{"single stream", func(t *testing.T) *Node {
			cfg := localTestConfig(t)
			cfg.JournalQuotaBytes = 3 << 30
			node, err := OpenLocal(cfg)
			require.NoError(t, err)
			return node
		}},
		{"two streams", func(t *testing.T) *Node {
			cfg := dualStreamTestConfig(t)
			cfg.JournalQuotaBytes = 3 << 30
			require.NoError(t, Initialize(cfg))
			node, err := Open(cfg)
			require.NoError(t, err)
			return node
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			node := tc.open(t)
			t.Cleanup(func() { require.NoError(t, node.Close()) })
			used, limit, ok := node.JournalRetainedBytes()
			require.True(t, ok)
			require.Equal(t, int64(3<<30), limit)
			require.GreaterOrEqual(t, used, int64(0))
		})
	}
}

func TestJournalQuotaZeroUsesDefault(t *testing.T) {
	node, err := OpenLocal(localTestConfig(t))
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, node.Close()) })
	_, limit, ok := node.JournalRetainedBytes()
	require.True(t, ok)
	require.Equal(t, int64(8<<30), limit)
}

func TestJournalAlarmBandPlumbed(t *testing.T) {
	cfg := localTestConfig(t)
	cfg.JournalQuotaBytes = 1 << 30
	node, err := OpenLocal(cfg)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, node.Close()) })
	used, set, clear, ok := node.JournalAlarmBand()
	require.True(t, ok)
	require.GreaterOrEqual(t, used, int64(0))
	// Pressure is L - H - 5R/4 - C (1024 - 64 - 80 - 32 MiB); the alarm sets
	// R/2 below it and clears R below it.
	pressure := int64(1024-64-80-32) << 20
	require.Equal(t, [2]int64{pressure - 32<<20, pressure - 64<<20}, [2]int64{set, clear})
}

func TestJournalAlarmBandUnavailableWithoutJournal(t *testing.T) {
	_, _, _, ok := (&Node{}).JournalAlarmBand()
	require.False(t, ok)
}

func TestJournalRetainedBytesUnavailableWithoutJournal(t *testing.T) {
	_, _, ok := (&Node{}).JournalRetainedBytes()
	require.False(t, ok)
}

func TestJournalQuotaBelowUsageFailsNodeOpenWithKeyName(t *testing.T) {
	cfg := localTestConfig(t)
	first, err := OpenLocal(cfg)
	require.NoError(t, err)
	submitEventually(t, first, "q", "body", `["body"]`)
	used, _, ok := first.JournalRetainedBytes()
	require.True(t, ok)
	require.Positive(t, used)
	require.NoError(t, first.Close())

	cfg.JournalQuotaBytes = used - 1
	_, err = OpenLocal(cfg)
	require.ErrorContains(t, err, "cluster.journal_quota_bytes")
}
