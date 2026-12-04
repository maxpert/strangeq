package main

import (
	"strings"
	"testing"
	"time"

	"github.com/maxpert/amqp-go/config"
	"github.com/maxpert/amqp-go/internal/clusterraft"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap"
	"go.uber.org/zap/zaptest/observer"
)

func TestJournalRetentionStatsLineAndDebugLog(t *testing.T) {
	line := journalRetentionStatsLine(clusterraft.JournalRetentionStats{
		Used: 1, Limit: 2, Extents: 3, SealedBytes: 4, LeasedBytes: 5, PinnedOnlyBytes: 6, OwnerExtentBytes: 7, RootExtentBytes: 8,
		UncoveredBytes: 9, ActiveBytes: 10, DeferredRetiringBytes: 11, OldestLeaseLagBytes: 12,
		PunchPasses: 13, PunchedBytes: 14, PunchSyncs: 15, PunchFailures: 16,
	})
	require.Equal(t, "journal retention: used=1 limit=2 extents=3 sealed=4 leased=5 pinned_only=6 owner=7 root=8 uncovered=9 active=10 deferred_retiring=11 oldest_lease_lag=12 punch_passes=13 punched=14 punch_syncs=15 punch_failures=16", line)

	nodes := newTestCluster(t, 1, 1, 1)
	nodes[0].config.Cluster = config.ClusterConfig{Local: true, Shards: 1}
	nodes[0].start(t)
	waitClusterBroker(t, &nodes[0])

	debugCore, debugLogs := observer.New(zap.DebugLevel)
	stop := startJournalRetentionLog(zap.New(debugCore), nodes[0].node, 20*time.Millisecond)
	require.Eventually(t, func() bool { return debugLogs.Len() >= 2 }, 5*time.Second, 10*time.Millisecond, "one line per tick")
	// stop returns once the ticker's goroutine has exited, after one last line.
	stop()
	after := debugLogs.Len()
	for _, entry := range debugLogs.All() {
		require.Equal(t, zap.DebugLevel, entry.Level)
		require.True(t, strings.HasPrefix(entry.Message, "journal retention: used="), entry.Message)
	}
	stop()
	require.Equal(t, after, debugLogs.Len(), "a second stop logs nothing more")

	infoCore, infoLogs := observer.New(zap.InfoLevel)
	stopInfo := startJournalRetentionLog(zap.New(infoCore), nodes[0].node, time.Millisecond)
	stopInfo()
	require.Zero(t, infoLogs.Len(), "nothing is read or logged unless debug is on")
	startJournalRetentionLog(zap.New(debugCore), nil, time.Millisecond)()
	startJournalRetentionLog(nil, nodes[0].node, time.Millisecond)()
}
