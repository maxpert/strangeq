package clusterraft

import (
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"
)

func TestIO0RecentEntriesHitAndMissCounted(t *testing.T) {
	node := openTestJournalGroupNode(t, t.TempDir(), nil)
	store := openJournalReadFixtureStore(t, node, 11, []byte("first"), []byte("second"))
	journal := &NodeJournal{store: node}
	require.Equal(t, JournalReadStats{}, journal.ReadStats(), "persisting and publishing never count as reads")

	entries, err := store.Entries(1, 3, ^uint64(0))
	require.NoError(t, err)
	require.Len(t, entries, 2)
	require.Equal(t, JournalReadStats{RecentHits: 2}, journal.ReadStats())

	node.recentEntries.clear()
	entries, err = store.Entries(1, 3, ^uint64(0))
	require.NoError(t, err)
	require.Len(t, entries, 2)
	wantBytes := uint64(store.state.entries[0].size) + uint64(store.state.entries[1].size)
	require.Equal(t, JournalReadStats{RecentHits: 2, RecentMisses: 2, MissBytes: wantBytes}, journal.ReadStats())

	_, err = store.Entries(1, 3, ^uint64(0))
	require.NoError(t, err)
	require.Equal(t, JournalReadStats{RecentHits: 2, RecentMisses: 4, MissBytes: 2 * wantBytes}, journal.ReadStats(),
		"a disk read is not remembered, so the same range misses again")
}

func TestIO0ReadStatsAddSumsEveryField(t *testing.T) {
	a := JournalReadStats{1, 2, 3}
	b := JournalReadStats{10, 20, 30}
	require.Equal(t, JournalReadStats{11, 22, 33}, a.Add(b))
}

func TestIO0PairReadStatsSumsBothStreams(t *testing.T) {
	pair, err := OpenNodeJournalPairWithRangeSync(t.TempDir(), true, 1)
	require.NoError(t, err)
	t.Cleanup(func() { _ = pair.Close() })
	pair.streams[0].store.readStats.hits.Add(3)
	pair.streams[1].store.readStats.hits.Add(4)
	pair.streams[1].store.readStats.misses.Add(5)
	pair.streams[0].store.readStats.missBytes.Add(6)
	require.Equal(t, JournalReadStats{RecentHits: 7, RecentMisses: 5, MissBytes: 6}, pair.ReadStats())
}

func TestIO0SyncAndDirSyncCounted(t *testing.T) {
	ctx := t.Context()
	dirSyncsBefore, dirNanosBefore := dirSyncCount.Load(), dirSyncNanos.Load()
	journal, err := OpenNodeJournal(t.TempDir(), true)
	require.NoError(t, err)
	t.Cleanup(func() { _ = journal.Close() })
	opened := journal.WriteStats()
	require.Greater(t, opened.DirSyncs, dirSyncsBefore, "provisioning a journal syncs its directories")
	require.Greater(t, opened.DirSyncNanos, dirNanosBefore)

	group, err := journal.OpenGroup(Config{ID: 1, GroupID: 11, Dir: t.TempDir(), Peers: []uint64{1}, Machine: &testMachine{}, TickInterval: -1})
	require.NoError(t, err)
	t.Cleanup(func() { _ = group.Close() })
	require.NoError(t, group.Campaign(ctx))
	_, err = group.Propose(ctx, []byte("synced"))
	require.NoError(t, err)
	stats := journal.WriteStats()
	require.Greater(t, stats.Syncs, opened.Syncs)
	require.Greater(t, stats.SyncNanos, opened.SyncNanos, "a counted sync spends measurable time")
}

// The sync is held for 30 ms of the bubble's clock, which moves only while
// every goroutine in it waits, so the time counted is exactly the hold.
func TestIO0SyncNanosTimesHeldSync(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		writer, file := openGatedJournal(t, testJournalLimits(), false)
		first := enqueueJournal(t, writer, 1, []byte("held"), true)
		awaitJournalSync(t, file, first)
		time.Sleep(30 * time.Millisecond)
		file.syncRelease <- nil
		require.NoError(t, awaitJournalCompletion(t, first).err)
		stats := writer.stats.snapshot()
		require.Equal(t, uint64(1), stats.Syncs)
		require.Equal(t, uint64(30*time.Millisecond), stats.SyncNanos)
	})
}

func TestIO0PairWriteStatsCountsDirSyncsOnce(t *testing.T) {
	pair, err := OpenNodeJournalPairWithRangeSync(t.TempDir(), true, 1)
	require.NoError(t, err)
	t.Cleanup(func() { _ = pair.Close() })
	first, second, summed := pair.streams[0].WriteStats(), pair.streams[1].WriteStats(), pair.WriteStats()
	require.NotZero(t, first.DirSyncs)
	require.Equal(t, first.DirSyncs, summed.DirSyncs, "the directory counters are process-wide, so the pair reports them once")
	require.Equal(t, first.DirSyncNanos, summed.DirSyncNanos)
	require.Equal(t, first.Syncs+second.Syncs, summed.Syncs)
}
