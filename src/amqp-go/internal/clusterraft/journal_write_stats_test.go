package clusterraft

import (
	"path/filepath"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"
)

func enqueueJournalEntries(t *testing.T, writer *journalWriter, group uint64, body []byte, entries int, syncRequired, processEligible bool) <-chan journalCompletion {
	t.Helper()
	result, err := writer.enqueueEncodedMode(group, len(body), syncRequired, processEligible, &journalGroupDelta{entries: make([]journalEntryRef, entries)},
		func(dst []byte) error { copy(dst, body); return nil })
	require.NoError(t, err)
	return result
}

// Holds the first frame's sync so the next three records queue and share one frame.
func TestJournalWriteStatsCountsFramesSyncsRecords(t *testing.T) {
	writer, file := openGatedJournal(t, testJournalLimits(), false)
	first := enqueueJournal(t, writer, 1, []byte("held"), true)
	awaitJournalSync(t, file, first)
	held := writer.stats.snapshot()
	require.Equal(t, uint64(1), held.Frames, "the frame is written while its sync is held")
	require.Zero(t, held.Syncs, "a sync counts only once it returns")

	var pending []<-chan journalCompletion
	for i, entries := range []int{1, 2, 3} {
		pending = append(pending, enqueueJournalEntries(t, writer, uint64(i+2), []byte("shared"), entries, true, false))
	}
	file.syncRelease <- nil
	require.NoError(t, awaitJournalCompletion(t, first).err)
	awaitJournalSync(t, file, pending[0])
	file.syncRelease <- nil
	for _, p := range pending {
		require.NoError(t, awaitJournalCompletion(t, p).err)
	}
	stats := writer.stats.snapshot()
	require.Equal(t, uint64(2), stats.Frames, "the held record's frame, then one frame for the three queued records")
	require.Equal(t, uint64(2), stats.Syncs)
	require.Equal(t, uint64(4), stats.Records)
	require.Equal(t, uint64(6), stats.Entries)
	require.Equal(t, uint64(len(file.bytes())), stats.Bytes)
	require.Zero(t, stats.BusyRefusals)
}

func TestJournalWriteStatsProcessModeCountsNoSync(t *testing.T) {
	writer, file := openGatedJournal(t, testJournalLimits(), false)
	writer.durability = &journalDurability{}
	first := enqueueJournal(t, writer, 1, []byte("held"), true)
	awaitJournalSync(t, file, first)
	var pending []<-chan journalCompletion
	for i := range 3 {
		pending = append(pending, enqueueJournalEntries(t, writer, uint64(i+2), []byte("process"), 1, false, true))
	}
	file.syncRelease <- nil
	require.NoError(t, awaitJournalCompletion(t, first).err)
	for _, p := range pending {
		require.NoError(t, awaitJournalCompletion(t, p).err)
	}
	stats := writer.stats.snapshot()
	require.Equal(t, uint64(2), stats.Frames)
	require.Equal(t, uint64(4), stats.Records)
	require.Equal(t, uint64(3), stats.Entries)
	require.Equal(t, uint64(1), stats.Syncs, "only the held strict frame syncs; the process-mode frame is written without one")
}

// The writer idles 30 ms, then holds a sync 30 ms, on the bubble's clock, which
// moves only while every goroutine in it waits: busy and idle are exactly those.
func TestJournalWriteStatsTimesBusyAndIdle(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		writer, file := openGatedJournal(t, testJournalLimits(), false)
		time.Sleep(30 * time.Millisecond)
		first := enqueueJournal(t, writer, 1, []byte("held"), true)
		awaitJournalSync(t, file, first)
		time.Sleep(30 * time.Millisecond)
		file.syncRelease <- nil
		require.NoError(t, awaitJournalCompletion(t, first).err)
		// Busy time is added after the batch is handed back: wait for the loop to ask for more.
		synctest.Wait()
		stats := writer.stats.snapshot()
		require.Equal(t, uint64(30*time.Millisecond), stats.BusyNanos)
		require.Equal(t, uint64(30*time.Millisecond), stats.IdleWithQueueEmptyNanos)
	})
}

func TestJournalWriteStatsAddSumsEveryField(t *testing.T) {
	histogram := func(scale uint64) LatencyHistogram {
		var h LatencyHistogram
		for i := range h.Counts {
			h.Counts[i] = scale * uint64(i+1)
		}
		h.SumNanos = scale * 1000
		return h
	}
	a := JournalWriteStats{1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, histogram(1)}
	b := JournalWriteStats{10, 20, 30, 40, 50, 60, 70, 80, 90, 100, 110, 120, 130, 140, 150, histogram(10)}
	require.Equal(t, JournalWriteStats{11, 22, 33, 44, 55, 66, 77, 88, 99, 110, 121, 132, 143, 154, 165, histogram(11)}, a.Add(b))
}

func TestNodeJournalWriteStatsCountsWritesAndBusyRefusals(t *testing.T) {
	ctx := t.Context()
	journal, err := OpenNodeJournal(t.TempDir(), true)
	require.NoError(t, err)
	t.Cleanup(func() { _ = journal.Close() })
	before := journal.WriteStats()
	group, err := journal.OpenGroup(Config{ID: 1, GroupID: 11, Dir: t.TempDir(), Peers: []uint64{1}, Machine: &testMachine{}, TickInterval: -1})
	require.NoError(t, err)
	t.Cleanup(func() { _ = group.Close() })
	require.NoError(t, group.Campaign(ctx))
	_, err = group.Propose(ctx, []byte("counted"))
	require.NoError(t, err)
	after := journal.WriteStats()
	require.Greater(t, after.Frames, before.Frames)
	require.Greater(t, after.Syncs, before.Syncs)
	require.Greater(t, after.Records, before.Records)
	require.Greater(t, after.Entries, before.Entries)
	require.Greater(t, after.Bytes, before.Bytes)
	journal.NoteBusyRefusal()
	require.Equal(t, uint64(1), journal.WriteStats().BusyRefusals)
}

func TestNodeJournalPairWriteStatsSumsBothStreams(t *testing.T) {
	ctx := t.Context()
	root := t.TempDir()
	pair, err := OpenNodeJournalPairWithOptions(root, true, 1, JournalOptions{})
	require.NoError(t, err)
	t.Cleanup(func() { _ = pair.Close() })
	for _, id := range []uint64{10, 11} {
		group, err := pair.OpenGroup(Config{ID: 1, GroupID: id, Dir: filepath.Join(root, "g", string(rune('a'+id))), Peers: []uint64{1}, Machine: &testMachine{}, TickInterval: -1})
		require.NoError(t, err)
		t.Cleanup(func() { _ = group.Close() })
		require.NoError(t, group.Campaign(ctx))
		_, err = group.Propose(ctx, []byte("both streams"))
		require.NoError(t, err)
	}
	zero, one := pair.streams[0].WriteStats(), pair.streams[1].WriteStats()
	require.NotZero(t, zero.Frames)
	require.NotZero(t, one.Frames)
	one.DirSyncs, one.DirSyncNanos = 0, 0 // process-wide counters: the pair reports them once
	require.Equal(t, zero.Add(one), pair.WriteStats())
	pair.NoteBusyRefusal()
	require.Equal(t, uint64(1), pair.WriteStats().BusyRefusals)
}
