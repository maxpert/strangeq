package clusterraft

import (
	"path/filepath"
	"runtime"
	"testing"

	"github.com/stretchr/testify/require"
)

func retentionStatsFixture() *journalSegmentStorage {
	span := func(group uint64, start, end int64) journalRetirementRange {
		return journalRetirementRange{group: group, start: start, end: end}
	}
	deferred := []journalDeferredRelease{
		{span: span(1, 400, 450), n: 1},
		{span: span(2, 2100, 2200), n: 1},
	}
	s := &journalSegmentStorage{
		quota: &journalSegmentQuota{limit: 8000, used: 4350},
		manifest: journalSegmentManifest{
			extents: []journalSegmentExtent{
				{id: 1, firstSequence: 1, base: 0, sealedBytes: 1000},     // leased
				{id: 2, firstSequence: 11, base: 1000, sealedBytes: 1000}, // pin-only
				{id: 3, firstSequence: 21, base: 2000, sealedBytes: 1000}, // checkpoint owner
				{id: 4, firstSequence: 31, base: 3000, sealedBytes: 1000}, // above the checkpoint
				{id: 5, firstSequence: 41, base: 4000},                    // active
			},
			checkpoint: journalSegmentCheckpointRef{sequence: 30, end: 3000, name: journalCheckpointPrefix + "1", size: 1 << 20},
		},
		checkpointOwners: journalCheckpointOwnerSpans{3: {{start: 2100, end: 2200}}},
		end:              4300,
		pins: map[journalPinOwner]journalPinSet{
			{group: 1, name: "raft-snap-a"}: {spans: []journalRetirementRange{{start: 120, end: 180}, {start: 1100, end: 1300}}},
			{group: 2, name: "xfer:7"}:      {spans: []journalRetirementRange{{start: 1250, end: 1400}}},
		},
		captures: map[uint64]*journalCaptureQueue{
			1: {first: &journalCapture{retired: deferred[:1]}},
			2: {first: &journalCapture{retired: deferred[1:]}},
		},
	}
	// Different groups, so each span is its own held range and the bytes are exact.
	for _, held := range []struct {
		base int64
		span journalRetirementRange
		n    int
	}{
		{0, span(1, 100, 200), 1}, {0, span(4, 400, 450), 2},
		{2000, span(2, 2100, 2200), 1}, // inside an owner extent: counted there, not as leased
		{4000, span(3, 4100, 4200), 1}, // inside the active extent
	} {
		for range held.n {
			if err := s.holdSpanLocked(held.base, held.span, 1); err != nil {
				panic(err)
			}
		}
	}
	return s
}

// Two spans of one group within journalHeldGap share one held range, and the
// leased bytes include the gap between them (mems3 ruling (a)).
func TestJournalRetentionStatsLeasedBytesIncludeAMergedGap(t *testing.T) {
	s := retentionStatsFixture()
	holdSpansForTest(t, s, 0, journalRetirementRange{group: 1, start: 300, end: 350}, 1)
	require.Equal(t, uint64(250+50), s.retentionStats(nil).LeasedBytes, "[100,350) for group 1 and [400,450) for group 4")
}

func TestJournalRetentionStatsSplitsHolders(t *testing.T) {
	s := retentionStatsFixture()
	stats := s.retentionStats(nil)
	require.Equal(t, JournalRetentionStats{
		Used: 4350, Limit: 8000, Extents: 5, SealedBytes: 4000,
		LeasedBytes:           150, // [100,200) and [400,450) in extent 1; the owner and active extents don't count it
		PinnedOnlyBytes:       300, // [1100,1400) in extent 2; extent 1's pin sits under its lease
		OwnerExtentBytes:      1000,
		UncoveredBytes:        1000,
		ActiveBytes:           300,
		DeferredRetiringBytes: 150, // [400,450) and [2100,2200)
		OldestLeaseLagBytes:   4200,
	}, stats)
}

func TestJournalRetentionStatsRootExtentsAndReads(t *testing.T) {
	s := retentionStatsFixture()
	s.processRoots = &journalProcessRoots{physicalManifest: journalSegmentManifest{extents: []journalSegmentExtent{{id: 2}}}}
	s.readRanges = map[*journalReadRange]struct{}{{start: 500, end: 560}: {}, {start: 150, end: 250}: {}}
	stats := s.retentionStats(nil)
	require.Equal(t, uint64(1000), stats.RootExtentBytes, "a root-pinned extent is held whole")
	require.Zero(t, stats.PinnedOnlyBytes, "its pins are not counted again")
	require.Equal(t, uint64(150+50+60), stats.LeasedBytes, "[100,250) and [400,450) leased, [500,560) read")
}

func TestJournalRetentionStatsWithoutCheckpointEverythingSealedIsUncovered(t *testing.T) {
	s := retentionStatsFixture()
	s.manifest.checkpoint = journalSegmentCheckpointRef{}
	s.checkpointOwners = nil
	stats := s.retentionStats(nil)
	require.Equal(t, uint64(4000), stats.UncoveredBytes)
	require.Zero(t, stats.LeasedBytes+stats.PinnedOnlyBytes+stats.OwnerExtentBytes)
	require.Equal(t, uint64(4000), stats.SealedBytes)
}

func TestJournalRetentionStatsEmptyJournal(t *testing.T) {
	s := &journalSegmentStorage{
		quota:    &journalSegmentQuota{limit: 100, used: 7},
		manifest: journalSegmentManifest{extents: []journalSegmentExtent{{id: 1, firstSequence: 1}}},
	}
	require.Equal(t, JournalRetentionStats{Used: 7, Limit: 100, Extents: 1}, s.retentionStats(nil))
}

func TestJournalRetentionStatsReportsPunchCounters(t *testing.T) {
	var punch journalPunchCounters
	punch.passes.Store(3)
	punch.bytes.Store(4096)
	punch.syncs.Store(2)
	punch.failures.Store(1)
	stats := retentionStatsFixture().retentionStats(&punch)
	require.Equal(t, uint64(3), stats.PunchPasses)
	require.Equal(t, uint64(4096), stats.PunchedBytes)
	require.Equal(t, uint64(2), stats.PunchSyncs)
	require.Equal(t, uint64(1), stats.PunchFailures)
}

func TestJournalRetentionStatsAddKeepsSharedQuota(t *testing.T) {
	a := JournalRetentionStats{Used: 5, Limit: 9, Extents: 1, SealedBytes: 2, LeasedBytes: 3, PinnedOnlyBytes: 4, OwnerExtentBytes: 5,
		RootExtentBytes: 6, UncoveredBytes: 7, ActiveBytes: 8, DeferredRetiringBytes: 9, OldestLeaseLagBytes: 10,
		PunchPasses: 1, PunchedBytes: 2, PunchSyncs: 3, PunchFailures: 4}
	b := JournalRetentionStats{Used: 5, Limit: 9, Extents: 10, SealedBytes: 20, LeasedBytes: 30, PinnedOnlyBytes: 40, OwnerExtentBytes: 50,
		RootExtentBytes: 60, UncoveredBytes: 70, ActiveBytes: 80, DeferredRetiringBytes: 90, OldestLeaseLagBytes: 100,
		PunchPasses: 10, PunchedBytes: 20, PunchSyncs: 30, PunchFailures: 40}
	require.Equal(t, JournalRetentionStats{Used: 5, Limit: 9, Extents: 11, SealedBytes: 22, LeasedBytes: 33, PinnedOnlyBytes: 44, OwnerExtentBytes: 55,
		RootExtentBytes: 66, UncoveredBytes: 77, ActiveBytes: 88, DeferredRetiringBytes: 99, OldestLeaseLagBytes: 100,
		PunchPasses: 11, PunchedBytes: 22, PunchSyncs: 33, PunchFailures: 44}, a.Add(b))
}

func TestNodeJournalRetentionStatsReportsQuotaAndExtents(t *testing.T) {
	ctx := t.Context()
	journal, err := OpenNodeJournal(t.TempDir(), true)
	require.NoError(t, err)
	t.Cleanup(func() { _ = journal.Close() })
	group, err := journal.OpenGroup(Config{ID: 1, GroupID: 11, Dir: t.TempDir(), Peers: []uint64{1}, Machine: &testMachine{}, TickInterval: -1})
	require.NoError(t, err)
	t.Cleanup(func() { _ = group.Close() })
	require.NoError(t, group.Campaign(ctx))
	_, err = group.Propose(ctx, []byte("retained"))
	require.NoError(t, err)

	stats := journal.RetentionStats()
	used, limit := journal.RetainedBytes()
	require.Equal(t, uint64(used), stats.Used)
	require.Equal(t, uint64(limit), stats.Limit)
	require.Equal(t, uint64(1), stats.Extents)
	require.NotZero(t, stats.ActiveBytes, "the proposal sits in the active extent")
	require.Zero(t, stats.SealedBytes)
}

func TestNodeJournalPairRetentionStatsSumsStreamsOverTheSharedQuota(t *testing.T) {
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
	zero, one := pair.streams[0].RetentionStats(), pair.streams[1].RetentionStats()
	require.NotZero(t, zero.ActiveBytes)
	require.NotZero(t, one.ActiveBytes)
	got := pair.RetentionStats()
	used, limit := pair.RetainedBytes()
	require.Equal(t, uint64(used), got.Used, "the shared quota is not summed")
	require.Equal(t, uint64(limit), got.Limit)
	require.Equal(t, zero.Extents+one.Extents, got.Extents)
	require.Equal(t, zero.ActiveBytes+one.ActiveBytes, got.ActiveBytes)
}

// A metrics scrape reads the retention stats every few seconds. With a deep backlog the journal
// holds a lease on hundreds of thousands of spans, and a scrape that allocates per span turns a
// stalled broker into a 10 MiB/s allocator (f6g: 54 MB per scrape at 2M ready). After the first
// call the stats must reuse their scratch, so a call allocates nothing per span.
func TestJournalRetentionStatsReusesScratchPerScrape(t *testing.T) {
	s := retentionStatsFixture()
	const spans = 50_000
	// Spans further apart than journalHeldGap, so each is its own held range.
	const stride = journalHeldGap + 20
	s.retainedByExtent, s.heldByGroupBytes, s.heldRanges = nil, nil, 0
	s.manifest.extents[0].sealedBytes = spans * stride
	for i := 1; i < len(s.manifest.extents); i++ {
		s.manifest.extents[i].base += spans * stride
	}
	s.end += spans * stride
	s.manifest.checkpoint.end += spans * stride
	for i := range int64(spans) {
		holdSpansForTest(t, s, 0, journalRetirementRange{group: 9, start: i * stride, end: i*stride + 10}, 1)
	}
	want := s.retentionStats(nil)
	require.Equal(t, uint64(spans*10), want.LeasedBytes)
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	got := s.retentionStats(nil)
	runtime.ReadMemStats(&after)
	require.Equal(t, want, got)
	require.Less(t, after.TotalAlloc-before.TotalAlloc, uint64(64<<10),
		"a repeated stats call allocated per span (%d spans)", spans)
}

// The scratch is kept for the next scrape, not forever: once the backlog drains, the next call
// gives the peak back.
func TestJournalRetentionStatsScratchShrinksAfterDrain(t *testing.T) {
	s := retentionStatsFixture()
	base := s.retainedByExtent
	s.retainedByExtent = nil
	for i := range int64(10_000) {
		holdSpansForTest(t, s, 0, journalRetirementRange{group: 9, start: i * (journalHeldGap + 20), end: i*(journalHeldGap+20) + 10}, 1)
	}
	s.retentionStats(nil)
	require.GreaterOrEqual(t, cap(s.retentionScratch.leased), 10_000)
	s.retainedByExtent = base
	s.retentionStats(nil)
	require.Less(t, cap(s.retentionScratch.leased)+cap(s.retentionScratch.pinned), 1000, "the drained peak is still held")
}
