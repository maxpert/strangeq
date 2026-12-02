package clusterraft

import (
	"math"
	"slices"
	"sort"
	"sync"
	"sync/atomic"
)

// JournalRetentionStats splits the journal bytes a node holds by what holds them.
// Used and Limit are the quota's charge and ceiling. Every other byte field is
// a share of that charge, measured from the retention maps, so a run can tell
// live data from retained data.
//
// Sealed extents covered by the installed checkpoint fall in exactly one bucket:
// OwnerExtentBytes (a checkpoint owner, the whole extent), RootExtentBytes (a
// process root, the whole extent), or neither. In the last case only the spans
// count: LeasedBytes is the union of leased spans and issued reads, and
// PinnedOnlyBytes the union of snapshot-pinned spans no lease covers.
// UncoveredBytes is every sealed extent above the checkpoint, and ActiveBytes
// the active extent's written prefix. DeferredRetiringBytes is the part of the
// leases whose release waits for an open capture (it overlaps LeasedBytes), and
// OldestLeaseLagBytes the distance from the oldest leased span to the journal end.
// The Punch fields count the punch worker's passes, punched bytes, syncs and
// failures, and stay zero until a pass runs.
type JournalRetentionStats struct {
	Used, Limit, Extents, SealedBytes                    uint64
	LeasedBytes, PinnedOnlyBytes, OwnerExtentBytes       uint64
	RootExtentBytes, UncoveredBytes, ActiveBytes         uint64
	DeferredRetiringBytes, OldestLeaseLagBytes           uint64
	PunchPasses, PunchedBytes, PunchSyncs, PunchFailures uint64
}

// Add sums the holder fields of two snapshots of one journal pair's streams.
// Used and Limit describe the shared quota, so the pair keeps the receiver's.
func (s JournalRetentionStats) Add(o JournalRetentionStats) JournalRetentionStats {
	return JournalRetentionStats{
		Used: s.Used, Limit: s.Limit, Extents: s.Extents + o.Extents, SealedBytes: s.SealedBytes + o.SealedBytes,
		LeasedBytes: s.LeasedBytes + o.LeasedBytes, PinnedOnlyBytes: s.PinnedOnlyBytes + o.PinnedOnlyBytes,
		OwnerExtentBytes: s.OwnerExtentBytes + o.OwnerExtentBytes, RootExtentBytes: s.RootExtentBytes + o.RootExtentBytes,
		UncoveredBytes: s.UncoveredBytes + o.UncoveredBytes, ActiveBytes: s.ActiveBytes + o.ActiveBytes,
		DeferredRetiringBytes: s.DeferredRetiringBytes + o.DeferredRetiringBytes,
		OldestLeaseLagBytes:   max(s.OldestLeaseLagBytes, o.OldestLeaseLagBytes),
		PunchPasses:           s.PunchPasses + o.PunchPasses, PunchedBytes: s.PunchedBytes + o.PunchedBytes,
		PunchSyncs: s.PunchSyncs + o.PunchSyncs, PunchFailures: s.PunchFailures + o.PunchFailures,
	}
}

// journalPunchCounters count the punch worker's passes, punched bytes, syncs and
// failures. They stay zero until a pass runs.
type journalPunchCounters struct{ passes, bytes, syncs, failures atomic.Uint64 }

type journalByteRange struct{ start, end int64 }

// retentionScratch holds retentionStats' range lists between calls. A deep
// backlog leases hundreds of thousands of spans, and a metrics scrape every few
// seconds must not allocate per span each time.
type retentionScratch struct {
	mu                       sync.Mutex
	leased, pinned, deferred []journalByteRange
}

// retentionStats measures the holders of the journal's bytes. It copies the
// retention maps under the read lock, then does the sorting without it. punch
// may be nil.
func (s *journalSegmentStorage) retentionStats(punch *journalPunchCounters) JournalRetentionStats {
	var stats JournalRetentionStats
	s.quota.mu.Lock()
	stats.Used, stats.Limit = uint64(max(s.quota.used, 0)), uint64(max(s.quota.limit, 0))
	s.quota.mu.Unlock()
	if punch != nil {
		stats.PunchPasses, stats.PunchedBytes = punch.passes.Load(), punch.bytes.Load()
		stats.PunchSyncs, stats.PunchFailures = punch.syncs.Load(), punch.failures.Load()
	}

	scratch := &s.retentionScratch
	scratch.mu.Lock()
	defer scratch.mu.Unlock()
	s.mu.RLock()
	extents := slices.Clone(s.manifest.extents)
	covered := 0
	if ref := s.manifest.checkpoint; ref.valid() {
		if at, err := s.manifest.cutoff(ref.sequence, ref.end); err == nil {
			covered = at
		}
	}
	owner := make([]bool, len(extents))
	root := make([]bool, len(extents))
	for i, extent := range extents {
		owner[i] = len(s.checkpointOwners[extent.id]) != 0
		root[i] = s.processRoots != nil && s.processRoots.pinsReplay(extent.id)
	}
	end := s.end
	leased, pinned, deferred := scratch.leased[:0], scratch.pinned[:0], scratch.deferred[:0]
	oldest := int64(math.MaxInt64)
	for _, spans := range s.retainedByExtent {
		for span := range spans {
			leased = append(leased, journalByteRange{span.start, span.end})
			oldest = min(oldest, span.start)
		}
	}
	for span := range s.readRanges {
		leased = append(leased, journalByteRange{span.start, span.end})
	}
	for _, pins := range s.pins {
		for _, span := range pins.spans {
			pinned = append(pinned, journalByteRange{span.start, span.end})
		}
	}
	for _, queue := range s.captures {
		for capture := queue.first; capture != nil; capture = capture.next {
			for _, source := range capture.retired {
				if source.retiring && !source.released {
					deferred = append(deferred, journalByteRange{source.span.start, source.span.end})
				}
			}
		}
	}
	s.mu.RUnlock()

	stats.Extents = uint64(len(extents))
	if oldest != math.MaxInt64 && end > oldest {
		stats.OldestLeaseLagBytes = uint64(end - oldest)
	}
	used := [3]int{len(leased), len(pinned) + len(leased), len(deferred)}
	leased = mergeJournalByteRanges(leased)
	held := mergeJournalByteRanges(append(pinned, leased...))
	deferred = mergeJournalByteRanges(deferred)
	scratch.leased, scratch.pinned, scratch.deferred = keepScratch(leased, used[0]), keepScratch(held, used[1]), keepScratch(deferred, used[2])
	stats.DeferredRetiringBytes = uint64(journalByteRangeBytes(deferred, math.MinInt64, math.MaxInt64))
	for i, extent := range extents {
		if i == len(extents)-1 {
			stats.ActiveBytes = uint64(max(end-extent.base, 0))
			continue
		}
		size := uint64(extent.sealedBytes)
		stats.SealedBytes += size
		switch {
		case i >= covered:
			stats.UncoveredBytes += size
		case owner[i]:
			stats.OwnerExtentBytes += size
		case root[i]:
			stats.RootExtentBytes += size
		default:
			from, to := extent.base, extent.base+extent.sealedBytes
			inLeased := journalByteRangeBytes(leased, from, to)
			stats.LeasedBytes += uint64(inLeased)
			stats.PinnedOnlyBytes += uint64(journalByteRangeBytes(held, from, to) - inLeased)
		}
	}
	return stats
}

// keepScratch is the list to keep for the next call: s, or nil once s is four
// times larger than this call needed, so a drained backlog gives its peak back.
func keepScratch(s []journalByteRange, used int) []journalByteRange {
	if cap(s) > 4*used+64 {
		return nil
	}
	return s
}

// mergeJournalByteRanges sorts the ranges and joins those that touch or overlap.
func mergeJournalByteRanges(ranges []journalByteRange) []journalByteRange {
	slices.SortFunc(ranges, func(a, b journalByteRange) int { return cmpInt64(a.start, b.start) })
	merged := ranges[:0]
	for _, r := range ranges {
		if n := len(merged); n != 0 && r.start <= merged[n-1].end {
			merged[n-1].end = max(merged[n-1].end, r.end)
			continue
		}
		merged = append(merged, r)
	}
	return merged
}

// journalByteRangeBytes counts the bytes of merged ranges inside [from, to).
func journalByteRangeBytes(merged []journalByteRange, from, to int64) int64 {
	var n int64
	for i := sort.Search(len(merged), func(i int) bool { return merged[i].end > from }); i < len(merged) && merged[i].start < to; i++ {
		n += min(merged[i].end, to) - max(merged[i].start, from)
	}
	return n
}
