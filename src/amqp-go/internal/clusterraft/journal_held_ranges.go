package clusterraft

import (
	"fmt"
	"math"
	"sort"
)

// Retained command spans are held as counted byte ranges, one sorted set per
// (extent, group). A span that starts at most journalHeldGap after the last
// range of its set extends that range, up to journalHeldRangeMax, so a deep
// queue of one message per span costs a fraction of a range per message
// instead of a map entry per span. Groups never share a range: a release in
// one queue can never unhold another queue's bytes. The 16 KiB cap bounds what
// one surviving span keeps unpunchable: at 64 KiB, survivors 64-128 KiB apart
// left no free run long enough to punch.
const (
	journalHeldGap      = 4 << 10
	journalHeldRangeMax = 16 << 10
)

// Extending a range over a gap skips the retiring and punching checks that each
// span gets. That is sound only because a gap can never contain a punchable run.
const _ = uint(journalPunchMinRun - 2*journalPunchAlign - journalHeldGap - 1)

// journalHeldRange holds [start, end) for refs retained spans inside it. A
// range never shrinks or splits, so every release finds the range it took.
type journalHeldRange struct {
	start, end int64
	refs       uint32
}

type journalHeldSet struct {
	ranges []journalHeldRange // sorted by start, disjoint
}

// find returns the index of the last range starting at or before at, or -1.
func (h *journalHeldSet) find(at int64) int {
	return sort.Search(len(h.ranges), func(i int) bool { return h.ranges[i].start > at }) - 1
}

// holdSpanLocked takes n holds on span inside the extent at base. It changes
// nothing when it fails. The caller holds s.mu and has checked the span. A live
// range keeps reader Close waiting until it dies.
func (s *journalSegmentStorage) holdSpanLocked(base int64, span journalRetirementRange, n uint32) error {
	groups := s.retainedByExtent[base]
	set := groups[span.group]
	if set == nil {
		set = new(journalHeldSet)
	}
	i := set.find(span.start)
	var grown int64
	switch {
	case i >= 0 && span.end <= set.ranges[i].end:
		if set.ranges[i].refs > math.MaxUint32-n {
			return fmt.Errorf("%w: retained journal range reference limit", errJournalTooLarge)
		}
		set.ranges[i].refs += n
		return nil
	case i >= 0 && span.start < set.ranges[i].end:
		return fmt.Errorf("%w: retained span [%d,%d) overlaps a held range", errJournalCorrupt, span.start, span.end)
	case i+1 < len(set.ranges) && span.end > set.ranges[i+1].start:
		return fmt.Errorf("%w: retained span [%d,%d) overlaps a held range", errJournalCorrupt, span.start, span.end)
	case i >= 0 && i == len(set.ranges)-1 && span.start-set.ranges[i].end <= journalHeldGap &&
		span.end-set.ranges[i].start <= journalHeldRangeMax:
		r := &set.ranges[i]
		if r.refs > math.MaxUint32-n {
			return fmt.Errorf("%w: retained journal range reference limit", errJournalTooLarge)
		}
		grown = span.end - r.end
		r.end = span.end
		r.refs += n
	default:
		if s.heldRanges >= maxJournalHeldRanges {
			return fmt.Errorf("%w: retained journal range limit", errJournalTooLarge)
		}
		set.ranges = append(set.ranges, journalHeldRange{})
		copy(set.ranges[i+2:], set.ranges[i+1:])
		set.ranges[i+1] = journalHeldRange{start: span.start, end: span.end, refs: n}
		grown = span.end - span.start
		s.heldRanges++
		s.reads.Add(1)
	}
	s.fileHeldSetLocked(base, groups, span.group, set, grown)
	return nil
}

// fileHeldSetLocked installs set as group's held ranges in the extent at base, whose
// group map is groups (nil when the extent holds nothing yet), and charges grown bytes to
// group. The caller holds s.mu.
func (s *journalSegmentStorage) fileHeldSetLocked(
	base int64, groups map[uint64]*journalHeldSet, group uint64, set *journalHeldSet, grown int64,
) {
	if groups == nil {
		if s.retainedByExtent == nil {
			s.retainedByExtent = make(map[int64]map[uint64]*journalHeldSet)
		}
		groups = make(map[uint64]*journalHeldSet)
		s.retainedByExtent[base] = groups
	}
	groups[group] = set
	if s.heldByGroupBytes == nil {
		s.heldByGroupBytes = make(map[uint64]int64)
	}
	s.heldByGroupBytes[group] += grown
}

// releaseSpanLocked drops n holds on span inside the extent at base. When it
// drops a range's last hold, the range's bytes become reclaimable. The caller
// holds s.mu. Releasing more holds than a live range of span's group has panics.
func (s *journalSegmentStorage) releaseSpanLocked(base int64, span journalRetirementRange, n uint32) {
	groups := s.retainedByExtent[base]
	set := groups[span.group]
	i := -1
	if set != nil {
		i = set.find(span.start)
	}
	if i < 0 || span.end > set.ranges[i].end || set.ranges[i].refs < n || n == 0 {
		panic("invalid retained journal source release")
	}
	r := &set.ranges[i]
	if r.refs -= n; r.refs != 0 {
		return
	}
	s.heldByGroupBytes[span.group] -= r.end - r.start
	if s.heldByGroupBytes[span.group] == 0 {
		delete(s.heldByGroupBytes, span.group)
	}
	set.ranges = append(set.ranges[:i], set.ranges[i+1:]...)
	s.heldRanges--
	s.reads.Done()
	if len(set.ranges) == 0 {
		delete(groups, span.group)
		if len(groups) == 0 {
			delete(s.retainedByExtent, base)
		}
	}
	s.markExtentDirtyLocked(base)
	s.releaseEpoch++
	if s.groupReleases == nil {
		s.groupReleases = make(map[uint64]uint64)
	}
	s.groupReleases[span.group]++
}

// eachHeldRangeLocked calls fn for every held range of the extent at base. The
// caller holds s.mu.
func (s *journalSegmentStorage) eachHeldRangeLocked(base int64, fn func(group uint64, r journalHeldRange)) {
	for group, set := range s.retainedByExtent[base] {
		for _, r := range set.ranges {
			fn(group, r)
		}
	}
}
