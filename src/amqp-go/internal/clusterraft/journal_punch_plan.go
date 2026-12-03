package clusterraft

import (
	"slices"
	"sort"
)

// A punch range is dead bytes of one covered, sealed extent. Offsets are
// journal offsets; start and end are aligned on (offset - base).
type journalPunchRange struct {
	extent      uint64
	base, start int64
	end         int64
}

const journalPunchMinRun = 64 << 10

// punchBucket collects every held range of one extent the plan examines.
type punchBucket struct {
	extent journalSegmentExtent
	held   []journalReadRange
}

func (b *punchBucket) hold(start, end int64) {
	start, end = max(start, b.extent.base), min(end, b.extent.base+b.extent.sealedBytes)
	if start < end {
		b.held = append(b.held, journalReadRange{start: start, end: end})
	}
}

// markExtentDirtyLocked records that bytes of the extent stopped being held.
func (s *journalSegmentStorage) markExtentDirtyLocked(base int64) {
	if s.dirtyExtents == nil {
		s.dirtyExtents = make(map[int64]struct{})
	}
	s.dirtyExtents[base] = struct{}{}
	s.wakePunch()
}

// markSpanDirtyLocked marks every extent, the active one included, that a
// released span touches.
func (s *journalSegmentStorage) markSpanDirtyLocked(start, end int64) {
	extents := s.manifest.extents
	at := max(0, sort.Search(len(extents), func(i int) bool { return extents[i].base > start })-1)
	for ; at < len(extents) && extents[at].base < end; at++ {
		s.markExtentDirtyLocked(extents[at].base)
	}
}

func journalRangeOverlaps(ranges []journalReadRange, start, end int64) bool {
	for _, r := range ranges {
		if r.start < end && r.end > start {
			return true
		}
	}
	return false
}

// planPunchLocked returns the dead ranges to punch, in journal order. It
// examines the dirty extents, or every covered extent when full, and clears the
// examined ones from the dirty set. An extent it cannot examine yet (held whole,
// uncovered, or the active one) keeps its dirty mark. The caller holds s.mu for
// writing and must register the returned ranges in s.punching before unlocking.
//
// Dead is the extent's bytes minus every lease, pin, issued read, retained
// entry of the installed node checkpoint, and range being punched or already
// punched. Whole extents are skipped when they are not covered by that
// checkpoint, are replayed whole by the process root, or are retiring. A root
// extent that only holds pinned bodies is punched outside the held spans like
// any other.
func (s *journalSegmentStorage) planPunchLocked(full bool) []journalPunchRange {
	if s.closed || s.writerClosed || s.recoveryErr != nil || !s.pinsLoaded || (!full && len(s.dirtyExtents) == 0) {
		return nil
	}
	manifest := s.manifest
	covered, err := manifest.cutoff(manifest.checkpoint.sequence, manifest.checkpoint.end)
	if err != nil {
		return nil
	}
	for base := range s.dirtyExtents {
		at := sort.Search(len(manifest.extents), func(i int) bool { return manifest.extents[i].base >= base })
		if at == len(manifest.extents) || manifest.extents[at].base != base {
			delete(s.dirtyExtents, base)
		}
	}
	var buckets []*punchBucket
	for _, extent := range manifest.extents[:covered] {
		if _, dirty := s.dirtyExtents[extent.base]; !full && !dirty {
			continue
		}
		end := extent.base + extent.sealedBytes
		if extent.sealedBytes <= 0 || journalExtentOverlaps(s.retiring, extent.base, end) ||
			(s.processRoots != nil && s.processRoots.pinsReplay(extent.id)) {
			continue
		}
		delete(s.dirtyExtents, extent.base)
		buckets = append(buckets, &punchBucket{extent: extent})
	}
	if len(buckets) == 0 {
		return nil
	}
	holdAll := func(start, end int64) {
		at := sort.Search(len(buckets), func(i int) bool { return buckets[i].extent.base+buckets[i].extent.sealedBytes > start })
		for ; at < len(buckets) && buckets[at].extent.base < end; at++ {
			buckets[at].hold(start, end)
		}
	}
	for _, pins := range s.pins {
		for _, span := range pins.spans {
			holdAll(span.start, span.end)
		}
	}
	for r := range s.readRanges {
		holdAll(r.start, r.end)
	}
	for _, r := range s.punching {
		holdAll(r.start, r.end)
	}
	var plan []journalPunchRange
	for _, b := range buckets {
		s.eachHeldRangeLocked(b.extent.base, func(_ uint64, r journalHeldRange) { b.hold(r.start, r.end) })
		for _, r := range s.checkpointOwners[b.extent.id] {
			b.hold(r.start, r.end)
		}
		for _, r := range s.punched[b.extent.id] {
			b.hold(r.start, r.end)
		}
		slices.SortFunc(b.held, func(x, y journalReadRange) int { return cmpInt64(x.start, y.start) })
		base, end := b.extent.base, b.extent.base+b.extent.sealedBytes
		emit := func(from, to int64) {
			from = base + (from-base+journalPunchAlign-1)/journalPunchAlign*journalPunchAlign
			to = base + (to-base)/journalPunchAlign*journalPunchAlign
			if to-from >= journalPunchMinRun {
				plan = append(plan, journalPunchRange{extent: b.extent.id, base: base, start: from, end: to})
			}
		}
		cursor := base
		for _, h := range b.held {
			if h.start > cursor {
				emit(cursor, h.start)
			}
			cursor = max(cursor, h.end)
		}
		if cursor < end {
			emit(cursor, end)
		}
	}
	return plan
}
