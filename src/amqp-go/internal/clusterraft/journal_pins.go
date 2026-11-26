package clusterraft

import (
	"fmt"
	"slices"
	"sort"
	"strings"
)

const journalPinTransferPrefix = "xfer:"

// A pin owner is a snapshot blob, or "xfer:<id>" for a transfer being staged.
type journalPinOwner struct {
	group uint64
	name  string
}

type journalPinExtent struct {
	base      int64
	liveBytes uint64
}

type journalPinSet struct {
	spans   []journalRetirementRange
	extents []journalPinExtent
}

// registerPins holds every span against reclaim until releasePins. A blob
// owner registers once; repeating the identical set is a no-op. A transfer
// owner accumulates the union of its chunks' spans.
func (s *journalSegmentStorage) registerPins(owner journalPinOwner, pins journalPinSet) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if len(s.manifest.extents) == 0 {
		return fmt.Errorf("%w: pins registered without journal extents", errJournalCorrupt)
	}
	extents := s.manifest.extents
	floor := extents[0].base
	for _, span := range pins.spans {
		if span.start < floor || span.end <= span.start || span.end > s.completedEnd {
			return fmt.Errorf("%w: pinned span [%d,%d) outside journal [%d,%d)", errJournalCorrupt,
				span.start, span.end, floor, s.completedEnd)
		}
		// Reclaim can drop a middle extent, so the span must lie wholly inside
		// one extent that still exists.
		at := sort.Search(len(extents), func(i int) bool { return extents[i].base > span.start }) - 1
		end := s.completedEnd
		if extent := extents[at]; extent.sealedBytes != 0 {
			end = extent.base + extent.sealedBytes
		}
		if span.end > end {
			return fmt.Errorf("%w: pinned span [%d,%d) is not inside one retained extent", errJournalCorrupt, span.start, span.end)
		}
		if journalExtentOverlaps(s.retiring, span.start, span.end) {
			return fmt.Errorf("%w: pinned span [%d,%d) overlaps a retiring segment", errJournalBusy, span.start, span.end)
		}
		if journalRangeOverlaps(s.punching, span.start, span.end) {
			return fmt.Errorf("%w: pinned span [%d,%d) overlaps a range being punched", errJournalBusy, span.start, span.end)
		}
	}
	existing, held := s.pins[owner]
	if held && !strings.HasPrefix(owner.name, journalPinTransferPrefix) {
		if slices.Equal(existing.spans, pins.spans) && slices.Equal(existing.extents, pins.extents) {
			return nil
		}
		return fmt.Errorf("%w: pins of %s already registered with a different set", errJournalCorrupt, owner.name)
	}
	if s.pins == nil {
		s.pins = make(map[journalPinOwner]journalPinSet)
	}
	if held {
		pins = unionJournalPins(existing, pins)
	} else {
		pins = journalPinSet{spans: slices.Clone(pins.spans), extents: slices.Clone(pins.extents)}
	}
	s.pins[owner] = pins
	return nil
}

func (s *journalSegmentStorage) releasePins(owner journalPinOwner) {
	s.mu.Lock()
	if pins, held := s.pins[owner]; held {
		for _, span := range pins.spans {
			s.markSpanDirtyLocked(span.start, span.end)
		}
		delete(s.pins, owner)
		s.releaseEpoch++
	}
	s.mu.Unlock()
}

func unionJournalPins(a, b journalPinSet) journalPinSet {
	spans := slices.Concat(a.spans, b.spans)
	slices.SortFunc(spans, func(x, y journalRetirementRange) int {
		if x.start != y.start {
			return cmpInt64(x.start, y.start)
		}
		return cmpInt64(x.end, y.end)
	})
	merged := journalPinSet{spans: slices.Compact(spans)}
	extents := slices.Concat(a.extents, b.extents)
	slices.SortFunc(extents, func(x, y journalPinExtent) int { return cmpInt64(x.base, y.base) })
	for _, extent := range extents {
		if n := len(merged.extents); n != 0 && merged.extents[n-1].base == extent.base {
			merged.extents[n-1].liveBytes = max(merged.extents[n-1].liveBytes, extent.liveBytes)
			continue
		}
		merged.extents = append(merged.extents, extent)
	}
	return merged
}

// protectPinsLocked marks every extent a registered span touches. The caller
// holds s.mu.
func (s *journalSegmentStorage) protectPinsLocked(protect func(start, end int64)) {
	for _, pins := range s.pins {
		for _, span := range pins.spans {
			protect(span.start, span.end)
		}
	}
}

// extentBase returns the base of the extent holding the journal offset.
func (s *journalSegmentStorage) extentBase(offset int64) int64 {
	s.mu.RLock()
	defer s.mu.RUnlock()
	base := int64(0)
	for _, extent := range s.manifest.extents {
		if extent.base > offset {
			break
		}
		base = extent.base
	}
	return base
}

// durableThrough reports whether the journal is physically fenced up to end.
func (s *journalSegmentStorage) durableThrough(end int64) bool {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.durableEnd >= end
}
