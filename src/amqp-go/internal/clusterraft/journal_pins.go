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

type journalPinSet struct {
	spans []journalRetirementRange
	// bases are the distinct bases of the extents the spans lie in, derived at
	// registration of a blob on a rooted store: a root that names the blob
	// names those extents.
	bases []int64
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
	transfer := strings.HasPrefix(owner.name, journalPinTransferPrefix)
	var bases []int64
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
		// Spans are sorted, so equal bases are adjacent.
		if s.processRoots != nil && !transfer && (len(bases) == 0 || bases[len(bases)-1] != extents[at].base) {
			bases = append(bases, extents[at].base)
		}
	}
	existing, held := s.pins[owner]
	if held && !transfer {
		if slices.Equal(existing.spans, pins.spans) {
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
		pins = journalPinSet{spans: slices.Clone(pins.spans), bases: bases}
	}
	s.pins[owner] = pins
	s.pinEpoch++
	return nil
}

func (s *journalSegmentStorage) releasePins(owner journalPinOwner) {
	s.mu.Lock()
	if pins, held := s.pins[owner]; held {
		for _, span := range pins.spans {
			s.markSpanDirtyLocked(span.start, span.end)
		}
		delete(s.pins, owner)
		s.pinEpoch++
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
	return journalPinSet{spans: slices.Compact(spans)}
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

// durableThrough reports whether the journal is physically fenced up to end.
func (s *journalSegmentStorage) durableThrough(end int64) bool {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.durableEnd >= end
}

// heldByGroup is what the group's state holds on this node: the spans its
// messages lease and the spans its owners pin. A snapshot that replaces the
// state lets reclaim free them.
func (s *journalSegmentStorage) heldByGroup(group uint64) int64 {
	s.mu.RLock()
	defer s.mu.RUnlock()
	var held int64
	for _, spans := range s.retainedByExtent {
		for span := range spans {
			if span.group == group {
				held += span.end - span.start
			}
		}
	}
	for owner, pins := range s.pins {
		if owner.group != group {
			continue
		}
		for _, span := range pins.spans {
			held += span.end - span.start
		}
	}
	return held
}
