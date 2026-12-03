package clusterraft

import (
	"fmt"
	"io"
	"sort"

	"github.com/maxpert/amqp-go/internal/clusterproposal"
)

// Bound live held ranges on the node, which is what retention costs in memory.
// Holds inside one range are counted and only guarded against overflow, so a
// deep queue of one message per span admits many millions of messages. This is
// private local admission, not a replicated queue-capacity outcome or a total
// RSS bound.
const maxJournalHeldRanges = 1 << 24

// A command starts borrowed, with the same lifetime as the existing command
// reader. No ownership is registered until an explicit Retain succeeds.
type journalRetirementRange struct {
	group      uint64
	start, end int64
}

type journalSegmentCommandSource struct {
	*io.SectionReader
	holds *journalGroupStore
	span  journalRetirementRange
}

// JournalSpan reports the retirement span owning this command. ReadAt(p, x)
// reads journal[base+x], and the command starts at the span start.
func (source *journalSegmentCommandSource) JournalSpan() (spanStart, spanEnd, base int64) {
	return source.span.start, source.span.end, source.span.start
}

// JournalRangeReader returns the node's segment reader, which every command of
// the node shares. ReadAt(p, base+x) on it equals ReadAt(p, x) on the source.
func (source *journalSegmentCommandSource) JournalRangeReader() io.ReaderAt {
	reader, _, _ := source.SectionReader.Outer()
	return reader
}

// forwardJournalRangeReader lets a command-source wrapper expose the range
// reader of the source it wraps, or nil when that source has none.
func forwardJournalRangeReader(inner any) io.ReaderAt {
	if source, ok := inner.(interface{ JournalRangeReader() io.ReaderAt }); ok {
		return source.JournalRangeReader()
	}
	return nil
}

// SpanHolds returns the holds of the command's group. A body that outlives the
// command's borrow takes a hold on the command's span there.
func (source *journalSegmentCommandSource) SpanHolds() clusterproposal.SpanHolds {
	return source.holds
}

// forwardSpanHolds lets a command-source wrapper expose the span holds of the
// source it wraps, or nil when that source has none.
func forwardSpanHolds(inner any) clusterproposal.SpanHolds {
	if source, ok := inner.(interface {
		SpanHolds() clusterproposal.SpanHolds
	}); ok {
		return source.SpanHolds()
	}
	return nil
}

// retainSpan takes n holds on span for its group. Retain also works before the
// first checkpoint: the span must lie in the completed checked-frame prefix and
// wholly inside one selected extent, clear of retiring and punched bytes. It
// changes nothing when it fails.
func (s *journalSegmentStorage) retainSpan(span journalRetirementRange, n uint32) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return errJournalClosed
	}
	if s.recoveryErr != nil {
		return s.recoveryErr
	}
	if n == 0 || span.group == 0 || span.start < 0 || span.end <= span.start || span.end > s.completedEnd ||
		len(s.manifest.extents) == 0 {
		return fmt.Errorf("%w: invalid retained command range", errJournalCorrupt)
	}
	extents := s.manifest.extents
	at := sort.Search(len(extents), func(i int) bool { return extents[i].base > span.start }) - 1
	if at < 0 {
		return fmt.Errorf("%w: retained command precedes selected history", errJournalCorrupt)
	}
	end := s.completedEnd
	if extent := extents[at]; extent.sealedBytes != 0 {
		end = extent.base + extent.sealedBytes
	}
	if span.end > end {
		return fmt.Errorf("%w: retained command crosses an extent", errJournalCorrupt)
	}
	if journalExtentOverlaps(s.retiring, span.start, span.end) {
		return fmt.Errorf("%w: retained source overlaps retiring segment", errJournalBusy)
	}
	if journalRangeOverlaps(s.punching, span.start, span.end) {
		return fmt.Errorf("%w: retained source overlaps a range being punched", errJournalBusy)
	}
	return s.holdSpanLocked(extents[at].base, span, n)
}

// releaseSpans drops group's holds, all under one lock. While a capture of the
// group is open the releases wait for it: the capture may have copied state
// that reads the spans. Releasing holds that were never taken panics.
func (s *journalSegmentStorage) releaseSpans(group uint64, holds []clusterproposal.SpanHold) {
	s.mu.Lock()
	defer s.mu.Unlock()
	captures := s.captures[group]
	for _, hold := range holds {
		span := journalRetirementRange{group: group, start: hold.Start, end: hold.End}
		if captures != nil {
			captures.last.deferRelease(span, hold.N)
			continue
		}
		s.releaseSpanLocked(s.heldExtentBaseLocked(span), span, hold.N)
	}
}

// heldExtentBaseLocked returns the base of the selected extent holding span.
// A held extent is never reclaimed, so it is always selected. The caller holds
// s.mu.
func (s *journalSegmentStorage) heldExtentBaseLocked(span journalRetirementRange) int64 {
	extents := s.manifest.extents
	at := sort.Search(len(extents), func(i int) bool { return extents[i].base > span.start }) - 1
	if at < 0 {
		panic("invalid retained journal source release")
	}
	return extents[at].base
}
