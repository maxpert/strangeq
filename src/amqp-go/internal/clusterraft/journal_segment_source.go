package clusterraft

import (
	"fmt"
	"io"
	"os"
	"sort"
)

// Bound both lease handles and distinct journal ranges. This is private local
// admission, not a replicated queue-capacity outcome or a total RSS bound.
// An indexed queue holds one lease per distinct command span, so it must admit
// a few million messages.
const maxJournalSourceLeases = 1 << 24

// A command starts borrowed, with the same lifetime as the existing command
// reader. No ownership is registered until an explicit Retain succeeds.
type journalRetirementRange struct {
	group      uint64
	start, end int64
}

type journalSegmentCommandSource struct {
	*io.SectionReader
	owner *journalSegmentStorage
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

func (source *journalSegmentCommandSource) Retain() (io.ReaderAt, func(), error) {
	lease, err := source.owner.retainSource(source.span, nil, false)
	if err != nil {
		return nil, nil, err
	}
	return lease, lease.retire, nil
}

type journalRetainedSource struct {
	owner    *journalSegmentStorage
	span     journalRetirementRange
	released bool // Protected by owner.mu, including parent-to-child acquisition.
	// retiring marks a source whose release waits for a capture. It stays
	// readable until the capture completes and sets released.
	retiring bool
	extent   int64 // Base of the extent holding span.
}

func (source *journalRetainedSource) JournalSpan() (spanStart, spanEnd, base int64) {
	return source.span.start, source.span.end, source.span.start
}

func (source *journalRetainedSource) Retain() (io.ReaderAt, func(), error) {
	lease, err := source.owner.retainSource(source.span, source, false)
	if err != nil {
		return nil, nil, err
	}
	return lease, lease.release, nil
}

// An issued read takes independent temporary ownership. Releasing the outer
// handle cannot remove its range or let owner close finish during disk I/O.
// Existing owners may finish reads while Close waits; new Retain calls cannot
// extend a closing owner's lifetime. Idle owners never occupy read slots.
func (source *journalRetainedSource) ReadAt(data []byte, offset int64) (int, error) {
	lease, err := source.owner.retainSource(source.span, source, true)
	if err != nil {
		return 0, err
	}
	defer lease.release()
	size := lease.span.end - lease.span.start
	if offset < 0 || offset >= size {
		return 0, io.EOF
	}
	count := int(min(int64(len(data)), size-offset))
	s := lease.owner
	s.mu.RLock()
	manifest, end := s.manifest, s.completedEnd
	s.mu.RUnlock()
	n, err := s.readAtView(manifest, end, data[:count], lease.span.start+offset, (*os.File).ReadAt)
	if err == nil && count < len(data) {
		err = io.EOF
	}
	return n, err
}

func (s *journalSegmentStorage) retainSource(span journalRetirementRange, parent *journalRetainedSource, reading bool) (*journalRetainedSource, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if parent != nil && (parent.owner != s || parent.span != span || parent.released) {
		return nil, errJournalClosed
	}
	if reading && parent == nil {
		return nil, errJournalClosed
	}
	if s.closed && !reading {
		return nil, errJournalClosed
	}
	if s.recoveryErr != nil && !reading {
		return nil, s.recoveryErr
	}
	if s.retainedSourceOwners >= maxJournalSourceLeases {
		return nil, fmt.Errorf("%w: retained journal source ownership limit", errJournalTooLarge)
	}
	// Retain also works before the first checkpoint. Its range must already
	// lie in the completed checked-frame prefix and wholly inside one selected extent.
	if span.group == 0 || span.start < 0 || span.end <= span.start || span.end > s.completedEnd ||
		len(s.manifest.extents) == 0 {
		return nil, fmt.Errorf("%w: invalid retained command range", errJournalCorrupt)
	}
	extents := s.manifest.extents
	at := sort.Search(len(extents), func(i int) bool { return extents[i].base > span.start }) - 1
	if at < 0 {
		return nil, fmt.Errorf("%w: retained command precedes selected history", errJournalCorrupt)
	}
	end := s.completedEnd
	if extent := extents[at]; extent.sealedBytes != 0 {
		end = extent.base + extent.sealedBytes
	}
	if span.end > end {
		return nil, fmt.Errorf("%w: retained command crosses an extent", errJournalCorrupt)
	}
	if journalExtentOverlaps(s.retiring, span.start, span.end) {
		return nil, fmt.Errorf("%w: retained source overlaps retiring segment", errJournalBusy)
	}
	if journalRangeOverlaps(s.punching, span.start, span.end) {
		return nil, fmt.Errorf("%w: retained source overlaps a range being punched", errJournalBusy)
	}
	spans := s.retainedByExtent[extents[at].base]
	if spans == nil {
		if s.retainedByExtent == nil {
			s.retainedByExtent = make(map[int64]map[journalRetirementRange]uint64)
		}
		spans = make(map[journalRetirementRange]uint64)
		s.retainedByExtent[extents[at].base] = spans
	}
	spans[span]++
	s.retainedSourceOwners++
	// An existing parent keeps this counter positive while Close is waiting.
	// New parents are prohibited once Close marks the owner closed.
	s.reads.Add(1)
	return &journalRetainedSource{owner: s, span: span, extent: extents[at].base}, nil
}

func (source *journalRetainedSource) retire() { source.releaseSource(true) }

func (source *journalRetainedSource) release() { source.releaseSource(false) }

func (source *journalRetainedSource) releaseSource(deferForCapture bool) {
	s := source.owner
	s.mu.Lock()
	defer s.mu.Unlock()
	if source.released || source.retiring {
		return
	}
	if captures := s.captures[source.span.group]; deferForCapture && captures != nil {
		source.retiring = true
		captures.last.retired = append(captures.last.retired, source)
		return
	}
	source.released = true
	s.releaseSourceLocked(source)
}

func (s *journalSegmentStorage) releaseSourceLocked(source *journalRetainedSource) {
	span, spans := source.span, s.retainedByExtent[source.extent]
	count := spans[span]
	if count == 0 || s.retainedSourceOwners == 0 {
		panic("invalid retained journal source release")
	}
	if count == 1 {
		delete(spans, span)
		if len(spans) == 0 {
			delete(s.retainedByExtent, source.extent)
		}
		s.markExtentDirtyLocked(source.extent)
		s.releaseEpoch++
		if s.groupReleases == nil {
			s.groupReleases = make(map[uint64]uint64)
		}
		s.groupReleases[span.group]++
	} else {
		spans[span] = count - 1
	}
	s.retainedSourceOwners--
	s.reads.Done()
}
