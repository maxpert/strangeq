package clusterraft

import (
	"sync"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/maxpert/amqp-go/internal/clusterproposal"
)

// spanHoldRefs reports the holds on the range holding span, under s.mu.
func spanHoldRefs(s *journalSegmentStorage, span journalRetirementRange) uint32 {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return heldRefsLocked(s, span)
}

// TestSpanHoldLimitCountsRangesNotRefs pins I9: the node-wide limit bounds live
// held ranges, which is what retention costs in memory, not holds. Two queues of
// 8M headed messages (a body and a head ref each) hold 32M refs in a handful of
// ranges and must not trip it; a new range past the limit is refused and
// changes nothing.
func TestSpanHoldLimitCountsRangesNotRefs(t *testing.T) {
	_, reader, extentBytes := pinFixtureStore(t, false)
	store := reader.store
	const refs = 2 * 8 << 20
	a := journalRetirementRange{group: 11, start: 10, end: 20}
	b := journalRetirementRange{group: 12, start: extentBytes + 10, end: extentBytes + 20}
	require.NoError(t, store.retainSpan(a, refs))
	require.NoError(t, store.retainSpan(b, refs), "I9: 32M refs in two ranges stay under the range limit")
	require.Equal(t, uint32(refs), spanHoldRefs(store, a))
	require.Equal(t, uint32(refs), spanHoldRefs(store, b))

	store.mu.Lock()
	live := store.heldRanges
	store.heldRanges = maxJournalHeldRanges
	store.mu.Unlock()
	c := journalRetirementRange{group: 13, start: 30, end: 40}
	require.ErrorIs(t, store.retainSpan(c, 1), errJournalTooLarge, "I9: a range past the limit is refused")
	require.NoError(t, store.retainSpan(a, 1), "I9: a hold inside a live range adds no range")
	require.Zero(t, spanHoldRefs(store, c), "I9: a refused hold changes nothing")
	store.mu.Lock()
	store.heldRanges = live
	store.mu.Unlock()

	store.releaseSpans(a.group, []clusterproposal.SpanHold{{Start: a.start, End: a.end, N: refs + 1}})
	store.releaseSpans(b.group, []clusterproposal.SpanHold{{Start: b.start, End: b.end, N: refs}})
	store.mu.RLock()
	defer store.mu.RUnlock()
	require.Empty(t, store.retainedByExtent)
	require.Zero(t, store.heldRanges)
}

// TestSpanReleaseWaitsForCapturesInOrder pins I5: a release while a capture of
// its group is open stays held until that capture and every older one finish,
// with its count intact, including when a newer capture finishes first. Other
// groups' releases never wait.
func TestSpanReleaseWaitsForCapturesInOrder(t *testing.T) {
	_, reader, extentBytes := pinFixtureStore(t, false)
	store := reader.store
	a := journalRetirementRange{group: 11, start: 10, end: 20}
	b := journalRetirementRange{group: 11, start: extentBytes + 10, end: extentBytes + 20}
	other := journalRetirementRange{group: 12, start: 30, end: 40}
	require.NoError(t, store.retainSpan(a, 5))
	require.NoError(t, store.retainSpan(b, 2))
	require.NoError(t, store.retainSpan(other, 1))

	older, err := store.pinCapture(11)
	require.NoError(t, err)
	store.releaseSpans(a.group, []clusterproposal.SpanHold{{Start: a.start, End: a.end, N: 2}})
	store.releaseSpans(a.group, []clusterproposal.SpanHold{{Start: a.start, End: a.end, N: 1}})
	newer, err := store.pinCapture(11)
	require.NoError(t, err)
	store.releaseSpans(b.group, []clusterproposal.SpanHold{{Start: b.start, End: b.end, N: 2}})
	store.releaseSpans(other.group, []clusterproposal.SpanHold{{Start: other.start, End: other.end, N: 1}})
	require.Zero(t, spanHoldRefs(store, other), "I5: another group's release does not wait")
	require.Equal(t, uint32(5), spanHoldRefs(store, a), "I5: a release under a capture stays held")
	require.Equal(t, uint32(2), spanHoldRefs(store, b), "I5: a release under a capture stays held")

	newer()
	require.Equal(t, uint32(2), spanHoldRefs(store, b), "I5: a newer capture finishing first hands its releases to the older one")
	require.Equal(t, uint32(5), spanHoldRefs(store, a))
	older()
	require.Equal(t, uint32(2), spanHoldRefs(store, a), "I5: the oldest capture's completion releases every deferred count")
	require.Zero(t, spanHoldRefs(store, b), "I5: the oldest capture's completion releases what newer ones handed it")

	store.releaseSpans(a.group, []clusterproposal.SpanHold{{Start: a.start, End: a.end, N: 2}})
	require.Zero(t, spanHoldRefs(store, a))
	store.mu.RLock()
	defer store.mu.RUnlock()
	require.Empty(t, store.captures)
	require.Zero(t, store.heldRanges)
}

// testSpanHold is one hold on a span, released at most once, so a test can
// defer the release and still release it early.
type testSpanHold struct {
	store *journalSegmentStorage
	span  journalRetirementRange
	once  sync.Once
}

func retainForTest(store *journalSegmentStorage, span journalRetirementRange) (*testSpanHold, error) {
	if err := store.retainSpan(span, 1); err != nil {
		return nil, err
	}
	return &testSpanHold{store: store, span: span}, nil
}

func (h *testSpanHold) release() {
	h.once.Do(func() {
		h.store.releaseSpans(h.span.group, []clusterproposal.SpanHold{{Start: h.span.start, End: h.span.end, N: 1}})
	})
}

// heldRefsTotalLocked sums the holds of every live range on the node. The
// caller holds s.mu.
func heldRefsTotalLocked(s *journalSegmentStorage) uint64 {
	var total uint64
	for _, groups := range s.retainedByExtent {
		for _, set := range groups {
			for _, r := range set.ranges {
				total += uint64(r.refs)
			}
		}
	}
	return total
}
