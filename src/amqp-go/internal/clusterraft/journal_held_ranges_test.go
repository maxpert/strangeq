package clusterraft

import (
	"math/rand"
	"slices"
	"sort"
	"testing"

	"github.com/stretchr/testify/require"
)

// holdSpansForTest takes n holds on span, which lies in the extent at base.
func holdSpansForTest(t testing.TB, s *journalSegmentStorage, base int64, span journalRetirementRange, n int) {
	t.Helper()
	s.mu.Lock()
	defer s.mu.Unlock()
	for range n {
		require.NoError(t, s.holdSpanLocked(base, span, 1))
	}
}

// heldRefsLocked reports the holds on the range of span's group that contains
// span.start, or 0. The caller holds s.mu.
func heldRefsLocked(s *journalSegmentStorage, span journalRetirementRange) uint32 {
	for _, groups := range s.retainedByExtent {
		set := groups[span.group]
		if set == nil {
			continue
		}
		if i := set.find(span.start); i >= 0 && span.start < set.ranges[i].end {
			return set.ranges[i].refs
		}
	}
	return 0
}

// TestHeldRangesMatchExactModel checks held ranges against an exact count per
// span (I3): every held span lies in exactly one range of its own group and
// extent, a range's holds are the holds of the spans inside it, a range never
// grows past journalHeldRangeMax by extension, and the byte and range counters
// match the ranges.
func TestHeldRangesMatchExactModel(t *testing.T) {
	const extentSize = 1 << 20
	bases := []int64{0, extentSize}
	gaps := []int64{0, 1, journalHeldGap - 1, journalHeldGap, journalHeldGap + 1, 70 << 10}
	// The fast tier runs a sample; the full tier runs every seed at full length.
	seeds, ops := int64(200), 400
	if testing.Short() {
		seeds, ops = 40, 200
	}
	for seed := int64(0); seed < seeds; seed++ {
		rng := rand.New(rand.NewSource(seed))
		type key struct {
			base  int64
			group uint64
		}
		// Each group's commands are disjoint, as in a journal.
		pool := map[key][]journalRetirementRange{}
		for _, base := range bases {
			for group := uint64(1); group <= 3; group++ {
				at := base + int64(rng.Intn(64))
				for {
					at += gaps[rng.Intn(len(gaps))]
					size := int64(16 + rng.Intn(3<<10))
					if rng.Intn(20) == 0 {
						size = 80 << 10 // one span longer than journalHeldRangeMax
					}
					if at+size > base+extentSize {
						break
					}
					pool[key{base, group}] = append(pool[key{base, group}], journalRetirementRange{group: group, start: at, end: at + size})
					at += size
				}
			}
		}
		keys := make([]key, 0, len(pool))
		for k := range pool {
			keys = append(keys, k)
		}
		s := &journalSegmentStorage{}
		model := map[key]map[journalRetirementRange]int{}
		for op := range ops {
			k := keys[rng.Intn(len(keys))]
			if model[k] == nil {
				model[k] = map[journalRetirementRange]int{}
			}
			if held := model[k]; len(held) != 0 && rng.Intn(3) == 0 {
				var spans []journalRetirementRange
				for span := range held {
					spans = append(spans, span)
				}
				slices.SortFunc(spans, func(a, b journalRetirementRange) int { return cmpInt64(a.start, b.start) })
				span := spans[rng.Intn(len(spans))]
				require.NotPanics(t, func() {
					s.mu.Lock()
					defer s.mu.Unlock()
					s.releaseSpanLocked(k.base, span, 1)
				}, "I3: the release of held span %v finds its range", span)
				if held[span]--; held[span] == 0 {
					delete(held, span)
				}
			} else {
				// Mostly in journal order, sometimes out of order.
				candidates := pool[k]
				i := rng.Intn(len(candidates))
				if rng.Intn(4) != 0 {
					i = min(len(candidates)-1, op*len(candidates)/ops+rng.Intn(3))
				}
				span := candidates[i]
				holdSpansForTest(t, s, k.base, span, 1)
				model[k][span]++
			}
			requireHeldMatchesModel(t, s, extentSize, func(base int64, group uint64) map[journalRetirementRange]int {
				return model[key{base, group}]
			}, bases)
		}
	}
}

func requireHeldMatchesModel(t *testing.T, s *journalSegmentStorage, extentSize int64,
	model func(base int64, group uint64) map[journalRetirementRange]int, bases []int64) {
	t.Helper()
	s.mu.Lock()
	defer s.mu.Unlock()
	bytes := map[uint64]int64{}
	var ranges uint64
	for _, base := range bases {
		for group := uint64(1); group <= 3; group++ {
			held := model(base, group)
			set := s.retainedByExtent[base][group]
			live := 0
			for _, n := range held {
				live += n
			}
			if live == 0 {
				require.Nil(t, set, "I3: no held span of group %d in extent %d leaves no range", group, base)
				continue
			}
			require.NotNil(t, set, "I3: group %d holds spans in extent %d", group, base)
			for i := 1; i < len(set.ranges); i++ {
				require.Less(t, set.ranges[i-1].end, set.ranges[i].start+1, "I3: ranges are sorted and disjoint")
			}
			// Sorted and disjoint, so the only range that can contain a span is the last one
			// starting at or before it.
			refs := make([]uint32, len(set.ranges))
			for span, n := range held {
				inside := set.find(span.start)
				require.True(t, inside >= 0 && span.end <= set.ranges[inside].end,
					"I3: held span %v of group %d lies in no range", span, group)
				refs[inside] += uint32(n)
			}
			for i, r := range set.ranges {
				require.Equal(t, refs[i], r.refs, "I3: range [%d,%d) holds what its spans hold", r.start, r.end)
				require.NotZero(t, r.refs, "I3: a range with no hold is gone")
				require.True(t, base <= r.start && r.end <= base+extentSize, "I3: range [%d,%d) lies in extent %d", r.start, r.end, base)
				if r.end-r.start > journalHeldRangeMax {
					// Only a lone span longer than the cap makes a longer range.
					found := false
					for span := range held {
						found = found || (span.start == r.start && span.end == r.end)
					}
					require.True(t, found, "I3: range [%d,%d) grew past journalHeldRangeMax", r.start, r.end)
				}
				bytes[group] += r.end - r.start
				ranges++
			}
		}
	}
	for group := uint64(1); group <= 3; group++ {
		require.Equal(t, bytes[group], s.heldByGroupBytes[group], "I3: group %d's held bytes are its ranges' bytes", group)
		exact := int64(0)
		for _, base := range bases {
			for span := range model(base, group) {
				exact += span.end - span.start
			}
		}
		require.GreaterOrEqual(t, s.heldByGroupBytes[group], exact, "I10: held bytes are at least the exact bytes")
	}
	require.Equal(t, ranges, s.heldRanges, "I3: the node counts its live ranges")
}

func TestHeldRangeCoalescesConsecutiveSpansOfOneGroup(t *testing.T) {
	s := &journalSegmentStorage{}
	const n = journalHeldRangeMax / 200 // as many as fit one range
	for i := range int64(n) {
		start := i * 200
		holdSpansForTest(t, s, 0, journalRetirementRange{group: 1, start: start, end: start + 150}, 1)
		holdSpansForTest(t, s, 0, journalRetirementRange{group: 2, start: start + 150, end: start + 200}, 1)
	}
	require.Len(t, s.retainedByExtent[0][1].ranges, 1, "consecutive spans of one group share a range")
	require.Len(t, s.retainedByExtent[0][2].ranges, 1)
	require.Equal(t, uint64(2), s.heldRanges)
	require.Equal(t, int64((n-1)*200+150), s.heldByGroupBytes[1], "a group's bytes include its gaps, never another group's")
}

func TestHeldRangeReleaseOfUnheldSpanPanics(t *testing.T) {
	s := &journalSegmentStorage{}
	held := journalRetirementRange{group: 1, start: 100, end: 200}
	holdSpansForTest(t, s, 0, held, 1)
	for _, span := range []journalRetirementRange{
		{group: 2, start: 100, end: 200}, // another group's range
		{group: 1, start: 150, end: 250}, // runs past the range
		{group: 1, start: 50, end: 90},   // before every range
	} {
		require.Panics(t, func() {
			s.mu.Lock()
			defer s.mu.Unlock()
			s.releaseSpanLocked(0, span, 1)
		}, "release of %v", span)
	}
	require.Equal(t, uint32(1), s.retainedByExtent[0][1].ranges[0].refs, "a refused release changes nothing")
}

func TestHeldRangeRefusesAnOverlappingSpan(t *testing.T) {
	s := &journalSegmentStorage{}
	holdSpansForTest(t, s, 0, journalRetirementRange{group: 1, start: 100, end: 200}, 1)
	holdSpansForTest(t, s, 0, journalRetirementRange{group: 1, start: 100 << 10, end: 101 << 10}, 1)
	for _, span := range []journalRetirementRange{{group: 1, start: 150, end: 300}, {group: 1, start: 99 << 10, end: 100<<10 + 1}} {
		s.mu.Lock()
		err := s.holdSpanLocked(0, span, 1)
		s.mu.Unlock()
		require.ErrorIs(t, err, errJournalCorrupt, "span %v", span)
	}
	require.Equal(t, uint64(2), s.heldRanges, "a refused hold changes nothing")
	require.Equal(t, int64(100+1<<10), s.heldByGroupBytes[1])
}

// I4: only a range's last release frees bytes, marks its extent dirty and moves
// its own group's release mark.
func TestHeldRangeDeathMarksDirtyAndBumpsGroupReleases(t *testing.T) {
	s := &journalSegmentStorage{}
	first := journalRetirementRange{group: 1, start: 100, end: 200}
	second := journalRetirementRange{group: 1, start: 300, end: 400}
	other := journalRetirementRange{group: 2, start: 200, end: 300}
	holdSpansForTest(t, s, 0, first, 1)
	holdSpansForTest(t, s, 0, second, 1)
	holdSpansForTest(t, s, 0, other, 1)
	release := func(span journalRetirementRange) {
		s.mu.Lock()
		defer s.mu.Unlock()
		s.releaseSpanLocked(0, span, 1)
	}
	release(first)
	require.Empty(t, s.dirtyExtents, "I4: a range with a live span frees no bytes")
	require.Zero(t, s.groupReleases[1])
	require.Equal(t, int64(300), s.heldByGroupBytes[1], "the range keeps its bytes until it dies")
	epoch := s.releaseEpoch
	release(second)
	require.Contains(t, s.dirtyExtents, int64(0), "I4: the range's death marks its extent dirty")
	require.Equal(t, uint64(1), s.groupReleases[1], "I4: the range's death moves its group's release mark")
	require.Zero(t, s.groupReleases[2], "I4: another group's mark does not move")
	require.Equal(t, epoch+1, s.releaseEpoch)
	require.Zero(t, s.heldByGroupBytes[1])
	require.Nil(t, s.retainedByExtent[0][1], "an empty set leaves the index")
	release(other)
	require.Empty(t, s.retainedByExtent, "an extent with no ranges leaves the index")
	require.Zero(t, s.heldRanges)
}

// punchBoundStore is one covered, sealed 8 MiB extent behind an active one, ready to plan.
func punchBoundStore() *journalSegmentStorage {
	const size = 8 << 20
	extents := []journalSegmentExtent{
		{id: 100, firstSequence: 10, base: 0, sealedBytes: size},
		{id: 103, firstSequence: 11, base: size},
	}
	return &journalSegmentStorage{
		pinsLoaded:       true,
		checkpointOwners: journalCheckpointOwnerSpans{},
		manifest: journalSegmentManifest{extentBytes: size, extents: extents,
			checkpoint: journalSegmentCheckpointRef{sequence: 10, end: size, name: "ck"}},
		completedEnd: 2 * size,
	}
}

func plannedPunchBytes(s *journalSegmentStorage) int64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	var n int64
	for _, r := range s.planPunchLocked(true) {
		n += r.end - r.start
	}
	return n
}

// I4: after a partial release a surviving span keeps its whole range, so the plan may punch less
// than it would with exact spans. A live range holds at most perRange bytes beyond its survivors and
// sits against them, so it shortens the free intervals on either side and never splits one. Each
// exact free interval therefore loses at most the range bytes inside it plus one run too short to
// punch (when the shortened interval drops under the minimum run) and its alignment. When every
// exact free interval is long enough that no shortened one can drop under the minimum run, only
// the alignment remains.
//
// perRange is the ruled 16 KiB cap, written as a literal so a wider journalHeldRangeMax turns the
// tight bound red. At 64 KiB, survivors 64-128 KiB apart left every gap under journalPunchMinRun
// and the plan punched nearly nothing (7.4 MiB exact against 0-123 KiB held). Each band logs its
// reclaim totals so the cost of the cap at a given survivor spacing stays visible.
func TestPunchLossBoundedByLiveRanges(t *testing.T) {
	const perRange = 16 << 10 // the ruled cap, independent of journalHeldRangeMax
	const shortRun = journalPunchMinRun + 2*journalPunchAlign
	for _, band := range []struct {
		name          string
		spacing, wide int64
		tight         bool
		keep          float64 // the ruled floor on punch reclaim kept, totalled over the seeds
	}{
		{"64-128KiB", 64 << 10, 64 << 10, false, 0.68}, // measured 68.9%; 64 KiB ranges kept ~1%
		{"128-256KiB", 128 << 10, 128 << 10, true, 0.92},
		{"sparse", 2*perRange + shortRun, 256 << 10, true, 0.93}, // both neighbours shorten an interval
	} {
		var exactTotal, heldTotal int64
		for seed := int64(0); seed < 20; seed++ {
			rng := rand.New(rand.NewSource(seed))
			var spans []journalRetirementRange
			for at := int64(rng.Intn(512)); ; {
				size := int64(200 + rng.Intn(2<<10))
				if at+size > 8<<20 {
					break
				}
				spans = append(spans, journalRetirementRange{group: 1, start: at, end: at + size})
				at += size + int64(rng.Intn(256)) // frames and other groups' records between commands
			}
			var survivors []journalRetirementRange
			for next := int64(rng.Intn(64 << 10)); ; next += band.spacing + rng.Int63n(band.wide) {
				i := sort.Search(len(spans), func(i int) bool { return spans[i].start >= next })
				if i == len(spans) {
					break
				}
				survivors = append(survivors, spans[i])
				next = spans[i].end
			}
			fragmented, exact := punchBoundStore(), punchBoundStore()
			for _, span := range spans {
				holdSpansForTest(t, fragmented, 0, span, 1)
			}
			kept := map[journalRetirementRange]bool{}
			for _, span := range survivors {
				kept[span] = true
				holdSpansForTest(t, exact, 0, span, 1)
			}
			for _, span := range spans {
				if !kept[span] {
					fragmented.mu.Lock()
					fragmented.releaseSpanLocked(0, span, 1)
					fragmented.mu.Unlock()
				}
			}
			require.Equal(t, uint64(len(survivors)), exact.heldRanges, "the exact store holds each survivor alone")
			live := int64(fragmented.heldRanges)
			require.NotZero(t, live)
			got, want := plannedPunchBytes(fragmented), plannedPunchBytes(exact)
			require.LessOrEqual(t, got, want, "%s seed %d: held ranges are a superset of the exact spans", band.name, seed)
			loss := want - got
			exactTotal, heldTotal = exactTotal+want, heldTotal+got
			require.LessOrEqual(t, loss, live*perRange+(live+1)*shortRun,
				"I4: %s seed %d: punch loss %d over %d live ranges", band.name, seed, loss, live)
			if band.tight {
				require.LessOrEqual(t, loss, live*perRange+(live+1)*2*journalPunchAlign,
					"I4: %s seed %d: punch loss %d exceeds 16 KiB x %d live ranges", band.name, seed, loss, live)
			}
		}
		share := float64(heldTotal) / float64(exactTotal)
		t.Logf("%s: exact plan %d, held-range plan %d (%.1f%%)", band.name, exactTotal, heldTotal, 100*share)
		require.GreaterOrEqual(t, share, band.keep, "I4: %s: held ranges keep %.1f%% of exact punch reclaim",
			band.name, 100*share)
	}
}
