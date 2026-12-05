package clusterraft

import (
	"fmt"
	"math/rand"
	"slices"
	"testing"

	"github.com/stretchr/testify/require"
)

// punchModel keeps every range that holds bytes (leased, pinned, read, or
// being/already punched), next to the structures the planner reads, so the
// plan can be checked byte by byte.
type punchModel struct {
	store   *journalSegmentStorage
	rng     *rand.Rand
	holders []journalReadRange
}

func (m *punchModel) mark(start, end int64) {
	m.holders = append(m.holders, journalReadRange{start: start, end: end})
}

// held reports whether a holder covers the byte at offset.
func (m *punchModel) held(offset int64) bool {
	for _, h := range m.holders {
		if h.start <= offset && offset < h.end {
			return true
		}
	}
	return false
}

// cuts returns 0, the extent's size, and every holder bound inside it, in
// order: whether a byte is held changes only at a cut, so the first byte
// after each cut speaks for every byte up to the next one.
func (m *punchModel) cuts(extent journalSegmentExtent) []int64 {
	cuts := []int64{0, extent.sealedBytes}
	for _, h := range m.holders {
		for _, at := range []int64{h.start - extent.base, h.end - extent.base} {
			if at > 0 && at < extent.sealedBytes {
				cuts = append(cuts, at)
			}
		}
	}
	slices.Sort(cuts)
	return slices.Compact(cuts)
}

// randomRange returns a random unaligned range inside extent i, at most limit bytes.
func (m *punchModel) randomRange(i int, limit int64) (int64, int64) {
	extent := m.store.manifest.extents[i]
	size := extent.sealedBytes
	if size == 0 {
		size = 1 << 20
	}
	length := 1 + m.rng.Int63n(limit)
	start := m.rng.Int63n(size)
	return extent.base + start, extent.base + min(size, start+length)
}

func newPunchModel(seed int64) (*punchModel, int, map[uint64]bool, map[uint64]bool) {
	rng := rand.New(rand.NewSource(seed))
	n := 3 + rng.Intn(4)
	extents := make([]journalSegmentExtent, n)
	base := int64(0)
	for i := range extents {
		extents[i] = journalSegmentExtent{id: uint64(100 + i*3), firstSequence: uint64(10 + i), base: base}
		if i < n-1 {
			extents[i].sealedBytes = 256<<10 + rng.Int63n(768<<10)
			base += extents[i].sealedBytes
		}
	}
	covered := 1 + rng.Intn(n-1)
	store := &journalSegmentStorage{
		pinsLoaded:       true,
		checkpointOwners: journalCheckpointOwnerSpans{},
		manifest: journalSegmentManifest{
			extentBytes: 1 << 20, extents: extents,
			checkpoint: journalSegmentCheckpointRef{
				sequence: extents[covered].firstSequence - 1, end: extents[covered].base, name: "ck",
			},
		},
		completedEnd: base + 1<<20,
	}
	m := &punchModel{store: store, rng: rng}
	roots, retiring := map[uint64]bool{}, map[uint64]bool{}
	for i := range extents {
		if rng.Intn(5) == 0 {
			// Replay reads an owner's retained entries, so they are held.
			for range 1 + rng.Intn(3) {
				start, end := m.randomRange(i, 100<<10)
				store.checkpointOwners[extents[i].id] = append(store.checkpointOwners[extents[i].id], journalReadRange{start: start, end: end})
				m.mark(start, end)
			}
		}
		if rng.Intn(7) == 0 {
			roots[extents[i].id] = true
		}
		if rng.Intn(9) == 0 && len(retiring) == 0 {
			retiring[extents[i].id] = true
			store.retiring = []journalSegmentExtent{extents[i]}
		}
	}
	if len(roots) > 0 {
		var rooted []journalSegmentExtent
		for _, extent := range extents {
			if roots[extent.id] {
				rooted = append(rooted, extent)
			}
		}
		store.processRoots = &journalProcessRoots{physicalManifest: journalSegmentManifest{extents: rooted}}
	}
	return m, covered, roots, retiring
}

func TestPunchPlanNeverCoversProtectedBytes(t *testing.T) {
	planned := 0
	for seed := int64(0); seed < 500; seed++ {
		m, covered, roots, retiring := newPunchModel(seed)
		store, rng := m.store, m.rng
		extents := store.manifest.extents
		n := len(extents)

		store.retainedByExtent = nil
		for range rng.Intn(9) {
			i := rng.Intn(n)
			start, end := m.randomRange(i, 150<<10)
			span := journalRetirementRange{group: uint64(1 + rng.Intn(3)), start: start, end: end}
			// Commands of one group never overlap; a random span that would is not drawn.
			store.mu.Lock()
			err := store.holdSpanLocked(extents[i].base, span, 1)
			if err == nil && rng.Intn(2) == 1 {
				err = store.holdSpanLocked(extents[i].base, span, 1)
			}
			store.mu.Unlock()
			if err == nil {
				m.mark(start, end)
			}
		}
		store.pins = map[journalPinOwner]journalPinSet{}
		for o := range rng.Intn(4) {
			var pins journalPinSet
			for range rng.Intn(6) {
				start, end := m.randomRange(rng.Intn(n), 150<<10)
				pins.spans = append(pins.spans, journalRetirementRange{group: 1, start: start, end: end})
				m.mark(start, end)
			}
			store.pins[journalPinOwner{group: 1, name: fmt.Sprint("owner", o)}] = pins
		}
		store.readRanges = map[*journalReadRange]struct{}{}
		for range rng.Intn(4) {
			start, _ := m.randomRange(rng.Intn(n), 1)
			end := min(start+1+rng.Int63n(300<<10), extents[n-1].base+1<<20)
			store.readRanges[&journalReadRange{start: start, end: end}] = struct{}{}
			m.mark(start, end)
		}
		for range rng.Intn(3) {
			start, end := m.randomRange(rng.Intn(n), 200<<10)
			store.punching = append(store.punching, journalReadRange{start: start, end: end})
			m.mark(start, end)
		}
		store.punched = map[uint64][]journalReadRange{}
		for range rng.Intn(3) {
			i := rng.Intn(n)
			start, end := m.randomRange(i, 200<<10)
			store.punched[extents[i].id] = append(store.punched[extents[i].id], journalReadRange{start: start, end: end})
			m.mark(start, end)
		}

		full := seed%2 == 0
		store.dirtyExtents = map[int64]struct{}{}
		for _, extent := range extents {
			if rng.Intn(2) == 0 {
				store.dirtyExtents[extent.base] = struct{}{}
			}
		}
		dirtyBefore := map[int64]struct{}{}
		for base := range store.dirtyExtents {
			dirtyBefore[base] = struct{}{}
		}

		expected := []journalPunchRange{}
		wantDirty := map[int64]struct{}{}
		for base := range dirtyBefore {
			wantDirty[base] = struct{}{}
		}
		for _, extent := range extents[:covered] {
			if roots[extent.id] || retiring[extent.id] {
				continue
			}
			if _, dirty := dirtyBefore[extent.base]; !full && !dirty {
				continue
			}
			delete(wantDirty, extent.base)
			run := int64(-1)
			emit := func(from, to int64) {
				from = (from + journalPunchAlign - 1) / journalPunchAlign * journalPunchAlign
				to = to / journalPunchAlign * journalPunchAlign
				if to-from >= journalPunchMinRun {
					expected = append(expected, journalPunchRange{
						extent: extent.id, base: extent.base, start: extent.base + from, end: extent.base + to,
					})
				}
			}
			cuts := m.cuts(extent)
			for _, b := range cuts[:len(cuts)-1] {
				held := m.held(extent.base + b)
				switch {
				case !held && run < 0:
					run = b
				case held && run >= 0:
					emit(run, b)
					run = -1
				}
			}
			if run >= 0 {
				emit(run, extent.sealedBytes)
			}
		}

		got := store.planPunchLocked(full)
		if got == nil {
			got = []journalPunchRange{}
		}
		require.Equal(t, expected, got, "seed %d (full=%v, covered=%d)", seed, full, covered)
		require.Equal(t, wantDirty, store.dirtyExtents, "seed %d: only examined extents leave the dirty set", seed)

		for _, r := range got {
			planned++
			require.Zero(t, (r.start-r.base)%journalPunchAlign, "seed %d: start aligned on offset-base", seed)
			require.Zero(t, (r.end-r.base)%journalPunchAlign, "seed %d: end aligned on offset-base", seed)
			for _, holder := range m.holders {
				require.False(t, holder.start < r.end && holder.end > r.start, "seed %d: plan %+v covers held range %+v", seed, r, holder)
			}
			index := -1
			for i, extent := range extents {
				if extent.id == r.extent {
					index = i
				}
			}
			require.True(t, index >= 0 && index < covered, "seed %d: plan %+v is outside the covered extents", seed, r)
			require.False(t, roots[r.extent] || retiring[r.extent], "seed %d: plan %+v is in a whole-extent hold", seed, r)
			require.True(t, r.start >= extents[index].base && r.end <= extents[index].base+extents[index].sealedBytes)
		}
	}
	require.Greater(t, planned, 200, "the property must actually exercise non-empty plans")
}

// eligiblePunchModel returns a model, with no holders, whose covered extents
// include at least one that no whole-extent hold protects.
func eligiblePunchModel(t *testing.T) (*punchModel, int, map[uint64]bool, map[uint64]bool) {
	t.Helper()
	for seed := int64(1); seed < 100; seed++ {
		m, covered, roots, retiring := newPunchModel(seed)
		for _, extent := range m.store.manifest.extents[:covered] {
			if !roots[extent.id] && !retiring[extent.id] {
				return m, covered, roots, retiring
			}
		}
	}
	t.Fatal("no seed has an eligible extent")
	return nil, 0, nil, nil
}

func TestPunchPlanRefusesWhenStoreCannotPunch(t *testing.T) {
	m, covered, roots, retiring := eligiblePunchModel(t)
	store := m.store
	var target int64 = -1
	for _, extent := range store.manifest.extents[:covered] {
		if !roots[extent.id] && !retiring[extent.id] {
			target = extent.base
			break
		}
	}
	store.dirtyExtents = map[int64]struct{}{target: {}}
	require.NotEmpty(t, store.planPunchLocked(true), "the unmutated store plans")
	for name, mutate := range map[string]func(){
		"pins not loaded": func() { store.pinsLoaded = false },
		"closed":          func() { store.closed = true },
		"writer closed":   func() { store.writerClosed = true },
		"recovery error":  func() { store.recoveryErr = errJournalCorrupt },
		"no checkpoint":   func() { store.manifest.checkpoint = journalSegmentCheckpointRef{} },
	} {
		store.pinsLoaded, store.closed, store.writerClosed, store.recoveryErr = true, false, false, nil
		saved := store.manifest.checkpoint
		store.dirtyExtents = map[int64]struct{}{target: {}}
		mutate()
		require.Empty(t, store.planPunchLocked(true), name)
		require.Contains(t, store.dirtyExtents, target, "%s: a refused plan keeps the dirty mark", name)
		store.manifest.checkpoint = saved
	}
}

func TestPunchPlanKeepsDirtyOfExtentsItCannotExamine(t *testing.T) {
	m, covered, roots, retiring := eligiblePunchModel(t)
	store := m.store
	extents := store.manifest.extents
	store.dirtyExtents = map[int64]struct{}{-12345: {}}
	for _, extent := range extents {
		store.dirtyExtents[extent.base] = struct{}{}
	}
	require.NotEmpty(t, store.planPunchLocked(false), "an unprotected covered extent is planned")
	for i, extent := range extents {
		_, dirty := store.dirtyExtents[extent.base]
		held := i >= covered || roots[extent.id] || retiring[extent.id]
		require.Equal(t, held, dirty, "extent %d: dirty stays only while it cannot be examined", i)
	}
	require.NotContains(t, store.dirtyExtents, int64(-12345), "a dirty mark for an extent that no longer exists is dropped")
}

func TestPunchPlanWithNothingDirtyDoesNoWork(t *testing.T) {
	m, _, _, _ := eligiblePunchModel(t)
	require.Empty(t, m.store.planPunchLocked(false))
	require.NotEmpty(t, m.store.planPunchLocked(true), "a full pass ignores the dirty set")
}

func dirtySnapshot(s *journalSegmentStorage) map[int64]struct{} {
	s.mu.RLock()
	defer s.mu.RUnlock()
	out := map[int64]struct{}{}
	for base := range s.dirtyExtents {
		out[base] = struct{}{}
	}
	return out
}

func TestRetainRefusesRangeBeingPunched(t *testing.T) {
	_, reader, extentBytes := pinFixtureStore(t, false)
	store := reader.store
	require.GreaterOrEqual(t, extentBytes, int64(64))
	held, err := retainForTest(store, journalRetirementRange{group: 11, start: 12, end: 18})
	require.NoError(t, err)
	defer held.release()

	store.mu.Lock()
	store.punching = []journalReadRange{{start: 10, end: 20}}
	owners := heldRefsTotalLocked(store)
	store.mu.Unlock()
	for _, span := range []journalRetirementRange{
		{group: 11, start: 5, end: 11}, {group: 11, start: 19, end: 30},
		{group: 11, start: 12, end: 18}, {group: 11, start: 0, end: 40},
	} {
		lease, err := retainForTest(store, span)
		if err == nil {
			lease.release() // keep a failing run from hanging reader Close
		}
		require.ErrorIs(t, err, errJournalBusy, "span %+v overlaps the punching range", span)
	}
	// Ruling (b): reads of a held span go through the shared reader, and the
	// punch plan honors them too: a read over a range being punched is refused.
	_, err = reader.ReadAt(make([]byte, 4), 12)
	require.ErrorIs(t, err, errJournalBusy, "a shared read over a punching range is refused too")
	store.mu.RLock()
	require.Equal(t, owners, heldRefsTotalLocked(store), "a refusal leaves no lease behind")
	store.mu.RUnlock()

	for _, span := range []journalRetirementRange{{group: 11, start: 20, end: 30}, {group: 11, start: 0, end: 10}} {
		lease, err := retainForTest(store, span)
		require.NoError(t, err, "span %+v only touches the punching range", span)
		lease.release()
	}
	store.mu.Lock()
	store.punching = nil
	store.mu.Unlock()
	lease, err := retainForTest(store, journalRetirementRange{group: 11, start: 5, end: 11})
	require.NoError(t, err)
	lease.release()
}

func TestRegisterPinsRefusesRangeBeingPunched(t *testing.T) {
	_, reader, _ := pinFixtureStore(t, false)
	store := reader.store
	owner := journalPinOwner{group: 11, name: "raft-snap-p"}
	spans := func(start, end int64) journalPinSet {
		return journalPinSet{spans: []journalRetirementRange{{start: start, end: end}}}
	}
	store.mu.Lock()
	store.punching = []journalReadRange{{start: 10, end: 20}}
	store.mu.Unlock()
	for _, set := range []journalPinSet{spans(5, 11), spans(19, 30), spans(12, 18), spans(0, 40)} {
		require.ErrorIs(t, store.registerPins(owner, set), errJournalBusy, "pins %+v overlap the punching range", set.spans)
	}
	require.Empty(t, pinsSnapshot(store), "a refused registration leaves nothing behind")
	require.NoError(t, store.registerPins(owner, spans(20, 30)), "touching the range is not overlapping it")
	store.releasePins(owner)

	store.mu.Lock()
	store.punching = nil
	store.mu.Unlock()
	require.NoError(t, store.registerPins(owner, spans(5, 11)))
	store.releasePins(owner)
}

func TestReadRangeRefusesRangeBeingPunched(t *testing.T) {
	_, reader, _ := pinFixtureStore(t, false)
	store := reader.store
	store.mu.Lock()
	store.punching = []journalReadRange{{start: 10, end: 20}}
	store.mu.Unlock()
	for _, r := range [][2]int64{{5, 11}, {19, 30}, {12, 18}, {0, 40}} {
		_, err := store.pinReadRange(r[0], r[1])
		require.ErrorIs(t, err, errJournalBusy, "read [%d,%d) overlaps the punching range", r[0], r[1])
	}
	_, err := reader.ReadAt(make([]byte, 8), 8)
	require.ErrorIs(t, err, errJournalBusy, "the reader's own range pin is fenced too")
	store.mu.RLock()
	require.Empty(t, store.readRanges, "a refused read leaves no range behind")
	store.mu.RUnlock()

	release, err := store.pinReadRange(20, 30)
	require.NoError(t, err, "touching the range is not overlapping it")
	release()
	store.mu.Lock()
	store.punching = nil
	store.mu.Unlock()
	release, err = store.pinReadRange(5, 11)
	require.NoError(t, err)
	release()
}

func TestReclaimSkipsExtentBeingPunched(t *testing.T) {
	output, reader, _ := pinFixtureStore(t, false)
	store := reader.store
	old := store.path(manifestExtents(store)[0].id)
	require.FileExists(t, old)

	store.mu.Lock()
	store.punching = []journalReadRange{{start: 10, end: 20}}
	store.mu.Unlock()
	require.NoError(t, reclaimSealedFilesNow(output))
	require.FileExists(t, old, "an extent with a range being punched is not unlinked")

	store.mu.Lock()
	store.punching = nil
	store.mu.Unlock()
	require.NoError(t, reclaimSealedFilesNow(output))
	require.NoFileExists(t, old)
}

func TestPunchLeaseReleaseMarksExtentDirtyWhenSpanDies(t *testing.T) {
	_, reader, _ := pinFixtureStore(t, false)
	store := reader.store
	span := journalRetirementRange{group: 11, start: 10, end: 20}
	other := journalRetirementRange{group: 12, start: 10, end: 20}
	first, err := retainForTest(store, span)
	require.NoError(t, err)
	second, err := retainForTest(store, span)
	require.NoError(t, err)
	third, err := retainForTest(store, other)
	require.NoError(t, err)
	for _, lease := range []*testSpanHold{first, second, third} {
		defer lease.release() // keep a failing run from hanging reader Close
	}
	require.Empty(t, dirtySnapshot(store), "retaining dirties nothing")

	first.release()
	require.Empty(t, dirtySnapshot(store), "a lease with a sibling frees no bytes")
	second.release()
	require.Contains(t, dirtySnapshot(store), int64(0), "the span's last lease frees its bytes")

	store.mu.Lock()
	clear(store.dirtyExtents)
	store.mu.Unlock()
	third.release()
	require.Contains(t, dirtySnapshot(store), int64(0))
	store.mu.RLock()
	require.Empty(t, store.retainedByExtent, "an extent with no spans leaves the index")
	store.mu.RUnlock()
}

func TestPunchCaptureReleaseMarksExtentDirty(t *testing.T) {
	_, reader, _ := pinFixtureStore(t, false)
	store := reader.store
	span := journalRetirementRange{group: 11, start: 10, end: 20}
	lease, err := retainForTest(store, span)
	require.NoError(t, err)
	done, err := store.pinCapture(11)
	require.NoError(t, err)
	defer done()
	defer lease.release()
	lease.release()
	require.Empty(t, dirtySnapshot(store), "a lease retired into a capture still holds its bytes")
	done()
	require.Contains(t, dirtySnapshot(store), int64(0), "the capture's completion frees the bytes")
}

func TestPunchPinReleaseMarksExtentsDirty(t *testing.T) {
	_, reader, _ := pinFixtureStore(t, false)
	store := reader.store
	owner := journalPinOwner{group: 11, name: "raft-snap-d"}
	require.NoError(t, store.registerPins(owner, journalPinSet{spans: []journalRetirementRange{{start: 10, end: 20}}}))
	require.Empty(t, dirtySnapshot(store), "registering dirties nothing")
	store.releasePins(journalPinOwner{group: 9, name: "raft-snap-unknown"})
	require.Empty(t, dirtySnapshot(store), "releasing an unknown owner frees nothing")
	store.releasePins(owner)
	require.Contains(t, dirtySnapshot(store), int64(0))
}

func TestPunchReclaimProtectsExtentsByIndex(t *testing.T) {
	_, reader, extentBytes := pinFixtureStore(t, false)
	store := reader.store
	extents := manifestExtents(store)
	lease, err := retainForTest(store, journalRetirementRange{group: 11, start: 10, end: 20})
	require.NoError(t, err)
	defer lease.release()
	store.mu.RLock()
	protected := store.protectedExtentsLocked(extents[:1], nil, true)
	store.mu.RUnlock()
	require.Equal(t, []bool{true}, protected, "a leased extent is protected")
	lease.release()
	store.mu.RLock()
	protected = store.protectedExtentsLocked(extents[:1], nil, true)
	store.mu.RUnlock()
	require.Equal(t, []bool{false}, protected, "an extent whose last lease went is free")
	require.Equal(t, extentBytes, extents[1].base)
}
