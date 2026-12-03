package clusterraft

import (
	"bytes"
	"fmt"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

const (
	pcSmallExtent = 128 << 10
	pcSmallQuota  = 4 << 20 // always under pressure: the minimum reserve is 64 MiB
	pcBigQuota    = 1 << 30 // never under pressure at these write sizes
)

func setPressureIntervals(t *testing.T, checkpoint time.Duration) {
	t.Helper()
	oldCheckpoint, oldKick := pressureCheckpointInterval, pressureMaintenanceInterval
	pressureCheckpointInterval, pressureMaintenanceInterval = checkpoint, 0
	t.Cleanup(func() { pressureCheckpointInterval, pressureMaintenanceInterval = oldCheckpoint, oldKick })
}

type pcEnv struct {
	t     *testing.T
	node  *journalGroupNode
	store *journalSegmentStorage
}

func newPCEnv(t *testing.T, extent, quota int64) *pcEnv {
	t.Helper()
	node, err := openSegmentedGroupNode(t.TempDir(), true, false, extent, quota, nil, journalSegmentHooks{})
	require.NoError(t, err)
	node.writer.durability = &journalDurability{}
	t.Cleanup(func() { _ = node.close() })
	return &pcEnv{t: t, node: node, store: node.pinStore()}
}

func (e *pcEnv) open(id uint64, machine Machine, background bool) *Group {
	e.t.Helper()
	return openRefGroup(e.t, e.node, Config{
		ID: 1, GroupID: id, Dir: filepath.Join(e.node.dir, fmt.Sprintf("group-%d", id)), Peers: []uint64{1},
		Machine: machine, TickInterval: -1, SnapshotEntries: 1 << 40, SnapshotBytes: 1 << 40,
		BackgroundJournalCheckpoints: background,
	})
}

// rotateTo writes through the filler group until the journal has n extents.
func (e *pcEnv) rotateTo(filler *Group, n int) {
	e.t.Helper()
	body := bytes.Repeat([]byte{'f'}, 16<<10)
	for e.extentCount() < n {
		livenessPropose(e.t, filler, body)
	}
	require.NoError(e.t, waitTestLocalWrites(e.t.Context(), filler))
}

func (e *pcEnv) extentCount() int {
	e.store.mu.RLock()
	defer e.store.mu.RUnlock()
	return len(e.store.manifest.extents)
}

func groupSnapshotIndex(g *Group) uint64 {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.snapshotIndex
}

func groupEntries(g *Group) int {
	g.mu.Lock()
	defer g.mu.Unlock()
	return len(g.store.state.entries)
}

func groupFlag(g *Group) bool {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.pressureCheckpoint
}

// catalogLike returns a non-background group whose few entries sit in extent 0,
// next to a filler group that has rotated the journal to n extents.
func (e *pcEnv) catalogLike(extents int) (catalog, filler *Group) {
	e.t.Helper()
	catalog = e.open(10, &testMachine{}, false)
	for range 4 {
		livenessPropose(e.t, catalog, bytes.Repeat([]byte{'c'}, 64))
	}
	filler = e.open(11, livenessMachine{}, false)
	e.rotateTo(filler, extents)
	return catalog, filler
}

func TestPressureCheckpointCatalogEntriesInSealedExtentSmall(t *testing.T) {
	setPressureIntervals(t, 0)
	env := newPCEnv(t, pcSmallExtent, pcSmallQuota)
	catalog, _ := env.catalogLike(3)
	require.NotZero(t, groupEntries(catalog))
	require.True(t, catalog.groupQuota().underPressure())
	for range 3 {
		livenessTick(t, catalog)
	}
	require.Zero(t, groupEntries(catalog), "pressure checkpoint drops the entries in the sealed extent")
}

func TestPressureCheckpointCatalogEntriesInSealedExtent(t *testing.T) {
	setPressureIntervals(t, 0)
	env := newLivenessEnv(t, false)
	catalog := env.open(10, &testMachine{}, false)
	for range 4 {
		livenessPropose(t, catalog, bytes.Repeat([]byte{'c'}, 64))
	}
	data := env.open(11, livenessMachine{}, false)
	body := bytes.Repeat([]byte{'x'}, livenessFillBytes)
	release := data.holdCheckpoints(0)
	env.fillToPressure(func() { livenessPropose(t, data, body) })
	require.NoError(t, waitTestLocalWrites(t.Context(), data))
	release()
	for range 3 {
		livenessTick(t, catalog)
	}
	require.Zero(t, groupEntries(catalog), env.diagnostics())
}

func TestPressureCheckpointReplacesStaleSnapshotPins(t *testing.T) {
	setPressureIntervals(t, 0)
	env, group, machine, groupID := livenessStuckSetup(t, false)
	oldName := func() string {
		group.mu.Lock()
		defer group.mu.Unlock()
		return group.store.state.snapshot.name
	}()
	require.NotEmpty(t, oldName)
	for range 50 {
		livenessTick(t, group)
		env.store.mu.RLock()
		_, held := env.store.pins[journalPinOwner{group: groupID, name: oldName}]
		env.store.mu.RUnlock()
		if !held {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	require.True(t, livenessPinsOnlyStuck(env, machine, groupID), env.diagnostics())
	machine.bodiesReadable(t, env.node)
}

func TestPressureCheckpointRateLimited(t *testing.T) {
	setPressureIntervals(t, time.Second)
	env := newPCEnv(t, pcSmallExtent, pcSmallQuota)
	catalog, filler := env.catalogLike(3)
	base := groupSnapshotIndex(catalog)
	livenessTick(t, catalog)
	first := groupSnapshotIndex(catalog)
	require.Greater(t, first, base)

	livenessPropose(t, catalog, bytes.Repeat([]byte{'d'}, 64))
	env.rotateTo(filler, env.extentCount()+1)
	require.NotZero(t, groupEntries(catalog))
	start := time.Now()
	for range 20 {
		livenessTick(t, catalog)
		time.Sleep(10 * time.Millisecond)
	}
	require.Less(t, time.Since(start), time.Second, "test timing assumption")
	require.Equal(t, first, groupSnapshotIndex(catalog), "no second pressure checkpoint inside the interval")

	time.Sleep(time.Second - time.Since(start) + 20*time.Millisecond)
	livenessTick(t, catalog)
	require.Greater(t, groupSnapshotIndex(catalog), first, "allowed again after the interval")
}

func TestNoPressureCheckpointWithoutPressure(t *testing.T) {
	setPressureIntervals(t, 0)
	env := newPCEnv(t, pcSmallExtent, pcBigQuota)
	catalog, _ := env.catalogLike(3) // within the 4-extent floor lag, so the floor does not fire
	require.False(t, catalog.groupQuota().underPressure())
	base := groupSnapshotIndex(catalog)
	for range 10 {
		livenessTick(t, catalog)
	}
	require.False(t, groupFlag(catalog))
	require.Equal(t, base, groupSnapshotIndex(catalog))
	require.NotZero(t, groupEntries(catalog))
}

func TestPressureCheckpointSkippedWhileHeld(t *testing.T) {
	setPressureIntervals(t, 0)
	env := newPCEnv(t, pcSmallExtent, pcSmallQuota)
	catalog, _ := env.catalogLike(3)
	catalog.mu.Lock()
	applied := catalog.applied
	catalog.mu.Unlock()
	release := catalog.holdCheckpoints(applied)
	base := groupSnapshotIndex(catalog)
	for range 5 {
		livenessTick(t, catalog)
	}
	require.Equal(t, base, groupSnapshotIndex(catalog), "a held transfer blocks pressure checkpoints")
	require.True(t, groupFlag(catalog), "the request waits for the hold")
	release()
	livenessTick(t, catalog)
	require.Greater(t, groupSnapshotIndex(catalog), base)
	require.False(t, groupFlag(catalog))
}

func TestPressureFlagSurvivesBusySlot(t *testing.T) {
	setPressureIntervals(t, 0)
	env := newPCEnv(t, pcSmallExtent, pcSmallQuota)
	machine := newRefTestMachine()
	group := env.open(12, machine, true)
	proposeRef(t, group, refTestBody(256, 'a'))
	filler := env.open(11, livenessMachine{}, false)
	env.rotateTo(filler, 3)

	base := groupSnapshotIndex(group)
	require.True(t, env.node.routineSnapshots.tryAcquire(999))
	for range 3 {
		livenessTick(t, group)
	}
	require.True(t, groupFlag(group), "busy slot keeps the request")
	require.Equal(t, base, groupSnapshotIndex(group))
	env.node.routineSnapshots.release()

	require.Eventually(t, func() bool {
		livenessTick(t, group)
		return groupSnapshotIndex(group) > base
	}, 5*time.Second, 20*time.Millisecond)
	require.False(t, groupFlag(group))
}

func TestPressureCheckpointKeepsReleaseRace(t *testing.T) {
	for _, background := range []bool{false, true} {
		t.Run(fmt.Sprintf("background=%v", background), func(t *testing.T) {
			setPressureIntervals(t, 0)
			env := newPCEnv(t, pcSmallExtent, pcSmallQuota)
			machine := newRefTestMachine()
			const groupID = 12
			group := env.open(groupID, machine, background)
			proposeRef(t, group, refTestBody(256, 'a'))
			machine.mu.Lock()
			ref := machine.msgs[1].ref
			machine.mu.Unlock()
			lease, err := retainForTest(env.store, journalRetirementRange{group: groupID, start: ref.SpanStart, end: ref.SpanEnd - 1})
			require.NoError(t, err)
			defer lease.release()
			// Held ranges count a release only when it frees bytes, so the machine drops its own
			// hold first: the test's lease is then the range's last.
			proposeRef(t, group, refTestAck(1))
			machine.encodeHook = lease.release // drops the last lease while the capture is encoded

			before := env.store.groupSpanReleases(groupID)
			group.mu.Lock()
			require.NoError(t, group.checkpoint())
			group.mu.Unlock()
			if background {
				group.mu.Lock()
				group.checkpointReleaseMark = 0
				group.mu.Unlock()
			}
			after := env.store.groupSpanReleases(groupID)
			require.Equal(t, before+1, after)
			group.mu.Lock()
			mark := group.checkpointReleaseMark
			group.mu.Unlock()
			if !background {
				require.Equal(t, before, mark, "the mark predates the release, so it re-arms the trigger")
				return
			}
			// Routine path: start the checkpoint through the pressure flag.
			machine.encodeHook = nil
			// The new body comes first, so it cannot extend the lease's range: the lease stays
			// that range's only hold.
			proposeRef(t, group, refTestBody(256, 'b'))
			lease2, err := retainForTest(env.store, journalRetirementRange{group: groupID, start: ref.SpanStart, end: ref.SpanEnd - 2})
			require.NoError(t, err)
			defer lease2.release()
			machine.encodeHook = lease2.release
			base := env.store.groupSpanReleases(groupID)
			group.mu.Lock()
			require.NoError(t, group.startRoutineCheckpoint(group.store))
			group.mu.Unlock()
			require.Eventually(t, func() bool {
				group.mu.Lock()
				defer group.mu.Unlock()
				return group.routineCheckpoint == nil
			}, 5*time.Second, 10*time.Millisecond)
			group.mu.Lock()
			mark = group.checkpointReleaseMark
			group.mu.Unlock()
			require.Equal(t, base, mark)
			require.Equal(t, base+1, env.store.groupSpanReleases(groupID))
		})
	}
}

func TestCatalogCheckpointsBelowFloor(t *testing.T) {
	setPressureIntervals(t, 0)
	env := newPCEnv(t, pcSmallExtent, pcBigQuota)
	catalog, _ := env.catalogLike(8) // more than the 4-extent lag past the catalog's entries
	require.False(t, catalog.groupQuota().underPressure())
	require.NotZero(t, groupEntries(catalog))
	livenessTick(t, catalog)
	require.Zero(t, groupEntries(catalog), "an entry below the floor is checkpointed even when idle")
}

// Unpressured with nothing due, maintainCheckpoint takes no pressure branch
// and sets no flag; the cost is the flag read.
func TestMaintainCheckpointUnpressuredIsCheap(t *testing.T) {
	env := newPCEnv(t, pcSmallExtent, pcBigQuota)
	group := env.open(10, &testMachine{}, false)
	group.mu.Lock()
	defer group.mu.Unlock()
	result := testing.Benchmark(func(b *testing.B) {
		for range b.N {
			if err := group.maintainCheckpoint(false); err != nil {
				b.Fatal(err)
			}
		}
	})
	require.False(t, group.pressureCheckpoint)
	require.True(t, group.lastPressureCheckpoint.IsZero())
	t.Logf("maintainCheckpoint unpressured: %d ns/op over %d runs", result.NsPerOp(), result.N)
}
