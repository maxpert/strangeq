package clusterraft

import (
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestGroupSpanReleasesCountLastLeaseOnly(t *testing.T) {
	env := newPinEnv(t, journalSegmentHooks{})
	store := env.node.pinStore()
	span := env.firstSpan()
	span.group = env.groupID
	other := span
	other.group = env.groupID + 1

	require.Zero(t, store.groupSpanReleases(env.groupID))
	first, err := retainForTest(store, span)
	require.NoError(t, err)
	defer first.release()
	second, err := retainForTest(store, span)
	require.NoError(t, err)
	defer second.release()
	third, err := retainForTest(store, other)
	require.NoError(t, err)
	defer third.release()
	store.mu.RLock()
	epoch := store.releaseEpoch
	store.mu.RUnlock()

	first.release()
	require.Zero(t, store.groupSpanReleases(env.groupID), "a lease with a sibling does not count")
	second.release()
	require.Equal(t, uint64(1), store.groupSpanReleases(env.groupID))
	require.Zero(t, store.groupSpanReleases(other.group), "other groups are unaffected")
	store.mu.RLock()
	require.Equal(t, epoch+1, store.releaseEpoch)
	store.mu.RUnlock()

	third.release()
	require.Equal(t, uint64(1), store.groupSpanReleases(other.group))

	// A read through the shared reader is not a release of the span: it must
	// not count while a hold is still live, and the hold counts only when it
	// is released (ruling (b): per-read ownership is gone, reads only pin an
	// issued range).
	held, err := retainForTest(store, span)
	require.NoError(t, err)
	defer held.release()
	_, err = env.node.reader.ReadAt(make([]byte, 8), span.start)
	require.NoError(t, err)
	require.Equal(t, uint64(1), store.groupSpanReleases(env.groupID), "a finished read leaves the counter alone")
	held.release()
	require.Equal(t, uint64(2), store.groupSpanReleases(env.groupID))
}

func TestReleasePinsAdvancesEpochOnlyForHeldOwner(t *testing.T) {
	env := newPinEnv(t, journalSegmentHooks{})
	store := env.node.pinStore()
	owner := journalPinOwner{group: env.groupID, name: "pin-test"}
	epoch := func() uint64 {
		store.mu.RLock()
		defer store.mu.RUnlock()
		return store.releaseEpoch
	}
	before := epoch()
	store.releasePins(owner)
	require.Equal(t, before, epoch(), "unheld owner")

	require.NoError(t, store.registerPins(owner, journalPinSet{spans: []journalRetirementRange{env.firstSpan()}}))
	require.Equal(t, before, epoch(), "registering does not advance")
	store.releasePins(owner)
	require.Equal(t, before+1, epoch())
	store.releasePins(owner)
	require.Equal(t, before+1, epoch(), "second release of the same owner")
}

func TestActiveExtentBaseFollowsRotation(t *testing.T) {
	env := newPinEnv(t, journalSegmentHooks{})
	store := env.node.pinStore()
	extents := env.extents()
	require.GreaterOrEqual(t, len(extents), 3)
	require.Equal(t, extents[len(extents)-1].base, store.activeExtentBase())

	body := make([]byte, 16<<10)
	for len(env.extents()) == len(extents) {
		_, err := env.group.Propose(t.Context(), body)
		require.NoError(t, err)
	}
	require.NoError(t, waitTestLocalWrites(t.Context(), env.group))
	next := env.extents()
	require.Equal(t, next[len(next)-1].base, store.activeExtentBase())
	require.Greater(t, store.activeExtentBase(), extents[len(extents)-1].base)

	empty := &journalSegmentStorage{}
	require.Zero(t, empty.activeExtentBase())
}

func TestPinsBelow(t *testing.T) {
	env := newPinEnv(t, journalSegmentHooks{})
	store := env.node.pinStore()
	owner := journalPinOwner{group: env.groupID, name: "pin-test"}
	span := env.firstSpan()
	require.False(t, store.pinsBelow(owner, span.end+1), "unheld owner")

	require.NoError(t, store.registerPins(owner, journalPinSet{spans: []journalRetirementRange{span}}))
	require.True(t, store.pinsBelow(owner, span.start+1))
	require.False(t, store.pinsBelow(owner, span.start), "end is exclusive")
	require.False(t, store.pinsBelow(journalPinOwner{group: env.groupID, name: "other"}, span.end))

	empty := journalPinOwner{group: env.groupID, name: "empty"}
	require.NoError(t, store.registerPins(empty, journalPinSet{}))
	require.False(t, store.pinsBelow(empty, 1<<40), "held owner with no spans")
	store.releasePins(owner)
	require.False(t, store.pinsBelow(owner, span.end))
}

func TestKickPressureMaintenanceRateLimited(t *testing.T) {
	// An hour-long interval, so the second kick falls inside it however
	// slowly the test runs.
	saved := pressureMaintenanceInterval
	pressureMaintenanceInterval = time.Hour
	t.Cleanup(func() { pressureMaintenanceInterval = saved })
	// A fresh node has appended nothing, so no index build can be in flight
	// and nothing else reads checkpointReady.
	node := openPinNode(t, t.TempDir(), true, journalSegmentHooks{})
	t.Cleanup(func() { _ = node.close() })
	out, ok := node.writer.file.(*journalSegmentOutput)
	require.True(t, ok)
	var calls atomic.Int64
	wake := out.checkpointReady
	out.checkpointReady = func() { calls.Add(1); wake() }

	node.kickPressureMaintenance()
	node.kickPressureMaintenance()
	require.Equal(t, int64(1), calls.Load(), "second kick inside the interval is dropped")
	// The interval runs from the last kick; move it back one interval.
	node.lastPressureKick.Add(-int64(pressureMaintenanceInterval))
	node.kickPressureMaintenance()
	require.Equal(t, int64(2), calls.Load(), "a kick an interval after the last one wakes the writer")

}

func TestKickPressureMaintenanceNoWriterOrHook(t *testing.T) {
	(&journalGroupNode{}).kickPressureMaintenance()
	node := &journalGroupNode{writer: &journalWriter{file: &journalSegmentOutput{}}}
	node.kickPressureMaintenance()
	require.Zero(t, node.lastPressureKick.Load(), "no hook, no timestamp")
	node = &journalGroupNode{writer: &journalWriter{}}
	node.kickPressureMaintenance()
}

func TestPressureIntervalDefaults(t *testing.T) {
	require.Equal(t, 100*time.Millisecond, pressureMaintenanceInterval)
	require.Equal(t, time.Second, pressureSealInterval)
	require.Equal(t, time.Second, pressureCheckpointInterval)
	require.Equal(t, maxJournalSegmentCount/2, forcedSealExtentLimit)
}
