package clusterraft

import (
	"errors"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// setPressureVars changes the package intervals before any writer starts, so
// no goroutine races the write, and restores them after the node has closed.
func setPressureVars(t *testing.T, maintenance, seal time.Duration, extentLimit int) {
	t.Helper()
	oldMaintenance, oldSeal, oldLimit := pressureMaintenanceInterval, pressureSealInterval, forcedSealExtentLimit
	pressureMaintenanceInterval, pressureSealInterval, forcedSealExtentLimit = maintenance, seal, extentLimit
	t.Cleanup(func() {
		pressureMaintenanceInterval, pressureSealInterval, forcedSealExtentLimit = oldMaintenance, oldSeal, oldLimit
	})
}

func sealOutput(env *pinEnv) *journalSegmentOutput {
	return env.node.writer.file.(*journalSegmentOutput)
}

// waitPasses wakes the idle writer until it ran n more pressure passes, so a
// "nothing happened" assertion is made after the writer really looked.
func waitPasses(t *testing.T, out *journalSegmentOutput, n int64) {
	t.Helper()
	target := out.pressurePasses.Load() + n
	deadline := time.Now().Add(10 * time.Second)
	for out.pressurePasses.Load() < target {
		require.True(t, time.Now().Before(deadline), "writer ran %d of %d passes", out.pressurePasses.Load(), target)
		out.checkpointReady()
		time.Sleep(5 * time.Millisecond)
	}
}

// compactedPinEnv is a pinEnv whose group has snapshotted, so every retained
// entry is gone and the whole journal is dead weight apart from what pins it.
func compactedPinEnv(t *testing.T, seal time.Duration, extentLimit int) (*pinEnv, *journalSegmentOutput, int) {
	t.Helper()
	setPressureVars(t, 0, seal, extentLimit)
	env := newPinEnv(t, journalSegmentHooks{})
	before := len(env.extents())
	require.NoError(t, env.group.Snapshot(t.Context()))
	return env, sealOutput(env), before
}

func requireNoSeal(t *testing.T, env *pinEnv, out *journalSegmentOutput, extents int) {
	t.Helper()
	waitPasses(t, out, 5)
	require.Zero(t, out.forcedSeals.Load())
	require.Len(t, env.extents(), extents)
}

func requireSealedAndReclaimed(t *testing.T, env *pinEnv, out *journalSegmentOutput) {
	t.Helper()
	require.Eventually(t, func() bool {
		out.checkpointReady() // what the group tick's kick does for an idle writer
		return out.forcedSeals.Load() == 1 && len(env.extents()) <= 2
	},
		10*time.Second, 10*time.Millisecond, "extents %v", env.extents())
	waitPasses(t, out, 5)
	require.Equal(t, int64(1), out.forcedSeals.Load(), "one change of owners pays one seal")
}

// wholeExtentSpans covers [0,end) with one span per extent, since a pinned
// span must lie inside a single extent.
func wholeExtentSpans(env *pinEnv, end int64) []journalRetirementRange {
	extents := env.extents()
	var spans []journalRetirementRange
	for i, extent := range extents {
		if extent.base >= end {
			break
		}
		next := end
		if i+1 < len(extents) {
			next = min(next, extents[i+1].base)
		}
		spans = append(spans, journalRetirementRange{start: extent.base, end: next})
	}
	return spans
}

func TestForcedSealSkippedWhenEverythingPinned(t *testing.T) {
	setPressureVars(t, 0, 0, maxJournalSegmentCount/2)
	env := newPinEnv(t, journalSegmentHooks{})
	store := env.node.pinStore()
	out := sealOutput(env)
	store.mu.RLock()
	completed := store.completedEnd
	store.mu.RUnlock()
	spans := wholeExtentSpans(env, completed)
	owner := journalPinOwner{group: env.groupID, name: "pin-all"}
	require.NoError(t, store.registerPins(owner, journalPinSet{spans: spans}))
	extents := len(env.extents())

	require.NoError(t, env.group.Snapshot(t.Context()))
	requireNoSeal(t, env, out, extents)
	requireNoSeal(t, env, out, extents) // no repeat while nothing changes

	store.releasePins(owner)
	requireSealedAndReclaimed(t, env, out)
}

func TestForcedSealRespectsExtentLimit(t *testing.T) {
	t.Run("at the limit", func(t *testing.T) {
		env, out, extents := compactedPinEnv(t, 0, 2)
		require.GreaterOrEqual(t, extents, 3)
		requireNoSeal(t, env, out, extents)
	})
	t.Run("below the limit", func(t *testing.T) {
		env, out, _ := compactedPinEnv(t, 0, maxJournalSegmentCount/2)
		requireSealedAndReclaimed(t, env, out)
	})
}

// sparsePinEnv ends with a nearly empty active extent: small bodies make the
// last rotation leave a single frame behind it.
func sparsePinEnv(t *testing.T, bodyBytes int) *pinEnv {
	t.Helper()
	node := openPinNode(t, t.TempDir(), true, journalSegmentHooks{})
	t.Cleanup(func() { _ = node.close() })
	env := &pinEnv{t: t, dir: node.dir, node: node, groupID: 11}
	env.group = openPinGroup(t, node, env.groupID, false)
	body := make([]byte, bodyBytes)
	for len(env.extents()) < 3 {
		_, err := env.group.Propose(t.Context(), body)
		require.NoError(t, err)
	}
	require.NoError(t, waitTestLocalWrites(t.Context(), env.group))
	return env
}

func TestForcedSealRateLimited(t *testing.T) {
	t.Run("one evaluation per interval", func(t *testing.T) {
		// The first evaluation is spent while the journal fills; with an hour
		// between evaluations the later change of owners must wait.
		env, out, extents := compactedPinEnv(t, time.Hour, maxJournalSegmentCount/2)
		requireNoSeal(t, env, out, extents)
	})
	t.Run("interval elapsed", func(t *testing.T) {
		env, out, _ := compactedPinEnv(t, 0, maxJournalSegmentCount/2)
		requireSealedAndReclaimed(t, env, out)
	})
	t.Run("saving below extentBytes/16", func(t *testing.T) {
		setPressureVars(t, 0, 0, maxJournalSegmentCount/2)
		const bodyBytes = 6 << 10
		env := sparsePinEnv(t, bodyBytes)
		store := env.node.pinStore()
		out := sealOutput(env)
		activeBytes := func() int64 {
			store.mu.RLock()
			defer store.mu.RUnlock()
			return store.end - store.manifest.extents[len(store.manifest.extents)-1].base
		}
		store.mu.RLock()
		sealedEnd := store.manifest.extents[len(store.manifest.extents)-1].base
		store.mu.RUnlock()
		require.NoError(t, store.registerPins(journalPinOwner{group: env.groupID, name: "pin-sealed"},
			journalPinSet{spans: wholeExtentSpans(env, sealedEnd)}))
		extents := len(env.extents())

		require.NoError(t, env.group.Snapshot(t.Context()))
		require.Less(t, activeBytes(), int64(pinTestExtentBytes/16), "the fixture must leave a small active extent")
		requireNoSeal(t, env, out, extents)

		// More data in the active extent and a new compaction cross the threshold.
		for activeBytes() < pinTestExtentBytes/16 {
			_, err := env.group.Propose(t.Context(), make([]byte, bodyBytes))
			require.NoError(t, err)
		}
		require.NoError(t, env.group.Snapshot(t.Context()))
		require.Eventually(t, func() bool { return out.forcedSeals.Load() == 1 }, 10*time.Second, 10*time.Millisecond)
	})
}

func TestBuilderWakesStrictWriterUnderPressure(t *testing.T) {
	setPressureVars(t, 0, 0, maxJournalSegmentCount/2)
	// A slow index build outlives every append the snapshot causes, so only
	// the builder's own wake can install it.
	var slow atomic.Bool
	hooks := journalSegmentHooks{syncFile: func(file *os.File) error {
		if slow.Load() && strings.HasPrefix(filepath.Base(file.Name()), journalCheckpointPrefix) {
			time.Sleep(500 * time.Millisecond)
		}
		return syncJournalFile(file)
	}}
	env := newPinEnv(t, hooks)
	store := env.node.pinStore()
	out := sealOutput(env)
	env.node.writer.durability.strict.Store(true) // processAllowed false: the strict schedule
	slow.Store(true)
	require.NoError(t, env.group.Snapshot(t.Context()))
	require.Eventually(t, func() bool { return out.forcedSeals.Load() == 1 }, 10*time.Second, 10*time.Millisecond)
	require.Eventually(t, func() bool {
		store.mu.RLock()
		defer store.mu.RUnlock()
		return len(store.manifest.extents) <= 2
	}, 10*time.Second, 10*time.Millisecond, "extents %v", env.extents())
}

func TestPressureCertifyReapsRetiredBlob(t *testing.T) {
	setPressureVars(t, 0, 0, maxJournalSegmentCount/2)
	hooks := journalSegmentHooks{processRoots: true, processBootID: "kernel-A"}
	env := newPinEnv(t, hooks)
	store := env.node.pinStore()
	extents := env.extents()
	first := env.checkpoint(3, pinTestRefsFor(t, env.node, env.firstSpan(), 100))
	second := env.checkpoint(0, pinTestRefsFor(t, env.node, journalRetirementRange{
		start: extents[len(extents)-1].base, end: store.end,
	}, 100))

	// No sync-required batch follows: the pressure pass alone certifies,
	// reaps the retired blob, drops its pins and lets extent 0 go.
	require.Eventually(t, func() bool {
		store.mu.RLock()
		defer store.mu.RUnlock()
		_, held := store.pins[journalPinOwner{group: env.groupID, name: first.name}]
		return !held && store.manifest.extents[0].base > 0
	}, 10*time.Second, 10*time.Millisecond, "pins %v extents %v", store.pins, env.extents())
	require.NoFileExists(t, filepath.Join(env.node.dir, first.name))
	require.Contains(t, store.pins, journalPinOwner{group: env.groupID, name: second.name})
}

func TestNoPressurePassWithoutPressure(t *testing.T) {
	node, err := openSegmentedGroupNode(t.TempDir(), true, false, pinTestExtentBytes, 1<<30, nil, journalSegmentHooks{})
	require.NoError(t, err)
	node.writer.durability = &journalDurability{}
	t.Cleanup(func() { _ = node.close() })
	group := openPinGroup(t, node, 11, false)
	out := node.writer.file.(*journalSegmentOutput)
	require.False(t, out.store.quota.underPressure())

	body := make([]byte, 16<<10)
	for range 100 {
		_, err := group.Propose(t.Context(), body)
		require.NoError(t, err)
	}
	require.NoError(t, group.Snapshot(t.Context()))
	// Natural maintenance: the byte-throttled pass builds and installs an index.
	for range 100 {
		_, err := group.Propose(t.Context(), body)
		require.NoError(t, err)
		if out.store.checkpointName() != "" {
			break
		}
	}
	require.NotEmpty(t, out.store.checkpointName(), "the ordinary throttled maintenance still runs")
	require.Zero(t, out.pressurePasses.Load())
	require.Zero(t, out.forcedSeals.Load())
}

func (s *journalSegmentStorage) checkpointName() string {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.manifest.checkpoint.name
}

func TestPressurePassDue(t *testing.T) {
	quota := &journalSegmentQuota{limit: 1 << 30}
	w := &journalSegmentOutput{store: &journalSegmentStorage{quota: quota}}
	now := time.Now()
	require.False(t, w.pressurePassDue(now), "no pressure")
	require.False(t, w.pressurePassDue(now.Add(pressureMaintenanceInterval/2)), "inside the interval")

	require.NoError(t, quota.reserve(1<<30-journalFrameHeadroom(quota)-journalQuotaReserve(quota.limit)))
	require.True(t, quota.underPressure())
	require.False(t, w.pressurePassDue(now.Add(pressureMaintenanceInterval/2)), "an unpressured probe spent the interval")
	now = now.Add(pressureMaintenanceInterval)
	require.True(t, w.pressurePassDue(now))
	require.False(t, w.pressurePassDue(now.Add(pressureMaintenanceInterval/2)), "inside the interval")
	require.True(t, w.pressurePassDue(now.Add(pressureMaintenanceInterval)))
}

func TestCheckpointLagExtentsScalesWithQuota(t *testing.T) {
	const gib, extent = int64(1 << 30), int64(256 << 20)
	for _, tc := range []struct {
		name           string
		limit, streams int64
		extentBytes    int64
		want           int64
	}{
		{"8 GiB single", 8 * gib, 1, extent, 4},
		{"8 GiB dual", 8 * gib, 2, extent, 4},
		{"2 GiB", 2 * gib, 1, extent, 2},
		{"1 GiB single", gib, 1, extent, 1},
		{"1 GiB dual", gib, 2, extent, 1},
		{"unset streams", gib, 0, extent, 1},
		{"4 MiB quota, 128 KiB extents", 4 << 20, 1, 128 << 10, 4},
	} {
		t.Run(tc.name, func(t *testing.T) {
			require.Equal(t, tc.want, checkpointLagExtents(&journalSegmentQuota{limit: tc.limit, streams: tc.streams}, tc.extentBytes))
		})
	}

	store := &journalSegmentStorage{quota: &journalSegmentQuota{limit: gib, streams: 1}}
	store.advanceCheckpointFloor(5*extent, extent)
	require.Equal(t, 4*extent, store.checkpointFloor.Load(), "a 1 GiB journal lags one extent")
	store.advanceCheckpointFloor(extent, extent)
	require.Zero(t, store.checkpointFloor.Load())
}

// A forced-seal cycle publishes the manifest three times (seal, index
// install, reclaim). Every moment around those publications is a crash image.
func TestForcedSealCrashImages(t *testing.T) {
	setPressureVars(t, 0, 0, maxJournalSegmentCount/2)
	scratch := t.TempDir()
	var (
		mu      sync.Mutex
		images  []string
		capture atomic.Bool
		dir     atomic.Value
		copyErr error
	)
	take := func() {
		for range 100 {
			dst, err := os.MkdirTemp(scratch, "image-")
			if err == nil {
				var ok bool
				if ok, err = tryCopyPinDir(dir.Load().(string), dst); ok {
					mu.Lock()
					images = append(images, dst)
					mu.Unlock()
					return
				}
			}
			if err != nil {
				mu.Lock()
				copyErr = err
				mu.Unlock()
				return
			}
		}
		mu.Lock()
		copyErr = os.ErrInvalid
		mu.Unlock()
	}
	hooks := journalSegmentHooks{publishManifest: func(install func() error) error {
		if !capture.Load() {
			return install()
		}
		take()
		err := install()
		take()
		return err
	}}
	node := openPinNode(t, t.TempDir(), true, hooks)
	t.Cleanup(func() { _ = node.close() })
	dir.Store(node.dir)
	env := &pinEnv{t: t, dir: node.dir, node: node, groupID: 11}
	env.group = openPinGroup(t, node, env.groupID, false)
	body := make([]byte, 16<<10)
	for len(env.extents()) < 3 {
		_, err := env.group.Propose(t.Context(), body)
		require.NoError(t, err)
	}
	require.NoError(t, waitTestLocalWrites(t.Context(), env.group))
	refs := pinTestRefsFor(t, env.node, env.firstSpan(), 100, 700)
	out := sealOutput(env)
	store := env.node.pinStore()

	previous := env.node.groups[env.groupID].snapshot.name
	capture.Store(true)
	checkpoint := env.checkpoint(0, refs) // compacts every retained entry
	require.Eventually(t, func() bool {
		store.mu.RLock()
		defer store.mu.RUnlock()
		return out.forcedSeals.Load() == 1 && store.manifest.checkpoint.name != "" && len(store.manifest.extents) == 2
	}, 10*time.Second, 10*time.Millisecond, "extents %v", env.extents())
	capture.Store(false)
	require.Zero(t, store.manifest.extents[0].base, "the pinned extent stays")

	mu.Lock()
	taken, failed := append([]string(nil), images...), copyErr
	mu.Unlock()
	require.NoError(t, failed)
	require.GreaterOrEqual(t, len(taken), 6, "seal, install and reclaim, before and after each")
	commit := env.node.groups[env.groupID].hard.GetCommit()
	for i, image := range taken {
		reopened := openPinNode(t, image, false, journalSegmentHooks{})
		require.Equal(t, commit, reopened.groups[env.groupID].hard.GetCommit(), "image %d replays to the same commit", i)
		// Images from before the snap record is journaled recover the old blob.
		require.Contains(t, []string{previous, checkpoint.name}, reopened.groups[env.groupID].snapshot.name, "image %d", i)
		requirePinnedRefsReadable(t, reopened, refs)
		var onDisk int64
		files, err := os.ReadDir(image)
		require.NoError(t, err)
		for _, file := range files {
			if owned, _ := journalSegmentArtifact(file.Name()); owned {
				info, err := file.Info()
				require.NoError(t, err)
				onDisk += info.Size()
			}
		}
		require.Equal(t, onDisk, reopened.pinStore().quota.usedBytes(), "image %d charges exactly the selected files", i)
		require.NoError(t, reopened.close())
	}
}

func TestForcedSealRotateFailureFailsWriter(t *testing.T) {
	setPressureVars(t, 0, 0, maxJournalSegmentCount/2)
	var fail atomic.Bool
	hooks := journalSegmentHooks{publishManifest: func(install func() error) error {
		if fail.Load() {
			return errors.New("injected manifest failure")
		}
		return install()
	}}
	node := openPinNode(t, t.TempDir(), true, hooks)
	t.Cleanup(func() { _ = node.close() })
	env := &pinEnv{t: t, dir: node.dir, node: node, groupID: 11}
	env.group = openPinGroup(t, node, env.groupID, false)
	body := make([]byte, 16<<10)
	for len(env.extents()) < 3 {
		_, err := env.group.Propose(t.Context(), body)
		require.NoError(t, err)
	}
	require.NoError(t, waitTestLocalWrites(t.Context(), env.group))

	fail.Store(true)
	_ = env.group.Snapshot(t.Context()) // its compaction asks for a forced seal
	out := sealOutput(env)
	require.Eventually(t, func() bool {
		node.writer.mu.Lock()
		defer node.writer.mu.Unlock()
		return node.writer.err != nil
	}, 10*time.Second, 10*time.Millisecond, "a failed forced seal must stop the writer")
	require.Zero(t, out.forcedSeals.Load())
}
