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

// housekeeperFixture is the retained checkpoint fixture with a selected
// checkpoint covering the sealed extent 1, nothing retired yet, and frames
// that roll the full active extent 2 when appended.
type housekeeperFixture struct {
	dir         string
	extentBytes int64
	end         int64
	third       []byte // sequence 3, rolls extent 2
	fourth      []byte // sequence 4, rolls extent 3
	output      *journalSegmentOutput
	reader      *journalSegmentReader
	sealed      string // extent 1, reclaimable under the checkpoint
}

func openHousekeeperFixture(t *testing.T, hooks *journalSegmentHooks) housekeeperFixture {
	t.Helper()
	dir, first, third, _ := seedRetainedCheckpointFixture(t)
	extentBytes := int64(len(first))
	fourth, _ := journalCheckpointFixtureFrame(t, 4, 3*extentBytes, journalCheckpointFixtureRecord{
		44, journalGroupOp{kind: journalGroupCreate, identity: journalCheckpointFixtureIdentity(44)},
	})
	require.Len(t, fourth, len(first))
	output, reader, recovered := openTestRetainedJournalSegments(t, dir, false, extentBytes, 4096, *hooks, nil)
	_, err := installJournalSegmentCheckpointFixture(output, reader, 1, extentBytes)
	require.NoError(t, err)
	s := reader.store
	return housekeeperFixture{
		dir: dir, extentBytes: extentBytes, end: recovered.end, third: third, fourth: fourth,
		output: output, reader: reader, sealed: s.path(s.manifest.extents[0].id),
	}
}

// heldRemovals holds the unlink of one path until released.
type heldRemovals struct {
	path    atomic.Pointer[string]
	reached chan string
	release chan struct{}
	once    sync.Once
}

func newHeldRemovals() *heldRemovals {
	return &heldRemovals{reached: make(chan string, 1), release: make(chan struct{})}
}

func (h *heldRemovals) hold(path string) { h.path.Store(&path) }

func (h *heldRemovals) remove(path string) error {
	if held := h.path.Load(); held != nil && *held == path {
		h.reached <- path
		<-h.release
	}
	return os.Remove(path)
}

func (h *heldRemovals) unblock() { h.once.Do(func() { close(h.release) }) }

func durableManifestNames(t *testing.T, dir, path string) bool {
	t.Helper()
	manifest, err := loadJournalSegmentManifest(dir)
	require.NoError(t, err)
	named := &journalSegmentStorage{dir: dir}
	for _, extent := range manifest.extents {
		if named.path(extent.id) == path {
			return true
		}
	}
	return false
}

// reopenHousekeeperImage opens dir as the next exclusive owner would and
// returns the groups recovery restored, the output and the recovered tip.
func reopenHousekeeperImage(t *testing.T, dir string, extentBytes int64) (map[uint64]*journalGroupState, *journalSegmentOutput, journalScan) {
	t.Helper()
	restored := &journalGroupNode{groups: make(map[uint64]*journalGroupState)}
	reopened, reader, tip, err := openJournalSegmentsWithQuota(dir, false, extentBytes, 4096, journalSegmentHooks{
		restoreCheckpoint: func(_ uint64, _ int64, groups map[uint64]*journalGroupState) error {
			restored.groups = groups
			return nil
		},
	}, restored.replayBatch)
	require.NoError(t, err)
	t.Cleanup(func() {
		_ = reopened.Close()
		_ = reader.Close()
	})
	return restored.groups, reopened, tip
}

func journalStorageFailure(s *journalSegmentStorage) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.recoveryErr
}

func journalRetiringCount(s *journalSegmentStorage) int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.retiring)
}

// A: the writer publishes the manifest that drops an extent and returns; the
// unlink, its directory sync and the quota release happen afterwards, and the
// writer keeps appending and rolling meanwhile.
func TestJournalRetirementRunsAfterTheWriterReturns(t *testing.T) {
	held := newHeldRemovals()
	f := openHousekeeperFixture(t, &journalSegmentHooks{removeFile: held.remove})
	defer held.unblock()
	held.hold(f.sealed)
	s := f.reader.store
	before := s.quota.usedBytes()

	require.NoError(t, f.output.reclaimSealedFiles(), "the writer publishes and returns; the unlink is not its work")
	require.Equal(t, f.sealed, <-held.reached)
	require.False(t, durableManifestNames(t, f.dir, f.sealed), "the durable manifest dropped the extent before its unlink began")
	require.FileExists(t, f.sealed)
	require.Equal(t, before, s.quota.usedBytes(), "quota stays charged until the unlink and its directory sync")

	writeRetainedJournalFixtureFrame(t, f.output, f.third, f.end)
	require.Equal(t, f.end+f.extentBytes, s.end, "the writer appended and rolled with the deletion held")
	require.Len(t, s.manifest.extents, 2)

	held.unblock()
	require.NoError(t, f.output.awaitRetired())
	require.NoFileExists(t, f.sealed)
	require.Equal(t, before+int64(len(f.third))-f.extentBytes, s.quota.usedBytes())
}

// B: a roll starts staging its successor before it returns, and never waits
// for that staging; the next roll takes the staged file.
func TestJournalRollFindsTheNextExtentStaged(t *testing.T) {
	var heldName atomic.Pointer[string]
	staging := make(chan string, 1)
	release := make(chan struct{})
	var once sync.Once
	unblock := func() { once.Do(func() { close(release) }) }
	f := openHousekeeperFixture(t, &journalSegmentHooks{
		syncFile: func(file *os.File) error {
			if name := heldName.Load(); name != nil && file.Name() == *name {
				staging <- file.Name()
				<-release
			}
			return syncJournalFile(file)
		},
	})
	defer unblock()
	s := f.reader.store
	active := s.manifest.extents[len(s.manifest.extents)-1].id
	successor := s.path(active + 2)
	heldName.Store(&successor)

	writeRetainedJournalFixtureFrame(t, f.output, f.third, f.end)
	require.Equal(t, s.path(active+1), s.path(s.manifest.extents[len(s.manifest.extents)-1].id))
	require.True(t, f.output.stagePending, "the roll handed its successor's staging off before returning")
	require.Equal(t, successor, <-staging, "the roll returned while its successor's fsync was held")
	require.False(t, durableManifestNames(t, f.dir, successor), "a staged extent is named by no manifest")

	unblock()
	writeRetainedJournalFixtureFrame(t, f.output, f.fourth, f.end+f.extentBytes)
	require.True(t, durableManifestNames(t, f.dir, successor), "the next roll took the staged extent")
	require.Equal(t, successor, s.path(s.manifest.extents[len(s.manifest.extents)-1].id))
}

// C: a staging failure fails the roll with its cause and fences the storage;
// nothing hangs, and the journal reopens and rolls.
func TestJournalStageFailureFailsTheRoll(t *testing.T) {
	for _, step := range []string{"extent fsync", "directory sync"} {
		t.Run(step, func(t *testing.T) {
			failure := errors.New("injected " + step + " failure while staging")
			var armed atomic.Bool
			f := openHousekeeperFixture(t, &journalSegmentHooks{
				syncFile: func(file *os.File) error {
					if step == "extent fsync" && armed.Load() && strings.HasPrefix(filepath.Base(file.Name()), "extent-") {
						return failure
					}
					return syncJournalFile(file)
				},
				syncDir: func(dir string) error {
					if step == "directory sync" && armed.Load() {
						return failure
					}
					return syncDirectory(dir)
				},
			})
			armed.Store(true)
			_, err := f.output.WriteAt(f.third, f.end)
			armed.Store(false)
			require.ErrorIs(t, err, failure, "the roll reports its staging failure")
			require.ErrorIs(t, journalStorageFailure(f.reader.store), failure, "a staging failure fences the storage when it happens")
			require.ErrorIs(t, f.output.Close(), failure)
			require.NoError(t, f.reader.Close())

			_, reopened, tip := reopenHousekeeperImage(t, f.dir, f.extentBytes)
			require.Equal(t, f.end, tip.end)
			writeRetainedJournalFixtureFrame(t, reopened, f.third, tip.end)
		})
	}
}

// D (R5): an append that only fits once handed-off deletions free their quota
// waits for them inside reserveFrame instead of failing the journal.
func TestJournalQuotaExhaustionWaitsForHandedOffDeletions(t *testing.T) {
	for _, handoff := range []string{
		"before the append", "by the append's own pass", "blocking a later selection", "by the append's own pass before its build",
	} {
		t.Run(handoff, func(t *testing.T) {
			held := newHeldRemovals()
			waiting := make(chan struct{}, 4)
			f := openHousekeeperFixture(t, &journalSegmentHooks{
				removeFile:     held.remove,
				retirementWait: func() { waiting <- struct{}{} },
			})
			defer held.unblock()
			s := f.reader.store
			held.hold(f.sealed)
			released := f.extentBytes // what the held retirement frees
			needsLater := int64(0)    // what only a selection after it frees
			second := ""              // extent 2, when that selection must retire it
			switch handoff {
			case "before the append":
				require.NoError(t, f.output.reclaimSealedFiles())
				<-held.reached
			case "blocking a later selection":
				require.NoError(t, f.output.reclaimSealedFiles())
				<-held.reached
				// Roll, then select a checkpoint that also covers extent 2.
				// Its install cannot retire extent 2 while extent 1 is in
				// flight; the superseded checkpoint queues behind it.
				writeRetainedJournalFixtureFrame(t, f.output, f.third, f.end)
				previous := s.manifest.checkpoint
				staged, err := f.reader.stageCheckpoint(2, 2*f.extentBytes)
				require.NoError(t, err)
				require.NoError(t, f.output.installCheckpoint(staged))
				require.Len(t, s.manifest.extents, 2, "extent 2 waits for the next selection")
				released += previous.size
				needsLater = f.extentBytes
			case "by the append's own pass before its build":
				// Roll with a sealed index whose checkpoint also covers
				// extent 2. The pass hands off extent 1, then builds and
				// installs that checkpoint: the append fits only if the
				// install retires extent 2 too.
				previous := s.manifest.checkpoint
				var groups map[uint64]*journalGroupState
				second, groups = sealSecondExtentIndex(t, &f)
				// Half an extent short of what retiring extent 2 frees,
				// so the estimate of the new checkpoint's size can be off
				// by less than that either way.
				released += previous.size - journalCheckpointFixtureBytes(t, groups)
				needsLater = f.extentBytes / 2
			}
			index, err := newJournalAppendIndex(nil)
			require.NoError(t, err)
			f.output.index = index
			q := s.quota
			free := q.limit - journalFrameHeadroom(q) - q.usedBytes()
			size := free + released + needsLater
			require.ErrorIs(t, q.reserveWithHeadroom(size, journalFrameHeadroom(q)), errJournalTooLarge, "the append does not fit before the deletions")

			done := make(chan error, 1)
			go func() { done <- f.output.reserveFrame(size) }()
			if strings.HasPrefix(handoff, "by the append's own pass") {
				require.Equal(t, f.sealed, <-held.reached)
			}
			select {
			case <-waiting:
			case err := <-done:
				t.Fatalf("reserveFrame returned (%v) with a deletion it needs still in flight", err)
			}
			held.unblock()
			require.NoError(t, <-done, "the append fits once the deletions it waited for are done")
			require.NoFileExists(t, f.sealed)
			if second != "" {
				require.NoFileExists(t, second, "the pass's own install retires what its checkpoint covers")
			}
		})
	}
}

// sealSecondExtentIndex rolls into extent 3 and leaves the writer a sealed
// index whose checkpoint covers extent 2, as a roll with an append index does.
// It returns extent 2's path and the index's groups.
func sealSecondExtentIndex(t *testing.T, f *housekeeperFixture) (second string, groups map[uint64]*journalGroupState) {
	t.Helper()
	s := f.reader.store
	writeRetainedJournalFixtureFrame(t, f.output, f.third, f.end)
	second = s.path(s.manifest.extents[1].id)
	end := 2 * f.extentBytes
	require.NoError(t, f.reader.replayCheckpoint(2, end, func(_ journalSegmentManifest, _ []journalSegmentExtent, g map[uint64]*journalGroupState) error {
		groups = g
		return nil
	}))
	f.output.sealedIndex = &journalSealedIndex{sequence: 2, end: end, groups: groups}
	return second, groups
}

// journalCheckpointFixtureBytes is the size writeCheckpoint gives a checkpoint
// of groups.
func journalCheckpointFixtureBytes(t *testing.T, groups map[uint64]*journalGroupState) int64 {
	t.Helper()
	total := int64(journalCheckpointHeader + journalCheckpointTrailer)
	for _, state := range groups {
		op := journalGroupOp{kind: journalGroupCreate, identity: state.identity, hard: state.hard, snapshot: state.snapshot}
		size, err := op.size()
		require.NoError(t, err)
		total += journalCheckpointGroupHeader + int64(size) + int64(len(state.entries))*journalCheckpointEntryBytes
	}
	return total
}

// E (R6): a failed deletion keeps its quota, fences the storage, fails the
// writer, and still ends its read exclusion so the reader closes.
func TestJournalRetirementFailureKeepsQuotaAndEndsExclusion(t *testing.T) {
	for _, step := range []string{"unlink", "directory sync"} {
		t.Run(step, func(t *testing.T) {
			failure := errors.New("injected " + step + " failure while retiring")
			var target atomic.Pointer[string]
			var dirSyncs atomic.Int32
			var armed atomic.Bool
			f := openHousekeeperFixture(t, &journalSegmentHooks{
				removeFile: func(path string) error {
					if p := target.Load(); step == "unlink" && p != nil && *p == path {
						return failure
					}
					return os.Remove(path)
				},
				syncDir: func(dir string) error {
					// The first armed directory sync is the manifest
					// publication; the second is the retirement's.
					if step == "directory sync" && armed.Load() && dirSyncs.Add(1) == 2 {
						return failure
					}
					return syncDirectory(dir)
				},
			})
			target.Store(&f.sealed)
			s := f.reader.store
			before := s.quota.usedBytes()

			armed.Store(true)
			require.NoError(t, f.output.reclaimSealedFiles())
			require.ErrorIs(t, f.output.awaitRetired(), failure)
			armed.Store(false)
			require.ErrorIs(t, journalStorageFailure(s), failure, "the failure fences the storage")
			require.Equal(t, before, s.quota.usedBytes(), "a failed deletion keeps its quota charged")
			require.Zero(t, journalRetiringCount(s), "a failed retirement still ends its read exclusion")
			require.ErrorIs(t, f.output.maintain(false), failure, "the writer fails on the housekeeper's failure")
			require.ErrorIs(t, f.output.Close(), failure)
			require.NoError(t, f.reader.Close(), "the reader closes: no issued read is left behind")

			groups, _, _ := reopenHousekeeperImage(t, f.dir, f.extentBytes)
			require.NoFileExists(t, f.sealed, "reopen collects what the durable manifest dropped")
			require.Contains(t, groups, uint64(11))
			require.Contains(t, groups, uint64(22))
		})
	}
}

// A deletion that fails inside waiting maintenance leaves the build that pass
// started pending, so Close still drains it and returns instead of waiting
// on a result the pass already took.
func TestJournalRetirementFailureBeforeWaitedInstallLetsCloseReturn(t *testing.T) {
	failure := errors.New("injected unlink failure while retiring")
	var target atomic.Pointer[string]
	f := openHousekeeperFixture(t, &journalSegmentHooks{
		removeFile: func(path string) error {
			if p := target.Load(); p != nil && *p == path {
				return failure
			}
			return os.Remove(path)
		},
	})
	target.Store(&f.sealed)
	sealSecondExtentIndex(t, &f)
	index, err := newJournalAppendIndex(nil)
	require.NoError(t, err)
	f.output.index = index

	require.ErrorIs(t, f.output.maintain(true), failure, "the pass reports its own retirement's failure")
	require.NotNil(t, f.output.checkpointBuild, "the build the pass started is still pending")
	closed := make(chan error, 1)
	go func() { closed <- f.output.Close() }()
	select {
	case err := <-closed:
		require.ErrorIs(t, err, failure)
	case <-time.After(10 * time.Second): // hang guard only
		t.Fatal("Close waits on a checkpoint build whose result the failed pass took")
	}
	require.NoError(t, f.reader.Close())
}

// F: a checkpoint install and the files it frees are one manifest
// publication: the extents it covers and the checkpoint it supersedes.
func TestJournalCheckpointInstallRetiresInOnePublication(t *testing.T) {
	var publishes atomic.Int32
	dir, first, third, _ := seedRetainedCheckpointFixture(t)
	extentBytes := int64(len(first))
	output, reader, recovered := openTestRetainedJournalSegments(t, dir, false, extentBytes, 4096, journalSegmentHooks{
		publishManifest: func(install func() error) error {
			publishes.Add(1)
			return install()
		},
	}, nil)
	s := reader.store
	sealed := s.path(s.manifest.extents[0].id)

	staged, err := reader.stageCheckpoint(1, extentBytes)
	require.NoError(t, err)
	n := publishes.Load()
	require.NoError(t, output.installCheckpoint(staged))
	require.Equal(t, n+1, publishes.Load(), "the checkpoint and the extent it frees are one publication")
	manifest, err := loadJournalSegmentManifest(dir)
	require.NoError(t, err)
	require.Equal(t, staged.ref, manifest.checkpoint)
	require.False(t, durableManifestNames(t, dir, sealed))
	require.NoError(t, output.awaitRetired())
	require.NoFileExists(t, sealed)

	writeRetainedJournalFixtureFrame(t, output, third, recovered.end)
	second := s.path(s.manifest.extents[0].id)
	superseded := filepath.Join(dir, staged.ref.name)
	next, err := reader.stageCheckpoint(2, 2*extentBytes)
	require.NoError(t, err)
	n = publishes.Load()
	require.NoError(t, output.installCheckpoint(next))
	require.Equal(t, n+1, publishes.Load(), "the superseded checkpoint leaves in the same publication")
	manifest, err = loadJournalSegmentManifest(dir)
	require.NoError(t, err)
	require.Equal(t, next.ref, manifest.checkpoint)
	require.False(t, durableManifestNames(t, dir, second))
	require.NoError(t, output.awaitRetired())
	require.NoFileExists(t, second)
	require.NoFileExists(t, superseded)
}

// G: crash images around the housekeeping steps reopen to the durable
// manifest's state.
func TestJournalHousekeepingCrashImages(t *testing.T) {
	t.Run("crash with the unlink held", func(t *testing.T) {
		held := newHeldRemovals()
		f := openHousekeeperFixture(t, &journalSegmentHooks{removeFile: held.remove})
		defer held.unblock()
		held.hold(f.sealed)
		require.NoError(t, f.output.reclaimSealedFiles())
		<-held.reached
		image := earlyApplyCopyKernelImage(t, f.dir)
		require.FileExists(t, filepath.Join(image, filepath.Base(f.sealed)))
		groups, _, _ := reopenHousekeeperImage(t, image, f.extentBytes)
		require.NoFileExists(t, filepath.Join(image, filepath.Base(f.sealed)), "reopen collects the extent the durable manifest dropped")
		require.Contains(t, groups, uint64(11))
		require.Contains(t, groups, uint64(22))
	})

	for _, failure := range []string{"rename never happens", "manifest fsync fails"} {
		t.Run("install publication: "+failure, func(t *testing.T) {
			injected := errors.New("injected: " + failure)
			var armed atomic.Bool
			dir, first, _, _ := seedRetainedCheckpointFixture(t)
			extentBytes := int64(len(first))
			output, reader, _ := openTestRetainedJournalSegments(t, dir, false, extentBytes, 4096, journalSegmentHooks{
				publishManifest: func(install func() error) error {
					if failure == "rename never happens" && armed.Load() {
						return injected
					}
					return install()
				},
				syncFile: func(file *os.File) error {
					if failure == "manifest fsync fails" && armed.Load() && strings.HasPrefix(filepath.Base(file.Name()), journalSegmentManifestTempPrefix) {
						return injected
					}
					return syncJournalFile(file)
				},
			}, nil)
			s := reader.store
			sealed := s.path(s.manifest.extents[0].id)
			before := s.quota.usedBytes()
			staged, err := reader.stageCheckpoint(1, extentBytes)
			require.NoError(t, err)
			armed.Store(true)
			require.ErrorIs(t, output.installCheckpoint(staged), injected)
			armed.Store(false)
			require.Zero(t, journalRetiringCount(s), "a failed publication ends its read exclusion")
			require.NoError(t, output.awaitRetired())
			require.FileExists(t, sealed, "nothing the old manifest names is deleted")
			require.FileExists(t, filepath.Join(dir, staged.ref.name))
			require.Equal(t, before+staged.ref.size, s.quota.usedBytes(), "nothing is released")
			manifest, err := loadJournalSegmentManifest(dir)
			require.NoError(t, err)
			require.Empty(t, manifest.checkpoint.name)
			require.True(t, durableManifestNames(t, dir, sealed))
			require.NoError(t, output.Close())
			require.NoError(t, reader.Close())

			groups, _, _ := reopenHousekeeperImage(t, dir, extentBytes)
			require.FileExists(t, sealed)
			require.Contains(t, groups, uint64(11))
			require.Contains(t, groups, uint64(22))
		})
	}

	t.Run("crash with a staged extent", func(t *testing.T) {
		var dirSyncs atomic.Int32
		var armed atomic.Bool
		stagedDone := make(chan struct{})
		f := openHousekeeperFixture(t, &journalSegmentHooks{
			syncDir: func(dir string) error {
				err := syncDirectory(dir)
				// Armed, the roll syncs the directory for the extent it
				// stages on demand, then for its manifest; the third sync
				// is the successor's staging.
				if armed.Load() && dirSyncs.Add(1) == 3 {
					close(stagedDone)
				}
				return err
			},
		})
		s := f.reader.store
		successor := s.path(s.manifest.extents[len(s.manifest.extents)-1].id + 2)
		armed.Store(true)
		writeRetainedJournalFixtureFrame(t, f.output, f.third, f.end)
		<-stagedDone
		image := earlyApplyCopyKernelImage(t, f.dir)
		require.FileExists(t, filepath.Join(image, filepath.Base(successor)))

		_, reopened, _ := reopenHousekeeperImage(t, image, f.extentBytes)
		require.NoFileExists(t, filepath.Join(image, filepath.Base(successor)), "reopen collects a staged extent no manifest names")
		writeRetainedJournalFixtureFrame(t, reopened, f.fourth, f.end+f.extentBytes)

		require.NoError(t, f.output.Close())
		require.NoFileExists(t, successor, "close removes the unused staged extent")
	})
}
