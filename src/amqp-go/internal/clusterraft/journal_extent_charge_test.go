//go:build darwin || linux

package clusterraft

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
)

// punchableCreateFrame is a frame of 600 group-create records, big enough that
// its extent has block-aligned ranges to punch. Offsets are relative to base.
func punchableCreateFrame(t *testing.T, sequence uint64, base int64, firstGroup uint64, groups int) []byte {
	t.Helper()
	ops := make([]journalCheckpointFixtureRecord, groups)
	for i := range ops {
		group := firstGroup + uint64(i)
		ops[i] = journalCheckpointFixtureRecord{group, journalGroupOp{kind: journalGroupCreate, identity: journalCheckpointFixtureIdentity(group)}}
	}
	frame, _ := journalCheckpointFixtureFrame(t, sequence, base, ops...)
	return frame
}

// seedPunchedJournal writes a sealed extent of create records that a
// checkpoint covers, plus a small active extent, then closes it. It returns
// the directory, the extent size and the quota usage at close.
func seedPunchedJournal(t *testing.T) (dir string, extentBytes, used int64) {
	t.Helper()
	dir = t.TempDir()
	first := punchableCreateFrame(t, 1, 0, 1, 600)
	require.Greater(t, len(first), 6*journalPunchAlign, "the sealed extent needs whole blocks to punch")
	next := punchableCreateFrame(t, 2, int64(len(first)), 1000, 1)
	extentBytes = int64(len(first))
	output, reader, _ := openTestRetainedJournalSegments(t, dir, true, extentBytes, 1<<20, journalSegmentHooks{}, nil)
	writeRetainedJournalFixtureFrame(t, output, first, 0)
	writeRetainedJournalFixtureFrame(t, output, next, extentBytes)
	_, err := installJournalSegmentCheckpointFixture(output, reader, 1, extentBytes)
	require.NoError(t, err)
	used = reader.store.quota.used
	require.NoError(t, output.Close())
	require.NoError(t, reader.Close())
	return dir, extentBytes, used
}

// punchSealedExtent punches [2, 5) blocks of the first extent and returns the
// bytes it freed. It syncs only when asked, to stand in for a crash before the sync.
func punchSealedExtent(t *testing.T, dir string, sync bool) int64 {
	t.Helper()
	manifest, err := loadJournalSegmentManifest(dir)
	require.NoError(t, err)
	file, err := os.OpenFile(filepath.Join(dir, extentFileName(manifest.extents[0].id)), os.O_RDWR, 0)
	require.NoError(t, err)
	defer file.Close()
	before, err := journalAllocatedBytes(file)
	require.NoError(t, err)
	requirePunchSupported(t, punchJournalFile(file, 2*journalPunchAlign, 3*journalPunchAlign))
	if sync {
		require.NoError(t, syncPunchedFile(file))
	}
	after, err := journalAllocatedBytes(file)
	require.NoError(t, err)
	require.Less(t, after, before, "the punch must free blocks")
	return before - after
}

func extentFileName(id uint64) string { return (&journalSegmentStorage{}).path(id) }

func reopenPunchedJournal(t *testing.T, dir string, extentBytes int64) (*journalSegmentOutput, *journalSegmentReader) {
	t.Helper()
	output, reader, _ := openTestRetainedJournalSegments(t, dir, false, extentBytes, 1<<20, journalSegmentHooks{
		restoreCheckpoint: func(uint64, int64, map[uint64]*journalGroupState) error { return nil },
	}, nil)
	return output, reader
}

func TestOpenChargesAllocatedBytesOfSparseExtent(t *testing.T) {
	dir, extentBytes, used := seedPunchedJournal(t)
	freed := punchSealedExtent(t, dir, true)
	_, reader := reopenPunchedJournal(t, dir, extentBytes)
	store := reader.store
	require.Equal(t, used-freed, store.quota.used, "reopen charges the allocated bytes of the punched extent")
	require.Equal(t, extentBytes-freed, chargeOf(store, firstExtentID(store)))
	requireQuotaMatchesCharges(t, store)
}

func TestReclaimReleasesRemainingChargeOfPunchedExtent(t *testing.T) {
	dir, extentBytes, used := seedPunchedJournal(t)
	freed := punchSealedExtent(t, dir, true)
	output, reader := reopenPunchedJournal(t, dir, extentBytes)
	store := reader.store
	first := firstExtentID(store)
	require.Equal(t, extentBytes-freed, chargeOf(store, first))

	require.NoError(t, reclaimSealedFilesNow(output))
	require.NoFileExists(t, store.path(first))
	require.Equal(t, used-extentBytes, store.quota.used, "reclaim releases exactly what the extent still charged")
	require.Zero(t, chargeOf(store, first))
	require.NotEqual(t, first, firstExtentID(store))
	requireQuotaMatchesCharges(t, store)
}

// Quota is released only after the punched file is synced, so a crash between
// the punch and the sync leaves the charge at its pre-punch value. Whether or
// not the hole survives, reopening charges what is allocated, which cannot
// exceed the bytes charged before the punch.
func TestReopenAfterPunchWithoutSyncNeverExceedsPrePunchUsed(t *testing.T) {
	for _, sync := range []bool{false, true} {
		t.Run(map[bool]string{false: "crash before sync", true: "after sync"}[sync], func(t *testing.T) {
			dir, extentBytes, used := seedPunchedJournal(t)
			freed := punchSealedExtent(t, dir, sync)
			require.Positive(t, freed)
			_, reader := reopenPunchedJournal(t, dir, extentBytes)
			require.LessOrEqual(t, reader.store.quota.used, used)
			require.Less(t, reader.store.quota.used, used, "the reopen sees the hole in the file")
			requireQuotaMatchesCharges(t, reader.store)
		})
	}
}
