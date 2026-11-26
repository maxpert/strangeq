//go:build linux

package clusterraft

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
	"golang.org/x/sys/unix"
)

func openLinuxSyncTarget(t *testing.T) *os.File {
	t.Helper()
	file, err := os.Create(filepath.Join(t.TempDir(), "journal"))
	require.NoError(t, err)
	t.Cleanup(func() { _ = file.Close() })
	return file
}

func recordJournalFdatasync(t *testing.T, results ...error) *int {
	t.Helper()
	calls := 0
	previous := journalFdatasync
	journalFdatasync = func(int) error {
		calls++
		if calls <= len(results) {
			return results[calls-1]
		}
		return nil
	}
	t.Cleanup(func() { journalFdatasync = previous })
	return &calls
}

func TestSyncJournalFileIssuesFdatasync(t *testing.T) {
	calls := recordJournalFdatasync(t)
	require.NoError(t, syncJournalFile(openLinuxSyncTarget(t)))
	require.Equal(t, 1, *calls)
}

func TestSyncJournalFileRetriesInterruptedFdatasync(t *testing.T) {
	calls := recordJournalFdatasync(t, unix.EINTR, unix.EINTR)
	require.NoError(t, syncJournalFile(openLinuxSyncTarget(t)))
	require.Equal(t, 3, *calls)
}

func TestSyncJournalFileReturnsFdatasyncFailure(t *testing.T) {
	calls := recordJournalFdatasync(t, unix.EIO)
	require.ErrorIs(t, syncJournalFile(openLinuxSyncTarget(t)), unix.EIO)
	require.Equal(t, 1, *calls)
}

func TestSyncJournalFileRealFdatasync(t *testing.T) {
	file := openLinuxSyncTarget(t)
	_, err := file.Write([]byte("payload"))
	require.NoError(t, err)
	require.NoError(t, syncJournalFile(file))
}

func TestJournalRangeSyncWritesWithDsync(t *testing.T) {
	var flags int
	previous := journalPwritev2
	journalPwritev2 = func(_ int, iovs [][]byte, _ int64, f int) (int, error) {
		flags = f
		return len(iovs[0]), nil
	}
	t.Cleanup(func() { journalPwritev2 = previous })
	n, err := (journalRangeSyncFile{journalDataFile{openLinuxSyncTarget(t)}}).writeAtSync([]byte("frame"), 0)
	require.NoError(t, err)
	require.Equal(t, 5, n)
	require.Equal(t, unix.RWF_DSYNC, flags)
}
