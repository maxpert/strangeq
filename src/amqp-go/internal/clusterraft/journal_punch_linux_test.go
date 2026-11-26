//go:build linux

package clusterraft

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
	"golang.org/x/sys/unix"
)

func openPunchTarget(t *testing.T) *os.File {
	t.Helper()
	f, err := os.Create(filepath.Join(t.TempDir(), "journal"))
	require.NoError(t, err)
	t.Cleanup(func() { _ = f.Close() })
	return f
}

type fallocateCall struct {
	mode     uint32
	off, len int64
}

func stubJournalFallocate(t *testing.T, results ...error) *[]fallocateCall {
	t.Helper()
	var calls []fallocateCall
	previous := journalFallocate
	journalFallocate = func(_ int, mode uint32, off, n int64) error {
		calls = append(calls, fallocateCall{mode, off, n})
		if len(calls) <= len(results) {
			return results[len(calls)-1]
		}
		return nil
	}
	t.Cleanup(func() { journalFallocate = previous })
	return &calls
}

func TestJournalPunchLinuxPassesRangeAndRetriesInterrupts(t *testing.T) {
	calls := stubJournalFallocate(t, unix.EINTR)
	require.NoError(t, punchJournalFile(openPunchTarget(t), 2*journalPunchAlign, 3*journalPunchAlign))
	want := fallocateCall{unix.FALLOC_FL_PUNCH_HOLE | unix.FALLOC_FL_KEEP_SIZE, 2 * journalPunchAlign, 3 * journalPunchAlign}
	require.Equal(t, []fallocateCall{want, want}, *calls)
}

func TestJournalPunchLinuxMapsUnsupportedErrors(t *testing.T) {
	for _, errno := range []error{unix.ENOTSUP, unix.EOPNOTSUPP, unix.ENOSYS} {
		stubJournalFallocate(t, errno)
		err := punchJournalFile(openPunchTarget(t), 0, journalPunchAlign)
		require.ErrorIs(t, err, errJournalPunchUnsupported, errno.Error())
	}
}

func TestJournalPunchLinuxReturnsOtherErrors(t *testing.T) {
	stubJournalFallocate(t, unix.EIO)
	err := punchJournalFile(openPunchTarget(t), 0, journalPunchAlign)
	require.ErrorIs(t, err, unix.EIO)
	require.NotErrorIs(t, err, errJournalPunchUnsupported)
}

func TestJournalPunchLinuxRejectsClosedFile(t *testing.T) {
	f := openPunchTarget(t)
	require.NoError(t, f.Close())
	require.Error(t, punchJournalFile(f, 0, journalPunchAlign))
	require.Error(t, syncPunchedFile(f))
	_, err := journalAllocatedBytes(f)
	require.Error(t, err)
}

func TestSyncPunchedFileLinuxRetriesInterruptsAndReturnsErrors(t *testing.T) {
	calls := 0
	previous := journalPunchFsync
	t.Cleanup(func() { journalPunchFsync = previous })
	journalPunchFsync = func(int) error {
		calls++
		if calls == 1 {
			return unix.EINTR
		}
		return nil
	}
	require.NoError(t, syncPunchedFile(openPunchTarget(t)))
	require.Equal(t, 2, calls)

	journalPunchFsync = func(int) error { return unix.EIO }
	require.ErrorIs(t, syncPunchedFile(openPunchTarget(t)), unix.EIO)
}
