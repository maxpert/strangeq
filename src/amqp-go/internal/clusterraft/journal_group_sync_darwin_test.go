//go:build darwin

package clusterraft

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
	"golang.org/x/sys/unix"
)

func recordJournalFcntl(t *testing.T, results ...error) *[]int {
	t.Helper()
	var cmds []int
	previous := journalFcntl
	journalFcntl = func(_ uintptr, cmd, _ int) (int, error) {
		cmds = append(cmds, cmd)
		if len(cmds) <= len(results) {
			return 0, results[len(cmds)-1]
		}
		return 0, nil
	}
	t.Cleanup(func() { journalFcntl = previous })
	return &cmds
}

func recordJournalFsync(t *testing.T) *int {
	t.Helper()
	calls := 0
	previous := journalFsync
	journalFsync = func(int) error {
		calls++
		return nil
	}
	t.Cleanup(func() { journalFsync = previous })
	return &calls
}

func openSyncTarget(t *testing.T) *os.File {
	t.Helper()
	file, err := os.Create(filepath.Join(t.TempDir(), "journal"))
	require.NoError(t, err)
	t.Cleanup(func() { _ = file.Close() })
	return file
}

func TestSyncJournalFileIssuesBarrierFsync(t *testing.T) {
	cmds := recordJournalFcntl(t)
	fsyncs := recordJournalFsync(t)
	require.NoError(t, syncJournalFile(openSyncTarget(t)))
	require.Equal(t, []int{unix.F_BARRIERFSYNC}, *cmds)
	require.Zero(t, *fsyncs)
}

func TestSyncJournalFileFullFlushLevelIssuesFullFsync(t *testing.T) {
	SetFullFlushSync(true)
	t.Cleanup(func() { SetFullFlushSync(false) })
	cmds := recordJournalFcntl(t)
	require.NoError(t, syncJournalFile(openSyncTarget(t)))
	require.Equal(t, []int{unix.F_FULLFSYNC}, *cmds)

	SetFullFlushSync(false)
	*cmds = (*cmds)[:0]
	require.NoError(t, syncJournalFile(openSyncTarget(t)))
	require.Equal(t, []int{unix.F_BARRIERFSYNC}, *cmds)
}

func TestSyncJournalFileFullFlushLevelRetriesAndFallsToFsync(t *testing.T) {
	SetFullFlushSync(true)
	t.Cleanup(func() { SetFullFlushSync(false) })
	cmds := recordJournalFcntl(t, unix.EINTR, unix.ENOTSUP)
	fsyncs := recordJournalFsync(t)
	require.NoError(t, syncJournalFile(openSyncTarget(t)))
	require.Equal(t, []int{unix.F_FULLFSYNC, unix.F_FULLFSYNC}, *cmds)
	require.Equal(t, 1, *fsyncs)
}

func TestSyncJournalFileRetriesInterruptedBarrier(t *testing.T) {
	cmds := recordJournalFcntl(t, unix.EINTR, unix.EINTR)
	require.NoError(t, syncJournalFile(openSyncTarget(t)))
	require.Equal(t, []int{unix.F_BARRIERFSYNC, unix.F_BARRIERFSYNC, unix.F_BARRIERFSYNC}, *cmds)
}

func TestSyncJournalFileFallsBackToFullFlushNeverWeaker(t *testing.T) {
	for _, unsupported := range []error{unix.EINVAL, unix.ENOTSUP, unix.EOPNOTSUPP, unix.ENOSYS} {
		cmds := recordJournalFcntl(t, unsupported)
		require.NoError(t, syncJournalFile(openSyncTarget(t)))
		require.Equal(t, []int{unix.F_BARRIERFSYNC, unix.F_FULLFSYNC}, *cmds, unsupported.Error())
	}
}

func TestSyncJournalFileReturnsRealFailure(t *testing.T) {
	cmds := recordJournalFcntl(t, unix.EIO)
	require.ErrorIs(t, syncJournalFile(openSyncTarget(t)), unix.EIO)
	require.Equal(t, []int{unix.F_BARRIERFSYNC}, *cmds)
}

func TestSyncJournalFileFallsThroughToFsyncWhenFullFlushUnsupported(t *testing.T) {
	cmds := recordJournalFcntl(t, unix.ENOTSUP, unix.ENOTSUP)
	fsyncs := recordJournalFsync(t)
	require.NoError(t, syncJournalFile(openSyncTarget(t)))
	require.Equal(t, []int{unix.F_BARRIERFSYNC, unix.F_FULLFSYNC}, *cmds)
	require.Equal(t, 1, *fsyncs)
}

func TestSyncJournalFileRealBarrierOnDisk(t *testing.T) {
	file := openSyncTarget(t)
	_, err := file.Write([]byte("payload"))
	require.NoError(t, err)
	require.NoError(t, syncJournalFile(file))
}
