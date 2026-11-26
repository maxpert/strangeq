//go:build darwin

package clusterraft

import (
	"testing"

	"github.com/stretchr/testify/require"
	"golang.org/x/sys/unix"
)

func stubJournalPunchFcntl(t *testing.T, results ...error) *[]fpunchhole {
	t.Helper()
	var args []fpunchhole
	previous := journalPunchFcntl
	journalPunchFcntl = func(_ uintptr, arg *fpunchhole) error {
		args = append(args, *arg)
		if len(args) <= len(results) {
			return results[len(args)-1]
		}
		return nil
	}
	t.Cleanup(func() { journalPunchFcntl = previous })
	return &args
}

func TestJournalPunchDarwinPassesRangeAndRetriesInterrupts(t *testing.T) {
	args := stubJournalPunchFcntl(t, unix.EINTR, unix.EINTR)
	require.NoError(t, punchJournalFile(openSyncTarget(t), 2*journalPunchAlign, 3*journalPunchAlign))
	want := fpunchhole{offset: 2 * journalPunchAlign, length: 3 * journalPunchAlign}
	require.Equal(t, []fpunchhole{want, want, want}, *args)
}

func TestJournalPunchDarwinMapsUnsupportedErrors(t *testing.T) {
	for _, errno := range []error{unix.ENOTSUP, unix.EOPNOTSUPP, unix.ENOSYS} {
		stubJournalPunchFcntl(t, errno)
		err := punchJournalFile(openSyncTarget(t), 0, journalPunchAlign)
		require.ErrorIs(t, err, errJournalPunchUnsupported, errno.Error())
	}
}

func TestJournalPunchDarwinReturnsOtherErrors(t *testing.T) {
	stubJournalPunchFcntl(t, unix.EIO)
	err := punchJournalFile(openSyncTarget(t), 0, journalPunchAlign)
	require.ErrorIs(t, err, unix.EIO)
	require.NotErrorIs(t, err, errJournalPunchUnsupported)
}

func TestJournalPunchDarwinRejectsClosedFile(t *testing.T) {
	f := openSyncTarget(t)
	require.NoError(t, f.Close())
	require.Error(t, punchJournalFile(f, 0, journalPunchAlign))
	require.Error(t, syncPunchedFile(f))
	_, err := journalAllocatedBytes(f)
	require.Error(t, err)
}

func TestSyncPunchedFileIssuesBarrierFsync(t *testing.T) {
	cmds := recordJournalFcntl(t)
	fsyncs := recordJournalFsync(t)
	require.NoError(t, syncPunchedFile(openSyncTarget(t)))
	require.Equal(t, []int{unix.F_BARRIERFSYNC}, *cmds)
	require.Zero(t, *fsyncs)
}

func TestSyncPunchedFileIgnoresFullFlushLevelAndRetriesInterrupts(t *testing.T) {
	SetFullFlushSync(true)
	t.Cleanup(func() { SetFullFlushSync(false) })
	cmds := recordJournalFcntl(t, unix.EINTR)
	require.NoError(t, syncPunchedFile(openSyncTarget(t)))
	require.Equal(t, []int{unix.F_BARRIERFSYNC, unix.F_BARRIERFSYNC}, *cmds)
}

func TestSyncPunchedFileFallsBackToFullFsyncThenFsync(t *testing.T) {
	cmds := recordJournalFcntl(t, unix.EINVAL)
	fsyncs := recordJournalFsync(t)
	require.NoError(t, syncPunchedFile(openSyncTarget(t)))
	require.Equal(t, []int{unix.F_BARRIERFSYNC, unix.F_FULLFSYNC}, *cmds)
	require.Zero(t, *fsyncs)

	cmds = recordJournalFcntl(t, unix.ENOSYS, unix.ENOTSUP)
	fsyncs = recordJournalFsync(t)
	require.NoError(t, syncPunchedFile(openSyncTarget(t)))
	require.Equal(t, []int{unix.F_BARRIERFSYNC, unix.F_FULLFSYNC}, *cmds)
	require.Equal(t, 1, *fsyncs)
}

func TestSyncPunchedFileReturnsSyncError(t *testing.T) {
	recordJournalFcntl(t, unix.EIO)
	require.ErrorIs(t, syncPunchedFile(openSyncTarget(t)), unix.EIO)
}

func TestSyncPunchedFileRetriesInterruptedFsyncFallback(t *testing.T) {
	recordJournalFcntl(t, unix.ENOTSUP, unix.ENOTSUP)
	calls := 0
	previous := journalFsync
	journalFsync = func(int) error {
		calls++
		if calls == 1 {
			return unix.EINTR
		}
		return nil
	}
	t.Cleanup(func() { journalFsync = previous })
	require.NoError(t, syncPunchedFile(openSyncTarget(t)))
	require.Equal(t, 2, calls)
}
