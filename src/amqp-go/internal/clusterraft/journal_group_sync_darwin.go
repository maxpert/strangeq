package clusterraft

import (
	"errors"
	"os"

	"golang.org/x/sys/unix"
)

var (
	journalFcntl = unix.FcntlInt
	journalFsync = unix.Fsync
)

// syncJournalFile matches RabbitMQ's quorum-queue WAL on macOS: F_BARRIERFSYNC
// flushes this file to the drive and orders it before later writes, without the
// full drive-cache flush of F_FULLFSYNC. The "flush" durability level
// (SetFullFlushSync) issues F_FULLFSYNC directly. A device that rejects the
// barrier gets F_FULLFSYNC, which is stronger, and only then plain fsync.
func syncJournalFile(file *os.File) error {
	probeJournalSync()
	return syncDarwinFile(file, fullFlushSync.Load())
}

func syncDarwinFile(file *os.File, fullFlush bool) error {
	conn, err := file.SyscallConn()
	if err != nil {
		return err
	}
	var syncErr error
	err = conn.Control(func(fd uintptr) {
		// The scheduler can release its processor during a slow storage fence.
		if fullFlush {
			syncErr = journalFcntlRetry(fd, unix.F_FULLFSYNC)
		} else {
			syncErr = journalFcntlRetry(fd, unix.F_BARRIERFSYNC)
			if journalSyncUnsupported(syncErr) {
				syncErr = journalFcntlRetry(fd, unix.F_FULLFSYNC)
			}
		}
		if errors.Is(syncErr, unix.ENOTSUP) {
			for {
				syncErr = journalFsync(int(fd))
				if !errors.Is(syncErr, unix.EINTR) {
					break
				}
			}
		}
	})
	if err != nil {
		return err
	}
	return syncErr
}

func journalFcntlRetry(fd uintptr, cmd int) error {
	for {
		_, err := journalFcntl(fd, cmd, 0)
		if !errors.Is(err, unix.EINTR) {
			return err
		}
	}
}

func journalSyncUnsupported(err error) bool {
	return errors.Is(err, unix.EINVAL) || errors.Is(err, unix.ENOSYS) ||
		errors.Is(err, unix.ENOTSUP) || errors.Is(err, unix.EOPNOTSUPP)
}
