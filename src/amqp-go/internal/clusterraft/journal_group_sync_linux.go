//go:build linux

package clusterraft

import (
	"errors"
	"os"

	"golang.org/x/sys/unix"
)

var journalFdatasync = unix.Fdatasync

// syncJournalFile matches RabbitMQ's quorum-queue WAL on Linux: fdatasync. It
// skips timestamp-only inode updates but still flushes a size change, so an
// appended frame stays readable after a crash. Newly created files and renames
// get their directory entry from syncDirectory, not from this call.
func syncJournalFile(file *os.File) error {
	probeJournalSync()
	conn, err := file.SyscallConn()
	if err != nil {
		return err
	}
	var syncErr error
	err = conn.Control(func(fd uintptr) {
		for {
			syncErr = journalFdatasync(int(fd))
			if !errors.Is(syncErr, unix.EINTR) {
				break
			}
		}
	})
	if err != nil {
		return err
	}
	return syncErr
}
