//go:build linux

package clusterraft

import (
	"errors"
	"fmt"
	"os"
	"syscall"

	"golang.org/x/sys/unix"
)

// journalPunchAlign is the unit every punched range is aligned to. It is the
// larger of the common filesystem block sizes, so it is also valid on 1 KiB and
// 2 KiB block filesystems.
const journalPunchAlign = 4096

var errJournalPunchUnsupported = errors.New("journal hole punching unsupported")

var (
	journalFallocate  = unix.Fallocate
	journalPunchFsync = unix.Fsync
)

// punchJournalFile deallocates [off, off+n) and keeps the file size. Both must
// be multiples of journalPunchAlign. The range reads back as zeros.
func punchJournalFile(f *os.File, off, n int64) error {
	if off < 0 || n <= 0 || off%journalPunchAlign != 0 || n%journalPunchAlign != 0 {
		return fmt.Errorf("journal punch range off=%d n=%d invalid: need off>=0, n>0, both multiples of %d",
			off, n, journalPunchAlign)
	}
	conn, err := f.SyscallConn()
	if err != nil {
		return err
	}
	var punchErr error
	err = conn.Control(func(fd uintptr) {
		for {
			punchErr = journalFallocate(int(fd), unix.FALLOC_FL_PUNCH_HOLE|unix.FALLOC_FL_KEEP_SIZE, off, n)
			if !errors.Is(punchErr, unix.EINTR) {
				return
			}
		}
	})
	if err != nil {
		return err
	}
	if errors.Is(punchErr, unix.ENOTSUP) || errors.Is(punchErr, unix.EOPNOTSUPP) || errors.Is(punchErr, unix.ENOSYS) {
		return fmt.Errorf("%w: %v", errJournalPunchUnsupported, punchErr)
	}
	return punchErr
}

// journalAllocatedBytes returns the bytes the filesystem has allocated to the
// file: min(size, st_blocks*512).
func journalAllocatedBytes(f *os.File) (int64, error) {
	info, err := f.Stat()
	if err != nil {
		return 0, err
	}
	st, ok := info.Sys().(*syscall.Stat_t)
	if !ok {
		return 0, errors.New("journal allocated bytes: no stat_t")
	}
	return min(int64(st.Size), int64(st.Blocks)*512), nil
}

// syncPunchedFile makes the deallocation durable. It is a full fsync, not
// fdatasync, because the change is to the extent map.
func syncPunchedFile(f *os.File) error {
	conn, err := f.SyscallConn()
	if err != nil {
		return err
	}
	var syncErr error
	err = conn.Control(func(fd uintptr) {
		for {
			syncErr = journalPunchFsync(int(fd))
			if !errors.Is(syncErr, unix.EINTR) {
				return
			}
		}
	})
	if err != nil {
		return err
	}
	return syncErr
}
