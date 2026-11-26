//go:build darwin

package clusterraft

import (
	"errors"
	"fmt"
	"os"
	"syscall"
	"unsafe"

	"golang.org/x/sys/unix"
)

// journalPunchAlign is the unit every punched range is aligned to. APFS
// allocates in 4 KiB blocks, and Linux filesystems use 4 KiB or smaller.
const journalPunchAlign = 4096

var errJournalPunchUnsupported = errors.New("journal hole punching unsupported")

// fpunchhole mirrors struct fpunchhole from <sys/fcntl.h>. x/sys has the
// F_PUNCHHOLE command but not the struct.
type fpunchhole struct {
	flags    uint32
	reserved uint32
	offset   int64
	length   int64
}

var journalPunchFcntl = func(fd uintptr, arg *fpunchhole) error {
	_, _, errno := syscall.Syscall(syscall.SYS_FCNTL, fd, uintptr(unix.F_PUNCHHOLE), uintptr(unsafe.Pointer(arg)))
	if errno != 0 {
		return errno
	}
	return nil
}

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
		arg := fpunchhole{offset: off, length: n}
		for {
			punchErr = journalPunchFcntl(fd, &arg)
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
	return min(st.Size, st.Blocks*512), nil
}

// syncPunchedFile makes the deallocation durable. It uses F_BARRIERFSYNC like
// syncJournalFile, falls back to F_FULLFSYNC when the device rejects the
// barrier, and to fsync when neither is supported.
func syncPunchedFile(f *os.File) error {
	conn, err := f.SyscallConn()
	if err != nil {
		return err
	}
	var syncErr error
	err = conn.Control(func(fd uintptr) {
		syncErr = journalFcntlRetry(fd, unix.F_BARRIERFSYNC)
		if journalSyncUnsupported(syncErr) {
			syncErr = journalFcntlRetry(fd, unix.F_FULLFSYNC)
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
