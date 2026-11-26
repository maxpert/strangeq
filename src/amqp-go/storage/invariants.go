package storage

import (
	"fmt"
	"sync/atomic"
)

// The WAL offset invariant, enforced at runtime under test.
//
// Whenever fileMutex is released and the WAL is not poisoned,
// qw.fileOffset == Stat(currentFile).Size().
//
// The check is off in production (one atomic load per flush is the entire
// cost, but a Stat per flush is not free and the invariant is structural);
// the storage package's TestMain enables it package-wide so every test in
// this package runs with it armed. A test that deliberately mutates a live
// active file must turn checks off locally with
// storageInvariantChecks.Store(false) and a comment.

// storageInvariantChecks arms the runtime offset/size invariant assertions.
// Off by default.
var storageInvariantChecks atomic.Bool

// assertOffsetInvariantLocked verifies the WAL offset invariant. Precondition: caller
// holds qw.fileMutex. Skipped while poisoned (the diverged file is never
// written again, so the invariant is intentionally suspended for it) and when
// no current file exists (construction/shutdown).
func (qw *QueueWAL) assertOffsetInvariantLocked() {
	if !storageInvariantChecks.Load() || qw.poisoned != nil || qw.currentFile == nil {
		return
	}
	st, err := qw.currentFile.Stat()
	if err != nil || st.Size() != qw.fileOffset.Load() {
		panic(fmt.Sprintf("WAL offset invariant violated: fileOffset=%d stat=%d statErr=%v file=%s",
			qw.fileOffset.Load(), st.Size(), err, qw.currentFile.Name()))
	}
}
