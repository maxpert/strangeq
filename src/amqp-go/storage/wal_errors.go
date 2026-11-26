package storage

import (
	"errors"
	"fmt"
)

// Write-error taxonomy. A bare error from a failed write/fsync would leave the
// partial bytes on disk and the in-memory fileOffset stale, so the next batch
// would index wrong positions and the file would acquire interior corruption.
// These types make the outcome of a failed batch explicit and
// machine-checkable.

// ErrWALClosed is returned by every write entry point once Close has begun.
var ErrWALClosed = errors.New("storage: WAL is closed")

// ErrWALUnavailable marks a write refused or failed while the WAL is degraded:
// the active file is poisoned and no replacement could be opened yet, or
// consecutive batch failures crossed walDegradedAfterFailures.
// Use errors.Is(err, ErrWALUnavailable) to distinguish "storage is sick"
// from a single transient batch failure.
var ErrWALUnavailable = errors.New("storage: WAL unavailable")

// WALWriteError describes one failed batch / tx write.
type WALWriteError struct {
	Op    string // "write" | "fsync" | "tx-write" | "tx-fsync"
	Cause error
	// Repaired is true when the file was truncated back to the pre-write
	// offset and that truncation was made durable, so the WAL's on-disk state
	// is exactly what it was before the failed batch.
	Repaired bool
}

func (e *WALWriteError) Error() string {
	return fmt.Sprintf("WAL %s failed (repaired=%t): %v", e.Op, e.Repaired, e.Cause)
}

func (e *WALWriteError) Unwrap() error { return e.Cause }

// ErrNotImplemented is returned by an optional DurabilityStore operation the
// backing store does not implement. Callers must treat it as
// "capability unavailable", never as success and never as corruption.
//
// This sentinel could live in interfaces/storage.go, but it is defined here and the server seam
// (recovery_manager.go validateAndRepairStorage) matches
// storage.ErrNotImplemented. Server already imports storage (builder.go), so
// no import cycle.
var ErrNotImplemented = errors.New("not implemented")
