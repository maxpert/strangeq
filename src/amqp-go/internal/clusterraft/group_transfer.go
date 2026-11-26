package clusterraft

import (
	"errors"
	"sync"
	"time"
)

var (
	// ErrSnapshotTransferAborted ends a sender-side stream whose hold expired,
	// went obsolete, or whose leader term changed.
	ErrSnapshotTransferAborted = errors.New("snapshot transfer aborted")
	// ErrSnapshotPending means the receiver has not staged the whole stream yet.
	ErrSnapshotPending = errors.New("snapshot stream is not fully staged")

	errStaleTransfer       = errors.New("snapshot chunk belongs to an older transfer")
	errInvalidChunk        = errors.New("invalid snapshot chunk")
	errUnpreparedSnapshot  = errors.New("raft snapshot must be prepared for a local install")
	errUnknownLocalInstall = errors.New("unknown local snapshot install")
)

// These are variables so tests can shorten them.
var (
	snapshotStagingIdleTTL = 60 * time.Second
	snapshotInstallTTL     = 60 * time.Second
)

// transferState is the per-group snapshot transfer bookkeeping. It has its own
// lock because nothing here may wait on Group.mu: chunks are journaled while
// it is held.
type transferState struct {
	mu       sync.Mutex
	closed   bool
	staging  *snapshotStaging
	installs map[string]*snapshotInstall
	senders  map[*SnapshotTransfer]struct{}
}

// closeTransfers runs from the store's close: it drops the staging and its
// pins, unlinks installs that can no longer be adopted, and closes every open
// sender.
func (s *journalGroupStore) closeTransfers() {
	x := &s.xfer
	x.mu.Lock()
	if x.closed {
		x.mu.Unlock()
		return
	}
	x.closed = true
	if x.staging != nil {
		s.dropStaging(x.staging)
	}
	s.sweepInstallsLocked(s.state.hard.GetCommit())
	for _, in := range x.installs {
		in.timer.Stop()
	}
	senders := make([]*SnapshotTransfer, 0, len(x.senders))
	for t := range x.senders {
		senders = append(senders, t)
	}
	x.mu.Unlock()
	for _, t := range senders {
		_ = t.Close()
	}
}
