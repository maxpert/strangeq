package clusterraft

import (
	"errors"
	"fmt"
	"io"
	"sync/atomic"
)

const journalReplySlots = 4

// A deferred journal reply captures the result of one committed application.
// Its encoder may read immutable bytes through the Group's journal lifetime.
type deferredJournalReplyMachine interface {
	ApplyJournaledReply(data []byte, wantReply bool, source io.ReaderAt) ([]byte, func() ([]byte, error), error)
}

// handOffCapturedReply runs under the Group lock. It pins the journal and sends
// the encoder to the waiting proposer, which materializes it off the lock.
func (g *Group) handOffCapturedReply(id key, encode func() ([]byte, error)) error {
	unpin, err := g.pinJournalCapture()
	if err != nil {
		return err
	}
	waiter := g.pending[id]
	delete(g.pending, id)
	g.replyWorkers.Add(1)
	var finished atomic.Bool
	waiter <- response{encode: encode, finish: func() {
		if finished.CompareAndSwap(false, true) {
			unpin()
			g.replyWorkers.Done()
		}
	}}
	return nil
}

// materializeCapturedReply runs on the proposer goroutine without the Group lock.
func (g *Group) materializeCapturedReply(got response) ([]byte, error) {
	defer got.finish()
	body, err := got.encode()
	if err != nil {
		g.mu.Lock()
		failure := g.failReplyEncoding(err)
		g.mu.Unlock()
		return nil, failure
	}
	return body, nil
}

// failReplyEncoding records a local payload read failure under Group.mu.
func (g *Group) failReplyEncoding(err error) error {
	failure := fmt.Errorf("encode committed raft reply: %w", err)
	if g.terminal != nil {
		g.terminalCause = errors.Join(g.terminalCause, failure)
	} else {
		g.stop(failure)
	}
	return errors.Join(ErrLeadershipLost, failure)
}
