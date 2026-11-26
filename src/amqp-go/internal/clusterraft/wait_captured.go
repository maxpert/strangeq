package clusterraft

import (
	"context"
	"errors"
)

// WaitCaptured parks until predicate holds on the leader's applied state, then
// captures under Group.mu with no quorum fence (applied entries are committed).
// It shares WaitApplied's waiter cap and wake signal. A capture of
// captureJournalReplyBytes or more takes a node reply slot and pins the journal
// so its encoder can read immutable bytes off the lock. When no slot is free the
// wait releases the lock, waits for a slot under ctx, then re-checks the
// predicate; slot saturation never returns ErrBusy. Neither callback may mutate
// or retain Machine.
func (g *Group) WaitCaptured(ctx context.Context, predicate func(Machine) (bool, error),
	capture func(Machine) (func() ([]byte, error), int, error)) ([]byte, error) {
	if predicate == nil || capture == nil {
		return nil, errors.New("captured wait requires a predicate and a capture")
	}
	var (
		inline  []byte
		encode  func() ([]byte, error)
		unpin   func()
		slots   chan struct{}
		holding bool
	)
	giveBack := func() {
		if holding {
			holding = false
			<-slots
		}
	}
	// A slot borrowed but not handed to an encoder goes back on every exit.
	defer giveBack()
	g.mu.Lock()
	err := g.waitAppliedLocked(ctx, func(machine Machine) (bool, func(), error) {
		ready, err := predicate(machine)
		if err != nil || !ready {
			giveBack()
			return err != nil, nil, err
		}
		reply, size, err := capture(machine)
		if err != nil {
			return true, nil, err
		}
		if size < captureJournalReplyBytes {
			giveBack()
			inline, err = reply()
			if err != nil {
				return true, nil, g.failReplyEncoding(err)
			}
			return true, nil, nil
		}
		slots = g.store.node.replySlots
		if !holding {
			select {
			case slots <- struct{}{}:
				holding = true
			default:
				return false, func() {
					select {
					case slots <- struct{}{}:
						holding = true
					case <-g.done:
					case <-ctx.Done():
					}
				}, nil
			}
		}
		pin, err := g.pinJournalCapture()
		if err != nil {
			return true, nil, err
		}
		g.replyWorkers.Add(1)
		unpin, encode, holding = pin, reply, false
		return true, nil, nil
	})
	g.mu.Unlock()
	if encode == nil {
		return inline, err
	}
	defer func() {
		<-slots
		unpin()
		g.replyWorkers.Done()
	}()
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	body, err := encode()
	if err != nil {
		g.mu.Lock()
		err = g.failReplyEncoding(err)
		g.mu.Unlock()
		return nil, err
	}
	return body, nil
}

// CurrentTermApplied reports whether this leader has applied an entry of its
// own term, which means every entry committed by earlier leaders is applied
// too. A new leader's state can trail the cluster until then. It reads Group
// state without locking, so call it only from a WaitApplied, WaitCaptured or
// ObserveMachine callback, which runs under Group.mu.
func (g *Group) CurrentTermApplied() bool {
	term, err := g.store.Term(g.applied)
	return err == nil && term != 0 && term == g.node.BasicStatus().GetTerm()
}
