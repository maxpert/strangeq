// Package clusterproposal carries explicit ownership of a final encoded command
// with reserved proposal-key space. It never recovers a prefix by backtracking
// a body slice. Callers must stop using writable aliases after Adopt.
package clusterproposal

import (
	"errors"
	"sync"
)

const PrefixBytes = 16

var ErrConsumed = errors.New("owned proposal already consumed")

// Owned owns one final encoder allocation. Command returns a read-only view;
// Begin transfers ownership once, including when a submission later fails.
// backing is set when the allocation came from Storage.
type Owned struct {
	mu         sync.Mutex
	allocation []byte
	backing    []byte
}

// Adopt transfers a fresh, exact-size final encoder allocation, including its
// zeroed key prefix. It introduces no copy and must not receive pooled storage.
func Adopt(allocation []byte) (*Owned, error) {
	if len(allocation) <= PrefixBytes || len(allocation) != cap(allocation) {
		return nil, errors.New("invalid owned proposal allocation")
	}
	return &Owned{allocation: allocation}, nil
}

// AdoptPooled is Adopt for backing from Storage(n) after the encoder wrote
// exactly n bytes, key prefix included. The submission returns backing to the
// pool in Finish unless it escaped.
func AdoptPooled(backing []byte, n int) (*Owned, error) {
	if n <= PrefixBytes || cap(backing) < n {
		return nil, errors.New("invalid pooled proposal allocation")
	}
	allocation := backing[:n:n]
	// The key prefix is the only part the encoder does not write; Take
	// overwrites it, and no reader sees it before then.
	clear(allocation[:PrefixBytes])
	return &Owned{allocation: allocation, backing: backing}, nil
}

func (p *Owned) Command() []byte {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.allocation == nil {
		return nil
	}
	return p.allocation[PrefixBytes:]
}

// Submission is a single routing operation. Safe rejected attempts may use the
// ordinary copied path after Take; ambiguous outcomes must never be retried.
// Raft clones a taken command before Propose returns, so the bytes are last
// read when the routing operation ends, unless they escaped to a transport.
type Submission struct {
	mu         sync.Mutex
	allocation []byte
	backing    []byte
	escaped    bool
}

func (p *Owned) Begin() (*Submission, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.allocation == nil {
		return nil, ErrConsumed
	}
	submission := &Submission{allocation: p.allocation, backing: p.backing}
	p.allocation, p.backing = nil, nil
	return submission, nil
}

func (p *Submission) Command() []byte {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.allocation == nil {
		return nil
	}
	return p.allocation[PrefixBytes:]
}

func (p *Submission) Available() bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.allocation != nil
}

// Take runs only inside Group's admitted proposal callback. It lends the
// complete encoder allocation to Raft, writing only the reserved key; Raft
// clones it before Propose returns.
func (p *Submission) Take(key []byte) ([]byte, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.allocation == nil {
		return nil, ErrConsumed
	}
	if len(key) != PrefixBytes {
		return nil, errors.New("invalid owned proposal key")
	}
	allocation := p.allocation
	p.allocation = nil
	copy(allocation[:PrefixBytes], key)
	return allocation, nil
}

func (p *Submission) Discard() {
	p.mu.Lock()
	p.allocation = nil
	p.mu.Unlock()
}

// Escape records that the command bytes went where the routing operation
// cannot prove the last read (a remote transport or the ordinary submit path),
// so Finish leaves them to the garbage collector.
func (p *Submission) Escape() {
	p.mu.Lock()
	p.escaped = true
	p.mu.Unlock()
}

// Finish ends the routing operation: nothing may read Command's bytes after
// it. Pooled storage that never escaped returns to the free list.
func (p *Submission) Finish() {
	p.mu.Lock()
	backing := p.backing
	if p.escaped {
		backing = nil
	}
	p.allocation, p.backing = nil, nil
	p.mu.Unlock()
	if backing != nil {
		release(backing)
	}
}
