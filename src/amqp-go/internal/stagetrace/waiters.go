package stagetrace

import (
	"sync"
	"sync/atomic"
)

// maxWaiting bounds the traces a Confirms or a Table holds; the oldest (or any,
// for a Table) is abandoned past it, so a confirm or an ack that never comes
// cannot grow either.
const maxWaiting = 256

// Confirms holds a channel's sampled publishes between the batch settling and
// the basic.ack that covers their confirm tag. The zero value is ready.
type Confirms struct {
	waiting atomic.Int32
	mu      sync.Mutex
	list    []*Trace
}

// Wait holds t until the ack covering tag is written; Confirm releases it.
func (c *Confirms) Wait(t *Trace, tag uint64) {
	t.tag = tag
	c.mu.Lock()
	if len(c.list) == maxWaiting {
		c.list[0].Abandon()
		c.list = append(c.list[:0], c.list[1:]...)
	}
	c.list = append(c.list, t)
	c.waiting.Store(int32(len(c.list))) //nolint:gosec // len <= maxWaiting
	c.mu.Unlock()
}

// Confirm marks and releases the traces a basic.ack(tag, multiple) covers. It
// is one atomic load while nothing waits.
func (c *Confirms) Confirm(tag uint64, multiple bool) {
	if c.waiting.Load() == 0 {
		return
	}
	c.mu.Lock()
	kept := c.list[:0]
	for _, t := range c.list {
		if t.tag == tag || (multiple && t.tag < tag) {
			t.Mark(Confirmed)
			t.Release()
		} else {
			kept = append(kept, t)
		}
	}
	clear(c.list[len(kept):])
	c.list = kept
	c.waiting.Store(int32(len(kept))) //nolint:gosec // len <= maxWaiting
	c.mu.Unlock()
}

// Table finds a consume trace by an id the stage that stamps it carries (a
// delivery tag, an attempt). The zero value is ready.
type Table struct {
	held atomic.Int32
	mu   sync.Mutex
	byID map[uint64]*Trace
}

// Put files t under id. The table owns the trace's reference until Take or
// Finish.
func (tb *Table) Put(id uint64, t *Trace) {
	tb.mu.Lock()
	defer tb.mu.Unlock()
	if tb.byID == nil {
		tb.byID = make(map[uint64]*Trace)
	}
	if len(tb.byID) >= maxWaiting {
		for old, stale := range tb.byID {
			delete(tb.byID, old)
			stale.Abandon()
			break
		}
	}
	if old := tb.byID[id]; old != nil {
		old.Abandon()
	}
	tb.byID[id] = t
	tb.held.Store(int32(len(tb.byID))) //nolint:gosec // len <= maxWaiting
}

// Holding reports whether any trace is filed: one atomic load.
func (tb *Table) Holding() bool { return tb.held.Load() != 0 }

// Mark stamps s now on the trace filed under id, if any.
func (tb *Table) Mark(id uint64, s Stage) {
	tb.mu.Lock()
	t := tb.byID[id]
	tb.mu.Unlock()
	t.Mark(s)
}

// Take removes the trace filed under id and hands its reference to the
// caller; nil if none.
func (tb *Table) Take(id uint64) *Trace {
	tb.mu.Lock()
	defer tb.mu.Unlock()
	t := tb.byID[id]
	delete(tb.byID, id)
	tb.held.Store(int32(len(tb.byID))) //nolint:gosec // len <= maxWaiting
	return t
}

// Finish stamps s, the last stage, on the trace filed under id and records it.
func (tb *Table) Finish(id uint64, s Stage) {
	t := tb.Take(id)
	t.Mark(s)
	t.Release()
}
