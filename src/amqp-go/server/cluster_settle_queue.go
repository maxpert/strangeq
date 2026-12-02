package server

import (
	"context"
	"sync"

	"github.com/maxpert/amqp-go/internal/clusterqueue"
)

type queuedSettle struct {
	attempt clusterqueue.AttemptID
	kind    clusterqueue.QueueCommandKind // AckMessage or DropMessage
}

// settleQueue holds one manual-ack consumer session's validated settlements
// until the session's dispatcher commits them. Its mutex is a leaf: take no
// other lock while holding it. A nil queue is a synchronous session.
type settleQueue struct {
	mu    sync.Mutex
	items []queuedSettle
	wake  context.CancelFunc
}

// push appends one settlement per attempt and returns the parked wait's cancel
// (once), for the caller to run after releasing its own locks.
func (q *settleQueue) push(kind clusterqueue.QueueCommandKind, attempts []clusterqueue.AttemptID) (wake context.CancelFunc) {
	if q == nil {
		return nil
	}
	q.mu.Lock()
	for _, attempt := range attempts {
		q.items = append(q.items, queuedSettle{attempt: attempt, kind: kind})
	}
	wake, q.wake = q.wake, nil
	q.mu.Unlock()
	return wake
}

// takeRun removes the head run of one kind, at most len(dst) attempts, and
// copies it to dst. It returns the run's kind and length, or 0 when empty.
func (q *settleQueue) takeRun(dst []clusterqueue.AttemptID) (clusterqueue.QueueCommandKind, int) {
	if q == nil {
		return 0, 0
	}
	q.mu.Lock()
	defer q.mu.Unlock()
	if len(q.items) == 0 || len(dst) == 0 {
		return 0, 0
	}
	kind := q.items[0].kind
	n := 0
	for n < len(q.items) && n < len(dst) && q.items[n].kind == kind {
		dst[n] = q.items[n].attempt
		n++
	}
	if n == len(q.items) {
		q.items = q.items[:0]
	} else {
		q.items = q.items[n:]
	}
	return kind, n
}

// putBack returns a run takeRun removed, unsent, to the head of the queue.
func (q *settleQueue) putBack(kind clusterqueue.QueueCommandKind, run []clusterqueue.AttemptID) {
	q.mu.Lock()
	defer q.mu.Unlock()
	items := make([]queuedSettle, 0, len(run)+len(q.items))
	for _, attempt := range run {
		items = append(items, queuedSettle{attempt: attempt, kind: kind})
	}
	q.items = append(items, q.items...)
}

func (q *settleQueue) size() int {
	if q == nil {
		return 0
	}
	q.mu.Lock()
	defer q.mu.Unlock()
	return len(q.items)
}

func (q *settleQueue) pending() bool {
	if q == nil {
		return false
	}
	q.mu.Lock()
	defer q.mu.Unlock()
	return len(q.items) != 0
}

// park registers cancel as the wake for the next push. It reports false, and
// registers nothing, when settlements are already queued.
func (q *settleQueue) park(cancel context.CancelFunc) bool {
	if q == nil {
		return true
	}
	q.mu.Lock()
	defer q.mu.Unlock()
	if len(q.items) != 0 {
		return false
	}
	q.wake = cancel
	return true
}

func (q *settleQueue) unpark() {
	if q == nil {
		return
	}
	q.mu.Lock()
	q.wake = nil
	q.mu.Unlock()
}

// discard drops every queued settlement and returns how many there were.
func (q *settleQueue) discard() int {
	if q == nil {
		return 0
	}
	q.mu.Lock()
	n := len(q.items)
	q.items = nil
	q.mu.Unlock()
	return n
}
