package cluster

import (
	"context"
	"sync"
	"time"

	"github.com/maxpert/amqp-go/internal/clusterqueue"
)

// expiryTimers are one data group's head expiry timers on this replica, one
// per queue whose head message expires, as RabbitMQ's rabbit_fifo arms an
// expire_msgs timer for its next message's expiry. The queue machine tells
// them each head change (clusterqueue.HeadExpiryWatcher), so a publish behind
// an unchanged head arms nothing. Only the leader's timers run: when one fires
// the leader proposes ExpireMessages, which every replica applies. maintain
// tells them the group's leadership; until it first does they run, so no head
// waits for its tick. A new leader rearms every head, and the session sweep
// still expires heads, which covers a proposal lost to a leader change.
type expiryTimers struct {
	ctx context.Context
	// propose submits a command to the group; a follower's is refused.
	propose func(context.Context, []byte)
	mu      sync.Mutex
	known   bool // maintain has told the leadership
	leads   bool
	closed  bool
	heads   map[string]*headTimer
	firing  sync.WaitGroup
}

type headTimer struct {
	incarnation clusterqueue.QueueID
	at          time.Time
	timer       *time.Timer
}

func newExpiryTimers(n *Node, group uint64) *expiryTimers {
	return &expiryTimers{ctx: n.ctx, heads: map[string]*headTimer{}, propose: func(ctx context.Context, data []byte) {
		if g := n.group(group); g != nil {
			_, _ = g.Propose(ctx, data)
		}
	}}
}

// HeadExpiry implements clusterqueue.HeadExpiryWatcher. It runs inside apply.
func (t *expiryTimers) HeadExpiry(queue string, incarnation clusterqueue.QueueID, atMS int64) {
	t.mu.Lock()
	defer t.mu.Unlock()
	h := t.heads[queue]
	if atMS == 0 {
		if h != nil {
			h.stop()
			delete(t.heads, queue)
		}
		return
	}
	if h == nil {
		h = &headTimer{}
		t.heads[queue] = h
	}
	h.incarnation, h.at = incarnation, time.UnixMilli(atMS)
	if t.running() {
		t.arm(queue, h)
	}
}

func (t *expiryTimers) running() bool { return !t.closed && (!t.known || t.leads) }

func (t *expiryTimers) arm(queue string, h *headTimer) {
	if h.timer == nil {
		h.timer = time.AfterFunc(time.Until(h.at), func() { t.fire(queue) })
		return
	}
	h.timer.Reset(time.Until(h.at))
}

func (h *headTimer) stop() {
	if h.timer != nil {
		h.timer.Stop()
	}
}

// lead tells the timers whether this replica leads the group. Gaining the
// lead arms every head, firing at once those already due; losing it stops
// them all.
func (t *expiryTimers) lead(leads bool) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.closed || t.known && t.leads == leads {
		return
	}
	t.known, t.leads = true, leads
	for queue, h := range t.heads {
		if leads {
			t.arm(queue, h)
		} else {
			h.stop()
		}
	}
}

// fire proposes ExpireMessages for queue at this replica's clock, once its
// head is due.
func (t *expiryTimers) fire(queue string) {
	t.mu.Lock()
	h := t.heads[queue]
	if h == nil || !t.running() {
		t.mu.Unlock()
		return
	}
	now := time.Now()
	if now.Before(h.at) {
		// A timer the head's change reset, or a wall clock that stepped back.
		t.arm(queue, h)
		t.mu.Unlock()
		return
	}
	incarnation := h.incarnation
	t.firing.Add(1)
	t.mu.Unlock()
	defer t.firing.Done()
	data, err := clusterqueue.EncodeCommand(clusterqueue.QueueCommand{
		Kind: clusterqueue.ExpireMessages, Queue: queue, Incarnation: incarnation, NowUnixNS: now.UnixNano(),
	})
	if err != nil {
		return
	}
	ctx, cancel := context.WithTimeout(t.ctx, time.Second)
	defer cancel()
	t.propose(ctx, data)
}

// close stops every timer and waits for the proposals in flight. A nil t,
// a group whose machine has no heads to watch, has none.
func (t *expiryTimers) close() {
	if t == nil {
		return
	}
	t.mu.Lock()
	t.closed = true
	for _, h := range t.heads {
		h.stop()
	}
	t.mu.Unlock()
	t.firing.Wait()
}
