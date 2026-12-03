package server

import (
	"fmt"
	"testing"

	"github.com/maxpert/amqp-go/protocol"
	"github.com/stretchr/testify/require"
)

const ringTestCap = 8

// ringWaiter is one queued Begin in a ring test, named for its messages.
type ringWaiter struct {
	name string
	wait *LeaseWait
}

// ringLimiter builds a limiter whose waiter ring has capacity 8, its head at
// slot head and n waiters queued in FIFO order, so the live range wraps
// whenever head+n > 8. The budget is 10 and every request is 10 bytes: one
// lease is held at a time, and each Abort of it grants exactly the head
// waiter, synchronously under the limiter mutex. No goroutines, no timing.
func ringLimiter(t *testing.T, head, n int) (*PublishLimiter, protocol.PublishLeaseToken, []ringWaiter) {
	t.Helper()
	require.LessOrEqual(t, ringTestCap-head, n)
	require.LessOrEqual(t, n, ringTestCap)
	l := NewPublishLimiter(10)
	held, ok := l.TryReserve("held", 10)
	require.True(t, ok)

	var queue []ringWaiter
	begin := func(i int) {
		name := fmt.Sprintf("w%d", i)
		tok, wait, err := l.Begin(name, 10)
		require.NoError(t, err)
		require.False(t, tok.Valid(), "%s must queue behind the held lease", name)
		queue = append(queue, ringWaiter{name: name, wait: wait})
	}
	for i := 0; i < ringTestCap; i++ {
		begin(i)
	}
	require.Equal(t, ringTestCap, l.fifoCapForTest())
	// Grant the first head waiters in turn: each grant pops the ring head.
	for k := 0; k < head; k++ {
		held.Abort()
		held = mustGrantNow(t, queue[0])
		queue = queue[1:]
	}
	for i := ringTestCap; len(queue) < n; i++ {
		begin(i) // lands at slot (head+count)%8: wraps to the front
	}
	require.Equal(t, ringTestCap, l.fifoCapForTest(), "the ring must not have grown")
	return l, held, queue
}

// mustGrantNow takes w's grant, which the preceding synchronous Abort must
// already have delivered.
func mustGrantNow(t *testing.T, w ringWaiter) protocol.PublishLeaseToken {
	t.Helper()
	select {
	case g := <-w.wait.C():
		require.NoError(t, g.err)
		require.True(t, g.tok.Valid(), "%s's grant carries no lease", w.name)
		return g.tok
	default:
		t.Fatalf("%s holds no grant after the held lease was released", w.name)
		return protocol.PublishLeaseToken{}
	}
}

// requireRing asserts the ring holds exactly want, in order, from head, and
// that every slot outside the live range is nil.
func requireRing(t *testing.T, l *PublishLimiter, want []ringWaiter) {
	t.Helper()
	l.mu.Lock()
	ring, head, count := append([]*limiterWaiter(nil), l.ring...), l.head, l.count
	l.mu.Unlock()
	require.Equal(t, len(want), count, "waiter count after the cancel")
	name := func(w *limiterWaiter) string {
		if w == nil {
			return "<nil>"
		}
		return w.connID
	}
	for j := range ring {
		slot := (head + j) % len(ring)
		if j < count {
			require.Same(t, want[j].wait.w, ring[slot],
				"ring slot %d (queue position %d) holds %s, want %s", slot, j, name(ring[slot]), want[j].name)
		} else {
			require.Nil(t, ring[slot],
				"ring slot %d outside the live range holds stale waiter %s", slot, name(ring[slot]))
		}
	}
}

// Cancel must remove one waiter from a wrapped ring and keep the rest in exact
// FIFO order: a linear shift duplicates one waiter, loses another and opens a
// nil hole, and grantLocked then sends twice on one capacity-1 channel under
// l.mu (the TestQuotaAlarmAckingConsumersDrain deadlock). Every queue position
// is cancelled: head, before the wrap, the last slot before it, the first slot
// after it, after it, and tail; plus a full wrapped ring and an unwrapped one.
func TestLimiter_CancelKeepsWrappedRingFIFO(t *testing.T) {
	for _, shape := range []struct{ head, n int }{
		{head: 5, n: 7}, // slots 5,6,7 | 0,1,2,3
		{head: 6, n: 8}, // full ring: slots 6,7 | 0..5
		{head: 1, n: 7}, // no wrap: slots 1..7
	} {
		for pos := 0; pos < shape.n; pos++ {
			slot := (shape.head + pos) % ringTestCap
			t.Run(fmt.Sprintf("head%d_n%d/cancel_pos%d_slot%d", shape.head, shape.n, pos, slot), func(t *testing.T) {
				l, held, queue := ringLimiter(t, shape.head, shape.n)
				defer func() {
					// Close sends on every ring entry under l.mu: on a ring
					// holding a waiter twice it blocks forever, so a failed
					// subtest leaves the limiter unclosed.
					if !t.Failed() {
						l.Close()
					}
				}()
				cancelled := queue[pos]
				want := append(append([]ringWaiter(nil), queue[:pos]...), queue[pos+1:]...)

				cancelled.wait.Cancel()
				requireRing(t, l, want)

				// Drain: each release grants exactly the next waiter in FIFO
				// order, once, and nobody else.
				for j, w := range want {
					held.Abort()
					held = mustGrantNow(t, w)
					for _, o := range queue {
						select {
						case g := <-o.wait.C():
							t.Fatalf("FIFO grant %d: %s was granted again or out of order (err=%v); want only %s",
								j, o.name, g.err, w.name)
						default:
						}
					}
				}
				held.Abort()
				used, _, waiters := l.Stats()
				require.Equal(t, int64(0), used, "bytes leaked after the drain")
				require.Equal(t, 0, waiters, "waiters left after the drain")
			})
		}
	}
}
