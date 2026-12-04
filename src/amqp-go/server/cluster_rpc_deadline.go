package server

import (
	"context"
	"sync"
	"sync/atomic"
	"time"
)

// rpcDeadline hands the publish path a context that ends between seven eighths
// of clusterRPCDeadline and one clusterRPCDeadline from the call, shared by
// every caller until it is renewed. clusterContext makes a context, a timer and
// a done channel per call, which is several per message. This is what the
// session's first attempt does (firstAttemptContextLocked), across goroutines:
// a context handed out is never canceled early, since others may hold it, and
// ends at its own deadline.
type rpcDeadline struct {
	current atomic.Pointer[rpcDeadlineContext]
	mu      sync.Mutex
}

type rpcDeadlineContext struct {
	context.Context
	end time.Time
}

func (d *rpcDeadline) context() context.Context {
	now := time.Now()
	if c := d.current.Load(); c != nil && c.fresh(now) {
		return c.Context
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	if c := d.current.Load(); c != nil && c.fresh(now) {
		return c.Context
	}
	c := &rpcDeadlineContext{end: now.Add(clusterRPCDeadline)}
	// The context is shared, so nothing cancels it: it ends at its deadline,
	// which releases its timer as cancel would.
	var cancel context.CancelFunc
	c.Context, cancel = context.WithDeadline(context.Background(), c.end) //nolint:gosec // G118: shared; its deadline releases the timer
	_ = cancel
	d.current.Store(c)
	return c.Context
}

// fresh reports whether c ends between seven eighths of a bound and one bound
// after now.
func (c *rpcDeadlineContext) fresh(now time.Time) bool {
	left := c.end.Sub(now)
	return left >= clusterRPCDeadline-clusterRPCDeadline/8 && left <= clusterRPCDeadline
}
