package server

import (
	"context"
	"fmt"
	"sync"
	"time"

	"go.uber.org/zap"

	"github.com/maxpert/amqp-go/broker"
	"github.com/maxpert/amqp-go/internal/cluster"
	"github.com/maxpert/amqp-go/protocol"
)

// clusterPursuitWarnEvery is how often a queue whose sessions are pursuing an
// outcome is named in a warning.
const clusterPursuitWarnEvery = time.Minute

// pursuits are the commands whose outcome a session is replaying. A session
// replays one command at a time, so their number is the number of sessions in
// pursuit.
type pursuits struct {
	mu     sync.Mutex
	since  map[*sessionFlight]time.Time
	warned map[string]time.Time // queue -> when it was last named in a warning
}

// connLife is a context that ends when its connection is torn down. A
// settlement read from a connection is bounded by nothing else: RabbitMQ never
// fails one for a slow commit.
type connLife struct{ done <-chan struct{} }

func connContext(conn *protocol.Connection) context.Context {
	if conn == nil {
		return connLife{}
	}
	return connLife{done: conn.Done}
}

func (connLife) Deadline() (time.Time, bool) { return time.Time{}, false }
func (c connLife) Done() <-chan struct{}     { return c.done }
func (connLife) Value(any) any               { return nil }
func (c connLife) Err() error {
	select {
	case <-c.done:
		return context.Canceled
	default:
		return nil
	}
}

// attemptBound is how long one attempt waits for a command's reply before the
// session replays it.
func (b *ClusterBroker) attemptBound() time.Duration {
	if bound := b.settleAttemptBound.Load(); bound > 0 {
		return time.Duration(bound)
	}
	return clusterRPCDeadline
}

// SetSettleAttemptBound replaces how long one attempt of a session command
// waits for its commit before the session replays it, the 4 s commit bound. A
// test that holds a quorum outage past the bound sets it short, so the outage
// it needs is short too.
func (b *ClusterBroker) SetSettleAttemptBound(bound time.Duration) {
	b.settleAttemptBound.Store(int64(bound))
}

// teardownContext bounds a consumer's teardown (cancel, close, exit): the
// commands it has in flight get one attempt bound to commit, and then the
// session ends and its deliveries are requeued.
func (b *ClusterBroker) teardownContext() (context.Context, context.CancelFunc) {
	return context.WithTimeout(context.Background(), b.attemptBound())
}

// replayAttempt sends a session command again with its sequence, once, and
// waits at most one attempt bound for the reply. The leader is given admission
// to accept it; a cluster that can't submit in order gets one plain submit.
func (b *ClusterBroker) replayAttempt(ctx context.Context, queue string, encoded []byte, admission time.Duration) ([]byte, error) {
	ctx, cancel := context.WithTimeout(ctx, b.attemptBound())
	defer cancel()
	ordered, ok := b.cluster.(clusterOrderedSubmitter)
	if !ok {
		return b.cluster.Submit(ctx, queue, encoded)
	}
	admit, cancelAdmit := context.WithTimeout(ctx, admission)
	wait, err := ordered.SubmitOrdered(admit, queue, encoded)
	cancelAdmit()
	if err != nil {
		return nil, err
	}
	if wait == nil {
		return nil, cluster.ErrUnavailable
	}
	return wait(ctx)
}

// pursuing records that f's session is replaying it, until the returned func
// is called.
func (b *ClusterBroker) pursuing(f *sessionFlight) (done func()) {
	p := &b.pursuits
	p.mu.Lock()
	if p.since == nil {
		p.since = make(map[*sessionFlight]time.Time)
	}
	p.since[f] = time.Now()
	p.mu.Unlock()
	return func() {
		p.mu.Lock()
		delete(p.since, f)
		p.mu.Unlock()
	}
}

// SessionsInPursuit is how many consumer sessions are replaying a command whose
// outcome they have not learned, and how long the oldest has been at it.
func (b *ClusterBroker) SessionsInPursuit() (n int, oldest time.Duration) {
	p := &b.pursuits
	p.mu.Lock()
	defer p.mu.Unlock()
	now := time.Now()
	for _, since := range p.since {
		oldest = max(oldest, now.Sub(since))
	}
	return len(p.since), oldest
}

// warnPursuit logs, at most once per clusterPursuitWarnEvery for each queue,
// that a session of queue is replaying a settlement its leader has not
// answered, since since. Its consumer gets nothing meanwhile, as RabbitMQ's do
// while a quorum queue has no leader.
func (b *ClusterBroker) warnPursuit(queue string, since time.Time) {
	if b.log == nil {
		return
	}
	p := &b.pursuits
	now := time.Now()
	p.mu.Lock()
	if now.Sub(p.warned[queue]) < clusterPursuitWarnEvery {
		p.mu.Unlock()
		return
	}
	if p.warned == nil {
		p.warned = make(map[string]time.Time)
	}
	for q, at := range p.warned {
		if now.Sub(at) >= clusterPursuitWarnEvery {
			delete(p.warned, q)
		}
	}
	p.warned[queue] = now
	p.mu.Unlock()
	b.log.Warn(fmt.Sprintf("queue '%s' in vhost '%s': a consumer session is replaying a settlement its leader has not answered",
		queue, broker.DefaultVHost), zap.String("queue", queue), zap.String("vhost", broker.DefaultVHost),
		zap.Duration("waiting", now.Sub(since)))
}
