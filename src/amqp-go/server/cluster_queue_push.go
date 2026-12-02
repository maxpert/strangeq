package server

import (
	"context"
	"errors"
	"sync"

	"github.com/maxpert/amqp-go/internal/clusterqueue"
)

var errClusterQueuePushUnavailable = errors.New("cluster queue push sessions are unavailable")

// ClusterQueuePush is a push consumer session of one queue for a client that
// is not an AMQP channel: an MQTT session queue. The machine assigns at apply
// up to the session's credit, a poller parks at the leader and buffers the
// pages, and a settle pump commits settlements; credit returns when a
// settlement commits. It is the AMQP push consumer's core with the session's
// owner, not a channel, taking the pages.
//
// Read and Close are serialized by the caller. Settle may run concurrently
// with Read.
type ClusterQueuePush struct {
	broker  *ClusterBroker
	session *clusterSession
	stop    context.CancelFunc
	polled  chan struct{}

	closeMu  sync.Mutex
	closed   bool
	released bool
}

// SupportsQueuePush reports whether queues of this broker's cluster are
// consumed through push sessions. A lone voter has no poll to save, so it
// keeps claims.
func (b *ClusterBroker) SupportsQueuePush() bool {
	runtime, ok := b.cluster.(clusterPushRuntime)
	return ok && runtime.SupportsPushAssignments()
}

// SettlesLikeClassicQueue reports a lone process-durability node, where
// queues follow RabbitMQ classic semantics: a consumer's credit returns when
// its acknowledgement arrives, and the settlement commits behind it.
// Clustered and quorum queues keep credit until the settlement commits.
func (b *ClusterBroker) SettlesLikeClassicQueue() bool { return b.commitsLocally() }

// OpenQueuePush opens a push session of queue with credit, the most deliveries
// it holds unsettled. ready runs, on the poller's goroutine, whenever a page is
// buffered for Read and once when the session ends; it must not block.
func (b *ClusterBroker) OpenQueuePush(ctx context.Context, queue string, credit uint32, ready func()) (*ClusterQueuePush, error) {
	runtime, ok := b.cluster.(clusterPushRuntime)
	if !ok || !runtime.SupportsPushAssignments() {
		return nil, errClusterQueuePushUnavailable
	}
	session, err := b.openSession(ctx, queue, true, credit, true)
	if err != nil {
		return nil, err
	}
	session.settles = &settleQueue{}
	session.push = newPushSession(false)
	session.push.ready = ready
	context.AfterFunc(session.ctx, ready)
	pollCtx, stop := context.WithCancel(session.ctx)
	p := &ClusterQueuePush{broker: b, session: session, stop: stop, polled: make(chan struct{})}
	go session.renew()
	go func() {
		defer close(p.polled)
		b.runPushPoller(pollCtx, session, runtime)
	}()
	return p, nil
}

// Read takes at most maxCount deliveries, and maxBytes beyond the first, from
// the buffered pages, in assignment order. It returns nothing when no page is
// buffered, and the session's error once the session has ended. Each message
// carries an ordinary broker delivery tag for Settle.
func (p *ClusterQueuePush) Read(ctx context.Context, maxCount, maxBytes int) ([]ClaimedGetMessage, error) {
	s := p.session
	if err := s.ctx.Err(); err != nil {
		return nil, p.err(err)
	}
	if maxCount <= 0 || maxBytes <= 0 {
		return nil, nil
	}
	b := p.broker
	b.mu.Lock()
	page := s.takeBufferedAssignmentPageBounded(maxCount, maxBytes)
	if len(page.deliveries) != 0 {
		s.assignmentCursor = page.through
	}
	b.mu.Unlock()
	if len(page.deliveries) == 0 {
		return nil, nil
	}
	select {
	case s.push.pageTaken <- struct{}{}:
	default:
	}
	b.depth.observeAssignmentDrain(s.queue, page.queueDepth)
	s.holds.Add(int32(len(page.deliveries)))
	result := clusterqueue.QueueResponse{Count: uint64(len(page.deliveries)), DeliveryBatch: true, Deliveries: page.deliveries}
	messages, _, err := b.materializeClaimedGetBatch(ctx, s, &result)
	return messages, err
}

// Settle queues one settlement of kind per tag, in order, for the settle pump,
// and returns without waiting for the commit. A tag this session does not
// hold ends the run. It reports the session's error once the session has
// ended: the settlements are then not committed, and the release returns
// their messages.
func (p *ClusterQueuePush) Settle(kind clusterqueue.QueueCommandKind, tags []uint64) error {
	s := p.session
	b := p.broker
	var attempts [clusterqueue.MaxSettlementBatch]clusterqueue.AttemptID
	for len(tags) != 0 {
		n := 0
		b.mu.Lock()
		for _, tag := range tags[:min(len(tags), len(attempts))] {
			delivery, ok := b.deliveries[tag]
			if !ok || delivery.Session != s {
				b.mu.Unlock()
				return clusterqueue.ErrUnknownAttempt
			}
			delete(b.deliveries, tag)
			attempts[n] = delivery.Attempt
			n++
		}
		wake := s.settles.push(kind, attempts[:n])
		b.mu.Unlock()
		s.wakeSettles(wake)
		tags = tags[n:]
	}
	if err := s.ctx.Err(); err != nil {
		return p.err(err)
	}
	return nil
}

// Close stops the poller, commits the settlements already queued, removes the
// handle's delivery tags and releases the session. The release returns every
// delivery that was assigned and not settled, read or not, so the next session
// of the queue gets it again, redelivered. A Close that fails can be retried.
func (p *ClusterQueuePush) Close(ctx context.Context) error {
	p.closeMu.Lock()
	defer p.closeMu.Unlock()
	s := p.session
	if !p.closed {
		p.stop()
		<-p.polled
		s.drainSettles(ctx)
		s.cancel()
		p.broker.mu.Lock()
		p.broker.purgeDeliveryLocked(s, nil)
		p.broker.dropLateSettlesLocked(s)
		p.broker.mu.Unlock()
		p.closed = true
	}
	if p.released {
		return nil
	}
	if err := s.releaseContext(ctx); err != nil {
		return err
	}
	p.released = true
	return nil
}

// err is the session's failure, which says why it ended, or cause.
func (p *ClusterQueuePush) err(cause error) error {
	s := p.session
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.failed != nil {
		return s.failed
	}
	return cause
}
