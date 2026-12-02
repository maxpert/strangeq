package server

import (
	"context"
	"errors"
	"sync"
	"time"

	"github.com/maxpert/amqp-go/internal/cluster"
	"github.com/maxpert/amqp-go/internal/clusterqueue"
)

// clusterPushRuntime is a runtime whose leaders assign deliveries to
// AutoAssign sessions as they apply commands. The gateway registers a session
// once, then polls for the assignments it has not taken, instead of claiming.
// A poll parks at the leader until there is something to return, and returns
// ErrEmpty after an idle wait. The third result is the queue's Ready and
// dead-lettering counts.
type clusterPushRuntime interface {
	SupportsPushAssignments() bool
	PollAssignmentPage(context.Context, clusterqueue.AssignmentRequest) ([]clusterqueue.Delivery, clusterqueue.AttemptID, clusterqueue.AssignmentDepth, error)
}

var _ clusterPushRuntime = (*cluster.Node)(nil)

const (
	clusterPushBackoffMin = 5 * time.Millisecond
	clusterPushBackoffMax = 100 * time.Millisecond
	// clusterPushPagesInFlight bounds the pages one session holds between the
	// poll and the dispatcher, borrowed bodies being resolved included.
	clusterPushPagesInFlight = 2
	// clusterPushWaitRecheck is a dispatcher's longest wait for a page. A
	// handoff wakes it sooner; this only bounds a missed wake.
	clusterPushWaitRecheck = time.Second
)

// pushSession is the state a push consumer session adds. A lone process node
// runs inline: its dispatcher polls and settles itself and no goroutine is
// started. Any other session has a poller and a settle pump.
type pushSession struct {
	inline    bool
	pageTaken chan struct{} // the dispatcher took the buffered page
	pumpWake  chan struct{} // a settlement was queued

	pumpMu      sync.Mutex // a leaf under the session lock
	pumpRunning bool

	// ready, when set, is told that a page was buffered: the session's owner
	// reads pages itself instead of a dispatcher waiting for credit.
	ready func()
}

func newPushSession(inline bool) *pushSession {
	return &pushSession{inline: inline, pageTaken: make(chan struct{}, 1), pumpWake: make(chan struct{}, 1)}
}

// pumped reports whether a settle pump commits the session's queued settlements.
func (s *clusterSession) pumped() bool { return s.push != nil && !s.push.inline }

// pushRefused reports whether err is the machine's certain refusal of an
// assignment open: it changed nothing, so the shard can still serve claims. An
// uncertain outcome never counts, because the session may exist.
func pushRefused(err error) bool {
	return err != nil && errors.Is(err, clusterqueue.ErrInvalidCommand) && !errors.Is(err, cluster.ErrUncertain)
}

// pollStale reports an answer to a poll that only a leader lagging behind the
// cluster gives: the cursor came from committed state, so a leader that has
// applied everything can't find it past its watermark. The session is healthy
// and the poll goes again after a backoff.
func pollStale(err error) bool { return errors.Is(err, clusterqueue.ErrUnknownAttempt) }

// errPushStaleAnswer is what an inline poll returns for a stale answer. The
// dispatcher retries it after its short wait instead of ending the consumer.
var errPushStaleAnswer = errors.New("stale assignment poll answer")

func isClaimCommand(kind clusterqueue.QueueCommandKind) bool {
	return kind == clusterqueue.ClaimMessage || kind == clusterqueue.ClaimBatch || kind == clusterqueue.AckAndClaim
}

// nextPushPage is the dispatcher's next page of a push session: the page the
// poller handed over, or one polled here on an inline session.
func (entry *clusterConsumer) nextPushPage(ctx context.Context, cursor clusterqueue.AttemptID) ([]clusterqueue.Delivery, clusterqueue.AttemptID, error) {
	s := entry.session
	if s.push.inline {
		return entry.pollPushPageInline(ctx, cursor)
	}
	b := s.broker
	b.mu.Lock()
	page := s.takeBufferedAssignmentPage()
	if len(page.deliveries) == 0 {
		b.mu.Unlock()
		return nil, cursor, clusterqueue.ErrEmpty
	}
	deliveries, next, err := entry.acceptAssignmentPage(cursor, page)
	b.mu.Unlock()
	if err == nil {
		select {
		case s.push.pageTaken <- struct{}{}:
		default:
		}
		b.depth.observeAssignmentDrain(s.queue, page.queueDepth)
	}
	return deliveries, next, err
}

// pollPushPageInline settles what is queued, then parks the poll. A settlement
// queued meanwhile cancels the poll, so the dispatcher commits it and polls
// again: the ack may be what frees the credit that the next page needs.
func (entry *clusterConsumer) pollPushPageInline(ctx context.Context, cursor clusterqueue.AttemptID) ([]clusterqueue.Delivery, clusterqueue.AttemptID, error) {
	s := entry.session
	b := s.broker
	runtime := b.cluster.(clusterPushRuntime)
	for {
		if err := s.ctx.Err(); err != nil {
			return nil, cursor, err
		}
		if ctx.Err() != nil {
			return nil, cursor, clusterqueue.ErrEmpty
		}
		if s.settles.pending() {
			if _, err := entry.flushQueuedSettles(ctx); err != nil {
				return nil, cursor, err
			}
		}
		pollCtx, cancel := context.WithCancel(ctx)
		if !s.settles.park(cancel) {
			cancel()
			continue
		}
		deliveries, next, depth, err := runtime.PollAssignmentPage(pollCtx, s.assignmentRequest(cursor))
		s.settles.unpark()
		woken := pollCtx.Err() != nil
		cancel()
		if err == nil && len(deliveries) == 0 {
			err = clusterqueue.ErrEmpty
		}
		if err != nil {
			clusterqueue.ReleaseDeliveryBodies(deliveries)
			// A settle queued meanwhile woke the poll, and another goroutine may
			// have committed it before the check above: poll again either way.
			if (woken || s.settles.pending()) && ctx.Err() == nil && s.ctx.Err() == nil {
				continue
			}
			if s.ctx.Err() != nil {
				return nil, cursor, s.ctx.Err()
			}
			if errors.Is(err, clusterqueue.ErrEmpty) || errors.Is(err, context.DeadlineExceeded) && ctx.Err() != nil {
				return nil, cursor, clusterqueue.ErrEmpty
			}
			if pollStale(err) {
				return nil, cursor, errPushStaleAnswer
			}
			return nil, cursor, err
		}
		b.pushPages.Add(1)
		b.mu.Lock()
		deliveries, next, err = entry.acceptAssignmentPage(cursor, bufferedAssignmentPage{deliveries: deliveries, through: next})
		b.mu.Unlock()
		if err == nil {
			b.depth.observeAssignmentDrain(s.queue, depth)
		}
		return deliveries, next, err
	}
}

// waitForPushPage waits for the poller's next handoff. An inline session's poll
// is its wait, so it returns at once.
func (entry *clusterConsumer) waitForPushPage(timer *time.Timer, cursor clusterqueue.AttemptID) bool {
	s := entry.session
	if s.push.inline {
		return s.ctx.Err() == nil
	}
	s.broker.mu.Lock()
	ready := s.assignmentPage.ready(cursor)
	s.broker.mu.Unlock()
	if ready {
		return s.ctx.Err() == nil
	}
	return entry.waitForBatchDispatch(timer, clusterPushWaitRecheck)
}

// runPushPoller keeps one poll parked at the leader for the session and hands
// the pages it returns to the dispatcher, in order. At most
// clusterPushPagesInFlight pages are between the poll and the dispatcher, so a
// slow consumer holds the next poll back.
func (b *ClusterBroker) runPushPoller(ctx context.Context, s *clusterSession, runtime clusterPushRuntime) {
	slots := make(chan struct{}, clusterPushPagesInFlight)
	defer func() {
		// Every page in flight has been handed over or released once its
		// slot is back.
		for range cap(slots) {
			slots <- struct{}{}
		}
	}()
	var polled clusterqueue.AttemptID
	var prev chan struct{} // closed once the newest page has been handed over
	var delay time.Duration
	for {
		select {
		case slots <- struct{}{}:
		case <-ctx.Done():
			return
		}
		b.mu.Lock()
		after := max(polled, s.assignmentCursor, s.assignmentPage.through)
		b.mu.Unlock()
		poll, cancel := context.WithTimeout(ctx, clusterRPCDeadline)
		deliveries, next, depth, err := runtime.PollAssignmentPage(poll, s.assignmentRequest(after))
		cancel()
		if err == nil && len(deliveries) == 0 {
			err = clusterqueue.ErrEmpty
		}
		if err != nil {
			<-slots
			clusterqueue.ReleaseDeliveryBodies(deliveries)
			if ctx.Err() != nil {
				// The session ended, or its consumer was cancelled and the
				// session lives on to settle what the channel holds.
				return
			}
			switch {
			case errors.Is(err, clusterqueue.ErrEmpty), errors.Is(err, context.DeadlineExceeded):
				delay = 0
			case assignmentEnded(err) && !pollStale(err):
				s.cancel()
				return
			default:
				delay = min(max(2*delay, clusterPushBackoffMin), clusterPushBackoffMax)
				if !sleepContext(ctx, delay) {
					return
				}
			}
			continue
		}
		delay = 0
		polled = max(polled, next)
		b.pushPages.Add(1)
		page := bufferedAssignmentPage{
			deliveries: deliveries, after: after, through: next, queueDepth: depth, wireBytes: pushPageBytes(deliveries),
		}
		done := make(chan struct{})
		before := prev
		prev = done
		if !hasBorrowed(deliveries) && (before == nil || closedChan(before)) {
			ok := b.handoverPushPage(ctx, s, page)
			close(done)
			<-slots
			if !ok {
				return
			}
			continue
		}
		go b.runPushResolve(ctx, s, page, before, done, slots)
	}
}

// runPushResolve reads the borrowed bodies of a page off the dispatcher, once
// per custodian chunk and without retrying, then hands the page over after its
// predecessor. A body it doesn't resolve is read again by the dispatcher when
// its delivery is next.
func (b *ClusterBroker) runPushResolve(ctx context.Context, s *clusterSession, page bufferedAssignmentPage, before, done chan struct{}, slots chan struct{}) {
	defer func() {
		close(done)
		<-slots
	}()
	if hasBorrowed(page.deliveries) {
		pass, cancel := context.WithTimeout(ctx, clusterBorrowedPassMax)
		b.prefetchBorrowedDeliveries(pass, page.deliveries)
		cancel()
	}
	if before != nil {
		select {
		case <-before:
		case <-ctx.Done():
			clusterqueue.ReleaseDeliveryBodies(page.deliveries)
			return
		}
	}
	b.handoverPushPage(ctx, s, page)
}

// handoverPushPage buffers page for the dispatcher and wakes it, waiting for
// the dispatcher to take the page already there when the two can't be joined.
// It reports false, with the page released, once ctx, the poller's, has ended.
func (b *ClusterBroker) handoverPushPage(ctx context.Context, s *clusterSession, page bufferedAssignmentPage) bool {
	for {
		b.mu.Lock()
		if ctx.Err() != nil {
			b.mu.Unlock()
			clusterqueue.ReleaseDeliveryBodies(page.deliveries)
			return false
		}
		placed := false
		if s.assignmentPage.through <= s.assignmentCursor {
			s.assignmentPage, placed = page, true
		} else {
			placed = s.assignmentPage.extend(page)
		}
		b.mu.Unlock()
		if placed {
			s.wakeCredit()
			if s.push.ready != nil {
				s.push.ready()
			}
			return true
		}
		select {
		case <-s.push.pageTaken:
		case <-ctx.Done():
		}
	}
}

func pushPageBytes(ds []clusterqueue.Delivery) int {
	n := 0
	for i := range ds {
		n += len(ds[i].Body) + 32
	}
	return n
}

func closedChan(c <-chan struct{}) bool {
	select {
	case <-c:
		return true
	default:
		return false
	}
}
