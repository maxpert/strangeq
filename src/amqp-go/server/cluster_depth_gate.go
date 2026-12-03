package server

import (
	"context"
	"sync"
	"sync/atomic"
	"time"

	"github.com/maxpert/amqp-go/internal/clusterqueue"
	"github.com/maxpert/amqp-go/protocol"
)

// The cluster depth gate paces a producer-only connection to its queue's
// consumer drain, as the legacy reader depth-park does. The depth alone is not
// enough: with large bodies 16,384 messages is far more than the hot cache holds,
// so the byte arm binds first.
const (
	clusterDepthHWMMessages = 16384
	clusterDepthHWMBytes    = 8 << 20
	clusterDepthLowMessages = clusterDepthHWMMessages / 2
	clusterDepthLowBytes    = clusterDepthHWMBytes / 2
	// Dead letters no destination holds yet are a backlog too: they pin their
	// bodies in the source's journal until a copy or a lend completes them.
	clusterDepthDeadLetterHWMMessages = 16384
	clusterDepthDeadLetterHWMBytes    = 32 << 20
	clusterDepthDeadLetterLowMessages = clusterDepthDeadLetterHWMMessages / 2
	clusterDepthDeadLetterLowBytes    = clusterDepthDeadLetterHWMBytes / 2
	// An estimate older than this is refreshed while a gate is parked on it.
	clusterDepthStale = 2 * time.Millisecond
	// While dead letters are pending no claim reply refreshes the estimate, so
	// a held gate would describe the queue at the rate above without end.
	clusterDepthDeadLetterStale = 25 * time.Millisecond
	// A queue over its mark with no drain for this long is a stalled consumer,
	// and its publishers run ungated as they did before the gate existed.
	clusterDepthStall = time.Second
	// A fall in pending dead letters counts as drain only across this interval.
	// Replies from concurrent publishers reach the gateway out of order, so the
	// count seen last is not the count applied last, and a comparison of
	// neighbours would read the noise of a growing backlog as dead letters leaving.
	clusterDepthDeadLetterCheck = clusterDepthStall / 4
)

type clusterDepthEntry struct {
	ready, consumers uint64
	deadLettering    uint64
	bodyBytes        float64 // moving average of one message's bytes
	updated          time.Time
	// progressAt is the Ready arm's clock: the last time its queue drained or was
	// not over. deadLetterProgressAt is the dead-letter arm's own: only a fall in
	// the pending count advances it, because the source's consumers draining
	// Ready say nothing about dead letters that no destination takes.
	progressAt           time.Time
	deadLetterProgressAt time.Time
	deadLetterCheckAt    time.Time
	deadLetterCheck      uint64 // the count at deadLetterCheckAt
	stall                time.Duration // the tracker's stall window when the entry was made
	failedAt             time.Time
	refreshing           bool
	failed               bool
	changed              chan struct{}
}

func (e *clusterDepthEntry) notify() {
	if e.changed != nil {
		close(e.changed)
		e.changed = nil
	}
}

// setDeadLettering records an observed pending count. The count falling since
// the last check, at least clusterDepthDeadLetterCheck ago, is progress.
func (e *clusterDepthEntry) setDeadLettering(n uint64, now time.Time) {
	if now.Sub(e.deadLetterCheckAt) >= clusterDepthDeadLetterCheck {
		if n < e.deadLetterCheck {
			e.deadLetterProgressAt = now
		}
		e.deadLetterCheck, e.deadLetterCheckAt = n, now
	}
	e.deadLettering = n
}

func (e *clusterDepthEntry) readyOver() bool {
	return e.ready >= clusterDepthHWMMessages || float64(e.ready)*e.bodyBytes >= clusterDepthHWMBytes
}

func (e *clusterDepthEntry) readyLow() bool {
	return e.ready <= clusterDepthLowMessages && float64(e.ready)*e.bodyBytes <= clusterDepthLowBytes
}

func (e *clusterDepthEntry) deadLetterLow() bool {
	return e.deadLettering <= clusterDepthDeadLetterLowMessages && float64(e.deadLettering)*e.bodyBytes <= clusterDepthDeadLetterLowBytes
}

// readyLive and deadLetterLive report whether an arm's backlog drained within the
// stall window. An arm that did not holds nobody: its consumer is stalled.
func (e *clusterDepthEntry) readyLive(now time.Time) bool {
	return now.Sub(e.progressAt) < e.stall
}

func (e *clusterDepthEntry) deadLetterLive(now time.Time) bool {
	return now.Sub(e.deadLetterProgressAt) < e.stall
}

// holding reports whether a live arm is not yet low, which keeps a gate closed.
func (e *clusterDepthEntry) holding(now time.Time) bool {
	return !e.readyLow() && e.readyLive(now) || !e.deadLetterLow() && e.deadLetterLive(now)
}

// refusing reports whether a live arm is over its mark.
func (e *clusterDepthEntry) refusing(now time.Time) bool {
	return e.readyOver() && e.readyLive(now) || e.deadLetterOver() && e.deadLetterLive(now)
}

// deadLetterOver is the dead-letter arm alone. Pending dead letters keep the
// journal bytes of their bodies while the source's own depth is near zero, so
// the ready arms never see them.
func (e *clusterDepthEntry) deadLetterOver() bool {
	return e.deadLettering >= clusterDepthDeadLetterHWMMessages ||
		float64(e.deadLettering)*e.bodyBytes >= clusterDepthDeadLetterHWMBytes
}

// clusterDepthTracker estimates each published queue's depth from the replies
// the gateway already receives. The zero value is ready to use.
type clusterDepthTracker struct {
	mu     sync.Mutex
	queues map[string]*clusterDepthEntry
	// inflight is what publish windows have issued to a queue and not yet
	// settled. The estimate learns of it only from the reply.
	inflight map[string]*clusterDepthFlight
	clock    func() time.Time
	// stall overrides clusterDepthStall when set.
	stall time.Duration
}

type clusterDepthFlight struct {
	messages, bytes int
}

func (t *clusterDepthTracker) stallWindow() time.Duration {
	if t.stall > 0 {
		return t.stall
	}
	return clusterDepthStall
}

// SetDepthStallWindow replaces how long a queue over its mark may go without
// draining before its consumers count as stalled and its publishers run
// ungated. A test whose consumer is held on purpose sets it past its own run,
// so the gate holds on depth alone.
func (b *ClusterBroker) SetDepthStallWindow(window time.Duration) {
	b.depth.mu.Lock()
	b.depth.stall = window
	for _, e := range b.depth.queues {
		e.stall = window
	}
	b.depth.mu.Unlock()
}

func (t *clusterDepthTracker) now() time.Time {
	if t.clock != nil {
		return t.clock()
	}
	return time.Now()
}

// observePublish folds one publish reply, for count messages totalling bytes,
// into the estimate. It reports whether a producer-only connection should now
// be gated. A reply without depth is a shallow queue.
func (t *clusterDepthTracker) observePublish(queue string, depth clusterqueue.QueueInfo, bytes, count int) bool {
	if count <= 0 {
		return false
	}
	now := t.now()
	t.mu.Lock()
	defer t.mu.Unlock()
	e := t.queues[queue]
	if depth.Ready == 0 && depth.Consumers == 0 && depth.DeadLettering == 0 {
		if e != nil {
			e.ready, e.deadLettering, e.deadLetterCheck, e.deadLetterCheckAt = 0, 0, 0, now
			e.updated, e.progressAt, e.deadLetterProgressAt, e.failed = now, now, now, false
			e.notify()
		}
		return false
	}
	average := float64(bytes) / float64(count)
	if e == nil {
		if t.queues == nil {
			t.queues = make(map[string]*clusterDepthEntry)
		}
		e = &clusterDepthEntry{
			bodyBytes: average, progressAt: now, deadLetterProgressAt: now,
			deadLetterCheckAt: now, deadLetterCheck: depth.DeadLettering, stall: t.stallWindow(),
		}
		t.queues[queue] = e
	} else {
		e.bodyBytes += (average - e.bodyBytes) / 8
	}
	// Only a reply shows dead letters leaving: no claim reply carries them.
	e.setDeadLettering(depth.DeadLettering, now)
	e.ready, e.consumers, e.updated, e.failed = depth.Ready, depth.Consumers, now, false
	if !e.readyOver() {
		e.progressAt = now
	}
	if !e.deadLetterOver() {
		e.deadLetterProgressAt = now
	}
	e.notify()
	return e.consumers > 0 && e.refusing(now) && now.Sub(e.failedAt) >= clusterDepthStall
}

// observeAssignmentDrain folds a push page that delivered messages: the
// consumers are making progress, and the page carries the depth after
// assignment, dead letters included.
func (t *clusterDepthTracker) observeAssignmentDrain(queue string, depth clusterqueue.AssignmentDepth) {
	now := t.now()
	t.mu.Lock()
	if e := t.queues[queue]; e != nil {
		e.setDeadLettering(depth.DeadLettering, now)
		e.ready, e.updated, e.progressAt = depth.Ready, now, now
		e.notify()
	}
	t.mu.Unlock()
}

// observeDrain folds a claim reply that delivered messages: the consumers are
// making progress and ready is the depth after their claim. The reply knows
// nothing of dead letters, so their count stays as it was and, while there are
// any, the estimate is not marked fresh: a held gate still refreshes it.
func (t *clusterDepthTracker) observeDrain(queue string, ready uint64) {
	now := t.now()
	t.mu.Lock()
	if e := t.queues[queue]; e != nil {
		e.ready, e.progressAt = ready, now
		if e.deadLettering == 0 {
			e.updated = now
		}
		e.notify()
	}
	t.mu.Unlock()
}

// reserveOrWait reserves a batch against the queue depth estimate and
// outstanding reservations. A forced batch lets a consuming connection keep
// reading its acknowledgments. On refusal, it subscribes under the same lock
// unless describe is nil. The retry deadline covers stale estimates and
// stalled consumers. Local drain and reservation releases wake it directly.
func (t *clusterDepthTracker) reserveOrWait(queue string, count, bytes int, force bool,
	describe func(context.Context, string) (clusterqueue.QueueInfo, error),
) (reserved bool, changed <-chan struct{}, retryAfter time.Duration) {
	now := t.now()
	t.mu.Lock()
	defer t.mu.Unlock()
	f := t.inflight[queue]
	if e := t.queues[queue]; !force && e != nil && !e.failed && e.consumers > 0 {
		if retry := e.reservationDeadline(now, count, bytes, f); !retry.IsZero() {
			if describe == nil {
				return false, nil, 0
			}
			if !e.refreshing {
				refresh := e.updated.Add(e.staleInterval())
				switch {
				case !now.Before(refresh):
					e.refreshing = true
					go t.describe(queue, e, describe)
				case refresh.Before(retry):
					retry = refresh
				}
			}
			if e.changed == nil {
				e.changed = make(chan struct{})
			}
			return false, e.changed, retry.Sub(now)
		}
	}
	if f == nil {
		if t.inflight == nil {
			t.inflight = make(map[string]*clusterDepthFlight)
		}
		f = &clusterDepthFlight{}
		t.inflight[queue] = f
	}
	f.messages += count
	f.bytes += bytes
	return true, nil, 0
}

// reservationDeadline is the earliest time a blocked depth estimate may
// become stale without further consumer progress. Zero means the burst fits.
func (e *clusterDepthEntry) reservationDeadline(now time.Time, count, bytes int, flight *clusterDepthFlight) time.Time {
	var retry time.Time
	if e.readyLive(now) {
		ready := e.ready + nonNegativeUint64(count)
		size := float64(e.ready)*e.bodyBytes + float64(bytes)
		if flight != nil {
			ready += nonNegativeUint64(flight.messages)
			size += float64(flight.bytes)
		}
		if ready >= clusterDepthHWMMessages || size >= clusterDepthHWMBytes {
			retry = e.progressAt.Add(e.stall)
		}
	}
	if e.deadLetterLive(now) && e.deadLetterOver() {
		deadline := e.deadLetterProgressAt.Add(e.stall)
		if retry.IsZero() || deadline.Before(retry) {
			retry = deadline
		}
	}
	return retry
}

func nonNegativeUint64(value int) uint64 {
	if value <= 0 {
		return 0
	}
	return uint64(value)
}

// unreserve takes a settled or abandoned batch out of queue's in-flight total.
func (t *clusterDepthTracker) unreserve(queue string, count, bytes int) {
	t.mu.Lock()
	if f := t.inflight[queue]; f != nil {
		f.messages -= count
		f.bytes -= bytes
		if f.messages <= 0 {
			delete(t.inflight, queue)
		}
		if e := t.queues[queue]; e != nil {
			e.notify()
		}
	}
	t.mu.Unlock()
}

func (t *clusterDepthTracker) forget(queue string) {
	t.mu.Lock()
	if e := t.queues[queue]; e != nil {
		e.notify()
	}
	delete(t.queues, queue)
	t.mu.Unlock()
}

// hold reports whether a gate on queue stays closed. Any doubt opens it.
func (t *clusterDepthTracker) hold(queue string, describe func(context.Context, string) (clusterqueue.QueueInfo, error)) bool {
	now := t.now()
	t.mu.Lock()
	defer t.mu.Unlock()
	e := t.queues[queue]
	if e == nil || e.failed || e.consumers == 0 || !e.holding(now) {
		return false
	}
	if now.Sub(e.updated) >= e.staleInterval() && !e.refreshing {
		e.refreshing = true
		go t.describe(queue, e, describe)
	}
	return true
}

func (e *clusterDepthEntry) staleInterval() time.Duration {
	if e.deadLettering != 0 {
		return clusterDepthDeadLetterStale
	}
	return clusterDepthStale
}

// describe is the single flight that refreshes a stale estimate. Its failure
// opens every gate on the queue.
func (t *clusterDepthTracker) describe(queue string, entry *clusterDepthEntry,
	describe func(context.Context, string) (clusterqueue.QueueInfo, error),
) {
	ctx, cancel := clusterContext()
	info, err := describe(ctx, queue)
	cancel()
	now := t.now()
	t.mu.Lock()
	defer t.mu.Unlock()
	e := t.queues[queue]
	if e != entry {
		return
	}
	defer e.notify()
	e.refreshing = false
	if err != nil {
		e.failed, e.failedAt = true, now
		return
	}
	if info.Ready < e.ready {
		e.progressAt = now
	}
	e.setDeadLettering(info.DeadLettering, now)
	e.ready, e.consumers, e.updated, e.failed = info.Ready, info.Consumers, now, false
}

func (t *clusterDepthTracker) newGate(queue string, describe func(context.Context, string) (clusterqueue.QueueInfo, error)) *clusterDepthGate {
	return &clusterDepthGate{tracker: t, queue: queue, describeQueue: describe}
}

// clusterDepthGate is the reader's view of one queue's depth. Once it opens it
// stays open: the next publish reply arms a new one if the queue is still over.
type clusterDepthGate struct {
	tracker       *clusterDepthTracker
	queue         string
	describeQueue func(context.Context, string) (clusterqueue.QueueInfo, error)
	open          atomic.Bool
}

func (g *clusterDepthGate) AtHighWaterMark() bool {
	if g.open.Load() {
		return false
	}
	if g.tracker.hold(g.queue, g.describeQueue) {
		return true
	}
	g.open.Store(true)
	return false
}

// armClusterDepthGate gates a producer-only connection's reader on queue. A
// connection with a consumer must keep reading its own acks, and one already
// gated keeps its gate.
func (s *Server) armClusterDepthGate(conn *protocol.Connection, b *ClusterBroker, queue string) {
	if conn.DepthBackpressure.Load() || conn.HasActiveConsumer() {
		return
	}
	conn.SetDepthGate(b.depth.newGate(queue, b.describe))
	s.depthGatedNow.Add(1)
	if s.MetricsCollector != nil {
		s.MetricsCollector.RecordDepthGateArmed()
	}
}
