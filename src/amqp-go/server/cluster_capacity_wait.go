package server

import (
	"errors"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/maxpert/amqp-go/broker"
	"github.com/maxpert/amqp-go/internal/cluster"
	"github.com/maxpert/amqp-go/internal/clusterqueue"
	"github.com/maxpert/amqp-go/internal/clusterraft"
	"github.com/maxpert/amqp-go/internal/stagetrace"
	"github.com/maxpert/amqp-go/protocol"
)

const (
	capacityBackoffMin    = 10 * time.Millisecond
	capacityBackoffMax    = time.Second
	busyBackoffMin        = time.Millisecond
	busyBackoffMax        = 100 * time.Millisecond
	connectionlessWaitMax = 30 * time.Second
)

// errCapacityWaitAborted reports that the publishing connection closed while
// its publish waited for room.
var errCapacityWaitAborted = errors.New("capacity wait aborted by connection close")

// isBusy identifies a proposal rejected before it entered the Raft log, so
// resubmitting it cannot duplicate a commit.
func isBusy(err error) bool { return errors.Is(err, clusterraft.ErrBusy) }

// capacityWaiter bounds one publish's waiting. A publish with a connection
// waits until the connection closes, unless it also consumes (see connWaiter).
// The connection-less callers are management publish, which never waits
// (PublishMessageAdmitted), and tx.commit replay (PublishMessage, bounded by
// connectionlessWaitMax, transaction/broker_executor.go). Both report a full
// queue as ErrMaxLengthExceeded.
type capacityWaiter struct {
	done <-chan struct{}
	// abort also ends the wait, when either side has asked to close the
	// connection but the connection is not torn down yet.
	abort <-chan struct{}
	// channelAbort ends the wait when the client closes the publishing
	// channel; the connection stays up.
	channelAbort <-chan struct{}
	deadline     time.Time
	// beforeWait runs once, just before the first sleep.
	beforeWait func()
	// closed and closing end a publish resolution (see resolveSleep). A waiter
	// for a connection that consumes has no done, so capacity waits stay
	// non-blocking, yet its resolution must still end on a close.
	closed, closing <-chan struct{}
	// resolveBudget bounds the publish resolution of one call or burst of a
	// waiter without done. A waiter with done resolves until it closes.
	resolveBudget time.Duration
	// resolve is shared by every waiter of one burst. A waiter used alone
	// allocates its own.
	resolve *resolveState
	// trace is the stage trace of the one publish the waiter submits, if
	// sampled.
	trace *stagetrace.Trace
}

func newCapacityWaiter(done <-chan struct{}) *capacityWaiter {
	w := &capacityWaiter{done: done}
	if done == nil {
		w.deadline = time.Now().Add(connectionlessWaitMax)
		w.resolveBudget = connectionlessWaitMax
	}
	return w
}

func (w *capacityWaiter) sleep(d time.Duration) error {
	if w.done == nil {
		remaining := time.Until(w.deadline)
		if remaining <= 0 {
			return broker.ErrMaxLengthExceeded
		}
		if remaining < d {
			d = remaining
		}
	}
	if w.beforeWait != nil {
		w.beforeWait()
		w.beforeWait = nil
	}
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-timer.C:
		return nil
	case <-w.done:
		return errCapacityWaitAborted
	case <-w.abort:
		return errCapacityWaitAborted
	case <-w.channelAbort:
		return errCapacityWaitAborted
	}
}

// busyBackoff paces resubmission after clusterraft.ErrBusy.
type busyBackoff struct{ delay time.Duration }

func (b *busyBackoff) wait(w *capacityWaiter) error {
	b.delay = min(max(2*b.delay, busyBackoffMin), busyBackoffMax)
	return w.sleep(b.delay)
}

// clusterCapacityGate remembers, per shard, when a full-shard refusal last
// happened. Publishers wait out the hint instead of proposing, so only one
// probe is in flight per backoff step.
type clusterCapacityGate struct {
	hinted atomic.Int64
	mu     sync.Mutex
	shards map[string]*capacityShard
}

type capacityShard struct {
	capacityUntil time.Time
	step          time.Duration
}

// admit returns when the caller may propose to the shard. Once the hint has
// expired, the first caller claims the probe (probe is true) and the others
// keep waiting.
func (g *clusterCapacityGate) admit(w *capacityWaiter, shard string) (probe bool, err error) {
	for g.hinted.Load() != 0 {
		g.mu.Lock()
		s := g.shards[shard]
		if s == nil {
			g.mu.Unlock()
			return false, nil
		}
		now := time.Now()
		if wait := s.capacityUntil.Sub(now); wait > 0 {
			g.mu.Unlock()
			if err := w.sleep(wait); err != nil {
				return false, err
			}
			continue
		}
		s.capacityUntil = now.Add(s.step)
		g.mu.Unlock()
		return true, nil
	}
	return false, nil
}

// refused records an ErrCapacity reply or a busy refusal. Only the probe lengthens the step, so
// concurrent first refusals count once. The hint never moves earlier.
func (g *clusterCapacityGate) refused(shard string, probe bool) {
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.shards == nil {
		g.shards = make(map[string]*capacityShard)
	}
	s := g.shards[shard]
	if s == nil {
		s = &capacityShard{step: capacityBackoffMin}
		g.shards[shard] = s
		g.hinted.Add(1)
	} else if probe {
		s.step = min(2*s.step, capacityBackoffMax)
	}
	if until := time.Now().Add(s.step); until.After(s.capacityUntil) {
		s.capacityUntil = until
	}
}

// accepted clears the hint once a proposal fits.
func (g *clusterCapacityGate) accepted(shard string) {
	if g.hinted.Load() == 0 {
		return
	}
	g.mu.Lock()
	if _, ok := g.shards[shard]; ok {
		delete(g.shards, shard)
		g.hinted.Add(-1)
	}
	g.mu.Unlock()
}

// released gives back a probe claim when the proposal neither fit nor was
// refused for lack of room. A caller that did not claim the probe leaves the
// hint alone.
func (g *clusterCapacityGate) released(shard string, probe bool) {
	if !probe {
		return
	}
	g.mu.Lock()
	if s := g.shards[shard]; s != nil {
		s.capacityUntil = time.Time{}
	}
	g.mu.Unlock()
}

// capacityKey names the shard that owns a queue. A cluster without shard
// routing (a test fake) keys the gate by queue.
func (b *ClusterBroker) capacityKey(queue string) string {
	if ws, ok := b.cluster.(interface{ WorkShard(string) uint64 }); ok {
		return strconv.FormatUint(ws.WorkShard(queue), 10)
	}
	return queue
}

// publishRecordWaiting submits one record. It resubmits after an ErrCapacity
// reply or clusterraft.ErrBusy, since both mean nothing committed. For a
// publisher (pub non-nil) it also resubmits under fresh sequences after
// ErrUnavailable, and after an uncertain attempt that its fence found not
// stored; a stored one succeeds. Any other error may have committed and is
// returned to the caller. logical is the uncompressed header+body size; a
// record no queue can ever admit is refused at once instead of waiting for room
// that will never come.
func (b *ClusterBroker) publishRecordWaiting(w *capacityWaiter, target clusterTarget, record clusterqueue.PublishRecord, logical int, pub *protocol.PublisherIdentity) (clusterqueue.QueueResponse, error) {
	if logical > clusterqueue.MaxPublishEnvelopeBytes {
		return clusterqueue.QueueResponse{}, broker.ErrMaxLengthExceeded
	}
	key := b.capacityKey(target.Queue)
	var busy busyBackoff
	for {
		probe, err := b.capacity.admit(w, key)
		if err != nil {
			return clusterqueue.QueueResponse{}, err
		}
		tag := nextPublishTag(pub, 1)
		started := time.Now()
		result, err := b.submitPublishRecord(stagetrace.WithTrace(b.rpc.context(), w.trace), target, record, tag)
		w.reachedShard(err)
		switch {
		case err != nil && isBusy(err):
			b.capacity.refused(key, probe)
			if err := busy.wait(w); err != nil {
				return clusterqueue.QueueResponse{}, err
			}
		case err != nil && tag.Tracked() && errors.Is(err, cluster.ErrUncertain):
			b.capacity.released(key, probe)
			stored, err := b.resolvePublishes(w, target, tag, 1)
			if err != nil {
				return clusterqueue.QueueResponse{}, err
			}
			if stored&1 != 0 {
				return clusterqueue.QueueResponse{Count: 1}, nil
			}
		case err != nil && tag.Tracked() && errors.Is(err, cluster.ErrUnavailable):
			b.capacity.released(key, probe)
			if werr := w.waitUnavailable(started); werr != nil {
				if errors.Is(werr, errResolveBudgetSpent) {
					return result, err
				}
				return clusterqueue.QueueResponse{}, werr
			}
			b.publishHeldRetries.Add(1)
		case err != nil:
			b.capacity.released(key, probe)
			if errors.Is(err, clusterqueue.ErrCapacity) {
				err = broker.ErrMaxLengthExceeded
			}
			return result, err
		case errors.Is(result.Err(), clusterqueue.ErrCapacity):
			b.capacity.refused(key, probe)
		default:
			b.capacity.accepted(key)
			return result, nil
		}
	}
}
