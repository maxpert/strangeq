package server

import (
	"context"
	"crypto/rand"
	"encoding/binary"
	"errors"
	"fmt"
	"sync/atomic"
	"time"

	"github.com/maxpert/amqp-go/internal/cluster"
	"github.com/maxpert/amqp-go/internal/clusterqueue"
	"github.com/maxpert/amqp-go/protocol"
)

// Every AMQP channel is an enqueuer. A cluster publish carries (enqueuer,
// first sequence, attempt time), and each attempt takes fresh sequences. After
// an uncertain attempt the gateway fences that attempt's sequences, which
// answers which of them were stored and keeps a late copy from storing the
// rest, then acks the stored prefix and resubmits the remainder.

// A publisher whose connection does not consume resolves for as long as the
// connection lives, as RabbitMQ holds a quorum queue confirm and resends the
// enqueue until the queue answers (rabbit_fifo_client.erl: only
// reject_publish rejects). Every other waiter has a resolve budget: a
// connection with consumers gets clusterRPCDeadline so its frame processor can
// still serve acks, and a connection-less caller its own wait bound.
const (
	clusterResolveBackoffMin = 25 * time.Millisecond
	clusterResolveBackoffMax = time.Second
	// clusterResolveMinTry is the least budget worth starting a fence try with.
	clusterResolveMinTry = 250 * time.Millisecond
)

// errPublishUnresolved reports an outcome the fence could not settle. The
// message may be stored, so it nacks like any uncertain publish.
var errPublishUnresolved = fmt.Errorf("%w: publish outcome unresolved", cluster.ErrUncertain)

// errResolveBudgetSpent ends a retry loop whose resolve budget ran out.
var errResolveBudgetSpent = errors.New("publish resolve budget spent")

// clusterPublisherOf returns the channel's enqueuer, seeding a random nonzero
// ID on first use. Only the connection's frame processor may call it.
func clusterPublisherOf(ch *protocol.Channel) *protocol.PublisherIdentity {
	if ch == nil {
		return nil
	}
	p := &ch.ClusterPublisher
	for p.ID == ([2]uint64{}) {
		var raw [16]byte
		_, _ = rand.Read(raw[:])
		p.ID = [2]uint64{binary.BigEndian.Uint64(raw[:8]), binary.BigEndian.Uint64(raw[8:])}
	}
	return p
}

// clusterPublisherFor is clusterPublisherOf for a channel id on a connection.
func clusterPublisherFor(conn *protocol.Connection, channelID uint16) *protocol.PublisherIdentity {
	if value, ok := conn.Channels.Load(channelID); ok {
		return clusterPublisherOf(value.(*protocol.Channel))
	}
	return nil
}

// nextPublishTag reserves n sequences for one attempt. A caller without an
// enqueuer gets the zero tag, which sends the command untagged. A fanout's
// per-target workers share the enqueuer, so the reservation is atomic.
func nextPublishTag(p *protocol.PublisherIdentity, n int) clusterqueue.PublishTag {
	if p == nil || p.ID == ([2]uint64{}) {
		return clusterqueue.PublishTag{}
	}
	seq := atomic.AddUint64(&p.Seq, uint64(n)) - uint64(n) + 1
	return clusterqueue.PublishTag{ID: clusterqueue.EnqueuerID(p.ID), Seq: seq, T: time.Now().UnixMilli()}
}

// resolveState is the budget one call or burst shares across its fences and its
// retries after ErrUnavailable. The deadline starts at the first use.
type resolveState struct {
	until time.Time
	delay time.Duration
	// unavailableSince is when the first attempt refused with ErrUnavailable
	// began; retries after a refusal stop clusterRPCDeadline after it.
	unavailableSince time.Time
}

func (w *capacityWaiter) resolution() *resolveState {
	if w.resolve == nil {
		w.resolve = &resolveState{}
	}
	return w.resolve
}

// resolveDeadline is when the shared resolve budget ends. A waiter bound to a
// publishing connection (done non-nil) has none: bounded is false and only a
// close ends its resolution.
func (w *capacityWaiter) resolveDeadline() (until time.Time, bounded bool) {
	if w.done != nil {
		return time.Time{}, false
	}
	r := w.resolution()
	if r.until.IsZero() {
		r.until = time.Now().Add(w.resolveBudget)
	}
	return r.until, true
}

// resolveSleep waits d for a fence retry or an unavailable retry. It never
// returns a max-length error, and a closing connection or channel ends it. A
// waiter that gates the reader does so before its first wait.
func (w *capacityWaiter) resolveSleep(d time.Duration) error {
	if w.done != nil && w.beforeWait != nil {
		w.beforeWait()
		w.beforeWait = nil
	}
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-timer.C:
		return nil
	case <-w.closed:
	case <-w.closing:
	case <-w.channelAbort:
	case <-w.done:
	case <-w.abort:
	}
	return errCapacityWaitAborted
}

// waitUnavailable paces the resubmission of a tracked publish after
// ErrUnavailable, a refusal before the log, so fresh sequences are safe.
// started is when the refused attempt began, before its context was made.
// Routing already retries a refused route until that context ends, so a
// refusal that took a whole RPC deadline means no leader was reachable for that
// long. A waiter bound to a publishing connection keeps retrying until the
// connection closes, as RabbitMQ holds a quorum queue publish while the queue
// has no leader. Any other waiter stops clusterRPCDeadline after the first
// refused attempt began: an election fits inside that, and a shard without
// quorum nacks instead of holding a frame processor that must serve acks. It
// returns errResolveBudgetSpent once that window or the shared budget is gone.
func (w *capacityWaiter) waitUnavailable(started time.Time) error {
	r := w.resolution()
	r.delay = min(max(2*r.delay, busyBackoffMin), busyBackoffMax)
	until, bounded := w.resolveDeadline()
	if !bounded {
		return w.resolveSleep(r.delay)
	}
	if r.unavailableSince.IsZero() {
		r.unavailableSince = started
	}
	remaining := min(time.Until(until), time.Until(r.unavailableSince.Add(clusterRPCDeadline)))
	if remaining <= 0 {
		return errResolveBudgetSpent
	}
	return w.resolveSleep(min(r.delay, remaining))
}

// reachedShard ends a refusal window once an attempt got past ErrUnavailable,
// so a later outage in the same call or burst gets a window of its own.
func (w *capacityWaiter) reachedShard(err error) {
	r := w.resolve
	if r == nil || r.unavailableSince.IsZero() || errors.Is(err, cluster.ErrUnavailable) {
		return
	}
	r.unavailableSince = time.Time{}
	r.delay = 0
}

func (b *ClusterBroker) unresolved() error {
	b.publishUnresolved.Add(1)
	return errPublishUnresolved
}

// retryableFence reports a fence failure that proposed nothing, or whose outcome
// is unknown. The fence is idempotent, so any of them is retried.
func retryableFence(err error) bool {
	return isBusy(err) || errors.Is(err, cluster.ErrUncertain) || errors.Is(err, cluster.ErrUnavailable) ||
		errors.Is(err, context.DeadlineExceeded)
}

// resolvePublishes fences the n sequences of an uncertain attempt, from tag.Seq
// on and with the attempt's own time, and returns which were stored (bit i for
// sequence tag.Seq+i). It retries until the shared resolve budget ends, if the
// waiter has one, then returns errPublishUnresolved. A closing connection or
// channel returns errCapacityWaitAborted.
func (b *ClusterBroker) resolvePublishes(w *capacityWaiter, target clusterTarget, tag clusterqueue.PublishTag, n int) (uint64, error) {
	until, bounded := w.resolveDeadline()
	tag.N = uint8(n)
	// A fence names no predecessor: it settles the attempt whatever came before.
	tag.P = 0
	command, err := clusterqueue.EncodeFencePublishes(target.Queue, tag)
	if err != nil {
		return 0, b.unresolved()
	}
	var delay time.Duration
	for {
		try := clusterRPCDeadline
		if bounded {
			remaining := time.Until(until)
			if remaining < clusterResolveMinTry {
				return 0, b.unresolved()
			}
			try = min(try, remaining)
		}
		ctx, cancel := context.WithTimeout(context.Background(), try)
		data, err := b.cluster.Submit(ctx, target.Queue, command)
		cancel()
		if err == nil {
			reply, err := clusterqueue.DecodeResponse(data)
			if err != nil || reply.Err() != nil {
				return 0, b.unresolved()
			}
			b.publishResolutions.Add(1)
			if reply.Stored != 0 {
				b.publishResolvedStored.Add(1)
			}
			return reply.Stored, nil
		}
		if !retryableFence(err) {
			return 0, b.unresolved()
		}
		delay = min(max(2*delay, clusterResolveBackoffMin), clusterResolveBackoffMax)
		sleep := delay
		if bounded {
			sleep = min(sleep, max(time.Until(until), 0))
		}
		if err := w.resolveSleep(sleep); err != nil {
			return 0, err
		}
		b.publishHeldRetries.Add(1)
	}
}

// PublishResolutions counts fences that settled an uncertain publish.
func (b *ClusterBroker) PublishResolutions() uint64 { return b.publishResolutions.Load() }

// PublishResolvedStored counts settled fences that found a stored sequence.
func (b *ClusterBroker) PublishResolvedStored() uint64 { return b.publishResolvedStored.Load() }

// PublishUnresolved counts uncertain publishes nacked without an answer. Their
// messages may still be stored.
func (b *ClusterBroker) PublishUnresolved() uint64 { return b.publishUnresolved.Load() }

// PublishHeldRetries counts retries of a publish, or of its fence, that the
// shard left unanswered and the gateway held for another try instead of
// nacking.
func (b *ClusterBroker) PublishHeldRetries() uint64 { return b.publishHeldRetries.Load() }
