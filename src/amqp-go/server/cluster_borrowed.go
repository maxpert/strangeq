package server

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"time"

	"github.com/maxpert/amqp-go/internal/cluster"
	"github.com/maxpert/amqp-go/internal/clusterpayload"
	"github.com/maxpert/amqp-go/internal/clusterqueue"
)

const (
	clusterBorrowedRetryMin = 25 * time.Millisecond
	clusterBorrowedRetryMax = time.Second
	// clusterBorrowedPassMax bounds one custodian read of a consumer's
	// resolution. The route retries an unavailable shard for several seconds,
	// and queued acks wait for it.
	clusterBorrowedPassMax = time.Second
	// clusterBorrowedMaxStored is clusterqueue's maxMessageBytes, which it
	// doesn't export. It only bounds what a borrowed envelope may name.
	clusterBorrowedMaxStored = (24 << 20) - 4096
	// clusterBorrowedOrphanClaims bounds how many orphans one claim acks before
	// it reports the queue as empty.
	clusterBorrowedOrphanClaims = 32
)

// A dead letter lent across shards sits in its destination queue as a kind 4
// envelope. Delivery turns it back into the stored envelope of the custodian's
// dead letter with a quorum-fenced read, at the three places where stored
// envelopes become AMQP messages.

type clusterShardQuerier interface {
	QueryShard(context.Context, uint64, []byte) ([]byte, error)
	// ReadBorrowedBodiesLocal reads from this node's own replica of the
	// shard with no fence. It can trail the leader, so a body it doesn't
	// have is lag, never loss.
	ReadBorrowedBodiesLocal(context.Context, uint64, []byte) ([]byte, error)
}

var _ clusterShardQuerier = (*cluster.Node)(nil)

// errBorrowedPermanent marks a failure that waiting can't fix: an envelope that
// doesn't parse, or a cluster that can't read a custodian.
var errBorrowedPermanent = errors.New("borrowed message cannot be resolved")

func isBorrowedEnvelope(body []byte) bool {
	return len(body) != 0 && body[0] == clusterpayload.BorrowedEnvelope
}

type borrowedItem struct {
	index int
	ref   clusterpayload.BorrowRef
	done  bool
}

func hasBorrowed(ds []clusterqueue.Delivery) bool {
	for i := range ds {
		if isBorrowedEnvelope(ds[i].Body) {
			return true
		}
	}
	return false
}

// borrowedTodo lists the kind 4 deliveries of ds in order.
func (b *ClusterBroker) borrowedTodo(ds []clusterqueue.Delivery) ([]borrowedItem, error) {
	var todo []borrowedItem
	for i := range ds {
		if !isBorrowedEnvelope(ds[i].Body) {
			continue
		}
		_, ref, err := clusterpayload.ParseBorrowedEnvelope(ds[i].Body, clusterBorrowedMaxStored)
		if err != nil {
			b.borrowIntegrityFailures.Add(1)
			return nil, fmt.Errorf("%w: %w", errBorrowedPermanent, err)
		}
		todo = append(todo, borrowedItem{index: i, ref: ref})
	}
	return todo, nil
}

// nextBorrowBatch picks up to 32 unfinished items that share the custodian of
// the first unfinished one. It returns their positions in todo.
func nextBorrowBatch(todo []borrowedItem) []int {
	var batch []int
	var custodian uint64
	for pos := range todo {
		if todo[pos].done || len(batch) != 0 && todo[pos].ref.Custodian != custodian {
			continue
		}
		custodian = todo[pos].ref.Custodian
		batch = append(batch, pos)
		if len(batch) == clusterqueue.MaxBorrowedBodyItems {
			break
		}
	}
	return batch
}

// borrowPass resolves batch and applies what it got. A body that passes its
// integrity check replaces the envelope in ds. The local replica is read
// first, and nothing it says can orphan an item: a miss is lag, so that item
// goes to the fenced read of the custodian leader in the same pass. Only the
// fenced reply names orphans, and only inside its served prefix: an item past
// it was never answered and stays unfinished. admit, when set, must approve
// the body size before the body is resolved. It returns how many items
// finished.
func (b *ClusterBroker) borrowPass(ctx context.Context, ds []clusterqueue.Delivery, todo []borrowedItem, batch []int, admit func(int) bool) (settled int, orphans []int, err error) {
	querier, ok := b.cluster.(clusterShardQuerier)
	if !ok {
		return 0, nil, fmt.Errorf("%w: the cluster has no shard reads", errBorrowedPermanent)
	}
	custodian := todo[batch[0]].ref.Custodian
	request := func(positions []int) ([]byte, error) {
		items := make([]clusterqueue.BorrowedBodyItem, len(positions))
		for i, pos := range positions {
			items[i] = clusterqueue.BorrowedBodyItem{DeadLetter: todo[pos].ref.DeadLetter, Queue: todo[pos].ref.Queue}
		}
		data, err := clusterqueue.EncodeBorrowedBodyRequest(items)
		if err != nil {
			return nil, fmt.Errorf("%w: %w", errBorrowedPermanent, err)
		}
		return data, nil
	}
	// apply swaps a found body in for its envelope. It reports false for a
	// body that fails its integrity check.
	apply := func(pos int, stored []byte) bool {
		item := &todo[pos]
		envelope, packed, err := clusterpayload.ResolveBorrowed(ds[item.index].Body, stored, clusterBorrowedMaxStored)
		if err != nil {
			return false
		}
		ds[item.index].ReleaseBody()
		ds[item.index].Body, ds[item.index].Packed = envelope, packed
		item.done = true
		settled++
		return true
	}

	// An item the local read didn't resolve waits for the fenced read, unless
	// the body was found and refused by admit: its size can't change, so
	// asking again would only be refused again.
	var fenced []int
	rest := batch
	for len(rest) != 0 {
		data, err := request(rest)
		if err != nil {
			return settled, nil, err
		}
		frame, err := querier.ReadBorrowedBodiesLocal(ctx, custodian, data)
		if err != nil {
			break
		}
		bodies, err := clusterqueue.DecodeBorrowedBodies(frame, len(rest))
		if err != nil {
			break
		}
		for k, body := range bodies {
			switch {
			case !body.Found:
				fenced = append(fenced, rest[k])
			case admit != nil && !admit(len(body.Body)):
			case apply(rest[k], body.Body):
				b.borrowLocalHits.Add(1)
			default:
				fenced = append(fenced, rest[k])
			}
		}
		rest = rest[len(bodies):]
	}
	fenced = append(fenced, rest...)
	if len(fenced) == 0 {
		return settled, nil, nil
	}

	data, err := request(fenced)
	if err != nil {
		return settled, nil, err
	}
	frame, err := querier.QueryShard(ctx, custodian, data)
	if err != nil {
		return settled, nil, err
	}
	bodies, err := clusterqueue.DecodeBorrowedBodies(frame, len(fenced))
	if err != nil {
		return settled, nil, err
	}
	for k, body := range bodies {
		item := &todo[fenced[k]]
		if !body.Found {
			orphans = append(orphans, item.index)
			item.done = true
			settled++
			continue
		}
		if admit != nil && !admit(len(body.Body)) {
			continue
		}
		if !apply(fenced[k], body.Body) {
			// Fail closed: the item isn't delivered, and it's read again like
			// after an outage.
			b.borrowIntegrityFailures.Add(1)
		}
	}
	return settled, orphans, nil
}

func sleepContext(ctx context.Context, d time.Duration) bool {
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-timer.C:
		return true
	}
}

// resolveBorrowed resolves every kind 4 body of ds in place and returns the
// indexes of the orphans, which the caller must ack. A route or transport
// error, or an integrity failure, is retried from 25 ms, doubling to 1 s,
// until ctx ends.
func (b *ClusterBroker) resolveBorrowed(ctx context.Context, ds []clusterqueue.Delivery) (orphans []int, err error) {
	if !hasBorrowed(ds) {
		return nil, nil
	}
	return b.resolveBorrowedRun(ctx, ds, false, nil)
}

// resolveBorrowedHead is resolveBorrowed for a run of kind 4 deliveries that
// starts at ds[0]. It returns once ds[0] is resolved or orphaned, after one
// served-prefix read, so a consumer never holds more than a page budget of
// resolved bodies beyond the delivery it is working on.
func (b *ClusterBroker) resolveBorrowedHead(ctx context.Context, ds []clusterqueue.Delivery) (orphans []int, err error) {
	return b.resolveBorrowedRun(ctx, ds, true, nil)
}

// resolveBorrowedRun retries until ctx ends. beforeSleep, if set, runs before
// each backoff sleep and before each retried read, so a caller can commit work
// that mustn't wait out an outage: it runs at least once per read bound and
// backoff step.
func (b *ClusterBroker) resolveBorrowedRun(ctx context.Context, ds []clusterqueue.Delivery, headOnly bool, beforeSleep func()) ([]int, error) {
	todo, err := b.borrowedTodo(ds)
	if err != nil {
		return nil, err
	}
	var orphans []int
	delay := clusterBorrowedRetryMin
	retry := false
	for batch := nextBorrowBatch(todo); len(batch) != 0; batch = nextBorrowBatch(todo) {
		if retry && beforeSleep != nil {
			beforeSleep()
		}
		readCtx, cancel := context.WithTimeout(ctx, clusterBorrowedPassMax)
		settled, found, err := b.borrowPass(readCtx, ds, todo, batch, nil)
		cancel()
		orphans = append(orphans, found...)
		if errors.Is(err, errBorrowedPermanent) {
			return orphans, err
		}
		if headOnly && todo[0].done {
			break
		}
		if settled != 0 {
			delay = clusterBorrowedRetryMin
			continue
		}
		retry = true
		if beforeSleep != nil {
			beforeSleep()
		}
		if ctx.Err() != nil || !sleepContext(ctx, delay) {
			return orphans, ctx.Err()
		}
		delay = min(2*delay, clusterBorrowedRetryMax)
	}
	slices.Sort(orphans)
	return orphans, nil
}

// prefetchBorrowed decodes a windowed claim's reply and resolves its kind 4
// bodies with one read per custodian chunk, never retrying. It reports false
// for a reply that settleFlightLocked must handle, a sequence gap or one that
// doesn't decode. A body it doesn't resolve, an orphan included, stays kind 4
// and is read again when its delivery is next.
func (b *ClusterBroker) prefetchBorrowed(data []byte) (clusterqueue.QueueResponse, bool) {
	result, err := clusterqueue.DecodeResponse(data)
	if err != nil || errors.Is(result.Err(), clusterqueue.ErrSequenceGap) {
		return clusterqueue.QueueResponse{}, false
	}
	if !hasBorrowed(result.Deliveries) {
		return result, true
	}
	ctx, cancel := context.WithTimeout(context.Background(), clusterBorrowedPassMax)
	defer cancel()
	b.prefetchBorrowedDeliveries(ctx, result.Deliveries)
	return result, true
}

// prefetchBorrowedDeliveries is prefetchBorrowed for deliveries the caller
// already holds.
func (b *ClusterBroker) prefetchBorrowedDeliveries(ctx context.Context, ds []clusterqueue.Delivery) {
	todo, err := b.borrowedTodo(ds)
	if err != nil {
		return
	}
	for batch := nextBorrowBatch(todo); len(batch) != 0; batch = nextBorrowBatch(todo) {
		_, _, _ = b.borrowPass(ctx, ds, todo, batch, nil)
		for _, pos := range batch {
			todo[pos].done = true
		}
	}
}

// resolveClaimed turns a claimed kind 4 delivery into the delivery of its
// body. An orphan is acked and the next message is claimed, up to 32 times. If
// that runs out, or the queue is empty, empty is true.
//
// A failed read (custodian outage, or an integrity failure, until ctx ends)
// requeues the claim and reports empty, so the message is never lost and the
// consumer never dies. The requeue is an AMQP-visible deviation: the message
// returns to the tail of the queue with redelivered=true even though no
// consumer saw it (machine.go requeue). That's allowed, because redelivered only
// means "may have been delivered before". The consumer of this queue is
// head-of-line blocked while a custodian has no leader.
func (b *ClusterBroker) resolveClaimed(ctx context.Context, s *clusterSession, res clusterqueue.QueueResponse) (next clusterqueue.QueueResponse, delivery clusterqueue.Delivery, empty bool, err error) {
	for orphans := 0; ; orphans++ {
		delivery = res.Result.Delivery
		if !isBorrowedEnvelope(delivery.Body) {
			return res, delivery, false, nil
		}
		ds := []clusterqueue.Delivery{delivery}
		found, rerr := b.resolveBorrowed(ctx, ds)
		switch {
		case errors.Is(rerr, errBorrowedPermanent):
			return res, delivery, false, rerr
		case rerr != nil:
			// ctx has ended, so the requeue gets its own.
			requeue, cancel := context.WithTimeout(context.WithoutCancel(ctx), clusterRPCDeadline)
			_, err = s.run(requeue, clusterqueue.RequeueMessage, delivery.Attempt)
			cancel()
			return res, delivery, true, err
		case len(found) == 0:
			return res, ds[0], false, nil
		}
		if _, err = s.run(ctx, clusterqueue.AckMessage, delivery.Attempt); err != nil {
			return res, delivery, false, err
		}
		b.borrowedOrphans.Add(1)
		if orphans+1 == clusterBorrowedOrphanClaims {
			return res, delivery, true, nil
		}
		res, err = s.run(ctx, clusterqueue.ClaimMessage, 0)
		if errors.Is(err, clusterqueue.ErrEmpty) || errors.Is(err, clusterqueue.ErrNoCredit) {
			return res, delivery, true, nil
		}
		if err != nil {
			return res, delivery, false, err
		}
	}
}

// resolveManualHead resolves the run of kind 4 deliveries at the head of
// pending, acks the orphans and drops them from pending. It reports false when
// the consumer must stop.
func (b *ClusterBroker) resolveManualHead(s *clusterSession, pending *[]clusterqueue.Delivery, flushQueued func() (int, error)) bool {
	ds := *pending
	run := 1
	for run < len(ds) && isBorrowedEnvelope(ds[run].Body) {
		run++
	}
	// Resolution retries through a custodian outage, so queued settlements
	// commit before each backoff instead of waiting for it to end.
	orphans, err := b.resolveBorrowedRun(s.ctx, ds[:run], true, func() { _, _ = flushQueued() })
	if err != nil {
		return false
	}
	if len(orphans) == 0 {
		return true
	}
	ctx, cancel := context.WithTimeout(s.ctx, clusterRPCDeadline)
	defer cancel()
	kept, next := 0, 0
	for i := range run {
		if next < len(orphans) && orphans[next] == i {
			next++
			_, err := s.run(ctx, clusterqueue.AckMessage, ds[i].Attempt)
			ds[i].ReleaseBody()
			if err != nil && !errors.Is(err, clusterqueue.ErrUnknownAttempt) {
				// Keep the unsettled rest in pending so the exit releases it.
				*pending = slices.Delete(ds, kept, i+1)
				return false
			}
			if err == nil {
				b.borrowedOrphans.Add(1)
			}
			continue
		}
		ds[kept] = ds[i]
		kept++
	}
	*pending = slices.Delete(ds, kept, run)
	return true
}
