package server

import (
	"bytes"
	"cmp"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"math/bits"
	"slices"
	"sync"
	"time"
	"unicode/utf8"

	"github.com/maxpert/amqp-go/broker"
	"github.com/maxpert/amqp-go/interfaces"
	"github.com/maxpert/amqp-go/internal/clusterpayload"
	"github.com/maxpert/amqp-go/internal/clusterqueue"
	"github.com/maxpert/amqp-go/internal/clusterraft"
	"github.com/maxpert/amqp-go/protocol"
	"golang.org/x/sync/semaphore"
)

const (
	clusterDeadLetterScan           = 75 * time.Millisecond
	clusterDeadLetterRetry          = 100 * time.Millisecond
	clusterDeadLetterMaxBackoff     = 3200 * time.Millisecond
	clusterDeadLetterRefSkip        = time.Second
	clusterDeadLetterLendWindow     = time.Second
	clusterDeadLetterLendSkipMin    = time.Second
	clusterDeadLetterLendSkipMax    = 8 * time.Second
	clusterDeadLetterCopyKeySkip    = 5 * time.Second
	clusterDeadLetterRouteDeadline  = 400 * time.Millisecond
	clusterDeadLetterLookupDeadline = 125 * time.Millisecond
	clusterDeadLetterBodyWait       = 750 * time.Millisecond
	clusterDeadLetterActivePages    = 48
	clusterDeadLetterPayloadBudget  = 96 << 20
	// A live hint must survive the gap between worker attempts. Otherwise a
	// round that waited a few seconds for its commits, followed by pressure
	// backoff, forgets an active consumer and the next page copies all of its
	// bodies. A round has no fixed length, so the window covers a slow one, not
	// every one. Replies that show no consumer or a deep queue still revoke the
	// hint immediately.
	clusterDeadLetterLiveWindow = 3*time.Second + clusterDeadLetterMaxBackoff + clusterDeadLetterScan
	// clusterDeadLetterLiveDepth bounds the ready and unacknowledged messages of
	// a destination that still takes dead letters by reference. A deeper queue,
	// or one without consumers, is a parking lot and takes copies, which leave
	// no source extent pinned.
	clusterDeadLetterLiveDepth = 4096
	// clusterDeadLetterReadRetention is how long a finished fenced exchange read waits
	// for a round to take its answer. Like a live hint it must survive the gap between
	// worker attempts, so a fence slower than every round's wait still routes. An answer
	// older than that is not routed on: a fresh read starts instead.
	clusterDeadLetterReadRetention = clusterDeadLetterLiveWindow
)

// clusterDeadLetterLendCapacityGrace is how long capacity refusals from a live
// destination's shard are taken as the release outbox lagging, and retried,
// before the shard is held and the lot takes copies.
const clusterDeadLetterLendCapacityGrace = time.Second

// clusterDeadLetterLanes is how many workers sweep one shard's dead letters at
// once, each over the IDs of its own residue. A worker keeps one round in
// flight, and a round waits for a source commit and then for the sends, so one
// worker per shard fell behind the shard's rejecting consumers. The node's
// active pages, one per running round, match its payload budget's count of
// normal pages.
const clusterDeadLetterLanes = 8

type clusterLocalWorker interface {
	WorkShard(string) uint64
	LocalWorkShards(func(clusterraft.Machine) bool) []uint64
	ReadLocalWork(context.Context, uint64, func(clusterraft.Machine) (func() ([]byte, error), int, error)) ([]byte, error)
	SubmitLocalWork(context.Context, uint64, []byte) ([]byte, error)
}

func (b *ClusterBroker) clusterDeadLetterPolicy(p *broker.QueuePolicy, durable bool) (*clusterqueue.DeadLetterPolicy, error) {
	if p == nil || !p.HasDeadLetterExchange {
		return nil, nil
	}
	if p.ReliableDeadLetter {
		if _, ok := b.cluster.(clusterLocalWorker); !ok || !durable {
			return nil, fmt.Errorf("%w: clustered at-least-once dead-lettering requires a durable source queue and local Raft workers", broker.ErrInvalidQueueArgument)
		}
	}
	if len(p.DeadLetterExchange) > 255 || len(p.DeadLetterRoutingKey) > 255 ||
		!utf8.ValidString(p.DeadLetterExchange) || !utf8.ValidString(p.DeadLetterRoutingKey) {
		return nil, fmt.Errorf("%w: dead-letter exchange and routing key must fit AMQP short strings", broker.ErrInvalidQueueArgument)
	}
	return &clusterqueue.DeadLetterPolicy{
		Exchange: p.DeadLetterExchange, RoutingKey: p.DeadLetterRoutingKey, HasRoutingKey: p.HasDeadLetterRoutingKey,
	}, nil
}

func hasClusterDeadLetters(machine clusterraft.Machine) bool {
	m, ok := machine.(*ClusterMachine)
	return ok && m.queues.HasDeadLetters()
}

func (b *ClusterBroker) runClusterDeadLetters(ctx context.Context) {
	worker, ok := b.cluster.(clusterLocalWorker)
	if !ok {
		return
	}
	type laneKey struct{ shard, lane uint64 }
	var workers sync.WaitGroup
	var mu sync.Mutex
	active := make(map[laneKey]struct{})
	pages := make(chan struct{}, clusterDeadLetterActivePages)
	payload := semaphore.NewWeighted(clusterDeadLetterPayloadBudget)
	ticker := time.NewTicker(clusterDeadLetterScan)
	defer ticker.Stop()
	for ctx.Err() == nil {
		for _, shard := range worker.LocalWorkShards(hasClusterDeadLetters) {
			for lane := range uint64(clusterDeadLetterLanes) {
				key := laneKey{shard, lane}
				mu.Lock()
				_, running := active[key]
				if !running {
					active[key] = struct{}{}
				}
				mu.Unlock()
				if running {
					continue
				}
				workers.Go(func() {
					defer func() {
						mu.Lock()
						delete(active, key)
						mu.Unlock()
					}()
					b.runClusterDeadLetterLane(ctx, worker, shard, lane, clusterDeadLetterLanes, pages, payload)
				})
			}
		}
		select {
		case <-ctx.Done():
		case <-ticker.C:
		}
	}
	workers.Wait()
}

func (b *ClusterBroker) runClusterDeadLetterShard(ctx context.Context, worker clusterLocalWorker, shard uint64,
	pages chan struct{}, payload *semaphore.Weighted) {
	b.runClusterDeadLetterLane(ctx, worker, shard, 0, 1, pages, payload)
}

// runClusterDeadLetterLane works the shard's dead letters whose ID is lane
// modulo lanes until none is left. No other lane ever sees them.
func (b *ClusterBroker) runClusterDeadLetterLane(ctx context.Context, worker clusterLocalWorker, shard, lane, lanes uint64,
	pages chan struct{}, payload *semaphore.Weighted) {
	// The lane's custodian reads can outlive a round but not the lane: no
	// later round of it would take their answers.
	ctx, stop := context.WithCancel(ctx)
	defer b.deadLetterBodies.forget(shard, lane)
	defer stop()
	var cursor deadLetterCursor
	for ctx.Err() == nil {
		select {
		case <-ctx.Done():
			return
		case pages <- struct{}{}:
		}
		// A normal page reserves two MiB of logical payload before
		// capture. An oversized singleton joins the same byte budget
		// with its actual size, without waiting under a Raft lock.
		reserved := max(clusterqueue.DeadLetterPageBytes, cursor.pageBytes)
		if err := payload.Acquire(ctx, int64(reserved)); err != nil {
			<-pages
			return
		}
		cursor.pageBytes = reserved
		cursor.payload = payload
		cursor.lane, cursor.lanes = lane, lanes
		// A round waits for the outcome of every commit and send it starts:
		// only shutdown ends one early. Cut off at a fixed time, a commit
		// slower than the cut lands after the round has given up on it, and
		// under load every round can end that way while nothing moves.
		next, progressed := b.advanceClusterDeadLetter(ctx, worker, shard, cursor)
		payload.Release(int64(reserved))
		<-pages
		if next.pageBytes > reserved {
			cursor = next
			continue
		}
		if next.after == 0 && len(next.receipts) == 0 {
			return
		}
		cursor = next
		wait := next.backoffWait
		cursor.backoffWait = 0
		if wait == 0 && !progressed {
			wait = clusterDeadLetterRetry
		}
		if wait != 0 {
			timer := time.NewTimer(wait)
			select {
			case <-ctx.Done():
				timer.Stop()
				return
			case <-timer.C:
			}
		}
	}
}

type deadLetterCursor struct {
	after     uint64
	through   uint64
	round     uint64
	receipts  []clusterqueue.DeadLetterUpdate
	pageBytes int
	// lane and lanes pick the dead letters this cursor sweeps: those whose ID
	// is lane modulo lanes. The lane loop sets them before each advance.
	lane, lanes uint64
	// pressureBackoff is the pause before the next round while every send of
	// the last round was refused for journal pressure.
	pressureBackoff time.Duration
	// backoffWait is set only by the round that just failed and consumed by
	// the shard loop.
	backoffWait time.Duration
	// refSkipUntil holds by-reference moves off after a kind 25 reply that
	// applied nothing for lack of splice capacity.
	refSkipUntil time.Time
	// payload is the worker's byte budget. The shard loop sets it before each
	// advance, and a round charges resolved borrowed bodies to it.
	payload *semaphore.Weighted
	// lendUntil arms the lend path for a target shard after a copy to it was
	// refused for journal pressure.
	lendUntil map[uint64]time.Time
	// lendSkipUntil holds a target shard off after a kind 26 reply that
	// applied nothing for a reason other than pressure. lendSkipFor is the
	// length of its current hold, which doubles while the replies repeat.
	lendSkipUntil map[uint64]time.Time
	lendSkipFor   map[uint64]time.Duration
	// lendCapacityRuns is the current run of capacity refusals from a target
	// shard. An accepted record ends it, and so does a gap longer than the
	// grace between two refusals.
	lendCapacityRuns map[uint64]lendCapacityRun
	// retryAfter and retryAt rewind the sweep to the first lend record that a
	// capacity refusal left pending, once retryAt has passed.
	retryAfter uint64
	retryAt    time.Time
	// copyKeySkipUntil holds a destination queue off keyed copies after it
	// refused one as a whole command, as a non-durable queue does. It is per
	// queue because the refusal depends on the destination.
	copyKeySkipUntil map[string]time.Time
}

// deadLetterLiveness marks the destination queues whose last reply to any of
// this node's workers showed consumers and a shallow depth. Their dead letters
// move by reference: kind 25 on the source's shard, kind 26 on another. It
// outlives a shard worker, which exits whenever its shard has nothing pending.
type deadLetterLiveness struct {
	mu    sync.Mutex
	until map[string]time.Time
}

// live reports whether dead letters bound for queue move by reference.
func (l *deadLetterLiveness) live(queue string, now time.Time) bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	until, found := l.until[queue]
	if found && !until.After(now) {
		delete(l.until, queue)
	}
	return until.After(now)
}

// observe records what a destination's reply says about its consumers. A reply
// without them, or with a deep queue, ends the live state. A failed send says
// nothing and leaves it to expire.
func (l *deadLetterLiveness) observe(queue string, reply clusterqueue.QueueResponse) {
	info := reply.Queue
	l.mu.Lock()
	defer l.mu.Unlock()
	if info.Consumers == 0 || info.Ready+info.Unacknowledged > clusterDeadLetterLiveDepth {
		delete(l.until, queue)
		return
	}
	if l.until == nil {
		l.until = make(map[string]time.Time)
	}
	l.until[queue] = time.Now().Add(clusterDeadLetterLiveWindow)
}

func (c *deadLetterCursor) lending(shard uint64, now time.Time) bool {
	return c.lendUntil[shard].After(now)
}

func (c *deadLetterCursor) lendSkipped(shard uint64, now time.Time) bool {
	return c.lendSkipUntil[shard].After(now)
}

func (c *deadLetterCursor) armLend(shard uint64, now time.Time) {
	if c.lendUntil == nil {
		c.lendUntil = make(map[uint64]time.Time)
	}
	c.lendUntil[shard] = now.Add(clusterDeadLetterLendWindow)
}

// holdLend stops lending to shard for a second, then 2, 4 and 8 seconds while
// its replies keep refusing.
func (c *deadLetterCursor) holdLend(shard uint64, now time.Time) {
	if c.lendSkipUntil == nil {
		c.lendSkipUntil, c.lendSkipFor = make(map[uint64]time.Time), make(map[uint64]time.Duration)
	}
	hold := clusterDeadLetterLendSkipMin
	if last := c.lendSkipFor[shard]; last != 0 {
		hold = min(2*last, clusterDeadLetterLendSkipMax)
	}
	c.lendSkipFor[shard] = hold
	c.lendSkipUntil[shard] = now.Add(hold)
}

// copyKeysSkipped reports whether copies to queue go untagged, and forgets a
// hold that has run out.
func (c *deadLetterCursor) copyKeysSkipped(queue string, now time.Time) bool {
	until, held := c.copyKeySkipUntil[queue]
	if held && !until.After(now) {
		delete(c.copyKeySkipUntil, queue)
		return false
	}
	return held
}

func (c *deadLetterCursor) skipCopyKeys(queue string, now time.Time) {
	if c.copyKeySkipUntil == nil {
		c.copyKeySkipUntil = make(map[string]time.Time)
	}
	c.copyKeySkipUntil[queue] = now.Add(clusterDeadLetterCopyKeySkip)
}

// lendCapacityParked records a capacity refusal from shard and reports whether
// the run of refusals has lasted the grace period without a record accepted. A
// refusal that comes more than the grace after the last one starts a new run.
func (c *deadLetterCursor) lendCapacityParked(shard uint64, now time.Time) bool {
	run, running := c.lendCapacityRuns[shard]
	if !running || now.Sub(run.last) > clusterDeadLetterLendCapacityGrace {
		run.since = now
	}
	run.last = now
	if c.lendCapacityRuns == nil {
		c.lendCapacityRuns = make(map[uint64]lendCapacityRun)
	}
	c.lendCapacityRuns[shard] = run
	return now.Sub(run.since) >= clusterDeadLetterLendCapacityGrace
}

// lendCapacityRun spans the capacity refusals from one shard that follow each
// other: since is the first, last the latest.
type lendCapacityRun struct{ since, last time.Time }

// releaseLendHold forgets the hold and the refusal run of shard after a record
// was accepted.
func (c *deadLetterCursor) releaseLendHold(shard uint64) {
	delete(c.lendSkipUntil, shard)
	delete(c.lendSkipFor, shard)
	delete(c.lendCapacityRuns, shard)
}

type deadLetterCandidate struct {
	id        uint64
	planIndex int
	target    clusterTarget
	// stateless is an at-most-once dead letter: it goes in a command marked
	// clusterqueue.MarkStateless, which a full destination does not refuse.
	stateless bool
	record    clusterqueue.PublishRecord
	// lend marks a kind 26 candidate: envelope is the borrowed envelope to
	// send, and planIndex is the index of its own Lend update.
	lend     bool
	envelope []byte
	// stored and header are set only when the shard accepts by-reference
	// moves: the envelope the message holds now, and the header that
	// replaces its header. A kind 25 record is built from them if the copy
	// is refused under pressure.
	stored, header []byte
	// source is the page entry of a copy that a lend could replace under
	// pressure: the shard lends and the entry isn't itself borrowed. It is read
	// with header, which is set whenever source is.
	source *clusterqueue.DeadLetterPageEntry
}

type deadLetterDestinationBatch struct {
	target    clusterTarget
	stateless bool
	moves     []clusterqueue.DeadLetterPublishRecord
	ids       []uint64
	wireBytes int
}

type deadLetterLendBatch struct {
	target    clusterTarget
	stateless bool
	envelopes [][]byte
	ids       []uint64
	wireBytes int
}

// deadLetterRound is what one advance learned about sending. Rounds run on one
// goroutine, so it needs no lock.
type deadLetterRound struct {
	candidates   []deadLetterCandidate
	byID         map[uint64]int
	refFirst     bool
	refSkipUntil time.Time
	sends        int
	pressure     int
	// cursor holds the per-shard lend state, worker maps a destination to
	// its shard, shard is the shard this round works for, and now is when the
	// round began. armed reports that a refused copy opened a lend window that
	// one of its messages can use.
	cursor *deadLetterCursor
	worker clusterLocalWorker
	shard  uint64
	now    time.Time
	armed  bool
	// retryFrom is the smallest dead letter ID whose lend a live destination's
	// shard refused for capacity and that stays pending to be retried instead
	// of held, or zero.
	retryFrom uint64
}

// capacityRefused notes the lends of batch that the accepted bitmap left
// refused for capacity, and counts them as retries.
func (r *deadLetterRound) capacityRefused(b *ClusterBroker, batch deadLetterLendBatch, accepted uint64) {
	for i, id := range batch.ids {
		if accepted&(1<<i) != 0 {
			continue
		}
		b.lendCapacityRetries.Add(1)
		if r.retryFrom == 0 || id < r.retryFrom {
			r.retryFrom = id
		}
	}
}

// index maps each candidate's dead letter ID to its place in candidates.
func (r *deadLetterRound) index() map[uint64]int {
	if r.byID == nil {
		r.byID = make(map[uint64]int, len(r.candidates))
		for i, candidate := range r.candidates {
			r.byID[candidate.id] = i
		}
	}
	return r.byID
}

// couldLend reports whether a lend would have taken one of the copies of
// batch: its message isn't a borrowed source, and a borrowed envelope can name
// its body.
func (r *deadLetterRound) couldLend(batch deadLetterDestinationBatch) bool {
	byID := r.index()
	for _, id := range batch.ids {
		index, found := byID[id]
		if !found || r.candidates[index].source == nil {
			continue
		}
		candidate := r.candidates[index]
		if _, ok := lendEnvelope(r.shard, *candidate.source, candidate.header, batch.target.Queue); ok {
			return true
		}
	}
	return false
}

// refRecords builds the kind 25 records for a same-shard batch. It reports
// false if any message lacks a source or has a malformed stored header, and
// then the batch is not moved by reference.
func (r *deadLetterRound) refRecords(batch deadLetterDestinationBatch) ([]clusterqueue.DeadLetterRefRecord, bool) {
	byID := r.index()
	records := make([]clusterqueue.DeadLetterRefRecord, len(batch.ids))
	for i, id := range batch.ids {
		index, found := byID[id]
		if !found || len(r.candidates[index].stored) == 0 {
			return nil, false
		}
		stored := r.candidates[index].stored
		skip, err := clusterEnvelopeHeaderLen(stored)
		if err != nil {
			return nil, false
		}
		prefix := r.candidates[index].header
		if prefix[0] != stored[0] {
			// The shared body keeps the kind of the stored envelope. The
			// copy record's header may be shared, so change a clone.
			prefix = slices.Clone(prefix)
			prefix[0] = stored[0]
		}
		records[i] = clusterqueue.DeadLetterRefRecord{Move: id, Skip: uint32(skip), Prefix: prefix}
	}
	return records, true
}

func (r *deadLetterRound) sent(err error) {
	r.sends++
	if errors.Is(err, clusterraft.ErrQuotaPressure) {
		r.pressure++
	}
}

type deadLetterPageBudgetError struct{ bytes int }

func (e *deadLetterPageBudgetError) Error() string {
	return "dead-letter page needs a larger payload reservation"
}

func (b *ClusterBroker) advanceClusterDeadLetter(ctx context.Context, worker clusterLocalWorker, shard uint64, cursor deadLetterCursor) (deadLetterCursor, bool) {
	// A round sends its receipts and up to two updates per entry, a plan and a
	// lend or authorize, in one source command, whose reply has a bit per
	// update. Taking no more entries than fit keeps the command whole.
	limit := (clusterqueue.MaxDeadLetterUpdateBatch - len(cursor.receipts)) / 2
	if !cursor.retryAt.IsZero() && !time.Now().Before(cursor.retryAt) {
		cursor.after = min(cursor.after, cursor.retryAfter)
		cursor.retryAfter, cursor.retryAt = 0, time.Time{}
	}
	wire, err := worker.ReadLocalWork(ctx, shard, func(machine clusterraft.Machine) (func() ([]byte, error), int, error) {
		encode, wireBytes, logicalBytes := machine.(*ClusterMachine).queues.CaptureDeadLetterLanePage(cursor.after, cursor.through, cursor.lane, cursor.lanes, limit)
		if limit := max(clusterqueue.DeadLetterPageBytes, cursor.pageBytes); logicalBytes > limit {
			return nil, 0, &deadLetterPageBudgetError{bytes: logicalBytes}
		}
		return encode, wireBytes, nil
	})
	cursor.pageBytes = 0
	if need, ok := errors.AsType[*deadLetterPageBudgetError](err); ok {
		cursor.pageBytes = need.bytes
		return cursor, false
	}
	if errors.Is(err, clusterraft.ErrNotLeader) || errors.Is(err, clusterraft.ErrLeadershipLost) || errors.Is(err, clusterraft.ErrStopped) {
		return deadLetterCursor{}, false
	}
	var page clusterqueue.DeadLetterPage
	if err == nil {
		page, err = clusterqueue.DecodeDeadLetterPage(wire)
	}
	if err != nil || len(page.Entries) == 0 {
		// A short or finished sweep still owes the source any known
		// destination commits. If the reply is uncertain, keep the receipts
		// locally while this shard worker can still retry them.
		if len(cursor.receipts) == 0 {
			return deadLetterCursor{}, false
		}
		applied := submitClusterDeadLetterUpdates(ctx, worker, shard, cursor.receipts)
		cursor.receipts = unappliedDeadLetterReceipts(cursor.receipts, applied)
		if len(cursor.receipts) == 0 {
			return deadLetterCursor{}, applied != 0
		}
		return cursor, applied != 0
	}
	if page.Entries[0].ID <= cursor.after {
		cursor.round++
	}
	cursor.after, cursor.through = page.Entries[len(page.Entries)-1].ID, page.Through
	borrowed, orphans, held := b.resolveDeadLetterSources(ctx, deadLetterLane{shard, cursor.lane, cursor.round}, page.Entries, cursor.payload)
	if held != 0 {
		defer cursor.payload.Release(held)
	}

	// Each page reads an exchange once: the node's applied copy, or a fenced
	// read when the copy lacks it. A later page can use a rebound incarnation
	// of a frozen destination.
	exchanges := make(map[string]deadLetterExchange)
	updates := make([]clusterqueue.DeadLetterUpdate, len(cursor.receipts), len(cursor.receipts)+len(page.Entries))
	copy(updates, cursor.receipts)
	var candidates []deadLetterCandidate
	var orphaned map[uint64]struct{}
	orphanAcks := make([]orphanAck, 0, len(orphans))
	var drops []orphanAck
	for _, index := range orphans {
		if orphaned == nil {
			orphaned = make(map[uint64]struct{}, len(orphans))
		}
		var ack orphanAck
		updates, ack = ackOrphanSource(updates, page.Entries[index].DeadLetterTransfer)
		orphanAcks = append(orphanAcks, ack)
		orphaned[page.Entries[index].ID] = struct{}{}
	}
	now := time.Now()
	routeCtx, stopRoutes := context.WithTimeout(ctx, clusterDeadLetterRouteDeadline)
	startEntry := int(cursor.round % uint64(len(page.Entries)))
	for offset := range page.Entries {
		if ctx.Err() != nil {
			break
		}
		at := (startEntry + offset) % len(page.Entries)
		entry := page.Entries[at]
		if _, gone := orphaned[entry.ID]; gone || slices.ContainsFunc(cursor.receipts, func(receipt clusterqueue.DeadLetterUpdate) bool {
			return receipt.ID == entry.ID
		}) {
			continue
		}
		message, err := decodeStoredClusterMessage(entry.Body, entry.Packed)
		if err != nil {
			continue
		}
		reason := broker.DeadLetterRejected
		switch entry.Reason {
		case "expired":
			reason = broker.DeadLetterExpired
		case "maxlen":
			reason = broker.DeadLetterMaxLen
		}
		message = broker.MakeDeadLetter(&broker.QueuePolicy{
			DeadLetterExchange: entry.Policy.Exchange, DeadLetterRoutingKey: entry.Policy.RoutingKey,
			HasDeadLetterRoutingKey: entry.Policy.HasRoutingKey,
		}, entry.Source, message, reason, time.Unix(0, entry.Rejected))
		message.DeliveryMode = 2
		targets, known := b.deadLetterDestinations(ctx, routeCtx, exchanges, message)
		lent := lentUnconfirmed(entry.DeadLetterTransfer)
		if !known {
			// A route read failed, so the routes are unknown, not empty. The
			// entry gets no plan, no ack and no copy this round; only its lent
			// destinations, which need no route, are served.
			targets = nil
		}
		if reason != broker.DeadLetterRejected && len(targets) > 0 {
			targets = filterCyclicDeadLetterTargets(targets, message.Headers)
			if len(targets) == 0 && len(lent) == 0 {
				updates, _ = ackOrphanSource(updates, entry.DeadLetterTransfer)
				continue
			}
		}
		if len(targets) == 0 && len(lent) == 0 {
			if known && !entry.AtLeastOnce {
				// At-most-once routes once and drops what reaches no queue,
				// a dead-letter exchange that does not exist included
				// (rabbit_dead_letter.erl publish/5). At-least-once keeps it
				// until a route appears (rabbit_fifo_dlx_worker.erl).
				var ack orphanAck
				updates, ack = ackOrphanSource(updates, entry.DeadLetterTransfer)
				drops = append(drops, ack)
			}
			continue
		}
		remaining := entry.Remaining
		planIndex := -1
		if len(remaining) == 0 {
			remaining = make([]string, 0, len(targets))
			for name := range targets {
				remaining = append(remaining, name)
			}
			slices.Sort(remaining)
			planIndex = len(updates)
			updates = append(updates, clusterqueue.DeadLetterUpdate{ID: entry.ID, Plan: remaining})
		}
		start := int(cursor.round % uint64(len(remaining)))
		for offset := range remaining {
			name := remaining[(start+offset)%len(remaining)]
			incarnation, routed := targets[name]
			isLent := slices.Contains(lent, name)
			if !routed && !isLent {
				if known && !entry.AtLeastOnce {
					// A planned destination the route no longer reaches:
					// at-most-once drops it, as for no route at all.
					var ack orphanAck
					updates, ack = dropUnroutedDestination(updates, entry.ID, name)
					drops = append(drops, ack)
				}
				continue
			}
			header, err := encodeClusterMessageHeader(message)
			if err != nil {
				break
			}
			if isLent || !borrowed[entry.ID] {
				// A lent destination takes no copy, even when the exchange no
				// longer routes to it. Any other cross-shard destination lends
				// while its shard's window is open, or while it is live and its
				// shard takes loans. A held live one takes a copy instead.
				targetShard := worker.WorkShard(name)
				held := cursor.lendSkipped(targetShard, now)
				live := b.deadLetterLive.live(name, now) && !held
				if !borrowed[entry.ID] && targetShard != shard && (isLent || cursor.lending(targetShard, now) || live) {
					if held {
						break
					}
					if envelope, ok := lendEnvelope(shard, entry, header, name); ok {
						// Every kind 26 record is fenced by an applied Lend of
						// its own, in a planning round too: a Plan or Authorize
						// bit never authorizes one.
						candidates = append(candidates, deadLetterCandidate{
							id: entry.ID, planIndex: len(updates), lend: true, envelope: envelope,
							target: clusterTarget{Queue: name, Incarnation: incarnation}, stateless: !entry.AtLeastOnce,
						})
						updates = append(updates, clusterqueue.DeadLetterUpdate{ID: entry.ID, Lend: name})
						break
					}
				}
				if isLent {
					break
				}
			}
			// A local committed capture is only a candidate list.
			// Fence every send in the same source write as the plans
			// and receipts before contacting a destination.
			if planIndex < 0 {
				planIndex = len(updates)
				updates = append(updates, clusterqueue.DeadLetterUpdate{ID: entry.ID, Authorize: name})
			}
			candidate := deadLetterCandidate{
				id: entry.ID, planIndex: planIndex, target: clusterTarget{Queue: name, Incarnation: incarnation},
				stateless: !entry.AtLeastOnce, record: b.publishRecord(header, message.Body),
			}
			// A borrowed source has no body to share by reference or to lend.
			if !borrowed[entry.ID] {
				candidate.stored = entry.Body
				candidate.header = header
				candidate.source = &page.Entries[at]
			}
			candidates = append(candidates, candidate)
			break
		}
	}
	stopRoutes()
	applied := submitClusterDeadLetterUpdates(ctx, worker, shard, updates)
	progress := false
	for i, update := range updates {
		if update.Authorize == "" && update.Lend == "" && applied&(1<<i) != 0 {
			progress = true
			break
		}
	}
	for _, ack := range orphanAcks {
		// The last Completed also applies when the entry or its name is gone, so
		// it counts only together with the bit that proves the entry was there.
		if applied&(1<<ack.proof) != 0 && applied&(1<<ack.last) != 0 {
			b.borrowedOrphans.Add(1)
		}
	}
	for _, ack := range drops {
		if applied&(1<<ack.proof) != 0 && applied&(1<<ack.last) != 0 {
			b.deadLetterDrops.Add(1)
		}
	}
	cursor.receipts = unappliedDeadLetterReceipts(cursor.receipts, applied)
	if len(cursor.receipts) != 0 {
		// Finish prior confirmed work before accumulating a second page of
		// receipts. Planned entries remain eligible on the next sweep.
		return cursor, progress
	}
	// Route lookups rotate to give blocked exchanges a bounded turn. Keep
	// the relative source order of records sent to the same destination.
	slices.SortFunc(candidates, func(a, b deadLetterCandidate) int {
		return cmp.Compare(a.id, b.id)
	})
	batches := groupClusterDeadLetterDestinations(candidates, applied, worker, shard)
	lendBatches := groupClusterDeadLetterLends(candidates, applied)

	round := deadLetterRound{
		candidates: candidates, refSkipUntil: cursor.refSkipUntil,
		cursor: &cursor, worker: worker, shard: shard, now: now,
	}
	anyAccepted := false
	if len(batches) != 0 {
		start := int(cursor.round % uint64(len(batches)))
		for offset := range batches {
			if ctx.Err() != nil {
				break
			}
			batch := batches[(start+offset)%len(batches)]
			accepted := b.publishClusterDeadLetterBatch(ctx, worker, shard, batch, &round)
			progress = progress || accepted != 0
			anyAccepted = anyAccepted || accepted != 0
			if batch.moves[0].Move == 0 {
				for i, id := range batch.ids {
					if accepted&(1<<i) != 0 {
						cursor.receipts = append(cursor.receipts, clusterqueue.DeadLetterUpdate{ID: id, Completed: batch.target.Queue})
					}
				}
			}
		}
	}
	if len(lendBatches) != 0 {
		start := int(cursor.round % uint64(len(lendBatches)))
		sends := b.sendClusterDeadLetterLends(ctx, lendBatches)
		for offset := range lendBatches {
			at := (start + offset) % len(lendBatches)
			batch := lendBatches[at]
			accepted, queueGone := b.settleClusterDeadLetterLends(batch, sends[at], &round)
			progress = progress || accepted != 0
			anyAccepted = anyAccepted || accepted != 0
			for i, id := range batch.ids {
				switch {
				case accepted&(1<<i) != 0:
					cursor.receipts = append(cursor.receipts, clusterqueue.DeadLetterUpdate{ID: id, Completed: batch.target.Queue})
				case queueGone:
					// The destination can never confirm. Release ends the
					// lend, so the body doesn't stay pinned for it.
					cursor.receipts = append(cursor.receipts, clusterqueue.DeadLetterUpdate{ID: id, Release: batch.target.Queue})
				}
			}
		}
	}
	cursor.refSkipUntil = round.refSkipUntil
	if round.retryFrom != 0 {
		// The refused lends stay pending, but the sweep has moved past them and
		// would only meet them again after it wraps. It goes back for them once
		// the retry interval has passed, and goes on meanwhile, so one refused
		// destination neither stalls the pages of the others nor is retried
		// every round. Waiting is only for a round that got nothing done.
		if cursor.retryAt.IsZero() || round.retryFrom-1 < cursor.retryAfter {
			cursor.retryAfter = round.retryFrom - 1
		}
		if cursor.retryAt.IsZero() {
			cursor.retryAt = time.Now().Add(clusterDeadLetterRetry)
		}
		if !anyAccepted {
			cursor.backoffWait = clusterDeadLetterRetry
		}
	}
	switch {
	case anyAccepted:
		cursor.pressureBackoff = 0
	case round.sends == 0:
	case round.pressure == round.sends && round.armed:
		// A refused copy just opened a lend window that its message can use,
		// so the next round lends at once. The pressure backoff only applies
		// if the lends are refused too.
	case round.pressure == round.sends:
		// Every send was refused for journal pressure. Each round commits an
		// Authorize-only source entry that nothing frees, so wait longer each
		// time instead of retrying at the plain rate.
		cursor.pressureBackoff = min(max(2*cursor.pressureBackoff, clusterDeadLetterRetry), clusterDeadLetterMaxBackoff)
		cursor.backoffWait = cursor.pressureBackoff
	default:
		cursor.pressureBackoff = 0
	}
	// The next source commit pairs these receipts with new route plans.
	// A crash may replay an unrecorded receipt, as for any ambiguous
	// cross-shard outcome. The replicated source still owns the payload.
	return cursor, progress
}

func unappliedDeadLetterReceipts(receipts []clusterqueue.DeadLetterUpdate, applied uint64) []clusterqueue.DeadLetterUpdate {
	left := receipts[:0]
	for i, receipt := range receipts {
		if applied&(1<<i) == 0 {
			left = append(left, receipt)
		}
	}
	clear(receipts[len(left):])
	return left
}

// deadLetterBatchKey groups the records of one command: one destination, and
// one strategy, since the command as a whole is stateless or not.
type deadLetterBatchKey struct {
	target    clusterTarget
	stateless bool
}

func groupClusterDeadLetterDestinations(candidates []deadLetterCandidate, planned uint64, worker clusterLocalWorker, shard uint64) []deadLetterDestinationBatch {
	var batches []deadLetterDestinationBatch
	latest := make(map[deadLetterBatchKey]int)
	for _, candidate := range candidates {
		if candidate.lend || planned&(1<<candidate.planIndex) == 0 {
			continue
		}
		move := clusterqueue.DeadLetterPublishRecord{Record: candidate.record}
		if worker.WorkShard(candidate.target.Queue) == shard {
			move.Move = candidate.id
		}
		key := deadLetterBatchKey{candidate.target, candidate.stateless}
		index, exists := latest[key]
		size := move.WireBytes()
		if !exists || len(batches[index].moves) == clusterqueue.MaxDeadLetterPublishBatchMessages ||
			size > clusterqueue.MaxDeadLetterPublishBatchBytes-batches[index].wireBytes {
			index = len(batches)
			latest[key] = index
			batches = append(batches, deadLetterDestinationBatch{target: candidate.target, stateless: candidate.stateless})
		}
		batch := &batches[index]
		batch.ids = append(batch.ids, candidate.id)
		batch.moves = append(batch.moves, move)
		batch.wireBytes += size
	}
	return batches
}

// groupClusterDeadLetterLends batches the lend candidates whose Lend update
// applied, one batch per destination, within a kind 26 command's limits.
func groupClusterDeadLetterLends(candidates []deadLetterCandidate, applied uint64) []deadLetterLendBatch {
	var batches []deadLetterLendBatch
	latest := make(map[deadLetterBatchKey]int)
	for _, candidate := range candidates {
		if !candidate.lend || applied&(1<<candidate.planIndex) == 0 {
			continue
		}
		size := 4 + len(candidate.envelope)
		key := deadLetterBatchKey{candidate.target, candidate.stateless}
		index, exists := latest[key]
		if !exists || len(batches[index].ids) == clusterqueue.MaxDeadLetterPublishBatchMessages ||
			size > clusterqueue.MaxBorrowedBatchBytes-batches[index].wireBytes {
			index = len(batches)
			latest[key] = index
			batches = append(batches, deadLetterLendBatch{target: candidate.target, stateless: candidate.stateless})
		}
		batch := &batches[index]
		batch.ids = append(batch.ids, candidate.id)
		batch.envelopes = append(batch.envelopes, candidate.envelope)
		batch.wireBytes += size
	}
	return batches
}

// lentUnconfirmed lists the destinations an entry has lent to and whose copy it
// still owes: Remaining and Lent, both sorted.
func lentUnconfirmed(entry clusterqueue.DeadLetterTransfer) []string {
	var both []string
	for _, name := range entry.Lent {
		if _, pending := slices.BinarySearch(entry.Remaining, name); pending {
			both = append(both, name)
		}
	}
	return both
}

var deadLetterCastagnoli = crc32.MakeTable(crc32.Castagnoli)

// lendEnvelope builds the kind 4 envelope that lends entry's stored body to
// queue: the new header plus the custodian's shard and dead letter ID. It
// reports false if the body can't be named by one, which leaves the copy path.
func lendEnvelope(shard uint64, entry clusterqueue.DeadLetterPageEntry, header []byte, queue string) ([]byte, bool) {
	skip, err := clusterEnvelopeHeaderLen(entry.Body)
	if err != nil || len(entry.Body) > clusterBorrowedMaxStored || isBorrowedEnvelope(entry.Body) {
		return nil, false
	}
	envelope, err := clusterpayload.AppendBorrowedEnvelope(nil, header, clusterpayload.BorrowRef{
		Custodian: shard, DeadLetter: entry.ID, Skip: uint32(skip), StoredSize: uint32(len(entry.Body)),
		StoredCRC: crc32.Checksum(entry.Body[skip:], deadLetterCastagnoli), StoredKind: entry.Body[0], Queue: queue,
	}, clusterBorrowedMaxStored)
	if err != nil || 4+len(envelope) > clusterqueue.MaxBorrowedBatchBytes {
		return nil, false
	}
	return envelope, true
}

// orphanAck locates, in a source commit, the updates that settle one orphan:
// proof is the update whose applied bit shows the entry and its destination
// were there, and last is the final Completed, which removes the entry.
type orphanAck struct{ proof, last int }

// ackOrphanSource completes every destination of a second generation dead
// letter whose lent source body is gone, which removes it without a send. An
// unplanned entry gets a one name plan first, as the machine has no other way
// to remove a pending dead letter. A planned one gets an Authorize of its
// first destination. A Completed applies even for an entry or destination that
// is already gone, so the Plan or Authorize is what proves this ack was real.
func ackOrphanSource(updates []clusterqueue.DeadLetterUpdate, entry clusterqueue.DeadLetterTransfer) ([]clusterqueue.DeadLetterUpdate, orphanAck) {
	names := entry.Remaining
	ack := orphanAck{proof: len(updates)}
	if len(names) == 0 {
		names = []string{entry.Source}
		updates = append(updates, clusterqueue.DeadLetterUpdate{ID: entry.ID, Plan: names})
	} else {
		updates = append(updates, clusterqueue.DeadLetterUpdate{ID: entry.ID, Authorize: names[0]})
	}
	for _, name := range names {
		updates = append(updates, clusterqueue.DeadLetterUpdate{ID: entry.ID, Completed: name})
	}
	ack.last = len(updates) - 1
	return updates, ack
}

// dropUnroutedDestination completes destination name of dead letter id
// without a send. The Authorize before it proves, as in ackOrphanSource, that
// the entry still had name pending.
func dropUnroutedDestination(updates []clusterqueue.DeadLetterUpdate, id uint64, name string) ([]clusterqueue.DeadLetterUpdate, orphanAck) {
	ack := orphanAck{proof: len(updates)}
	updates = append(updates,
		clusterqueue.DeadLetterUpdate{ID: id, Authorize: name},
		clusterqueue.DeadLetterUpdate{ID: id, Completed: name})
	ack.last = len(updates) - 1
	return updates, ack
}

func submitClusterDeadLetterUpdates(ctx context.Context, worker clusterLocalWorker, shard uint64, updates []clusterqueue.DeadLetterUpdate) uint64 {
	if len(updates) == 0 || ctx.Err() != nil {
		return 0
	}
	command, err := clusterqueue.EncodeDeadLetterUpdates(updates)
	if err != nil {
		if len(updates) <= 1 {
			return 0
		}
		// A page can contain wide fanout plans. Split only at the codec's
		// aggregate limit and retain bit positions for the caller.
		mid := len(updates) / 2
		return submitClusterDeadLetterUpdates(ctx, worker, shard, updates[:mid]) |
			submitClusterDeadLetterUpdates(ctx, worker, shard, updates[mid:])<<mid
	}
	data, err := worker.SubmitLocalWork(ctx, shard, command)
	if err != nil {
		return 0
	}
	result, err := clusterqueue.DecodeResponse(data)
	if err != nil || result.Err() != nil || result.DeadLetterApplied>>len(updates) != 0 {
		return 0
	}
	return result.DeadLetterApplied
}

func filterCyclicDeadLetterTargets(targets map[string]clusterqueue.QueueID, headers map[string]interface{}) map[string]clusterqueue.QueueID {
	deaths, ok := headers["x-death"].([]interface{})
	if !ok {
		return targets
	}
	for _, entry := range deaths {
		tbl, ok := entry.(map[string]interface{})
		if !ok {
			continue
		}
		if q, ok := tbl["queue"].(string); ok {
			delete(targets, q)
		}
	}
	return targets
}

// deadLetterExchange is one page's read of an exchange a dead letter routes
// through. A nil exchange with a nil err is the leader's answer that it does not
// exist; err is a read that failed, which says nothing about the exchange.
type deadLetterExchange struct {
	exchange *clusterExchange
	err      error
}

// deadLetterDestinations routes a dead letter as RabbitMQ's rabbit_exchange:route
// does: a destination or alternate exchange that does not exist is skipped
// (cons_if_present), and a dead-letter exchange that does not exist routes
// nowhere, which leaves an at-least-once dead letter pending, as
// rabbit_fifo_dlx_worker keeps it until the exchange exists. known is false
// when any exchange read on the route failed or ran out of time. Then the
// targets are unknown: routing on the part that answered would plan, send and
// settle the dead letter without the destinations behind the failed read. ctx
// is the worker's; routeCtx bounds how long this round waits for reads.
func (b *ClusterBroker) deadLetterDestinations(
	ctx, routeCtx context.Context,
	exchanges map[string]deadLetterExchange,
	message *protocol.Message,
) (targets map[string]clusterqueue.QueueID, known bool) {
	if message.Exchange == "" {
		if message.RoutingKey == "" {
			return nil, true
		}
		return map[string]clusterqueue.QueueID{message.RoutingKey: 0}, true
	}
	r := &deadLetterRoute{b: b, ctx: ctx, routeCtx: routeCtx, exchanges: exchanges, message: message,
		visited: make(map[string]bool), seen: make(map[clusterTarget]bool)}
	curName := message.Exchange
	for !r.visited[curName] {
		cur, err := r.lookup(curName)
		if err != nil {
			return nil, false
		}
		if cur == nil {
			break
		}
		before := len(r.routed)
		if err := r.walk(cur); err != nil {
			return nil, !errors.Is(err, errDeadLetterRouteUnknown)
		}
		if len(r.routed) > before {
			break
		}
		alt := alternateExchangeName(cur.Arguments)
		if alt == "" {
			break
		}
		curName = alt
	}
	targets = make(map[string]clusterqueue.QueueID, len(r.routed))
	for _, target := range r.routed {
		targets[target.Queue] = max(targets[target.Queue], target.Incarnation)
	}
	return targets, true
}

// deadLetterRoute is one dead letter's walk through its exchanges: the page's
// exchange reads, the exchanges visited and the targets matched so far.
type deadLetterRoute struct {
	b             *ClusterBroker
	ctx, routeCtx context.Context
	exchanges     map[string]deadLetterExchange
	message       *protocol.Message
	routed        []clusterTarget
	visited       map[string]bool
	seen          map[clusterTarget]bool
}

// lookup returns nil and no error for an exchange the leader says does not
// exist. A failed read is kept for the page, so its other entries skip at once
// instead of each waiting out the read again.
func (r *deadLetterRoute) lookup(name string) (*clusterExchange, error) {
	if read, ok := r.exchanges[name]; ok {
		return read.exchange, read.err
	}
	if err := r.routeCtx.Err(); err != nil {
		return nil, err
	}
	wait, cancel := context.WithTimeout(r.routeCtx, clusterDeadLetterLookupDeadline)
	reply, err := r.b.describeForDeadLetter(r.ctx, wait, name)
	cancel()
	var read deadLetterExchange
	switch {
	case err == nil:
		// Broker-generated delivery can route through an internal exchange.
		got := reply.Exchange
		got.Internal = false
		read.exchange = &got
	case !errors.Is(err, interfaces.ErrExchangeNotFound):
		read.err = err
	}
	r.exchanges[name] = read
	return read.exchange, read.err
}

// walk routes the message through ex and the exchanges bound to it.
func (r *deadLetterRoute) walk(ex *clusterExchange) error {
	if r.visited[ex.Name] {
		return nil
	}
	r.visited[ex.Name] = true
	matched, err := routeClusterExchange(*ex, r.message.RoutingKey, r.message.Headers)
	if err != nil {
		return err
	}
	for _, t := range matched {
		if !r.seen[t] {
			r.seen[t] = true
			r.routed = append(r.routed, t)
		}
	}
	for _, eb := range ex.ExchangeBindings {
		matchedEx, err := matchClusterBinding(ex.Type, eb.Key, eb.Arguments, r.message.RoutingKey, r.message.Headers)
		if err != nil {
			return err
		}
		if !matchedEx || r.visited[eb.Destination] {
			continue
		}
		dst, err := r.lookup(eb.Destination)
		if err != nil {
			return errDeadLetterRouteUnknown
		}
		if dst == nil {
			continue
		}
		if err := r.walk(dst); err != nil {
			return err
		}
	}
	return nil
}

// errDeadLetterRouteUnknown ends a route walk at an exchange read that failed.
var errDeadLetterRouteUnknown = errors.New("dead-letter route read failed")

func (b *ClusterBroker) publishClusterDeadLetterBatch(ctx context.Context, worker clusterLocalWorker, shard uint64, batch deadLetterDestinationBatch, round *deadLetterRound) uint64 {
	if ctx.Err() != nil {
		return 0
	}
	// Same-shard moves go by reference for a journal that refuses copies, or
	// into a live destination. Otherwise a moved message would pin its
	// original extent while it sits in a parking lot.
	sameShard := batch.moves[0].Move != 0
	byRef := sameShard && (round.refFirst || b.deadLetterLive.live(batch.target.Queue, round.now)) &&
		time.Now().After(round.refSkipUntil)
	if byRef {
		return b.publishClusterDeadLetterRefs(ctx, worker, shard, batch, round)
	}
	// A cross-shard copy names its source when the source shard knows keys, so
	// the destination drops a resend. Same-shard moves, kind 25 and kind 26
	// never carry one.
	keyed := !sameShard && !round.cursor.copyKeysSkipped(batch.target.Queue, round.now)
	single := len(batch.moves) == 1
	command, err := encodeDeadLetterCopy(batch, shard, keyed)
	if err != nil {
		// This can occur when packed physical bytes fit but their logical
		// envelopes exceed the batch limit.
		if single {
			return 0
		}
		mid := len(batch.moves) / 2
		first, second := batch.split(mid)
		return b.publishClusterDeadLetterBatch(ctx, worker, shard, first, round) |
			b.publishClusterDeadLetterBatch(ctx, worker, shard, second, round)<<mid
	}
	var result clusterqueue.QueueResponse
	if !sameShard {
		result, err = b.executeEncoded(ctx, batch.target.Queue, command)
	} else {
		var data []byte
		data, err = worker.SubmitLocalWork(ctx, shard, command)
		if err == nil {
			result, err = clusterqueue.DecodeResponse(data)
		}
	}
	round.sent(err)
	if err == nil {
		b.deadLetterLive.observe(batch.target.Queue, result)
		// A reply means the command was journaled with every body, whether the
		// destination applied the records or refused them.
		for _, move := range batch.moves {
			b.deadLetterCopyBytes.Add(uint64(move.WireBytes()))
		}
	}
	if keyed && copyKeysRefused(result) {
		// The queue can't take copies at all. Send it untagged copies for a
		// while. The next round resends this batch.
		round.cursor.skipCopyKeys(batch.target.Queue, time.Now())
		b.deadLetterCopyFallbacks.Add(1)
		return 0
	}
	if err != nil {
		if !sameShard && errors.Is(err, clusterraft.ErrQuotaPressure) {
			// Only journal pressure justifies lending: from the next round the
			// destination's shard takes borrowed envelopes in place of copies.
			// The round skips the pressure backoff only if a lend can replace
			// this copy and the window wasn't already open when the round began.
			targetShard := round.worker.WorkShard(batch.target.Queue)
			round.armed = round.armed || !round.cursor.lending(targetShard, round.now) && round.couldLend(batch)
			round.cursor.armLend(targetShard, time.Now())
		}
		if sameShard && errors.Is(err, clusterraft.ErrQuotaPressure) && time.Now().After(round.refSkipUntil) {
			// Only journal pressure justifies by-reference: from here the
			// rest of the page's same-shard batches skip the copy attempt.
			round.refFirst = true
			return b.publishClusterDeadLetterRefs(ctx, worker, shard, batch, round)
		}
		return 0
	}
	accepted := uint64(0)
	switch {
	case !single:
		accepted = acceptedDeadLetterBatch(result, len(batch.moves),
			clusterqueue.ErrCapacity, clusterqueue.ErrIDsExhausted, clusterqueue.ErrMaxLength)
	case result.Err() == nil:
		accepted = 1
	}
	b.countDeadLetterDrops(&result, accepted)
	return accepted
}

// split cuts a batch in two at mid.
func (batch *deadLetterDestinationBatch) split(mid int) (first, second deadLetterDestinationBatch) {
	first, second = *batch, *batch
	first.moves, first.ids = batch.moves[:mid], batch.ids[:mid]
	second.moves, second.ids = batch.moves[mid:], batch.ids[mid:]
	first.wireBytes, second.wireBytes = 0, 0
	return first, second
}

// countDeadLetterDrops counts the accepted records a destination dropped.
func (b *ClusterBroker) countDeadLetterDrops(result *clusterqueue.QueueResponse, accepted uint64) {
	b.deadLetterDrops.Add(countBits(result.DeadLetterDropped & accepted))
}

// countBits is the number of set bits in x.
func countBits(x uint64) uint64 {
	return uint64(bits.OnesCount64(x)) //nolint:gosec // a bit count is 0..64
}

// encodeDeadLetterCopy encodes a destination batch as kind 21 or 22. A keyed
// cross-shard batch carries the source shard and the source dead letter IDs.
// An at-most-once batch is marked stateless.
func encodeDeadLetterCopy(batch deadLetterDestinationBatch, shard uint64, keyed bool) ([]byte, error) {
	target := batch.target
	var command []byte
	var err error
	switch {
	case keyed && len(batch.moves) == 1:
		command, err = clusterqueue.EncodeDeadLetterCopy(target.Queue, target.Incarnation, shard, batch.ids[0], batch.moves[0].Record)
	case keyed:
		command, err = clusterqueue.EncodeDeadLetterCopyBatch(target.Queue, target.Incarnation, shard, batch.ids, batch.moves)
	case len(batch.moves) == 1:
		command, err = clusterqueue.EncodeDeadLetterPublish(target.Queue, target.Incarnation, batch.moves[0].Move, batch.moves[0].Record)
	default:
		command, err = clusterqueue.EncodeDeadLetterPublishBatch(target.Queue, target.Incarnation, batch.moves)
	}
	return markStateless(command, err, batch.stateless)
}

// markStateless marks an encoded dead-letter command stateless when its
// records are at-most-once.
func markStateless(command []byte, err error, stateless bool) ([]byte, error) {
	if err != nil || !stateless {
		return command, err
	}
	return command, clusterqueue.MarkStateless(command)
}

// copyKeysRefused reports a reply that took nothing because the whole command
// was invalid.
func copyKeysRefused(result clusterqueue.QueueResponse) bool {
	return result.DeadLetterApplied == 0 && result.Count == 0 && errors.Is(result.Err(), clusterqueue.ErrInvalidCommand)
}

// acceptedDeadLetterBatch returns the bitmap of a batch reply if it is
// consistent: the count matches the bits, no bit lies past the batch, and a
// partial result has one of the allowed codes.
func acceptedDeadLetterBatch(result clusterqueue.QueueResponse, size int, partial ...error) uint64 {
	accepted := result.DeadLetterApplied
	count := bits.OnesCount64(accepted)
	if accepted>>size != 0 || uint64(count) != result.Count {
		return 0
	}
	replyErr := result.Err()
	if count == size && replyErr == nil {
		return accepted
	}
	if count < size {
		for _, allowed := range partial {
			if errors.Is(replyErr, allowed) {
				return accepted
			}
		}
	}
	return 0
}

// deadLetterLendSend is the reply to one kind 26 batch. sent is false for a
// batch that never went out.
type deadLetterLendSend struct {
	sent   bool
	result clusterqueue.QueueResponse
	err    error
}

// sendClusterDeadLetterLends sends each batch of borrowed envelopes as kind 26.
// Batches to one destination go in order, and destinations at once, so a round
// doesn't wait out one commit per destination.
func (b *ClusterBroker) sendClusterDeadLetterLends(ctx context.Context, batches []deadLetterLendBatch) []deadLetterLendSend {
	sends := make([]deadLetterLendSend, len(batches))
	byQueue := make(map[string][]int)
	var queues []string
	for i, batch := range batches {
		if _, seen := byQueue[batch.target.Queue]; !seen {
			queues = append(queues, batch.target.Queue)
		}
		byQueue[batch.target.Queue] = append(byQueue[batch.target.Queue], i)
	}
	var sending sync.WaitGroup
	for _, queue := range queues {
		sending.Go(func() {
			for _, i := range byQueue[queue] {
				sends[i] = b.sendClusterDeadLetterLend(ctx, batches[i])
			}
		})
	}
	sending.Wait()
	return sends
}

func (b *ClusterBroker) sendClusterDeadLetterLend(ctx context.Context, batch deadLetterLendBatch) deadLetterLendSend {
	command, err := clusterqueue.EncodeBorrowedDeadLetters(batch.target.Queue, batch.target.Incarnation, batch.envelopes)
	command, err = markStateless(command, err, batch.stateless)
	if err != nil || ctx.Err() != nil {
		return deadLetterLendSend{}
	}
	result, err := b.executeEncoded(ctx, batch.target.Queue, command)
	return deadLetterLendSend{sent: true, result: result, err: err}
}

// settleClusterDeadLetterLends reads the reply to a kind 26 batch. It returns
// the accepted bitmap and whether the destination queue is gone, a reply that
// took nothing because the queue doesn't exist.
func (b *ClusterBroker) settleClusterDeadLetterLends(batch deadLetterLendBatch, send deadLetterLendSend, round *deadLetterRound) (accepted uint64, queueGone bool) {
	if !send.sent {
		return 0, false
	}
	round.sent(send.err)
	if send.err != nil {
		return 0, false
	}
	result := send.result
	b.deadLetterLive.observe(batch.target.Queue, result)
	targetShard := round.worker.WorkShard(batch.target.Queue)
	accepted = acceptedDeadLetterBatch(result, len(batch.ids),
		clusterqueue.ErrCapacity, clusterqueue.ErrIDsExhausted, clusterqueue.ErrMaxLength)
	b.countDeadLetterDrops(&result, accepted)
	switch replyErr := result.Err(); {
	case accepted != 0:
		round.cursor.releaseLendHold(targetShard)
		b.deadLetterLends.Add(countBits(accepted &^ result.DeadLetterDropped))
		if errors.Is(replyErr, clusterqueue.ErrCapacity) {
			// The shard took part of the batch and the rest waits for room.
			round.capacityRefused(b, batch, accepted)
		}
	case result.Count != 0 || replyErr == nil:
	case errors.Is(replyErr, clusterqueue.ErrQueueNotFound):
		// Not a failure to retry: the release below settles every record.
		return 0, true
	default:
		now := time.Now()
		capacity := errors.Is(replyErr, clusterqueue.ErrCapacity)
		if capacity && b.deadLetterLive.live(batch.target.Queue, now) && !round.cursor.lendCapacityParked(targetShard, now) {
			// The destination has consumers and a shallow queue, so the shard's
			// borrowed cap is full only until the release outbox catches up.
			// The entries stay pending and the lend goes again once the sweep
			// comes back to them, which the round sets up.
			round.capacityRefused(b, batch, 0)
			return 0, false
		}
		if capacity {
			b.lendCapacityHolds.Add(1)
		}
		// Each refused command still commits at the destination, and the
		// Lend fences commit at the source. Hold this shard off for a while.
		round.cursor.holdLend(targetShard, now)
	}
	return accepted, false
}

// resolveDeadLetterSources resolves the kind 4 entries of a worker page in
// place with one read per custodian chunk. An entry that isn't served, fails
// its integrity check or doesn't fit payload stays kind 4, and the worker
// skips it for this round. Resolved bodies are charged to payload without
// waiting, since the page already holds a reservation and a second blocking
// acquire could deadlock the workers. borrowed marks the entries that were
// kind 4, and held is the byte count the caller must give back to payload when
// the round ends. orphans lists the entries whose source body the custodian
// answered as missing, inside the served prefix. The caller acks them instead
// of skipping them forever.
//
// The round waits clusterDeadLetterBodyWait for the reads. A read still
// running then is not abandoned: it goes on, bounded only by ctx, which ends
// with the lane, and the lane's next round over those entries takes its
// answer. Cut off at a fixed time instead, a custodian slower than the cut
// would serve nothing on any round.
func (b *ClusterBroker) resolveDeadLetterSources(ctx context.Context, lane deadLetterLane, entries []clusterqueue.DeadLetterPageEntry,
	payload *semaphore.Weighted) (borrowed map[uint64]bool, orphans []int, held int64) {
	b.deadLetterBodies.dropStale(lane)
	var ds []clusterqueue.Delivery
	var at []int
	for i := range entries {
		if isBorrowedEnvelope(entries[i].Body) {
			ds = append(ds, clusterqueue.Delivery{Body: entries[i].Body})
			at = append(at, i)
		}
	}
	if len(ds) == 0 {
		return nil, nil, 0
	}
	borrowed = make(map[uint64]bool, len(ds))
	for _, i := range at {
		borrowed[entries[i].ID] = true
	}
	todo, err := b.borrowedTodo(ds)
	if err != nil {
		return borrowed, nil, 0
	}
	wait, cancel := context.WithTimeout(ctx, clusterDeadLetterBodyWait)
	defer cancel()
	for batch := nextBorrowBatch(todo); len(batch) != 0; batch = nextBorrowBatch(todo) {
		if read := b.deadLetterBodies.read(ctx, b, lane, ds, todo, batch); read != nil {
			select {
			case <-read.done:
			case <-wait.Done():
			}
			// A read that has landed is taken even when the wait ran out
			// too, so the round never leaves a finished answer behind.
			if read.finished() {
				b.deadLetterBodies.retire(lane, todo[batch[0]].ref.Custodian, read)
				found, charged := read.adopt(ds, todo, batch, payload)
				for _, k := range found {
					orphans = append(orphans, at[k])
				}
				held += charged
			}
		}
		// The rest of the chunk waits for the next round.
		for _, pos := range batch {
			todo[pos].done = true
		}
	}
	for k, i := range at {
		entries[i].Body, entries[i].Packed = ds[k].Body, ds[k].Packed
	}
	slices.Sort(orphans)
	return borrowed, orphans, held
}

// deadLetterLane names one lane of a shard's dead-letter worker, and sweep is
// how many times the lane's cursor has wrapped (deadLetterCursor.round).
type deadLetterLane struct {
	shard, lane, sweep uint64
}

// deadLetterBodyReads are the custodian reads of borrowed dead-letter bodies
// that the dead-letter lanes have in flight, at most one per custodian per
// lane. A lane's rounds run one at a time and its entries are its own, so
// only that lane joins, takes and retires its reads, and lanes read the same
// custodian in parallel.
type deadLetterBodyReads struct {
	mu       sync.Mutex
	inFlight map[deadLetterReadKey]*deadLetterBodyRead
}

type deadLetterReadKey struct {
	shard, lane, custodian uint64
}

type deadLetterBodyKey struct {
	deadLetter uint64
	queue      string
}

// deadLetterBodyRead is one read of a custodian. keys are the items it reads,
// and joined is the last sweep of its lane that had a batch among them.
// answers holds, once done is closed, every item it resolved or found missing.
type deadLetterBodyRead struct {
	done    chan struct{}
	keys    map[deadLetterBodyKey]struct{}
	joined  uint64
	answers map[deadLetterBodyKey]deadLetterBodyAnswer
}

type deadLetterBodyAnswer struct {
	body   []byte
	packed bool
	orphan bool
}

func (read *deadLetterBodyRead) finished() bool {
	select {
	case <-read.done:
		return true
	default:
		return false
	}
}

// covers reports whether the read is for any item of batch.
func (read *deadLetterBodyRead) covers(todo []borrowedItem, batch []int) bool {
	for _, pos := range batch {
		if _, ok := read.keys[deadLetterBodyKey{todo[pos].ref.DeadLetter, todo[pos].ref.Queue}]; ok {
			return true
		}
	}
	return false
}

// read returns the read that batch joins: the lane's read of the custodian
// when it is for items of batch, or a new read of batch when the lane has
// none. A batch whose custodian the lane is already reading for other items
// gets nil and waits for a later round, so one lane never has more than one
// read of a custodian. The read works on its own copy of the envelopes, so it
// can outlive the round. It resolves one body of any size and then stops at a
// page's worth of bytes, so a read no round is waiting for holds no more than
// a page.
func (r *deadLetterBodyReads) read(ctx context.Context, b *ClusterBroker, lane deadLetterLane, ds []clusterqueue.Delivery,
	todo []borrowedItem, batch []int) *deadLetterBodyRead {
	key := deadLetterReadKey{lane.shard, lane.lane, todo[batch[0]].ref.Custodian}
	r.mu.Lock()
	defer r.mu.Unlock()
	if read := r.inFlight[key]; read != nil {
		if !read.covers(todo, batch) {
			return nil
		}
		read.joined = lane.sweep
		return read
	}
	read := &deadLetterBodyRead{done: make(chan struct{}), keys: make(map[deadLetterBodyKey]struct{}, len(batch)), joined: lane.sweep}
	if r.inFlight == nil {
		r.inFlight = make(map[deadLetterReadKey]*deadLetterBodyRead)
	}
	r.inFlight[key] = read
	own := make([]clusterqueue.Delivery, len(batch))
	items := make([]borrowedItem, len(batch))
	positions := make([]int, len(batch))
	for k, pos := range batch {
		own[k] = clusterqueue.Delivery{Body: bytes.Clone(ds[todo[pos].index].Body)}
		items[k] = borrowedItem{index: k, ref: todo[pos].ref}
		positions[k] = k
		read.keys[deadLetterBodyKey{todo[pos].ref.DeadLetter, todo[pos].ref.Queue}] = struct{}{}
	}
	go func() {
		defer close(read.done)
		taken := 0
		admit := func(n int) bool {
			if taken != 0 && taken+n > clusterqueue.DeadLetterPageBytes {
				return false
			}
			taken += n
			return true
		}
		_, orphans, _ := b.borrowPass(ctx, own, items, positions, admit)
		read.answers = make(map[deadLetterBodyKey]deadLetterBodyAnswer, len(items))
		for k := range items {
			if items[k].done && !isBorrowedEnvelope(own[k].Body) {
				key := deadLetterBodyKey{items[k].ref.DeadLetter, items[k].ref.Queue}
				read.answers[key] = deadLetterBodyAnswer{body: own[k].Body, packed: own[k].Packed}
			}
		}
		for _, k := range orphans {
			read.answers[deadLetterBodyKey{items[k].ref.DeadLetter, items[k].ref.Queue}] = deadLetterBodyAnswer{orphan: true}
		}
	}()
	return read
}

// adopt swaps the answered bodies of batch in for their envelopes in ds and
// charges them to payload, if it has room. orphans are the indexes in ds of
// the items the custodian answered as missing.
func (read *deadLetterBodyRead) adopt(ds []clusterqueue.Delivery, todo []borrowedItem, batch []int,
	payload *semaphore.Weighted) (orphans []int, held int64) {
	for _, pos := range batch {
		item := &todo[pos]
		answer, ok := read.answers[deadLetterBodyKey{item.ref.DeadLetter, item.ref.Queue}]
		switch {
		case !ok:
		case answer.orphan:
			orphans = append(orphans, item.index)
		case payload != nil && !payload.TryAcquire(int64(item.ref.StoredSize)):
		default:
			if payload != nil {
				held += int64(item.ref.StoredSize)
			}
			ds[item.index].Body, ds[item.index].Packed = answer.body, answer.packed
		}
	}
	return orphans, held
}

// retire forgets a lane's read of a custodian once a round has taken its
// answers. Items it did not answer are read again on a later round.
func (r *deadLetterBodyReads) retire(lane deadLetterLane, custodian uint64, read *deadLetterBodyRead) {
	key := deadLetterReadKey{lane.shard, lane.lane, custodian}
	r.mu.Lock()
	if r.inFlight[key] == read {
		delete(r.inFlight, key)
	}
	r.mu.Unlock()
}

// dropStale forgets the lane's finished reads that no batch of the last full
// sweep joined. Their items have left the lane, so nothing would take the
// bodies they hold, which payload does not count.
func (r *deadLetterBodyReads) dropStale(lane deadLetterLane) {
	r.mu.Lock()
	defer r.mu.Unlock()
	for key, read := range r.inFlight {
		if key.shard == lane.shard && key.lane == lane.lane && lane.sweep > read.joined+1 && read.finished() {
			delete(r.inFlight, key)
		}
	}
}

// forget drops every read of a lane that is ending and waits for them. The
// lane cancels their context first, so they end at once.
func (r *deadLetterBodyReads) forget(shard, lane uint64) {
	var reads []*deadLetterBodyRead
	r.mu.Lock()
	for key, read := range r.inFlight {
		if key.shard == shard && key.lane == lane {
			reads = append(reads, read)
			delete(r.inFlight, key)
		}
	}
	r.mu.Unlock()
	for _, read := range reads {
		<-read.done
	}
}

// publishClusterDeadLetterRefs sends a same-shard batch as kind 25. The
// destination shares the source bodies, so the command carries only headers.
func (b *ClusterBroker) publishClusterDeadLetterRefs(ctx context.Context, worker clusterLocalWorker, shard uint64, batch deadLetterDestinationBatch, round *deadLetterRound) uint64 {
	records, ok := round.refRecords(batch)
	if !ok {
		return 0
	}
	command, err := clusterqueue.EncodeDeadLetterRefMoves(batch.target.Queue, batch.target.Incarnation, records)
	command, err = markStateless(command, err, batch.stateless)
	if err != nil {
		if len(records) == 1 {
			return 0
		}
		mid := len(batch.moves) / 2
		first, second := batch.split(mid)
		return b.publishClusterDeadLetterRefs(ctx, worker, shard, first, round) |
			b.publishClusterDeadLetterRefs(ctx, worker, shard, second, round)<<mid
	}
	data, err := worker.SubmitLocalWork(ctx, shard, command)
	round.sent(err)
	if err != nil {
		return 0
	}
	result, err := clusterqueue.DecodeResponse(data)
	if err != nil {
		return 0
	}
	b.deadLetterLive.observe(batch.target.Queue, result)
	accepted := acceptedDeadLetterBatch(result, len(records),
		clusterqueue.ErrCapacity, clusterqueue.ErrIDsExhausted, clusterqueue.ErrInvalidCommand, clusterqueue.ErrMaxLength)
	b.countDeadLetterDrops(&result, accepted)
	if accepted == 0 && result.Count == 0 && errors.Is(result.Err(), clusterqueue.ErrCapacity) {
		// The shard's splice cap is full. Each failed round still commits
		// an entry, so stop trying until the DLQ drains a little.
		round.refSkipUntil = time.Now().Add(clusterDeadLetterRefSkip)
	}
	b.deadLetterRefMoves.Add(countBits(accepted &^ result.DeadLetterDropped))
	return accepted
}

// clusterEnvelopeHeaderLen is the length of the stored envelope's header:
// 7 bytes of lengths, the exchange, the routing key and the content header.
func clusterEnvelopeHeaderLen(data []byte) (int, error) {
	if len(data) < 7 {
		return 0, errors.New("invalid cluster message envelope")
	}
	end := uint64(7) + uint64(data[1]) + uint64(data[2]) + uint64(binary.BigEndian.Uint32(data[3:7]))
	if end > uint64(len(data)) {
		return 0, errors.New("truncated cluster message envelope")
	}
	return int(end), nil
}

// DeadLetterRefMoves counts the dead letters this node's worker moved by reference.
func (b *ClusterBroker) DeadLetterRefMoves() uint64 { return b.deadLetterRefMoves.Load() }
