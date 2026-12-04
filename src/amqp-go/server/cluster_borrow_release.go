package server

import (
	"context"
	"errors"
	"slices"
	"sync"
	"time"

	"github.com/maxpert/amqp-go/internal/clusterqueue"
	"github.com/maxpert/amqp-go/internal/clusterraft"
)

const (
	clusterBorrowReleaseScan       = 75 * time.Millisecond
	clusterBorrowReleaseRetry      = 100 * time.Millisecond
	clusterBorrowReleaseMaxBackoff = 3200 * time.Millisecond
	// clusterBorrowReleaseWait is how long a page waits for its Releases.
	// A Release still running then goes on without the page and keeps its
	// entries until it lands; a later page clears what it applied.
	clusterBorrowReleaseWait = 750 * time.Millisecond

	// clusterBorrowReleasePages is how many pages of one shard's outbox are in
	// flight at once. The outbox frees borrowedBytes only at Clear, and one
	// page at a time could not keep up with the dead-letter arrival rate.
	clusterBorrowReleasePages = 4
)

// clusterBorrowWorker is a local worker that can also reach another shard's
// leader, which a release to a remote custodian needs.
type clusterBorrowWorker interface {
	clusterLocalWorker
	SubmitShard(context.Context, uint64, []byte) ([]byte, error)
}

func hasClusterBorrowReleases(machine clusterraft.Machine) bool {
	m, ok := machine.(*ClusterMachine)
	return ok && m.queues.HasBorrowReleases()
}

// runClusterBorrowReleases drains the outbox of each locally led shard: the
// custodian is told to release first, and the outbox entry is cleared only
// after that Release applied. It starts only once the cluster is ready, like
// runClusterDeadLetters.
func (b *ClusterBroker) runClusterBorrowReleases(ctx context.Context) {
	worker, ok := b.cluster.(clusterBorrowWorker)
	if !ok {
		return
	}
	var workers sync.WaitGroup
	var mu sync.Mutex
	active := make(map[uint64]struct{})
	ticker := time.NewTicker(clusterBorrowReleaseScan)
	defer ticker.Stop()
	for ctx.Err() == nil {
		for _, shard := range worker.LocalWorkShards(hasClusterBorrowReleases) {
			mu.Lock()
			_, running := active[shard]
			if !running {
				active[shard] = struct{}{}
			}
			mu.Unlock()
			if running {
				continue
			}
			workers.Go(func() {
				defer func() {
					mu.Lock()
					delete(active, shard)
					mu.Unlock()
				}()
				b.runClusterBorrowReleaseShard(ctx, worker, shard)
			})
		}
		select {
		case <-ctx.Done():
		case <-ticker.C:
		}
	}
	workers.Wait()
}

// borrowReleaseKey identifies an outbox entry without its byte charge.
type borrowReleaseKey struct {
	custodian, deadLetter uint64
	queue                 string
}

func releaseKey(r clusterqueue.BorrowRelease) borrowReleaseKey {
	return borrowReleaseKey{r.Custodian, r.DeadLetter, r.Queue}
}

// borrowReleaseState lives as long as the shard worker, so it ends with
// leadership. Up to clusterBorrowReleasePages pages run at once, so everything
// but cursor is guarded by mu.
//
// released holds the keys whose Release bit applied: while a key is there only
// its Clear is retried, because a Release is a Free-class entry at the
// custodian that a stuck Clear would otherwise repeat on every backoff round.
// Losing leadership drops it, at the cost of one redundant Release per key.
// inflight holds the keys a running page owns, so a page read after a
// compaction shifted the slots does not take up an entry another page is still
// working on.
//
// custodians holds one backoff per custodian shard, so a custodian without a
// leader is skipped while the others on the same page proceed. backoff is the
// shard's own, for failures of this shard's read or Clear. shardFailed records
// that one of those happened since the last pace, and blocked that an entry of
// the current pass over the outbox was left unreleased.
type borrowReleaseState struct {
	cursor int

	mu          sync.Mutex
	released    map[borrowReleaseKey]struct{}
	inflight    map[borrowReleaseKey]struct{}
	backoff     time.Duration
	custodians  map[uint64]custodianBackoff
	shardFailed bool
	blocked     bool
	// sending holds the keys of Releases that outlived their page. They stay
	// in inflight until the Release lands, and the worker waits for every
	// such Release before it returns.
	sending map[borrowReleaseKey]struct{}
	sends   sync.WaitGroup
}

type custodianBackoff struct {
	delay time.Duration
	until time.Time
}

// failCustodian backs a custodian off one step per wave of failures: pages in
// flight together that all fail against it while the backoff runs are one
// failure, not one each.
func (s *borrowReleaseState) failCustodian(custodian uint64) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.custodians == nil {
		s.custodians = make(map[uint64]custodianBackoff)
	}
	if time.Now().Before(s.custodians[custodian].until) {
		return
	}
	delay := min(max(2*s.custodians[custodian].delay, clusterBorrowReleaseRetry), clusterBorrowReleaseMaxBackoff)
	s.custodians[custodian] = custodianBackoff{delay: delay, until: time.Now().Add(delay)}
}

func (s *borrowReleaseState) custodianOK(custodian uint64) {
	s.mu.Lock()
	delete(s.custodians, custodian)
	s.mu.Unlock()
}

func (s *borrowReleaseState) custodianBackedOff(custodian uint64) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	cb, ok := s.custodians[custodian]
	return ok && time.Now().Before(cb.until)
}

// claim takes the page's entries that no other page owns. Those whose Release
// has not applied come back in toRelease. The others, and every key whose
// Release applied but whose Clear did not commit and that no page owns, come
// back in toClear. sending reports that an entry of the page belongs to a
// Release that outlived its page, so the entry is not done yet.
func (s *borrowReleaseState) claim(page []clusterqueue.BorrowRelease) (toRelease, toClear []clusterqueue.BorrowRelease, sending bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.inflight == nil {
		s.inflight = make(map[borrowReleaseKey]struct{})
	}
	for _, entry := range page {
		key := releaseKey(entry)
		if _, owned := s.inflight[key]; owned {
			_, late := s.sending[key]
			sending = sending || late
			continue
		}
		s.inflight[key] = struct{}{}
		if _, done := s.released[key]; done {
			toClear = append(toClear, entry)
		} else {
			toRelease = append(toRelease, entry)
		}
	}
	for key := range s.released {
		if _, owned := s.inflight[key]; !owned {
			s.inflight[key] = struct{}{}
			toClear = append(toClear, clusterqueue.BorrowRelease{Custodian: key.custodian, DeadLetter: key.deadLetter, Queue: key.queue})
		}
	}
	return toRelease, toClear, sending
}

// handOff gives entries to a Release that outlives its page.
func (s *borrowReleaseState) handOff(entries []clusterqueue.BorrowRelease) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.sending == nil {
		s.sending = make(map[borrowReleaseKey]struct{})
	}
	for _, entry := range entries {
		s.sending[releaseKey(entry)] = struct{}{}
	}
}

// landed hands back the entries of a Release that outlived its page.
func (s *borrowReleaseState) landed(entries []clusterqueue.BorrowRelease, ok bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, entry := range entries {
		delete(s.sending, releaseKey(entry))
		delete(s.inflight, releaseKey(entry))
	}
	s.blocked = s.blocked || !ok
}

// finish hands the claimed keys back and records how the page went.
func (s *borrowReleaseState) finish(toRelease, toClear []clusterqueue.BorrowRelease, failed, clearFailed bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, entry := range toRelease {
		delete(s.inflight, releaseKey(entry))
	}
	for _, entry := range toClear {
		delete(s.inflight, releaseKey(entry))
	}
	s.shardFailed = s.shardFailed || clearFailed
	s.blocked = s.blocked || failed || clearFailed
}

func (s *borrowReleaseState) failShard() {
	s.mu.Lock()
	s.shardFailed = true
	s.mu.Unlock()
}

func (s *borrowReleaseState) markReleased(entries []clusterqueue.BorrowRelease, applied uint64) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for i, entry := range entries {
		if applied&(1<<i) != 0 {
			s.released[releaseKey(entry)] = struct{}{}
		}
	}
}

func (s *borrowReleaseState) forget(entries []clusterqueue.BorrowRelease) {
	s.mu.Lock()
	for _, entry := range entries {
		delete(s.released, releaseKey(entry))
	}
	s.mu.Unlock()
}

// appliedOf returns the entries whose Release applied.
func (s *borrowReleaseState) appliedOf(entries []clusterqueue.BorrowRelease) []clusterqueue.BorrowRelease {
	s.mu.Lock()
	defer s.mu.Unlock()
	var applied []clusterqueue.BorrowRelease
	for _, entry := range entries {
		if _, ok := s.released[releaseKey(entry)]; ok {
			applied = append(applied, entry)
		}
	}
	return applied
}

// pace returns how long the shard worker waits after reading a page. A failure
// of the shard's own read or Clear backs the whole shard off. A custodian
// failure does not: the loop keeps going through the pages, and only once a
// full pass ended with unreleased entries does it wait, for the earliest
// custodian backoff but never longer than a scan, so a healthy custodian's new
// entries are not held up by a failing one. endOfPass is true when the read
// reached the end of the outbox and every page of the pass has finished.
func (s *borrowReleaseState) pace(endOfPass bool) time.Duration {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.shardFailed {
		s.shardFailed = false
		s.backoff = min(max(2*s.backoff, clusterBorrowReleaseRetry), clusterBorrowReleaseMaxBackoff)
		return s.backoff
	}
	s.backoff = 0
	if !endOfPass || !s.blocked {
		return 0
	}
	s.blocked = false
	var earliest time.Time
	for _, cb := range s.custodians {
		if earliest.IsZero() || cb.until.Before(earliest) {
			earliest = cb.until
		}
	}
	return min(max(time.Until(earliest), 0), clusterBorrowReleaseScan)
}

// runClusterBorrowReleaseShard keeps up to clusterBorrowReleasePages pages of
// the shard's outbox in flight. Pages are read one after another from
// disjoint slot ranges and each runs in its own goroutine. When a pass over
// the outbox wraps, the worker waits for every page before it starts the next
// one, so a failed entry is picked up again with the backoffs the pass set.
// Losing leadership cancels the window, and the worker returns once its pages
// have.
func (b *ClusterBroker) runClusterBorrowReleaseShard(ctx context.Context, worker clusterBorrowWorker, shard uint64) {
	state := borrowReleaseState{released: make(map[borrowReleaseKey]struct{})}
	window, stop := context.WithCancel(ctx)
	var pages sync.WaitGroup
	defer state.sends.Wait()
	defer pages.Wait()
	defer stop()
	slots := make(chan struct{}, clusterBorrowReleasePages)
	pause := func(wait time.Duration) bool {
		if wait == 0 {
			return true
		}
		timer := time.NewTimer(wait)
		defer timer.Stop()
		select {
		case <-window.Done():
			return false
		case <-timer.C:
			return true
		}
	}
	for window.Err() == nil {
		select {
		case slots <- struct{}{}:
		case <-window.Done():
			return
		}
		page, next, err := b.readBorrowReleasePage(window, worker, shard, state.cursor)
		if err != nil {
			<-slots
			if lostBorrowReleaseLeadership(err) {
				return
			}
			state.failShard()
			if !pause(state.pace(false)) {
				return
			}
			continue
		}
		cursor := state.cursor
		state.cursor = next
		endOfPass := next == 0
		if len(page) == 0 {
			<-slots
			// An empty page past the start means the outbox shrank below the
			// cursor, so entries that failed earlier may still be below it. The
			// scan starts over with the worker's backoffs instead of ending it.
			if len(slots) == 0 && cursor == 0 {
				return
			}
			pages.Wait()
		} else {
			pages.Go(func() {
				defer func() { <-slots }()
				if _, lost := b.processBorrowReleasePage(window, worker, shard, page, &state); lost {
					stop()
				}
			})
			if endOfPass {
				pages.Wait()
			}
		}
		if !pause(state.pace(endOfPass)) {
			return
		}
	}
}

// readBorrowReleasePage reads the page of the outbox that starts at cursor.
// next is where the following page starts, or 0 once the pass has reached the
// end.
func (b *ClusterBroker) readBorrowReleasePage(ctx context.Context, worker clusterBorrowWorker, shard uint64, cursor int) (page []clusterqueue.BorrowRelease, next int, err error) {
	wire, err := worker.ReadLocalWork(ctx, shard, func(machine clusterraft.Machine) (func() ([]byte, error), int, error) {
		encode, after := machine.(*ClusterMachine).queues.CaptureBorrowReleasePage(cursor)
		next = after
		return encode, 0, nil
	})
	if err != nil {
		return nil, 0, err
	}
	page, err = clusterqueue.DecodeBorrowReleasePage(wire)
	return page, next, err
}

// processBorrowReleasePage takes one page through Release and Clear. lost is
// true when this shard is no longer led here. failed reports that some entry
// could not finish.
//
// It first commits the Clear for keys whose Release already applied, so a
// custodian that cannot answer never keeps them in the outbox. It then sends
// every Release and clears the keys that applied. Nothing here is cut off at a
// fixed time: only ctx, which ends with leadership or the server, stops a
// commit, and a Release the page stops waiting for lands later.
func (b *ClusterBroker) processBorrowReleasePage(ctx context.Context, worker clusterBorrowWorker, shard uint64, page []clusterqueue.BorrowRelease, state *borrowReleaseState) (failed, lost bool) {
	toRelease, toClear, sending := state.claim(page)
	releaseFailed, clearFailed := sending, false
	defer func() { state.finish(toRelease, toClear, releaseFailed, clearFailed) }()
	if len(toClear) != 0 {
		ok, gone := b.clearBorrowedEntries(ctx, worker, shard, toClear, state)
		if gone {
			return false, true
		}
		clearFailed = !ok
	}
	var late []clusterqueue.BorrowRelease
	late, releaseFailed = b.releaseBorrowedPage(ctx, worker, shard, toRelease, state)
	releaseFailed = releaseFailed || sending
	if len(late) != 0 {
		toRelease = slices.DeleteFunc(toRelease, func(entry clusterqueue.BorrowRelease) bool {
			return slices.Contains(late, entry)
		})
	}
	if applied := state.appliedOf(toRelease); !clearFailed && len(applied) != 0 {
		ok, gone := b.clearBorrowedEntries(ctx, worker, shard, applied, state)
		if gone {
			return false, true
		}
		clearFailed = !ok
	}
	return releaseFailed || clearFailed, false
}

// releaseBorrowedPage sends a Release to each custodian for the entries, all
// custodians at once, and records the bits that applied. A custodian that is
// backing off is skipped. The page waits clusterBorrowReleaseWait for the
// Releases, so one custodian that cannot answer does not hold up the Clear of
// the others. A Release still running then is not abandoned: it keeps its
// entries, which come back in late, until it lands, and a later page clears
// what it applied.
func (b *ClusterBroker) releaseBorrowedPage(ctx context.Context, worker clusterBorrowWorker, shard uint64,
	entries []clusterqueue.BorrowRelease, state *borrowReleaseState) (late []clusterqueue.BorrowRelease, failed bool) {
	var custodians []uint64
	byCustodian := make(map[uint64][]clusterqueue.BorrowRelease)
	for _, entry := range entries {
		if _, seen := byCustodian[entry.Custodian]; !seen {
			custodians = append(custodians, entry.Custodian)
		}
		byCustodian[entry.Custodian] = append(byCustodian[entry.Custodian], entry)
	}
	var sends []*borrowReleaseSend
	for _, custodian := range custodians {
		if state.custodianBackedOff(custodian) {
			failed = true
			continue
		}
		send := &borrowReleaseSend{entries: byCustodian[custodian], done: make(chan struct{})}
		sends = append(sends, send)
		state.sends.Go(func() {
			updates := make([]clusterqueue.DeadLetterUpdate, len(send.entries))
			for i, entry := range send.entries {
				updates[i] = clusterqueue.DeadLetterUpdate{ID: entry.DeadLetter, Release: entry.Queue}
			}
			applied, ok := submitBorrowReleases(ctx, worker, shard, custodian, updates)
			state.markReleased(send.entries, applied)
			if ok {
				state.custodianOK(custodian)
			} else {
				state.failCustodian(custodian)
			}
			send.mu.Lock()
			defer send.mu.Unlock()
			send.ok = ok
			close(send.done)
			if send.handedOff {
				state.landed(send.entries, ok)
			}
		})
	}
	wait := time.NewTimer(clusterBorrowReleaseWait)
	defer wait.Stop()
	expired := false
	for _, send := range sends {
		if !expired {
			select {
			case <-send.done:
			case <-wait.C:
				expired = true
			}
		}
		send.mu.Lock()
		select {
		case <-send.done:
			failed = failed || !send.ok
		default:
			send.handedOff = true
			state.handOff(send.entries)
			late = append(late, send.entries...)
			failed = true
		}
		send.mu.Unlock()
	}
	return late, failed
}

// borrowReleaseSend is one custodian's Release for a page. handedOff records
// that the page stopped waiting, so the Release hands its entries back itself.
type borrowReleaseSend struct {
	entries   []clusterqueue.BorrowRelease
	done      chan struct{}
	mu        sync.Mutex
	ok        bool
	handedOff bool
}

// submitBorrowReleases proposes the Release updates at the custodian shard and
// returns the bitmap of applied ones. ok is false unless every bit applied.
func submitBorrowReleases(ctx context.Context, worker clusterBorrowWorker, shard, custodian uint64, updates []clusterqueue.DeadLetterUpdate) (applied uint64, ok bool) {
	if ctx.Err() != nil {
		return 0, false
	}
	command, err := clusterqueue.EncodeDeadLetterUpdates(updates)
	if err != nil {
		return 0, false
	}
	var data []byte
	if custodian == shard {
		data, err = worker.SubmitLocalWork(ctx, shard, command)
	} else {
		data, err = worker.SubmitShard(ctx, custodian, command)
	}
	if err != nil {
		return 0, false
	}
	result, err := clusterqueue.DecodeResponse(data)
	if err != nil || result.Err() != nil || result.DeadLetterApplied>>len(updates) != 0 {
		return 0, false
	}
	return result.DeadLetterApplied, result.DeadLetterApplied == uint64(1)<<len(updates)-1
}

// clearBorrowedPage drops entries whose Release applied from this shard's
// outbox and returns how many were cleared.
func (b *ClusterBroker) clearBorrowedPage(ctx context.Context, worker clusterBorrowWorker, shard uint64, entries []clusterqueue.BorrowRelease, state *borrowReleaseState) (int, error) {
	command, err := clusterqueue.EncodeClearBorrowReleases(entries)
	if err != nil {
		return 0, err
	}
	data, err := worker.SubmitLocalWork(ctx, shard, command)
	if err != nil {
		return 0, err
	}
	result, err := clusterqueue.DecodeResponse(data)
	if err != nil || result.Err() != nil {
		return 0, nil
	}
	state.forget(entries)
	b.borrowReleases.Add(uint64(len(entries)))
	return len(entries), nil
}

// clearBorrowedEntries clears entries in commands of at most
// MaxClearBorrowReleases and stops at the first one that does not commit. lost reports that this shard is no longer led here.
func (b *ClusterBroker) clearBorrowedEntries(ctx context.Context, worker clusterBorrowWorker, shard uint64, entries []clusterqueue.BorrowRelease, state *borrowReleaseState) (ok, lost bool) {
	for len(entries) != 0 {
		chunk := entries[:min(len(entries), clusterqueue.MaxClearBorrowReleases)]
		entries = entries[len(chunk):]
		cleared, err := b.clearBorrowedPage(ctx, worker, shard, chunk, state)
		if lostBorrowReleaseLeadership(err) {
			return false, true
		}
		if cleared != len(chunk) {
			return false, false
		}
	}
	return true, false
}

func lostBorrowReleaseLeadership(err error) bool {
	return errors.Is(err, clusterraft.ErrNotLeader) || errors.Is(err, clusterraft.ErrLeadershipLost) || errors.Is(err, clusterraft.ErrStopped)
}
