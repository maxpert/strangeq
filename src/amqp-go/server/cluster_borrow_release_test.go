package server

import (
	"context"
	"encoding/binary"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/maxpert/amqp-go/internal/clusterpayload"
	"github.com/maxpert/amqp-go/internal/clusterproposal"
	"github.com/maxpert/amqp-go/internal/clusterqueue"
	"github.com/maxpert/amqp-go/internal/clusterraft"
	"github.com/stretchr/testify/require"
)

const (
	borrowTestShard     = 1
	borrowTestCustodian = 2
	borrowTestQueue     = "dlq"
)

// borrowFixture is the borrower shard (D, shard 1) and one custodian shard
// (S, shard 2), both real machines. Commands to either are
// recorded in order.
type borrowFixture struct {
	mu        sync.Mutex
	borrower  ClusterMachine
	custodian ClusterMachine
	log       []string

	releaseErr   func(call int) error
	clearErr     func(call int) error
	releaseCalls int
	clearCalls   int
	releaseKeys  map[borrowReleaseKey]int
	readErr      error
	// clearKeys counts the Clear commands that named each key, and
	// earlyClears the keys a Clear named before any Release of theirs applied.
	clearKeys   map[borrowReleaseKey]int
	earlyClears []borrowReleaseKey

	incarnation clusterqueue.QueueID
	// shardHook runs before a SubmitShard is applied, outside f.mu, so it can
	// block until the call's ctx is done. shardCalls counts every SubmitShard
	// per custodian, including the ones the hook failed.
	shardHook  func(ctx context.Context, custodian uint64) error
	shardCalls map[uint64]int
	// beforeRead runs before each outbox page read, outside f.mu, with the
	// 1-based read count.
	beforeRead func(read int)
	reads      int
}

func newBorrowFixture(t *testing.T, entries int) *borrowFixture {
	t.Helper()
	return newBorrowFixtureFor(t, entries, func(uint64) uint64 { return borrowTestCustodian })
}

// newBorrowFixtureFor names the custodian of each dead letter id 1..entries.
func newBorrowFixtureFor(t *testing.T, entries int, custodianOf func(id uint64) uint64) *borrowFixture {
	t.Helper()
	f := &borrowFixture{releaseKeys: make(map[borrowReleaseKey]int), clearKeys: make(map[borrowReleaseKey]int), shardCalls: make(map[uint64]int)}
	declare, err := clusterqueue.EncodeCommand(clusterqueue.QueueCommand{Kind: clusterqueue.DeclareQueue, Queue: borrowTestQueue,
		QueueSpec: clusterqueue.QueueSpec{Durable: true}})
	require.NoError(t, err)
	declared, err := clusterqueue.DecodeResponse(f.borrower.Apply(declare))
	require.NoError(t, err)
	require.NoError(t, declared.Err())
	f.incarnation = declared.Queue.Incarnation
	f.addBorrowed(t, 1, entries, custodianOf)
	return f
}

// addBorrowed borrows ids first..first+count-1 into the DLQ and purges it, so
// the entries land in the outbox.
func (f *borrowFixture) addBorrowed(t *testing.T, first uint64, count int, custodianOf func(id uint64) uint64) {
	t.Helper()
	f.mu.Lock()
	defer f.mu.Unlock()
	envelopes := make([][]byte, count)
	for i := range envelopes {
		id := first + uint64(i)
		envelopes[i] = borrowTestEnvelope(t, id, custodianOf(id))
	}
	for start := 0; start < count; start += 20 {
		borrow, err := clusterqueue.EncodeBorrowedDeadLetters(borrowTestQueue, f.incarnation, envelopes[start:min(start+20, count)])
		require.NoError(t, err)
		borrowed, err := clusterqueue.DecodeResponse(f.borrower.Apply(borrow))
		require.NoError(t, err)
		require.NoError(t, borrowed.Err())
	}
	purge, err := clusterqueue.EncodeCommand(clusterqueue.QueueCommand{Kind: clusterqueue.PurgeQueue, Queue: borrowTestQueue, Incarnation: f.incarnation})
	require.NoError(t, err)
	purged, err := clusterqueue.DecodeResponse(f.borrower.Apply(purge))
	require.NoError(t, err)
	require.NoError(t, purged.Err())
	require.True(t, f.borrower.queues.HasBorrowReleases())
}

func borrowTestEnvelope(t *testing.T, id, custodian uint64) []byte {
	t.Helper()
	content := make([]byte, 14)
	binary.BigEndian.PutUint16(content, 60)
	header := []byte{clusterpayload.RawEnvelope, 3, 4, 0, 0, 0, byte(len(content))}
	header = append(append(append(header, "dlx"...), "dead"...), content...)
	env, err := clusterpayload.AppendBorrowedEnvelope(nil, header, clusterpayload.BorrowRef{
		Custodian: custodian, DeadLetter: id, Skip: 30, StoredSize: 100, StoredKind: clusterpayload.RawEnvelope, Queue: borrowTestQueue,
	}, 1<<20)
	require.NoError(t, err)
	return env
}

func (*borrowFixture) Submit(context.Context, string, []byte) ([]byte, error) {
	return nil, errors.New("unused")
}
func (*borrowFixture) WorkShard(string) uint64 { return borrowTestShard }
func (*borrowFixture) LocalWorkShards(pending func(clusterraft.Machine) bool) []uint64 {
	return []uint64{borrowTestShard}
}

func (f *borrowFixture) ReadLocalWork(_ context.Context, _ uint64, capture func(clusterraft.Machine) (func() ([]byte, error), int, error)) ([]byte, error) {
	f.mu.Lock()
	f.reads++
	read, hook := f.reads, f.beforeRead
	f.mu.Unlock()
	if hook != nil {
		hook(read)
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.readErr != nil {
		return nil, f.readErr
	}
	encode, _, err := capture(&f.borrower)
	if err != nil {
		return nil, err
	}
	return encode()
}

func (f *borrowFixture) SubmitLocalWork(ctx context.Context, shard uint64, data []byte) ([]byte, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	command, err := clusterqueue.DecodeCommand(data)
	if err != nil {
		return nil, err
	}
	if command.Kind == clusterqueue.ClearBorrowReleases {
		f.clearCalls++
		f.log = append(f.log, "clear")
		f.noteClear(command.Body)
		if f.clearErr != nil {
			if err := f.clearErr(f.clearCalls); err != nil {
				return nil, err
			}
		}
		return f.borrower.Apply(data), nil
	}
	return f.release(&f.borrower, shard, data, command)
}

func (f *borrowFixture) SubmitShard(ctx context.Context, shard uint64, data []byte) ([]byte, error) {
	var hookErr error
	if f.shardHook != nil {
		hookErr = f.shardHook(ctx, shard)
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	f.shardCalls[shard]++
	if hookErr != nil {
		f.log = append(f.log, "release")
		return nil, hookErr
	}
	command, err := clusterqueue.DecodeCommand(data)
	if err != nil {
		return nil, err
	}
	return f.release(&f.custodian, shard, data, command)
}

// noteClear records the keys of a ClearBorrowReleases body: u64 custodian,
// u64 dead letter, u8 length, queue name.
func (f *borrowFixture) noteClear(body []byte) {
	for len(body) != 0 {
		size := int(body[16])
		key := borrowReleaseKey{binary.BigEndian.Uint64(body), binary.BigEndian.Uint64(body[8:]), string(body[17 : 17+size])}
		body = body[17+size:]
		f.clearKeys[key]++
		if f.releaseKeys[key] == 0 {
			f.earlyClears = append(f.earlyClears, key)
		}
	}
}

// outboxLen counts every entry in the outbox.
func (f *borrowFixture) outboxLen() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	total, cursor := 0, 0
	for {
		encode, next := f.borrower.queues.CaptureBorrowReleasePage(cursor)
		frame, _ := encode()
		page, _ := clusterqueue.DecodeBorrowReleasePage(frame)
		total += len(page)
		if next == 0 {
			return total
		}
		cursor = next
	}
}

func (f *borrowFixture) callsTo(custodian uint64) int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.shardCalls[custodian]
}

func (f *borrowFixture) releasesOf(custodian, id uint64) int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.releaseKeys[borrowReleaseKey{custodian, id, borrowTestQueue}]
}

func (f *borrowFixture) release(m *ClusterMachine, custodian uint64, data []byte, command clusterqueue.QueueCommand) ([]byte, error) {
	f.releaseCalls++
	f.log = append(f.log, "release")
	if f.releaseErr != nil {
		if err := f.releaseErr(f.releaseCalls); err != nil {
			return nil, err
		}
	}
	for _, update := range *command.DeadLetterUpdates {
		f.releaseKeys[borrowReleaseKey{custodian, update.ID, update.Release}]++
	}
	return m.Apply(data), nil
}

func (f *borrowFixture) outbox() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.pending()
}

func (f *borrowFixture) pending() int {
	encode, _ := f.borrower.queues.CaptureBorrowReleasePage(0)
	frame, _ := encode()
	page, _ := clusterqueue.DecodeBorrowReleasePage(frame)
	return len(page)
}

// advanceBorrowRelease runs one page the way the shard worker does: read it,
// then Release and Clear. more is false when the read finds nothing or this
// shard is no longer led here.
func advanceBorrowRelease(ctx context.Context, b *ClusterBroker, f *borrowFixture, state *borrowReleaseState) (more, failed bool) {
	page, next, err := b.readBorrowReleasePage(ctx, f, borrowTestShard, state.cursor)
	if lostBorrowReleaseLeadership(err) {
		return false, false
	}
	if err != nil {
		state.failShard()
		return true, true
	}
	if len(page) == 0 {
		return false, false
	}
	state.cursor = next
	failed, lost := b.processBorrowReleasePage(ctx, f, borrowTestShard, page, state)
	return !lost, failed
}

func newBorrowState() *borrowReleaseState {
	return &borrowReleaseState{released: make(map[borrowReleaseKey]struct{})}
}

func TestBorrowReleaseDrainsReleaseThenClear(t *testing.T) {
	f := newBorrowFixture(t, 3)
	b := NewClusterBroker(f)
	more, failed := advanceBorrowRelease(t.Context(), b, f, newBorrowState())
	require.True(t, more)
	require.False(t, failed)
	require.Equal(t, []string{"release", "clear"}, f.log)
	require.Zero(t, f.pending())
	require.EqualValues(t, 3, b.BorrowReleases())
	for id := uint64(1); id <= 3; id++ {
		require.Equal(t, 1, f.releaseKeys[borrowReleaseKey{borrowTestCustodian, id, borrowTestQueue}])
	}
	more, _ = advanceBorrowRelease(t.Context(), b, f, newBorrowState())
	require.False(t, more, "an empty outbox ends the shard worker")
}

func TestBorrowReleaseCustodianDownBacksOffAndNeverClears(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := newBorrowFixture(t, 2)
		f.releaseErr = func(call int) error {
			if call <= 3 {
				return errors.New("custodian unreachable")
			}
			return nil
		}
		b := NewClusterBroker(f)
		start := time.Now()
		b.runClusterBorrowReleaseShard(t.Context(), f, borrowTestShard)
		require.GreaterOrEqual(t, time.Since(start), 650*time.Millisecond, "failures back off 100, 200, 400 ms")
		require.Equal(t, []string{"release", "release", "release", "release", "clear"}, f.log, "no Clear until a Release applied")
		require.Zero(t, f.pending())
	})
}

func TestBorrowReleaseBacksOffUnderPressure(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := newBorrowFixture(t, 1)
		f.releaseErr = func(int) error { return clusterraft.ErrQuotaPressure }
		b := NewClusterBroker(f)
		ctx, cancel := context.WithTimeout(t.Context(), 900*time.Millisecond)
		defer cancel()
		b.runClusterBorrowReleaseShard(ctx, f, borrowTestShard)
		f.mu.Lock()
		defer f.mu.Unlock()
		require.LessOrEqual(t, f.releaseCalls, 4, "100, 200, 400 ms waits allow at most four attempts in 900 ms")
		require.Zero(t, f.clearCalls)
		require.Equal(t, 1, f.pending())
	})
}

func TestBorrowReleaseRetriesOnlyClearOnceReleaseApplied(t *testing.T) {
	f := newBorrowFixture(t, 3)
	f.clearErr = func(call int) error {
		if call <= 10 {
			return errors.New("clear cannot commit")
		}
		return nil
	}
	b := NewClusterBroker(f)
	state := newBorrowState()
	for range 10 {
		more, failed := advanceBorrowRelease(t.Context(), b, f, state)
		require.True(t, more)
		require.True(t, failed)
	}
	require.Equal(t, 3, f.pending())
	require.Equal(t, 1, f.releaseCalls, "one Release batch for all keys")
	more, failed := advanceBorrowRelease(t.Context(), b, f, state)
	require.True(t, more)
	require.False(t, failed)
	require.Zero(t, f.pending())
	more, _ = advanceBorrowRelease(t.Context(), b, f, state)
	require.False(t, more, "the drained outbox ends the shard worker")
	require.Equal(t, 1, f.releaseCalls)
	for id := uint64(1); id <= 3; id++ {
		require.Equal(t, 1, f.releaseKeys[borrowReleaseKey{borrowTestCustodian, id, borrowTestQueue}], "exactly one Release proposed per key")
	}
	require.Empty(t, state.released)
}

func TestBorrowReleaseLostClearThenReReleaseIsNoOp(t *testing.T) {
	f := newBorrowFixture(t, 2)
	f.clearErr = func(call int) error {
		if call == 1 {
			return errors.New("lost")
		}
		return nil
	}
	b := NewClusterBroker(f)
	advanceBorrowRelease(t.Context(), b, f, newBorrowState())
	require.Equal(t, 2, f.pending())
	// A new leader has no applied set: one redundant Release, which applies
	// again without changing the custodian, then the Clear.
	more, failed := advanceBorrowRelease(t.Context(), b, f, newBorrowState())
	require.True(t, more)
	require.False(t, failed)
	require.Zero(t, f.pending())
	require.Equal(t, 2, f.releaseCalls)
}

func TestBorrowReleaseLeadershipLossStopsWorker(t *testing.T) {
	f := newBorrowFixture(t, 1)
	b := NewClusterBroker(f)
	f.readErr = clusterraft.ErrNotLeader
	more, failed := advanceBorrowRelease(t.Context(), b, f, newBorrowState())
	require.False(t, more)
	require.False(t, failed)
	f.readErr = errors.New("transient")
	more, failed = advanceBorrowRelease(t.Context(), b, f, newBorrowState())
	require.True(t, more)
	require.True(t, failed)

	f.readErr = nil
	f.clearErr = func(int) error { return clusterraft.ErrLeadershipLost }
	more, _ = advanceBorrowRelease(t.Context(), b, f, newBorrowState())
	require.False(t, more, "losing leadership during Clear ends the worker and drops its set")
}

func TestBorrowReleaseSameShardCustodianUsesLocalWork(t *testing.T) {
	f := newBorrowFixture(t, 1)
	b := NewClusterBroker(f)
	// Treat the borrower shard as the custodian: no SubmitShard hop.
	page := []clusterqueue.BorrowRelease{{Custodian: borrowTestShard, DeadLetter: 9, Queue: borrowTestQueue}}
	state := newBorrowState()
	late, failed := b.releaseBorrowedPage(t.Context(), f, borrowTestShard, page, state)
	require.False(t, failed)
	require.Empty(t, late)
	require.Contains(t, state.released, borrowReleaseKey{borrowTestShard, 9, borrowTestQueue})
}

func TestBorrowReleaseCommandsAreSpaceFreeing(t *testing.T) {
	update, err := clusterqueue.EncodeDeadLetterUpdates([]clusterqueue.DeadLetterUpdate{{ID: 1, Release: borrowTestQueue}})
	require.NoError(t, err)
	require.Equal(t, clusterproposal.Free, clusterqueue.JournalClass(update))
	clearCommand, err := clusterqueue.EncodeClearBorrowReleases([]clusterqueue.BorrowRelease{{Custodian: 2, DeadLetter: 1, Queue: borrowTestQueue}})
	require.NoError(t, err)
	require.Equal(t, clusterproposal.Free, clusterqueue.JournalClass(clearCommand))
}

func TestBorrowReleaseSchedulerDrainsLocalShards(t *testing.T) {
	f := newBorrowFixture(t, 70)
	b := NewClusterBroker(f)
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan struct{})
	go func() {
		defer close(done)
		b.runClusterBorrowReleases(ctx)
	}()
	require.Eventually(t, func() bool { return f.outbox() == 0 }, 5*time.Second, 10*time.Millisecond)
	cancel()
	<-done
	require.EqualValues(t, 70, b.BorrowReleases())
	require.True(t, hasClusterBorrowReleases(&ClusterMachine{}) == false)
	require.False(t, hasClusterBorrowReleases(nil))

	plain := NewClusterBroker(&localClusterMachine{})
	plain.runClusterBorrowReleases(t.Context())
}

const (
	borrowTestCustodianA = 2
	borrowTestCustodianB = 3
)

// oddToA puts odd dead letter ids at custodian A and even ones at B, so a page
// lists A first.
func oddToA(id uint64) uint64 {
	if id%2 == 1 {
		return borrowTestCustodianA
	}
	return borrowTestCustodianB
}

func blockUntilDone(ctx context.Context) error {
	<-ctx.Done()
	return ctx.Err()
}

func TestBorrowReleaseDeadCustodianDoesNotStarveOthers(t *testing.T) {
	f := newBorrowFixtureFor(t, 6, oddToA)
	var recovered atomic.Bool
	f.shardHook = func(ctx context.Context, custodian uint64) error {
		if custodian == borrowTestCustodianA && !recovered.Load() {
			return blockUntilDone(ctx)
		}
		return nil
	}
	b := NewClusterBroker(f)
	state := newBorrowState()
	for range 2 {
		// The page stops waiting for A's Release, clears B's entries and
		// ends. Ending the round cancels A's Release, as losing leadership
		// would.
		round, cancel := context.WithCancel(t.Context())
		more, failed := advanceBorrowRelease(round, b, f, state)
		cancel()
		state.sends.Wait()
		require.True(t, more)
		require.True(t, failed)
	}
	for _, id := range []uint64{2, 4, 6} {
		require.Equal(t, 1, f.releasesOf(borrowTestCustodianB, id), "B's entry %d is released while A is down", id)
	}
	require.Equal(t, 3, f.outbox(), "B's entries are cleared, A's stay for a later round")
	require.EqualValues(t, 3, b.BorrowReleases())

	recovered.Store(true)
	require.Eventually(t, func() bool {
		advanceBorrowRelease(t.Context(), b, f, state)
		return f.outbox() == 0
	}, 3*time.Second, 20*time.Millisecond)
	for _, id := range []uint64{1, 3, 5} {
		require.Equal(t, 1, f.releasesOf(borrowTestCustodianA, id), "A's entry %d is released once A is back", id)
	}
	require.EqualValues(t, 6, b.BorrowReleases())
}

func TestBorrowReleaseClearsAppliedKeysBeforeFailingCustodians(t *testing.T) {
	f := newBorrowFixtureFor(t, 4, oddToA)
	f.shardHook = func(ctx context.Context, _ uint64) error { return blockUntilDone(ctx) }
	b := NewClusterBroker(f)
	state := newBorrowState()
	state.released[borrowReleaseKey{borrowTestCustodianA, 1, borrowTestQueue}] = struct{}{}
	state.released[borrowReleaseKey{borrowTestCustodianB, 2, borrowTestQueue}] = struct{}{}
	round, cancel := context.WithCancel(t.Context())
	defer state.sends.Wait()
	defer cancel()
	more, failed := advanceBorrowRelease(round, b, f, state)
	require.True(t, more)
	require.True(t, failed)
	require.Equal(t, "clear", f.log[0], "the applied keys are cleared before any Release is sent")
	require.Equal(t, 2, f.outbox(), "entries 1 and 2 are gone although every custodian is down")
	require.Empty(t, state.released)
	require.EqualValues(t, 2, b.BorrowReleases())
}

func TestBorrowReleaseCustodianBackoffDoesNotDelayOthers(t *testing.T) {
	f := newBorrowFixtureFor(t, 4, oddToA)
	var aUp atomic.Bool
	f.shardHook = func(_ context.Context, custodian uint64) error {
		if custodian == borrowTestCustodianA && !aUp.Load() {
			return errors.New("custodian unreachable")
		}
		return nil
	}
	b := NewClusterBroker(f)
	state := newBorrowState()
	more, failed := advanceBorrowRelease(t.Context(), b, f, state)
	require.True(t, more)
	require.True(t, failed)
	require.Equal(t, 1, f.callsTo(borrowTestCustodianA))
	require.Equal(t, 2, f.outbox(), "B's entries are done, A's are left")

	// Pin A's backoff far out, then give B new work.
	state.custodians[borrowTestCustodianA] = custodianBackoff{delay: time.Second, until: time.Now().Add(time.Hour)}
	f.addBorrowed(t, 5, 2, func(uint64) uint64 { return borrowTestCustodianB })
	more, failed = advanceBorrowRelease(t.Context(), b, f, state)
	require.True(t, more)
	require.True(t, failed, "A's entries are still unreleased")
	require.Equal(t, 1, f.callsTo(borrowTestCustodianA), "A is skipped while it backs off")
	require.Equal(t, 1, f.releasesOf(borrowTestCustodianB, 5))
	require.Equal(t, 1, f.releasesOf(borrowTestCustodianB, 6))
	require.Equal(t, 2, f.outbox())

	aUp.Store(true)
	state.custodians[borrowTestCustodianA] = custodianBackoff{delay: time.Second, until: time.Now().Add(-time.Millisecond)}
	advanceBorrowRelease(t.Context(), b, f, state)
	require.Equal(t, 2, f.callsTo(borrowTestCustodianA), "A is tried again once its backoff expired")
	require.Zero(t, f.outbox())
	require.NotContains(t, state.custodians, uint64(borrowTestCustodianA), "a good Release ends A's backoff")
}

func TestBorrowReleaseCustodianBackoffGrows(t *testing.T) {
	var state borrowReleaseState
	var delays []time.Duration
	for range 8 {
		if cb, ok := state.custodians[borrowTestCustodianA]; ok {
			cb.until = time.Now().Add(-time.Millisecond)
			state.custodians[borrowTestCustodianA] = cb
		}
		state.failCustodian(borrowTestCustodianA)
		delays = append(delays, state.custodians[borrowTestCustodianA].delay)
	}
	require.Equal(t, []time.Duration{100, 200, 400, 800, 1600, 3200, 3200, 3200}, durationsInMillis(delays))
	require.True(t, state.custodianBackedOff(borrowTestCustodianA))
	require.False(t, state.custodianBackedOff(borrowTestCustodianB))
}

func durationsInMillis(in []time.Duration) []time.Duration {
	out := make([]time.Duration, len(in))
	for i, d := range in {
		out[i] = d / time.Millisecond
	}
	return out
}

func TestBorrowReleasePace(t *testing.T) {
	state := borrowReleaseState{}
	require.Zero(t, state.pace(false))

	// A shard failure backs the whole shard off and grows, then resets.
	state.failShard()
	require.Equal(t, 100*time.Millisecond, state.pace(false))
	state.failShard()
	require.Equal(t, 200*time.Millisecond, state.pace(true))
	require.Zero(t, state.pace(false), "the failure was consumed")
	require.Zero(t, state.backoff)

	// A custodian failure mid-pass does not wait; the end of the pass waits at
	// most one scan, however long the custodian is out.
	state.failCustodian(borrowTestCustodianA)
	state.custodians[borrowTestCustodianA] = custodianBackoff{delay: 3 * time.Second, until: time.Now().Add(3 * time.Second)}
	state.finish(nil, nil, true, false)
	require.Zero(t, state.pace(false))
	require.Equal(t, clusterBorrowReleaseScan, state.pace(true), "the blocked mark outlives the pages of the pass")
	require.Zero(t, state.pace(true), "and resets with it")

	state.custodians[borrowTestCustodianA] = custodianBackoff{delay: 100, until: time.Now().Add(10 * time.Millisecond)}
	state.finish(nil, nil, true, false)
	wait := state.pace(true)
	require.Positive(t, wait)
	require.LessOrEqual(t, wait, 10*time.Millisecond, "an earlier expiry ends the wait sooner")

	// A Clear that failed is a shard failure and also blocks the pass.
	state.finish(nil, nil, false, true)
	require.Equal(t, 100*time.Millisecond, state.pace(true))
	require.NotZero(t, state.pace(true), "the pass is still blocked")
}

func TestBorrowReleaseClearsInChunks(t *testing.T) {
	const entries = 130
	f := newBorrowFixture(t, entries)
	b := NewClusterBroker(f)
	state := newBorrowState()
	for id := uint64(1); id <= entries; id++ {
		state.released[borrowReleaseKey{borrowTestCustodian, id, borrowTestQueue}] = struct{}{}
	}
	more, failed := advanceBorrowRelease(t.Context(), b, f, state)
	require.True(t, more)
	require.False(t, failed)
	require.Equal(t, 3, f.clearCalls, "130 keys clear as 64 + 64 + 2")
	require.Zero(t, f.pending())
	require.Zero(t, f.releaseCalls, "applied keys are not released again")
	require.EqualValues(t, entries, b.BorrowReleases())
}

func TestServerStopWaitsForBorrowReleaseWorker(t *testing.T) {
	canceled := make(chan struct{})
	deadLetterDone := make(chan struct{})
	close(deadLetterDone)
	borrowDone := make(chan struct{})
	s := &Server{
		clusterDeadLetterCancel: func() { close(canceled) },
		clusterDeadLetterDone:   deadLetterDone,
		clusterBorrowDone:       borrowDone,
	}
	stopped := make(chan error, 1)
	go func() { stopped <- s.Stop() }()
	<-canceled
	select {
	case <-stopped:
		t.Fatal("Stop returned while the release worker was still running")
	case <-time.After(100 * time.Millisecond):
	}
	close(borrowDone)
	select {
	case err := <-stopped:
		require.NoError(t, err)
	case <-time.After(5 * time.Second):
		t.Fatal("Stop did not return after the release worker exited")
	}
}

func TestBorrowReleaseLeadershipLostDuringLeadingClearEndsWorker(t *testing.T) {
	f := newBorrowFixture(t, 1)
	f.clearErr = func(int) error { return clusterraft.ErrNotLeader }
	b := NewClusterBroker(f)
	state := newBorrowState()
	state.released[borrowReleaseKey{borrowTestCustodian, 1, borrowTestQueue}] = struct{}{}
	more, failed := advanceBorrowRelease(t.Context(), b, f, state)
	require.False(t, more)
	require.False(t, failed)
	require.Zero(t, f.releaseCalls)
}

// A Release that commits after the page stopped waiting for it is adopted:
// its entries stay out of other pages while it runs, and the next page clears
// what it applied without sending it again. Before, each Release had 750 ms;
// one that committed later was counted as failed, its entries were released
// again on every later round, and none of them was cleared while every
// Release ran longer than that.
func TestBorrowReleaseLateReleaseIsAdopted(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := newBorrowFixtureFor(t, 4, oddToA)
		started, release := make(chan struct{}, 1), make(chan struct{})
		var sendsToA atomic.Int32
		f.shardHook = func(ctx context.Context, custodian uint64) error {
			if custodian != borrowTestCustodianA {
				return nil
			}
			sendsToA.Add(1)
			select {
			case started <- struct{}{}:
			default:
			}
			if _, bounded := ctx.Deadline(); bounded {
				// A caller with a deadline gives up before A answers.
				return blockUntilDone(ctx)
			}
			select {
			case <-release:
				return nil
			case <-ctx.Done():
				return ctx.Err()
			}
		}
		b := NewClusterBroker(f)
		state := newBorrowState()
		more, failed := advanceBorrowRelease(t.Context(), b, f, state)
		require.True(t, more)
		require.True(t, failed, "A's Release has not landed")
		require.Equal(t, 2, f.outbox(), "B's entries are cleared while A's Release runs")
		select {
		case <-started:
		case <-time.After(10 * time.Second):
			t.Fatal("A's Release never started")
		}

		state.cursor = 0
		more, failed = advanceBorrowRelease(t.Context(), b, f, state)
		require.True(t, more)
		require.True(t, failed, "A's entries are still being released")
		require.EqualValues(t, 1, sendsToA.Load(), "no second Release while the first runs")

		close(release)
		state.sends.Wait()
		state.cursor = 0
		more, failed = advanceBorrowRelease(t.Context(), b, f, state)
		require.True(t, more)
		require.False(t, failed)
		require.Zero(t, f.outbox(), "the late Release's entries are cleared")
		require.EqualValues(t, 1, sendsToA.Load(), "the late Release is not sent again")
		for _, id := range []uint64{1, 3} {
			require.Equal(t, 1, f.releasesOf(borrowTestCustodianA, id))
		}
		require.EqualValues(t, 4, b.BorrowReleases())
	})
}
