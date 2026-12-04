package server

import (
	"context"
	"errors"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/maxpert/amqp-go/internal/clusterqueue"
	"github.com/maxpert/amqp-go/internal/clusterraft"
	"github.com/stretchr/testify/require"
)

// concurrencyProbe is a shardHook that counts the Releases in flight and holds
// each one until want of them are in flight together (or until hold passes),
// so a worker that sends them one at a time never gets there.
type concurrencyProbe struct {
	want    int32
	hold    time.Duration
	current atomic.Int32
	peak    atomic.Int32
	reached chan struct{}
	once    sync.Once
}

func newConcurrencyProbe(want int32, hold time.Duration) *concurrencyProbe {
	return &concurrencyProbe{want: want, hold: hold, reached: make(chan struct{})}
}

func (p *concurrencyProbe) hook(ctx context.Context, _ uint64) error {
	n := p.current.Add(1)
	defer p.current.Add(-1)
	for peak := p.peak.Load(); n > peak && !p.peak.CompareAndSwap(peak, n); peak = p.peak.Load() {
	}
	if n >= p.want {
		p.once.Do(func() { close(p.reached) })
	}
	timer := time.NewTimer(p.hold)
	defer timer.Stop()
	select {
	case <-p.reached:
	case <-timer.C:
	case <-ctx.Done():
		return ctx.Err()
	}
	return nil
}

func runBorrowShardToEnd(t *testing.T, b *ClusterBroker, f *borrowFixture) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	b.runClusterBorrowReleaseShard(ctx, f, borrowTestShard)
	require.NoError(t, ctx.Err(), "the worker drains the outbox and ends on its own")
}

func TestBorrowReleaseKeepsPagesInFlight(t *testing.T) {
	f := newBorrowFixture(t, clusterBorrowReleasePages*64)
	probe := newConcurrencyProbe(clusterBorrowReleasePages, 500*time.Millisecond)
	f.shardHook = probe.hook
	b := NewClusterBroker(f)
	runBorrowShardToEnd(t, b, f)
	require.EqualValues(t, clusterBorrowReleasePages, probe.peak.Load(), "every page of the window has its Release in flight")
	require.Zero(t, f.outboxLen())
	require.EqualValues(t, clusterBorrowReleasePages*64, b.BorrowReleases())
	for id := uint64(1); id <= clusterBorrowReleasePages*64; id++ {
		require.Equal(t, 1, f.releasesOf(borrowTestCustodian, id))
	}
}

func TestBorrowReleaseSendsCustodiansOfAPageConcurrently(t *testing.T) {
	f := newBorrowFixtureFor(t, 6, func(id uint64) uint64 { return 2 + id%3 })
	probe := newConcurrencyProbe(3, 500*time.Millisecond)
	f.shardHook = probe.hook
	b := NewClusterBroker(f)
	runBorrowShardToEnd(t, b, f)
	require.EqualValues(t, 3, probe.peak.Load(), "a page with three custodians sends three Releases at once")
	for custodian := uint64(2); custodian <= 4; custodian++ {
		require.Equal(t, 1, f.callsTo(custodian))
	}
	require.Zero(t, f.outboxLen())
}

// A page that is read after a compaction shifted the slots starts inside
// entries that pages in flight still own. Every key must still get a Release
// and a Clear that comes after it, and the outbox must end empty. A page read
// just before a Clear applied can still repeat a finished key, which costs a
// redundant Release and a Clear that the machine skips, so only a lower bound
// is asserted.
func TestBorrowReleaseCompactionWhilePagesInFlight(t *testing.T) {
	const entries = 6 * 64
	slow := make(chan struct{})
	f := newBorrowFixtureFor(t, entries, func(id uint64) uint64 {
		if id <= 64 {
			return borrowTestCustodianA
		}
		return borrowTestCustodianB
	})
	f.shardHook = func(ctx context.Context, custodian uint64) error {
		if custodian != borrowTestCustodianA {
			return nil
		}
		select {
		case <-slow:
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	b := NewClusterBroker(f)
	done := make(chan struct{})
	go func() {
		defer close(done)
		b.runClusterBorrowReleaseShard(t.Context(), f, borrowTestShard)
	}()
	require.Eventually(t, func() bool { return f.outboxLen() <= entries/2 }, 10*time.Second, time.Millisecond,
		"the other pages clear enough for a compaction while page one waits for its Release")
	close(slow)
	select {
	case <-done:
	case <-time.After(20 * time.Second):
		t.Fatal("the worker did not drain the outbox")
	}

	f.mu.Lock()
	defer f.mu.Unlock()
	require.Empty(t, f.earlyClears, "no Clear before its Release")
	repeats := 0
	for id := uint64(1); id <= entries; id++ {
		custodian := uint64(borrowTestCustodianB)
		if id <= 64 {
			custodian = borrowTestCustodianA
		}
		key := borrowReleaseKey{custodian, id, borrowTestQueue}
		require.GreaterOrEqual(t, f.releaseKeys[key], 1, "key %d is released", id)
		require.GreaterOrEqual(t, f.clearKeys[key], 1, "key %d is cleared", id)
		repeats += f.releaseKeys[key] - 1
	}
	t.Logf("redundant Releases: %d of %d", repeats, entries)
	require.Zero(t, f.pending())
	require.GreaterOrEqual(t, int(b.BorrowReleases()), entries)
}

func TestBorrowReleaseLeadershipLossMidWindowEndsWorkerAndNewLeaderDrains(t *testing.T) {
	const entries = 4 * 64
	f := newBorrowFixtureFor(t, entries, func(id uint64) uint64 {
		if id <= 64 {
			return borrowTestCustodianA
		}
		return borrowTestCustodianB
	})
	var blocked atomic.Int32
	f.shardHook = func(ctx context.Context, custodian uint64) error {
		if custodian == borrowTestCustodianA {
			return nil
		}
		blocked.Add(1)
		defer blocked.Add(-1)
		return blockUntilDone(ctx)
	}
	f.clearErr = func(int) error {
		// Runs under f.mu, which the blocked Releases do not need: they wait
		// outside it. Page one loses leadership once the others are in flight.
		for deadline := time.Now().Add(5 * time.Second); blocked.Load() < 3 && time.Now().Before(deadline); {
			time.Sleep(time.Millisecond)
		}
		return clusterraft.ErrNotLeader
	}
	b := NewClusterBroker(f)
	before := runtime.NumGoroutine()
	done := make(chan struct{})
	go func() {
		defer close(done)
		b.runClusterBorrowReleaseShard(t.Context(), f, borrowTestShard)
	}()
	select {
	case <-done:
	case <-time.After(10 * time.Second):
		t.Fatal("the worker kept running after it lost leadership")
	}
	require.Zero(t, blocked.Load(), "the Releases in flight were canceled")
	for deadline := time.Now().Add(2 * time.Second); runtime.NumGoroutine() > before && time.Now().Before(deadline); {
		time.Sleep(5 * time.Millisecond)
	}
	require.LessOrEqual(t, runtime.NumGoroutine(), before, "no goroutine outlives the worker")
	require.Equal(t, entries, f.outboxLen(), "nothing was cleared")

	f.mu.Lock()
	f.shardHook, f.clearErr = nil, nil
	f.mu.Unlock()
	runBorrowShardToEnd(t, b, f)
	require.Zero(t, f.outboxLen())
	require.Empty(t, f.earlyClears)
	for id := uint64(1); id <= entries; id++ {
		custodian := uint64(borrowTestCustodianB)
		if id <= 64 {
			custodian = borrowTestCustodianA
		}
		require.GreaterOrEqual(t, f.releasesOf(custodian, id), 1)
	}
}

func TestBorrowReleaseTransientReadFailureBacksOffAndRecovers(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := newBorrowFixture(t, 3)
		f.readErr = errors.New("transient")
		b := NewClusterBroker(f)
		go func() {
			time.Sleep(250 * time.Millisecond)
			f.mu.Lock()
			f.readErr = nil
			f.mu.Unlock()
		}()
		start := time.Now()
		runBorrowShardToEnd(t, b, f)
		require.GreaterOrEqual(t, time.Since(start), 250*time.Millisecond, "the worker keeps retrying the read until it works")
		require.Zero(t, f.outboxLen())
	})
}

// Pages that fail against one custodian in the same wave are one failure, not
// one per page: four concurrent failures must not set an 800 ms backoff where
// one sets 100 ms.
func TestBorrowReleaseConcurrentCustodianFailuresBackOffOneStep(t *testing.T) {
	state := newBorrowState()
	var failures sync.WaitGroup
	for range clusterBorrowReleasePages {
		failures.Go(func() { state.failCustodian(borrowTestCustodian) })
	}
	failures.Wait()
	require.Equal(t, clusterBorrowReleaseRetry, state.custodians[borrowTestCustodian].delay, "one step for the whole wave")

	state.mu.Lock()
	cb := state.custodians[borrowTestCustodian]
	cb.until = time.Now().Add(-time.Millisecond)
	state.custodians[borrowTestCustodian] = cb
	state.mu.Unlock()
	state.failCustodian(borrowTestCustodian)
	require.Equal(t, 2*clusterBorrowReleaseRetry, state.custodians[borrowTestCustodian].delay, "a failure after the backoff ran out doubles it")
}

// An empty page at a cursor above zero means the outbox shrank below the
// cursor, not that the worker is done: entries that failed earlier are still
// below it, and the worker keeps its backoffs for them instead of returning
// and being restarted blind.
func TestBorrowReleaseEmptyPagePastCursorRescansFailedEntries(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const entries = 65
		f := newBorrowFixtureFor(t, entries, func(id uint64) uint64 {
			if id <= 64 {
				return borrowTestCustodianA
			}
			return borrowTestCustodianB
		})
		f.releaseErr = func(call int) error {
			if call <= 2 {
				return errors.New("custodian unreachable")
			}
			return nil
		}
		f.beforeRead = func(read int) {
			if read != 2 {
				return
			}
			require.Eventually(t, func() bool { return f.callsTo(borrowTestCustodianA) >= 1 }, 5*time.Second, time.Millisecond)
			time.Sleep(20 * time.Millisecond)
			clearCommand, err := clusterqueue.EncodeClearBorrowReleases([]clusterqueue.BorrowRelease{{Custodian: borrowTestCustodianB, DeadLetter: entries, Queue: borrowTestQueue}})
			require.NoError(t, err)
			f.mu.Lock()
			defer f.mu.Unlock()
			reply, err := clusterqueue.DecodeResponse(f.borrower.Apply(clearCommand))
			require.NoError(t, err)
			require.NoError(t, reply.Err())
		}
		b := NewClusterBroker(f)
		start := time.Now()
		runBorrowShardToEnd(t, b, f)
		require.Zero(t, f.outboxLen(), "the worker keeps going until the failed entries are released")
		require.Equal(t, 3, f.callsTo(borrowTestCustodianA), "two failures and the Release that applied, none while backed off")
		require.GreaterOrEqual(t, time.Since(start), 280*time.Millisecond, "the custodian backoffs of 100 and 200 ms were kept")
	})
}
