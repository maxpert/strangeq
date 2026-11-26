package clusterraft

import (
	"context"
	"errors"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	pb "go.etcd.io/raft/v3/raftpb"
)

func hasEntry(value string) func(Machine) (bool, error) {
	return func(machine Machine) (bool, error) {
		return slices.Contains(machine.(*testMachine).entries, value), nil
	}
}

func smallCapture(machine Machine) (func() ([]byte, error), int, error) {
	entries := slices.Clone(machine.(*testMachine).entries)
	return func() ([]byte, error) { return []byte(entries[len(entries)-1]), nil }, 8, nil
}

func startWaitCaptured(ctx context.Context, group *Group, predicate func(Machine) (bool, error),
	capture func(Machine) (func() ([]byte, error), int, error)) <-chan response {
	done := make(chan response, 1)
	go func() {
		body, err := group.WaitCaptured(ctx, predicate, capture)
		done <- response{body: body, err: err}
	}()
	return done
}

func awaitWaitCaptured(t *testing.T, ctx context.Context, done <-chan response) response {
	t.Helper()
	select {
	case got := <-done:
		return got
	case <-ctx.Done():
		t.Fatal("captured wait did not exit")
		return response{}
	}
}

func requireWaitCapturedParked(t *testing.T, done <-chan response) {
	t.Helper()
	select {
	case got := <-done:
		t.Fatalf("captured wait returned while its predicate was false: %q %v", got.body, got.err)
	case <-time.After(100 * time.Millisecond):
	}
}

func TestWaitCapturedWakesInTheDriveThatMakesThePredicateTrue(t *testing.T) {
	ctx, cluster, leader := newReadTestCluster(t)
	before := testJournalEnd(leader)
	parked := make(chan struct{})
	var once sync.Once
	done := startWaitCaptured(ctx, leader, func(machine Machine) (bool, error) {
		if leader.mu.TryLock() {
			leader.mu.Unlock()
			return false, errors.New("predicate ran outside the group lock")
		}
		once.Do(func() { close(parked) })
		return hasEntry("wake")(machine)
	}, func(machine Machine) (func() ([]byte, error), int, error) {
		if leader.mu.TryLock() {
			leader.mu.Unlock()
			return nil, 0, errors.New("capture ran outside the group lock")
		}
		return smallCapture(machine)
	})
	<-parked
	requireWaitCapturedParked(t, done)
	require.Equal(t, before, testJournalEnd(leader), "parking writes nothing")

	require.NoError(t, cluster.commit(func() error {
		_, err := leader.Propose(ctx, []byte("wake"))
		return err
	}))
	got := awaitWaitCaptured(t, ctx, done)
	require.NoError(t, got.err)
	require.Equal(t, "wake", string(got.body))

	// A condition that already holds returns without parking.
	got = awaitWaitCaptured(t, ctx, startWaitCaptured(ctx, leader, hasEntry("wake"), smallCapture))
	require.NoError(t, got.err)
	require.Equal(t, "wake", string(got.body))
	leader.mu.Lock()
	defer leader.mu.Unlock()
	require.Zero(t, leader.appliedWaiters)
	require.Nil(t, leader.appliedWait)
}

func TestWaitCapturedIdleContextReturnsWithoutWriting(t *testing.T) {
	ctx, _, leader := newReadTestCluster(t)
	before := testJournalEnd(leader)
	waitCtx, cancel := context.WithTimeout(ctx, 100*time.Millisecond)
	defer cancel()
	got := awaitWaitCaptured(t, ctx, startWaitCaptured(waitCtx, leader, hasEntry("absent"), smallCapture))
	require.ErrorIs(t, got.err, context.DeadlineExceeded)
	require.Empty(t, got.body)
	require.Equal(t, before, testJournalEnd(leader))
	leader.mu.Lock()
	defer leader.mu.Unlock()
	require.Zero(t, leader.appliedWaiters)
}

func TestWaitCapturedEndsOnLeadershipLoss(t *testing.T) {
	ctx, _, leader := newReadTestCluster(t)
	done := startWaitCaptured(ctx, leader, hasEntry("absent"), smallCapture)
	requireWaitCapturedParked(t, done)
	leader.mu.Lock()
	status := leader.node.BasicStatus()
	leader.mu.Unlock()
	require.NoError(t, leader.Step(ctx, &pb.Message{
		Type: pb.MsgHeartbeat.Enum(), From: new(uint64(2)), To: new(uint64(1)),
		Term: new(status.GetTerm() + 1), Commit: new(status.GetCommit()),
	}))
	got := awaitWaitCaptured(t, ctx, done)
	require.ErrorIs(t, got.err, ErrLeadershipLost)

	_, err := leader.WaitCaptured(ctx, hasEntry("absent"), smallCapture)
	require.ErrorIs(t, err, ErrNotLeader, "a follower redirects instead of parking")
}

func TestWaitCapturedPredicateAndCaptureErrorsSurface(t *testing.T) {
	ctx, _, leader := newReadTestCluster(t)
	failure := errors.New("injected")
	_, err := leader.WaitCaptured(ctx, func(Machine) (bool, error) { return false, failure }, smallCapture)
	require.ErrorIs(t, err, failure)
	_, err = leader.WaitCaptured(ctx, hasEntry("applied before read"), func(Machine) (func() ([]byte, error), int, error) {
		return nil, 0, failure
	})
	require.ErrorIs(t, err, failure)
	_, err = leader.WaitCaptured(ctx, nil, smallCapture)
	require.Error(t, err)
	_, err = leader.WaitCaptured(ctx, hasEntry("applied before read"), nil)
	require.Error(t, err)
	leader.mu.Lock()
	defer leader.mu.Unlock()
	require.Zero(t, leader.appliedWaiters)
}

func TestWaitCapturedLargeCaptureEncodesOffLockAndPinsTheJournal(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 8*time.Second)
	defer cancel()
	node, group, machine, unblock := openSegmentedDeferredReplyGroup(t, ctx)
	unblock()
	_, err := group.Propose(ctx, []byte("ready"))
	require.NoError(t, err)
	store := node.pinStore()
	encoding := make(chan struct{})
	release := make(chan struct{})
	var observed struct {
		sync.Mutex
		unlocked bool
		pinned   int
	}
	done := startWaitCaptured(ctx, group, func(m Machine) (bool, error) {
		return slices.Contains(m.(*deferredReplyFixture).entries, "ready"), nil
	}, func(Machine) (func() ([]byte, error), int, error) {
		return func() ([]byte, error) {
			free := group.mu.TryLock()
			if free {
				group.mu.Unlock()
			}
			store.mu.RLock()
			pinned := len(store.captures)
			store.mu.RUnlock()
			observed.Lock()
			observed.unlocked, observed.pinned = free, pinned
			observed.Unlock()
			close(encoding)
			<-release
			return make([]byte, 2<<20), nil
		}, 2 << 20, nil
	})
	select {
	case <-encoding:
	case <-ctx.Done():
		t.Fatal("the large capture was never encoded")
	}
	observed.Lock()
	require.True(t, observed.unlocked, "a large capture must encode without Group.mu")
	require.Equal(t, 1, observed.pinned, "a large capture pins the journal while it encodes")
	observed.Unlock()
	require.Equal(t, 1, len(node.replySlots), "the encode holds a reply slot")
	later, err := group.Propose(ctx, []byte("later"))
	require.NoError(t, err, "an encoding page does not block proposals")
	require.Equal(t, []byte("applied later"), later)
	close(release)
	got := awaitWaitCaptured(t, ctx, done)
	require.NoError(t, got.err)
	require.Len(t, got.body, 2<<20)
	require.Zero(t, len(node.replySlots), "the slot is returned")
	store.mu.RLock()
	require.Empty(t, store.captures, "the pin is released")
	store.mu.RUnlock()
	_ = machine
}

func TestWaitCapturedEncodeFailureFailsTheGroupLikeReadCaptured(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 8*time.Second)
	defer cancel()
	node, group, _, unblock := openSegmentedDeferredReplyGroup(t, ctx)
	unblock()
	_, err := group.Propose(ctx, []byte("ready"))
	require.NoError(t, err)
	_, err = group.WaitCaptured(ctx, func(m Machine) (bool, error) {
		return slices.Contains(m.(*deferredReplyFixture).entries, "ready"), nil
	}, func(Machine) (func() ([]byte, error), int, error) {
		return func() ([]byte, error) { return nil, errors.New("unreadable body") }, captureJournalReplyBytes, nil
	})
	require.ErrorIs(t, err, ErrLeadershipLost)
	require.Zero(t, len(node.replySlots))
}

func TestWaitCapturedSlotSaturationWaitsInsteadOfBusy(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 8*time.Second)
	defer cancel()
	node, group, _, unblock := openSegmentedDeferredReplyGroup(t, ctx)
	unblock()
	_, err := group.Propose(ctx, []byte("ready"))
	require.NoError(t, err)
	slots := node.replySlots
	for range cap(slots) {
		slots <- struct{}{}
	}
	var captures int
	done := startWaitCaptured(ctx, group, func(m Machine) (bool, error) {
		return slices.Contains(m.(*deferredReplyFixture).entries, "ready"), nil
	}, func(Machine) (func() ([]byte, error), int, error) {
		captures++
		return func() ([]byte, error) { return make([]byte, 64<<10), nil }, 64 << 10, nil
	})
	requireWaitCapturedParked(t, done)

	// While it waits for a slot the group keeps moving and the wait counts.
	later, err := group.Propose(ctx, []byte("later"))
	require.NoError(t, err)
	require.Equal(t, []byte("applied later"), later)
	group.mu.Lock()
	require.Equal(t, 1, group.appliedWaiters)
	group.mu.Unlock()

	<-slots
	got := awaitWaitCaptured(t, ctx, done)
	require.NoError(t, got.err)
	require.Len(t, got.body, 64<<10)
	for range cap(slots) - 1 {
		<-slots
	}
	require.Zero(t, len(slots), "the borrowed slot is returned")
	group.mu.Lock()
	defer group.mu.Unlock()
	require.Zero(t, group.appliedWaiters)
	require.Positive(t, captures)
}

func TestWaitCapturedSlotWaitHonoursContext(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 8*time.Second)
	defer cancel()
	node, group, _, unblock := openSegmentedDeferredReplyGroup(t, ctx)
	unblock()
	_, err := group.Propose(ctx, []byte("ready"))
	require.NoError(t, err)
	slots := node.replySlots
	for range cap(slots) {
		slots <- struct{}{}
	}
	waitCtx, stop := context.WithTimeout(ctx, 100*time.Millisecond)
	defer stop()
	got := awaitWaitCaptured(t, ctx, startWaitCaptured(waitCtx, group, func(m Machine) (bool, error) {
		return slices.Contains(m.(*deferredReplyFixture).entries, "ready"), nil
	}, func(Machine) (func() ([]byte, error), int, error) {
		return func() ([]byte, error) { return make([]byte, 64<<10), nil }, 64 << 10, nil
	}))
	require.ErrorIs(t, got.err, context.DeadlineExceeded)
	require.Equal(t, cap(slots), len(slots), "a waiter that never got a slot returns none")
	group.mu.Lock()
	defer group.mu.Unlock()
	require.Zero(t, group.appliedWaiters)
}

func TestWaitCapturedSlotWaiterRechecksThePredicateAfterRelock(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 8*time.Second)
	defer cancel()
	node, group, _, unblock := openSegmentedDeferredReplyGroup(t, ctx)
	unblock()
	_, err := group.Propose(ctx, []byte("ready"))
	require.NoError(t, err)
	slots := node.replySlots
	for range cap(slots) {
		slots <- struct{}{}
	}
	// The predicate holds when the slot wait starts and is false after the
	// slot arrives, so the waiter must give the slot back and park again.
	var mu sync.Mutex
	open := true
	done := startWaitCaptured(ctx, group, func(Machine) (bool, error) {
		mu.Lock()
		defer mu.Unlock()
		return open, nil
	}, func(Machine) (func() ([]byte, error), int, error) {
		return func() ([]byte, error) { return make([]byte, 64<<10), nil }, 64 << 10, nil
	})
	requireWaitCapturedParked(t, done)
	mu.Lock()
	open = false
	mu.Unlock()
	<-slots
	requireWaitCapturedParked(t, done)
	require.Equal(t, cap(slots)-1, len(slots), "the borrowed slot is returned while the waiter re-parks")
	mu.Lock()
	open = true
	mu.Unlock()
	_, err = group.Propose(ctx, []byte("wake"))
	require.NoError(t, err)
	got := awaitWaitCaptured(t, ctx, done)
	require.NoError(t, got.err)
	require.Len(t, got.body, 64<<10)
}

func TestWaitCapturedWaiterCapReturnsBusy(t *testing.T) {
	ctx, _, leader := newReadTestCluster(t)
	leader.mu.Lock()
	leader.cfg.MaxPending = 2
	leader.mu.Unlock()
	cancelCtx, stop := context.WithCancel(ctx)
	first := startWaitCaptured(cancelCtx, leader, hasEntry("absent"), smallCapture)
	second := startWaitCaptured(cancelCtx, leader, hasEntry("absent"), smallCapture)
	for deadline := time.Now().Add(2 * time.Second); time.Now().Before(deadline); time.Sleep(time.Millisecond) {
		leader.mu.Lock()
		parked := leader.appliedWaiters
		leader.mu.Unlock()
		if parked == 2 {
			break
		}
	}
	_, err := leader.WaitCaptured(ctx, hasEntry("absent"), smallCapture)
	require.ErrorIs(t, err, ErrBusy)
	err = leader.WaitApplied(ctx, hasEntry("absent"))
	require.ErrorIs(t, err, ErrBusy, "WaitApplied and WaitCaptured share one waiter cap")
	stop()
	require.ErrorIs(t, awaitWaitCaptured(t, ctx, first).err, context.Canceled)
	require.ErrorIs(t, awaitWaitCaptured(t, ctx, second).err, context.Canceled)
}

func TestCurrentTermAppliedFalseUntilTheLeaderAppliesAnEntryOfItsTerm(t *testing.T) {
	ctx, cluster, leader := newReadTestElection(t)
	observe := func() (applied bool) {
		require.NoError(t, leader.ObserveMachine(func(Machine) { applied = leader.CurrentTermApplied() }))
		return applied
	}
	require.False(t, observe(), "a fresh leader has not applied an entry of its own term")
	cluster.drain()
	require.NoError(t, cluster.commit(func() error {
		_, err := leader.Propose(ctx, []byte("current term"))
		return err
	}))
	require.NoError(t, waitTestLocalWrites(ctx, leader))
	require.True(t, observe())
}

// A poll predicate that requires CurrentTermApplied parks on a fresh leader and
// is released by the apply of its first entry, with no extra signal.
func TestWaitCapturedParksOnAFreshLeaderUntilItAppliesItsTerm(t *testing.T) {
	ctx, cluster, leader := newReadTestElection(t)
	done := startWaitCaptured(ctx, leader, func(Machine) (bool, error) { return leader.CurrentTermApplied(), nil },
		func(Machine) (func() ([]byte, error), int, error) {
			return func() ([]byte, error) { return []byte("caught up"), nil }, 9, nil
		})
	requireWaitCapturedParked(t, done)
	cluster.drain()
	require.NoError(t, cluster.commit(func() error {
		_, err := leader.Propose(ctx, []byte("first of the term"))
		return err
	}))
	got := awaitWaitCaptured(t, ctx, done)
	require.NoError(t, got.err)
	require.Equal(t, "caught up", string(got.body))
}
