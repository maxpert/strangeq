package clusterraft

import (
	"context"
	"errors"
	"path/filepath"
	"testing"
	"time"

	"github.com/maxpert/amqp-go/internal/clusterproposal"
	"github.com/stretchr/testify/require"
)

func asyncSubmission(t *testing.T, body string) *clusterproposal.Submission {
	t.Helper()
	allocation := make([]byte, clusterproposal.PrefixBytes+len(body))
	copy(allocation[clusterproposal.PrefixBytes:], body)
	owned, err := clusterproposal.Adopt(allocation)
	require.NoError(t, err)
	submission, err := owned.Begin()
	require.NoError(t, err)
	return submission
}

type asyncWait = func(context.Context) ([]byte, error)

// While a sync is held, one goroutine can put several proposals in RawNode
// without waiting for any commit. They go out as one record, in call order.
func TestProposeAsyncCallsFromOneGoroutineShareOneRecordInOrder(t *testing.T) {
	f := newBudgetFixture(t)
	group := f.openGroup(t, 1)
	defer close(f.gate.release)
	before := f.node.writer.stats.snapshot()

	blocker := f.holdFirstSync(t, group)
	waits := make([]asyncWait, 3)
	issued := make(chan error, 1)
	go func() {
		var err error
		if waits[0], err = group.ProposeAsync(f.ctx, []byte("a")); err != nil {
			issued <- err
			return
		}
		if waits[1], err = group.ProposeOwnedAsync(f.ctx, asyncSubmission(t, "owned")); err != nil {
			issued <- err
			return
		}
		waits[2], err = group.ProposeAsync(f.ctx, []byte("c"))
		issued <- err
	}()
	select {
	case err := <-issued:
		require.NoError(t, err)
	case <-time.After(3 * time.Second):
		t.Fatal("ProposeAsync waited for the held sync instead of returning once the entry was in RawNode")
	}
	group.mu.Lock()
	require.GreaterOrEqual(t, group.bufferedOps, 3, "all three entries are buffered behind the held append")
	group.mu.Unlock()

	f.release()
	for i, want := range []string{"applied a", "applied owned", "applied c"} {
		body, err := waits[i](f.ctx)
		require.NoError(t, err)
		require.Equal(t, want, string(body))
	}
	select {
	case result := <-blocker:
		require.NoError(t, result.err)
	case <-f.ctx.Done():
		t.Fatal("blocker did not complete")
	}
	require.NoError(t, waitTestLocalWrites(f.ctx, group))
	state, err := group.MachineSnapshot(f.ctx)
	require.NoError(t, err)
	require.JSONEq(t, `["blocker","a","owned","c"]`, string(state))
	got := f.delta(before)
	require.GreaterOrEqual(t, got.Entries, uint64(4))
	requireWithinBudget(t, "concurrent proposers", got)
}

// A proposal refused before the log returns an error and no wait, and leaves
// nothing behind: the next proposals still apply, in order.
func TestProposeAsyncBusyBeforeLogReturnsNoWait(t *testing.T) {
	f := newBudgetFixture(t)
	group := f.openGroupWith(t, 1, 3)
	defer close(f.gate.release)

	blocker := f.holdFirstSync(t, group)
	a, err := group.ProposeAsync(f.ctx, []byte("a"))
	require.NoError(t, err)
	b, err := group.ProposeAsync(f.ctx, []byte("b"))
	require.NoError(t, err)

	group.mu.Lock()
	pending := len(group.pending)
	group.mu.Unlock()
	wait, err := group.ProposeAsync(f.ctx, []byte("over"))
	require.ErrorIs(t, err, ErrBusy)
	require.Nil(t, wait, "a refusal before the log must not hand back a wait")
	submission := asyncSubmission(t, "over-owned")
	wait, err = group.ProposeOwnedAsync(f.ctx, submission)
	require.ErrorIs(t, err, ErrBusy)
	require.Nil(t, wait)
	require.True(t, submission.Available(), "a refusal before the log leaves the submission to the caller")
	group.mu.Lock()
	require.Equal(t, pending, len(group.pending), "a refusal must not register a pending reply")
	group.mu.Unlock()

	f.release()
	for _, w := range []asyncWait{a, b} {
		_, err := w(f.ctx)
		require.NoError(t, err)
	}
	require.NoError(t, (<-blocker).err)
	state, err := group.MachineSnapshot(f.ctx)
	require.NoError(t, err)
	require.JSONEq(t, `["blocker","a","b"]`, string(state), "a refused proposal must never apply")
}

func TestProposeAsyncNotLeaderReturnsNoWait(t *testing.T) {
	f := newBudgetFixture(t)
	group := openTestJournalGroup(t, f.node, Config{
		ID: 1, GroupID: 1, Dir: filepath.Join(f.dir, "follower"), Peers: []uint64{1, 2},
		Machine: &testMachine{}, TickInterval: -1,
	})
	wait, err := group.ProposeAsync(f.ctx, []byte("x"))
	require.ErrorIs(t, err, ErrNotLeader)
	require.Nil(t, wait)
	submission := asyncSubmission(t, "x")
	wait, err = group.ProposeOwnedAsync(f.ctx, submission)
	require.ErrorIs(t, err, ErrNotLeader)
	require.Nil(t, wait)
	require.True(t, submission.Available())
	consumed := asyncSubmission(t, "gone")
	consumed.Discard()
	wait, err = group.ProposeOwnedAsync(f.ctx, consumed)
	require.ErrorIs(t, err, clusterproposal.ErrConsumed)
	require.Nil(t, wait)
}

// A caller that stops waiting abandons its proposal like the synchronous path:
// ErrLeadershipLost joined with the context error, and the entry still commits.
func TestProposeAsyncWaitAbandonsOnContextEnd(t *testing.T) {
	f := newBudgetFixture(t)
	group := f.openGroup(t, 1)
	defer close(f.gate.release)

	blocker := f.holdFirstSync(t, group)
	wait, err := group.ProposeAsync(f.ctx, []byte("late"))
	require.NoError(t, err)
	stopped, cancel := context.WithCancel(f.ctx)
	cancel()
	_, err = wait(stopped)
	require.ErrorIs(t, err, ErrLeadershipLost)
	require.ErrorIs(t, err, context.Canceled)
	group.mu.Lock()
	require.Len(t, group.pending, 1, "only the blocker is still pending")
	group.mu.Unlock()

	f.release()
	require.NoError(t, (<-blocker).err)
	require.NoError(t, waitTestLocalWrites(f.ctx, group))
	state, err := group.MachineSnapshot(f.ctx)
	require.NoError(t, err)
	require.JSONEq(t, `["blocker","late"]`, string(state), "an abandoned proposal stays in the log")
}

// A reply captured for an accepted proposal is finished exactly once whether
// the caller takes it or abandons it. A second finish would panic the reply
// WaitGroup; a missing one would leave a capture pinned and hang Close.
func TestProposeAsyncAbandonAfterAcceptFinishesCaptureOnce(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	node, group, machine, unblock := openSegmentedDeferredReplyGroup(t, ctx)
	unblock()
	stopped, stop := context.WithCancel(ctx)
	stop()
	captured := func() int {
		store := node.pinStore()
		store.mu.RLock()
		defer store.mu.RUnlock()
		return len(store.captures)
	}
	const rounds = 40
	var abandoned, taken int
	for range rounds {
		wait, err := group.ProposeAsync(ctx, []byte("claim"))
		require.NoError(t, err)
		require.Eventually(t, func() bool { return captured() > 0 }, 5*time.Second, time.Millisecond, "the commit must hand its capture to the waiter")
		body, err := wait(stopped)
		if err == nil {
			require.Equal(t, "read committed claim", string(body))
			taken++
			continue
		}
		require.ErrorIs(t, err, ErrLeadershipLost)
		require.ErrorIs(t, err, context.Canceled)
		abandoned++
	}
	require.Equal(t, rounds, taken+abandoned)
	require.Positive(t, abandoned, "no round abandoned a handed-off reply")
	require.EqualValues(t, taken, machine.encodes.Load(), "an abandoned reply must never be encoded")
	require.Zero(t, captured(), "every capture must be released")
	require.NoError(t, group.Close())
}

// A drive failure after RawNode took the entry leaves its outcome unknown, so
// the caller gets a wait carrying ErrLeadershipLost, not an error that claims
// nothing was proposed.
func TestAsyncWaitAfterAcceptedDriveFailureIsUncertain(t *testing.T) {
	failure := errors.New("drive failed")
	wait, err := proposalWaiter{}.asyncWait(true, failure)
	require.NoError(t, err)
	_, err = wait(t.Context())
	require.ErrorIs(t, err, ErrLeadershipLost)
	require.ErrorIs(t, err, failure)

	wait, err = proposalWaiter{}.asyncWait(false, failure)
	require.ErrorIs(t, err, failure)
	require.Nil(t, wait)
}

// ObserveMachine runs under the group lock on the group's own machine, applied
// entries included, and refuses once the group is closed.
func TestObserveMachineSeesAppliedStateAndStopsAfterClose(t *testing.T) {
	f := newBudgetFixture(t)
	group := f.openGroup(t, 1)
	_, err := group.Propose(f.ctx, []byte("seen"))
	require.NoError(t, err)

	var entries []string
	require.NoError(t, group.ObserveMachine(func(m Machine) { entries = m.(*testMachine).entries }))
	require.Equal(t, []string{"seen"}, entries)

	require.NoError(t, group.Close())
	called := false
	require.Error(t, group.ObserveMachine(func(Machine) { called = true }))
	require.False(t, called)
}
