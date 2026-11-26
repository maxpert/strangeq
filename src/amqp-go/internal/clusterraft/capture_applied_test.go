package clusterraft

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// openAppliedPair is a two-voter group with one committed entry, applied on
// both. It returns the leader and the follower.
func openAppliedPair(t *testing.T, ctx context.Context) (leader, follower *Group) {
	t.Helper()
	cluster := newTestCluster(t)
	leader, follower = cluster.open(1, []uint64{1, 2}), cluster.open(2, []uint64{1, 2})
	require.NoError(t, leader.Campaign(ctx))
	cluster.drain()
	require.Equal(t, uint64(1), leader.Leader())
	cluster.verifyTwoVoterQuorum(ctx, leader, 2, "committed")
	require.Eventually(t, func() bool {
		cluster.drain()
		return follower.Status().Applied >= leader.Status().Commit
	}, 3*time.Second, 10*time.Millisecond, "the follower never applied the commit")
	return leader, follower
}

func entriesOf(machine Machine) []string { return machine.(*testMachine).entries }

func TestCaptureAppliedReadsAFollowerWithoutFence(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 8*time.Second)
	defer cancel()
	leader, follower := openAppliedPair(t, ctx)

	_, err := follower.Read(ctx, func(Machine) ([]byte, error) { return nil, nil })
	require.ErrorIs(t, err, ErrNotLeader, "a fenced read refuses a follower")

	for name, group := range map[string]*Group{"follower": follower, "leader": leader} {
		t.Run(name, func(t *testing.T) {
			var seen []string
			body, err := group.CaptureApplied(ctx, func(machine Machine) (func() ([]byte, error), int, error) {
				seen = append([]string(nil), entriesOf(machine)...)
				return func() ([]byte, error) { return []byte("small reply"), nil }, 11, nil
			})
			require.NoError(t, err)
			require.Equal(t, "small reply", string(body))
			require.Contains(t, seen, "committed", "the capture sees the replica's applied state")
		})
	}
}

// A large reply runs its encoder off Group.mu under a reply slot and a journal
// pin, and a saturated node refuses before any I/O or allocation.
func TestCaptureAppliedLargeReplyIsOffLockAndStrictlyBusy(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 8*time.Second)
	defer cancel()
	_, follower := openAppliedPair(t, ctx)
	slots := follower.store.node.replySlots

	for range cap(slots) {
		slots <- struct{}{}
	}
	called := false
	_, err := follower.CaptureApplied(ctx, func(Machine) (func() ([]byte, error), int, error) {
		return func() ([]byte, error) { called = true; return nil, nil }, captureJournalReplyBytes, nil
	})
	require.ErrorIs(t, err, ErrBusy)
	require.False(t, called, "a saturated node must not materialize the reply")
	require.Equal(t, cap(slots), len(slots))
	for range cap(slots) {
		<-slots
	}

	body, err := follower.CaptureApplied(ctx, func(Machine) (func() ([]byte, error), int, error) {
		return func() ([]byte, error) {
			unlocked := make(chan struct{})
			go func() { follower.mu.Lock(); close(unlocked); follower.mu.Unlock() }()
			select {
			case <-unlocked:
			case <-time.After(time.Second):
				return nil, context.DeadlineExceeded
			}
			return make([]byte, captureJournalReplyBytes), nil
		}, captureJournalReplyBytes, nil
	})
	require.NoError(t, err)
	require.Len(t, body, captureJournalReplyBytes)
	require.Zero(t, len(slots), "the slot is returned")
}

func TestCaptureAppliedRefusesACanceledContextAndAStoppedGroup(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 8*time.Second)
	defer cancel()
	_, follower := openAppliedPair(t, ctx)
	capture := func(Machine) (func() ([]byte, error), int, error) {
		t.Fatal("the capture must not run")
		return nil, 0, nil
	}

	canceled, stop := context.WithCancel(ctx)
	stop()
	_, err := follower.CaptureApplied(canceled, capture)
	require.ErrorIs(t, err, context.Canceled)

	require.NoError(t, follower.Close())
	_, err = follower.CaptureApplied(ctx, capture)
	require.Error(t, err)
}

// An unfenced replica read has a fenced fallback, so a failing encoder must
// return its error and leave the group serving, whether the reply is encoded
// under the lock or off it.
func TestCaptureAppliedEncodeFailureDoesNotStopTheGroup(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 8*time.Second)
	defer cancel()
	_, follower := openAppliedPair(t, ctx)
	boom := errors.New("local body read failed")

	for name, size := range map[string]int{"inline": 11, "off lock": captureJournalReplyBytes} {
		t.Run(name, func(t *testing.T) {
			_, err := follower.CaptureApplied(ctx, func(Machine) (func() ([]byte, error), int, error) {
				return func() ([]byte, error) { return nil, boom }, size, nil
			})
			require.ErrorIs(t, err, boom)
			require.NotErrorIs(t, err, ErrLeadershipLost)
			follower.mu.Lock()
			terminal := follower.terminal
			follower.mu.Unlock()
			require.NoError(t, terminal, "the group must keep serving")

			body, err := follower.CaptureApplied(ctx, func(Machine) (func() ([]byte, error), int, error) {
				return func() ([]byte, error) { return []byte("still serving"), nil }, 13, nil
			})
			require.NoError(t, err)
			require.Equal(t, "still serving", string(body))
		})
	}
}
