package clusterqueue

import (
	"bytes"
	"fmt"
	"testing"

	"github.com/stretchr/testify/require"
)

// deleteWithFlights borrows sessions*perSession messages into a queue, claims
// perSession of them on each pull session, leaves ready more unclaimed and
// deletes the queue. It returns the machine after the delete.
func deleteWithFlights(t *testing.T, sessions, perSession, ready int) *Machine {
	t.Helper()
	f := newBorrowFix(t)
	f.declare(borrowDLQ, false)
	keys := []string{borrowDLQ}
	for s := 2; s <= sessions; s++ {
		key := fmt.Sprintf("%s#%d", borrowDLQ, s)
		c := f.sess[borrowDLQ]
		c.Session, c.Sequence = SessionID(s), 0
		open := c
		open.Kind, open.Prefetch, open.Deadline = OpenQueueSession, 64, deadLetterTestTime
		require.NoError(t, apply(t, f.m, open).Err())
		f.sess[key] = c
		keys = append(keys, key)
	}
	total := sessions*perSession + ready
	envs := make([][]byte, 0, total)
	for id := uint64(1); id <= uint64(total); id++ {
		envs = append(envs, f.env(borrowDLQ, id))
	}
	require.NoError(t, f.borrow(borrowDLQ, envs...).Err())
	for _, key := range keys {
		for range perSession {
			require.NoError(t, f.op(key, ClaimMessage, nil).Err())
		}
	}
	require.NoError(t, apply(t, f.m, QueueCommand{Kind: DeleteQueue, Queue: borrowDLQ, Incarnation: f.inc[borrowDLQ]}).Err())
	return f.m
}

func TestOutboxOrderDeterministicOnDelete(t *testing.T) {
	for _, shape := range []struct{ sessions, perSession, ready int }{
		{1, 4, 0}, {4, 1, 0}, {3, 3, 0}, {4, 3, 2},
	} {
		t.Run(fmt.Sprintf("%dx%d+%d", shape.sessions, shape.perSession, shape.ready), func(t *testing.T) {
			var wantOrder []BorrowRelease
			var wantSnap []byte
			for i := range 40 {
				m := deleteWithFlights(t, shape.sessions, shape.perSession, shape.ready)
				got := outbox(m)
				require.Len(t, got, shape.sessions*shape.perSession+shape.ready)
				snap, _, _, err := m.CaptureRefSnapshot()()
				require.NoError(t, err)
				if i == 0 {
					wantOrder, wantSnap = got, snap
					continue
				}
				require.Equal(t, wantOrder, got, "outbox order differs on machine %d", i)
				require.True(t, bytes.Equal(wantSnap, snap), "v3 snapshot bytes differ on machine %d", i)
			}
		})
	}
}
