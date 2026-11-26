package server

import (
	"bytes"
	"context"
	"errors"
	"testing"
	"time"

	"github.com/maxpert/amqp-go/internal/clusterpayload"
	"github.com/maxpert/amqp-go/internal/clusterqueue"
	"github.com/maxpert/amqp-go/internal/clusterraft"
	"github.com/stretchr/testify/require"
)

func (r *borrowRig) deliveries(envs ...[]byte) []clusterqueue.Delivery {
	ds := make([]clusterqueue.Delivery, len(envs))
	for i := range ds {
		ds[i] = clusterqueue.Delivery{Body: bytes.Clone(envs[i])}
	}
	return ds
}

// requireResolved checks that ds[i] is the stored envelope of dead letter i.
func (r *borrowRig) requireResolved(ds []clusterqueue.Delivery, want ...int) {
	r.t.Helper()
	for k, i := range want {
		require.Equal(r.t, byte(clusterpayload.RawEnvelope), ds[k].Body[0], "item %d is still borrowed", k)
		msg, err := decodeStoredClusterMessage(ds[k].Body, ds[k].Packed)
		require.NoError(r.t, err)
		requireSameMessage(r.t, r.want[i], msg)
	}
}

// queryOf is the request a fenced read of the given dead letters carries.
func (r *borrowRig) queryOf(t *testing.T, ids ...uint64) []byte {
	t.Helper()
	items := make([]clusterqueue.BorrowedBodyItem, len(ids))
	for i, id := range ids {
		items[i] = clusterqueue.BorrowedBodyItem{DeadLetter: id, Queue: borrowedDLQ}
	}
	request, err := clusterqueue.EncodeBorrowedBodyRequest(items)
	require.NoError(t, err)
	return request
}

func (f *borrowerFixture) queries() [][]byte {
	f.qmu.Lock()
	defer f.qmu.Unlock()
	return f.queried
}

// A replica that holds every body answers the whole read: no fenced read to
// the custodian leader happens.
func TestBorrowedLocalReadResolvesWithoutFencedRead(t *testing.T) {
	r := newBorrowRig(t, 3, 4<<10, packRaw, false)
	r.df.setLocal(r.sf, nil, false)
	ds := r.deliveries(r.envs...)
	orphans, err := r.db.resolveBorrowed(t.Context(), ds)
	require.NoError(t, err)
	require.Empty(t, orphans)
	r.requireResolved(ds, 0, 1, 2)
	require.Zero(t, r.df.readCalls(), "every body was local, so nothing needed a fenced read")
	require.Equal(t, 1, r.df.localReadCalls())
	require.EqualValues(t, 3, r.db.BorrowLocalHits())
	require.Zero(t, r.db.borrowIntegrityFailures.Load())
}

// A body the replica hasn't applied yet is lag, not loss: the fenced read
// finds it and nothing is reported as an orphan. Only a body the custodian
// leader itself lacks is an orphan, and only its fenced reply says so.
func TestBorrowedLocalMissNeverOrphansAndFallsBackToFencedRead(t *testing.T) {
	t.Run("lagging replica", func(t *testing.T) {
		r := newBorrowRig(t, 2, 4<<10, packRaw, false)
		r.df.setLocal(&deadLetterWorkerFixture{}, nil, false)
		ds := r.deliveries(r.envs[0], r.orphan(), r.envs[1])
		orphans, err := r.db.resolveBorrowed(t.Context(), ds)
		require.NoError(t, err)
		require.Equal(t, []int{1}, orphans, "only the fenced reply names an orphan")
		r.requireResolved([]clusterqueue.Delivery{ds[0], ds[2]}, 0, 1)
		require.Equal(t, 1, r.df.readCalls())
		require.Zero(t, r.db.BorrowLocalHits())
	})
	t.Run("mixed", func(t *testing.T) {
		r := newBorrowRig(t, 2, 4<<10, packRaw, false)
		r.df.setLocal(r.sf, nil, false)
		gone := r.orphan()
		_, ref, err := clusterpayload.ParseBorrowedEnvelope(gone, clusterBorrowedMaxStored)
		require.NoError(t, err)
		ds := r.deliveries(r.envs[0], gone, r.envs[1])
		orphans, err := r.db.resolveBorrowed(t.Context(), ds)
		require.NoError(t, err)
		require.Equal(t, []int{1}, orphans)
		r.requireResolved([]clusterqueue.Delivery{ds[0], ds[2]}, 0, 1)
		require.EqualValues(t, 2, r.db.BorrowLocalHits())
		require.Equal(t, [][]byte{r.queryOf(t, ref.DeadLetter)}, r.df.queries(),
			"the fenced read asks only for the item the replica missed")
	})
	t.Run("consumer", func(t *testing.T) {
		r := newBorrowRig(t, 2, 4<<10, packRaw, false)
		r.df.setLocal(&deadLetterWorkerFixture{}, nil, false)
		r.publish(r.orphan(), r.envs[0], r.envs[1])
		c := r.consumer(10, false)
		for i := range 2 {
			requireSameMessage(t, r.want[i], nextDelivery(t, c, 3*time.Second))
		}
		require.EqualValues(t, 1, r.db.BorrowedOrphans(), "only the real orphan is acked away, by the fenced read")
		require.Zero(t, r.db.BorrowLocalHits())
	})
}

// A local body that fails the size, kind or CRC check is dropped without
// counting an integrity failure, and the fenced read supplies it.
func TestBorrowedLocalCorruptBodyFallsBackToFencedRead(t *testing.T) {
	r := newBorrowRig(t, 3, 4<<10, packRaw, false)
	r.df.setLocal(r.sf, nil, true)
	ds := r.deliveries(r.envs...)
	orphans, err := r.db.resolveBorrowed(t.Context(), ds)
	require.NoError(t, err)
	require.Empty(t, orphans)
	r.requireResolved(ds, 0, 1, 2)
	require.EqualValues(t, 2, r.db.BorrowLocalHits(), "the mangled last body is not a hit")
	require.Equal(t, [][]byte{r.queryOf(t, r.ids[2])}, r.df.queries())
	require.Zero(t, r.db.borrowIntegrityFailures.Load())
}

// A replica that is missing, busy or failing sends the whole batch to the
// fenced read.
func TestBorrowedLocalFailureFallsBackToFencedRead(t *testing.T) {
	for _, tc := range []struct {
		name       string
		hasReplica bool
		fail       error
	}{
		{"no replica", false, nil},
		{"busy", true, clusterraft.ErrBusy},
		{"other", true, errors.New("replica read failed")},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := newBorrowRig(t, 3, 4<<10, packRaw, false)
			var replica *deadLetterWorkerFixture
			if tc.hasReplica {
				replica = r.sf
			}
			r.df.setLocal(replica, tc.fail, false)
			ds := r.deliveries(r.envs...)
			orphans, err := r.db.resolveBorrowed(t.Context(), ds)
			require.NoError(t, err)
			require.Empty(t, orphans)
			r.requireResolved(ds, 0, 1, 2)
			require.Zero(t, r.db.BorrowLocalHits())
			require.Equal(t, [][]byte{r.queryOf(t, r.ids...)}, r.df.queries())
		})
	}
}

// The custodian serves a prefix of 2 MiB. The replica's tail is asked again
// locally, never fenced.
func TestBorrowedLocalServedPrefixKeepsReadingLocally(t *testing.T) {
	r := newBorrowRig(t, 3, 1<<20-1024, packRaw, false)
	r.df.setLocal(r.sf, nil, false)
	ds := r.deliveries(r.envs...)
	orphans, err := r.db.resolveBorrowed(t.Context(), ds)
	require.NoError(t, err)
	require.Empty(t, orphans)
	r.requireResolved(ds, 0, 1, 2)
	require.Equal(t, 2, r.df.localReadCalls(), "a prefix of two, then the rest")
	require.Zero(t, r.df.readCalls())
	require.EqualValues(t, 3, r.db.BorrowLocalHits())
}

// A body the replica has but admit refuses is not asked again from the
// leader: its size can't change.
func TestBorrowedLocalBodyRefusedByAdmitIsNotReadAgain(t *testing.T) {
	r := newBorrowRig(t, 2, 4<<10, packRaw, false)
	r.df.setLocal(r.sf, nil, false)
	ds := r.deliveries(r.envs...)
	todo, err := r.db.borrowedTodo(ds)
	require.NoError(t, err)
	admitted := 0
	admit := func(int) bool { admitted++; return admitted == 1 }
	settled, orphans, err := r.db.borrowPass(t.Context(), ds, todo, nextBorrowBatch(todo), admit)
	require.NoError(t, err)
	require.Equal(t, 1, settled)
	require.Empty(t, orphans)
	require.True(t, todo[0].done)
	require.False(t, todo[1].done, "the refused item stays for the next round")
	require.Zero(t, r.df.readCalls())
}

// The context bounds a local read like a fenced one.
func TestBorrowedLocalReadHonorsContext(t *testing.T) {
	r := newBorrowRig(t, 1, 4<<10, packRaw, false)
	r.df.setLocal(r.sf, context.Canceled, false)
	r.df.setFail(func(int) error { return context.Canceled })
	ds := r.deliveries(r.envs...)
	todo, err := r.db.borrowedTodo(ds)
	require.NoError(t, err)
	_, _, err = r.db.borrowPass(t.Context(), ds, todo, nextBorrowBatch(todo), nil)
	require.ErrorIs(t, err, context.Canceled)
	require.Equal(t, byte(clusterpayload.BorrowedEnvelope), ds[0].Body[0])
}
