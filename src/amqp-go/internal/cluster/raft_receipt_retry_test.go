package cluster

import (
	"context"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/maxpert/amqp-go/internal/clusterraft"
	"github.com/stretchr/testify/require"
	pb "go.etcd.io/raft/v3/raftpb"
)

// busyWriter is a group whose journal write takes writeTime: a Step during a
// write is busy, and the Step after it starts the next write.
type busyWriter struct {
	writeTime time.Duration
	mu        sync.Mutex
	writing   chan struct{}
	steps     int
}

func (w *busyWriter) Step(context.Context, *pb.Message) error {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.writing != nil {
		return clusterraft.ErrBusy
	}
	w.steps++
	done := make(chan struct{})
	w.writing = done
	time.AfterFunc(w.writeTime, func() {
		w.mu.Lock()
		w.writing = nil
		w.mu.Unlock()
		close(done)
	})
	return nil
}

func (w *busyWriter) BusyDone() <-chan struct{} {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.writing
}

func (w *busyWriter) Done() <-chan struct{} { return nil }

// A follower with a backlog steps one message per journal write, so its
// catch-up rate is the write rate: 200 messages behind 1 ms writes take
// 200 ms. Retrying on a 5 ms tick took 5 ms each, a second in all.
func TestRaftInboxRetriesABusyStepWhenTheWriteEnds(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const backlog = 200
		group := &busyWriter{writeTime: time.Millisecond}
		start := time.Now()
		for range backlog {
			err := group.Step(t.Context(), nil)
			if err != nil {
				require.ErrorIs(t, err, clusterraft.ErrBusy)
				err = retryRaftStep(t.Context(), group, nil)
			}
			require.NoError(t, err)
		}
		require.Equal(t, backlog, group.steps)
		require.Equal(t, (backlog-1)*time.Millisecond, time.Since(start),
			"a busy message must be stepped when the write ahead of it ends, not on a later tick")
	})
}

// A write that ends between the busy answer and the wait is not waited for,
// and a message still busy with nothing in flight is returned to Raft.
func TestRaftInboxRetryMissesNoWakeup(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		group := &busyWriter{writeTime: time.Millisecond}
		require.NoError(t, group.Step(t.Context(), nil))
		require.ErrorIs(t, group.Step(t.Context(), nil), clusterraft.ErrBusy)
		time.Sleep(time.Millisecond) // the write ends before the retry looks
		synctest.Wait()
		start := time.Now()
		require.NoError(t, retryRaftStep(t.Context(), group, nil))
		require.Zero(t, time.Since(start), "the retry waited for a write that had already ended")
	})
}
