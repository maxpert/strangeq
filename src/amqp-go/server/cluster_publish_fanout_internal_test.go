package server

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/maxpert/amqp-go/broker"
	"github.com/maxpert/amqp-go/internal/cluster"
	"github.com/maxpert/amqp-go/internal/clusterqueue"
	"github.com/stretchr/testify/require"
)

func TestClusterFanoutSettlesTheMinimumCommittedPrefix(t *testing.T) {
	setup := func(t *testing.T, mandatory bool) (*fanoutRig, *fanoutRun, *fanoutTarget, *fanoutTarget) {
		r := newFanoutRig(t)
		r.stage("", mandatory, bodies("m", 6)...)
		f := &fanoutRun{p: r.burst, wake: make(chan struct{}, 1), records: make([]clusterqueue.PublishRecord, 6)}
		a, b := &fanoutTarget{}, &fanoutTarget{}
		f.targets = []*fanoutTarget{a, b}
		f.views = make([]fanoutView, 2)
		return r, f, a, b
	}
	waitFor := func(r *fanoutRig, acked, nacked, returns int) {
		t.Helper()
		require.Eventually(t, func() bool {
			out := r.log.snapshot()
			return len(out.Acked) == acked && len(out.Nacked) == nacked && len(out.Returns) == returns
		}, 5*time.Second, time.Millisecond)
	}

	t.Run("an item waits for the slowest target", func(t *testing.T) {
		r, f, a, b := setup(t, false)
		a.stored, a.done, b.stored = 6, true, 3
		settled, stop, err := f.settle(0)
		require.NoError(t, err)
		require.Equal(t, 3, settled)
		require.False(t, stop)
		waitFor(r, 3, 0, 0)
		b.stored, b.done = 6, true
		settled, stop, err = f.settle(settled)
		require.NoError(t, err)
		require.Equal(t, 6, settled)
		require.True(t, stop)
		waitFor(r, 6, 0, 0)
	})
	t.Run("a failed target nacks from its failure on", func(t *testing.T) {
		r, f, a, b := setup(t, false)
		a.stored, a.done = 6, true
		b.stored, b.done, b.err = 2, true, fmt.Errorf("shard lost: %w", cluster.ErrUnavailable)
		settled, stop, err := f.settle(0)
		require.NoError(t, err)
		require.True(t, stop)
		require.Equal(t, 6, settled)
		waitFor(r, 2, 4, 0)
		require.Equal(t, []uint64{3, 4, 5, 6}, r.log.snapshot().Nacked)
	})
	t.Run("a dropped target does not hold an item stored elsewhere", func(t *testing.T) {
		r, f, a, b := setup(t, true)
		a.stored, a.done = 6, true
		b.stored, b.done = 2, true
		_, _, err := f.settle(0)
		require.NoError(t, err)
		waitFor(r, 6, 0, 0)
	})
	t.Run("an item no target stored is acked, or returned when mandatory", func(t *testing.T) {
		r, f, a, b := setup(t, false)
		a.stored, a.done, b.stored, b.done = 3, true, 3, true
		_, _, err := f.settle(0)
		require.NoError(t, err)
		waitFor(r, 6, 0, 0)

		r, f, a, b = setup(t, true)
		a.stored, a.done, b.stored, b.done = 3, true, 3, true
		_, _, err = f.settle(0)
		require.NoError(t, err)
		waitFor(r, 6, 0, 3)
		require.Equal(t, []string{"m-0003", "m-0004", "m-0005"}, r.log.snapshot().Returns)
	})
	t.Run("a closing connection stops settling", func(t *testing.T) {
		r, f, a, b := setup(t, false)
		a.stored, a.done, b.stored, b.done = 6, true, 6, true
		f.aborted = true
		settled, stop, err := f.settle(0)
		require.NoError(t, err)
		require.True(t, stop)
		require.Zero(t, settled)
		require.Zero(t, r.log.settled())
	})
}

func TestClusterFanoutLastItemOfATargetGoesAsASingleRecord(t *testing.T) {
	const exchange = "fan"
	setup := func(t *testing.T) (*fanoutRig, *fanoutRun, *fanoutTarget) {
		r := newFanoutRig(t)
		r.declareFanout(exchange, "one-a", "one-b")
		r.stage(exchange, false, "first", "second")
		r.burst.publisher = clusterPublisherFor(r.conn, r.ch.ID)
		f := &fanoutRun{p: r.burst, wake: make(chan struct{}, 1), records: make([]clusterqueue.PublishRecord, 2)}
		for i, item := range r.burst.items {
			f.records[i] = r.b.publishRecord(item.header, item.message.Body)
		}
		targets, err := r.b.route(context.Background(), exchange, "", nil)
		require.NoError(t, err)
		target := &fanoutTarget{target: targets[0], wait: r.burst.waiter(), stored: 1}
		require.Equal(t, "one-a", target.target.Queue)
		f.targets = []*fanoutTarget{target}
		return r, f, target
	}
	t.Run("stored", func(t *testing.T) {
		r, f, target := setup(t)
		f.runTarget(target)
		require.True(t, target.done)
		require.NoError(t, target.err)
		require.Equal(t, 2, target.stored)
		require.Equal(t, map[string][]string{"one-a": {"second"}}, r.drain("one-a"))
	})
	t.Run("stale", func(t *testing.T) {
		r, f, target := setup(t)
		_, err := r.b.DeleteQueue("one-a", false, false)
		require.NoError(t, err)
		f.runTarget(target)
		require.True(t, target.done)
		require.NoError(t, target.err)
		require.Equal(t, 1, target.stored, "a dropped target keeps what it stored")
		targets, err := r.b.route(context.Background(), exchange, "", nil)
		require.NoError(t, err)
		require.Len(t, targets, 1, "the stale binding is pruned")
		require.Equal(t, "one-b", targets[0].Queue)
	})
	t.Run("failed", func(t *testing.T) {
		r, f, target := setup(t)
		r.fake.hook = func(string, int, []byte) ([]byte, error, bool) {
			return nil, fmt.Errorf("%w: closing", broker.ErrQueueClosed), true
		}
		f.runTarget(target)
		require.True(t, target.done)
		require.ErrorIs(t, target.err, broker.ErrQueueClosed)
		require.Equal(t, 1, target.stored)
	})
}
