package server

import (
	"bytes"
	"context"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/maxpert/amqp-go/internal/clusterqueue"
	"github.com/stretchr/testify/require"
	"golang.org/x/sync/semaphore"
)

// lanePages sweeps one lane of the custodian's dead letters, page by page,
// until the sweep wraps.
func (f *lendFixture) lanePages(t *testing.T, lane, lanes uint64, limit int) [][]uint64 {
	t.Helper()
	var pages [][]uint64
	var after, through uint64
	for {
		f.s.localClusterMachine.mu.Lock()
		encode, _, _ := f.s.machine.queues.CaptureDeadLetterLanePage(after, through, lane, lanes, limit)
		wire, err := encode()
		f.s.localClusterMachine.mu.Unlock()
		require.NoError(t, err)
		page, err := clusterqueue.DecodeDeadLetterPage(wire)
		require.NoError(t, err)
		if len(page.Entries) == 0 || page.Entries[0].ID <= after {
			return pages
		}
		var ids []uint64
		for _, entry := range page.Entries {
			ids = append(ids, entry.ID)
		}
		pages = append(pages, ids)
		after, through = page.Entries[len(page.Entries)-1].ID, page.Through
	}
}

// The lanes of a shard split its dead letters by ID: no two lanes share one,
// together they hold all of them, and a page holds no more than its limit.
func TestCaptureDeadLetterLanePagePartitions(t *testing.T) {
	const n, lanes, limit = 40, 4, 3
	_, f := newLendRig(t, lendOptions{}, refBodies(n, 1<<10))
	all := f.deadLetterIDs(t, f.s)
	require.Len(t, all, n)

	var union []uint64
	for lane := range uint64(lanes) {
		for _, page := range f.lanePages(t, lane, lanes, limit) {
			require.LessOrEqual(t, len(page), limit)
			for _, id := range page {
				require.Equal(t, lane, id%lanes, "dead letter %d is in lane %d", id, lane)
			}
			union = append(union, page...)
		}
	}
	slices.Sort(union)
	require.Equal(t, all, union, "the lanes hold every dead letter once")

	require.Equal(t, [][]uint64{all[:32], all[32:]}, f.lanePages(t, 0, 1, 32), "one lane is the whole shard")
	require.Equal(t, f.lanePages(t, 0, 1, 1000), f.lanePages(t, 0, 1, 32), "a page never holds more than its maximum")
	require.Len(t, f.lanePages(t, 0, 1, 0), n, "a page holds at least one dead letter")
}

// Lanes of one shard work at once, and each dead letter reaches its
// destination once.
func TestClusterDeadLetterLanesDeliverEachOnce(t *testing.T) {
	const n, lanes = 24, 4
	bodies := refBodies(n, 2<<10)
	b, f := newLendRig(t, lendOptions{}, bodies)
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	pages := make(chan struct{}, lanes)
	payload := semaphore.NewWeighted(clusterDeadLetterPayloadBudget)
	var workers sync.WaitGroup
	for lane := range uint64(lanes) {
		workers.Go(func() { b.runClusterDeadLetterLane(ctx, f, lendCustodian, lane, lanes, pages, payload) })
	}
	workers.Wait()
	require.NoError(t, ctx.Err(), "every lane finished")
	require.False(t, f.pending(f.s))
	require.EqualValues(t, n, readyOf(t, b, lendDLQ))
	got := consume(t, b, lendDLQ, n)
	slices.SortFunc(got, bytes.Compare)
	require.Equal(t, bodies, got)
}
