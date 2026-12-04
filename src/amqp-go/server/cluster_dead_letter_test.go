package server

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/maxpert/amqp-go/internal/clusterqueue"
	"github.com/maxpert/amqp-go/internal/clusterraft"
	"github.com/maxpert/amqp-go/protocol"
	"github.com/stretchr/testify/require"
	"golang.org/x/sync/semaphore"
)

type deadLetterWorkerFixture struct {
	localClusterMachine
	cancel             context.CancelFunc
	attempts           int
	lostReceipt        bool
	blockedExchange    string
	localUpdates       [][2]int
	lostSourceReceipt  bool
	commitSourceUpdate bool
	readErr            error
	encodedPages       int
	beforeSourceUpdate func([]clusterqueue.DeadLetterUpdate)
}

func (*deadLetterWorkerFixture) WorkShard(string) uint64 { return 2 }
func (*deadLetterWorkerFixture) LocalWorkShards(func(clusterraft.Machine) bool) []uint64 {
	return []uint64{1}
}

func (f *deadLetterWorkerFixture) ReadLocalWork(_ context.Context, _ uint64, capture func(clusterraft.Machine) (func() ([]byte, error), int, error)) ([]byte, error) {
	if f.readErr != nil {
		return nil, f.readErr
	}
	// A shard captures and encodes under its apply lock, so several workers
	// can read while others commit.
	f.localClusterMachine.mu.Lock()
	defer f.localClusterMachine.mu.Unlock()
	encode, _, err := capture(&f.machine)
	if err != nil {
		return nil, err
	}
	f.encodedPages++
	return encode()
}

func (f *deadLetterWorkerFixture) SubmitLocalWork(ctx context.Context, _ uint64, data []byte) ([]byte, error) {
	command, err := clusterqueue.DecodeCommand(data)
	if err != nil {
		return nil, err
	}
	var operations [2]int
	if command.DeadLetterUpdates != nil {
		if f.beforeSourceUpdate != nil {
			f.beforeSourceUpdate(*command.DeadLetterUpdates)
		}
		for _, update := range *command.DeadLetterUpdates {
			switch {
			case len(update.Plan) != 0:
				operations[0]++
			case update.Completed != "":
				operations[1]++
			}
		}
		f.localClusterMachine.mu.Lock()
		f.localUpdates = append(f.localUpdates, operations)
		f.localClusterMachine.mu.Unlock()
	}
	if operations[1] != 0 && f.lostSourceReceipt {
		f.lostSourceReceipt = false
		if f.commitSourceUpdate {
			if _, err := f.localClusterMachine.Submit(ctx, "", data); err != nil {
				return nil, err
			}
		}
		return nil, errors.New("source update became uncertain")
	}
	return f.localClusterMachine.Submit(ctx, "", data)
}

func (f *deadLetterWorkerFixture) Query(ctx context.Context, key string, data []byte) ([]byte, error) {
	if f.blockedExchange != "" && strings.HasSuffix(key, f.blockedExchange) {
		<-ctx.Done()
		return nil, ctx.Err()
	}
	return f.machine.Query(data)
}

func (f *deadLetterWorkerFixture) Submit(ctx context.Context, key string, data []byte) ([]byte, error) {
	if f.cancel != nil {
		f.attempts++
		f.cancel()
		return nil, ctx.Err()
	}
	reply, err := f.localClusterMachine.Submit(ctx, key, data)
	if f.lostReceipt && err == nil {
		f.lostReceipt = false
		return nil, errors.New("destination committed but its response was lost")
	}
	return reply, err
}

func TestClusterDeadLetterCancellationStopsWideFanout(t *testing.T) {
	const source, dlx = "source", "dlx"
	f := &deadLetterWorkerFixture{}
	b := NewClusterBroker(f)
	ctx := context.Background()
	_, err := b.DeclareQueue(source, true, false, false, map[string]interface{}{
		"x-dead-letter-exchange": dlx, "x-queue-type": "quorum", "x-dead-letter-strategy": "at-least-once", "x-overflow": "reject-publish",
	})
	require.NoError(t, err)
	require.NoError(t, b.DeclareExchange(dlx, "fanout", true, false, false, nil))
	for i := range 64 {
		name := fmt.Sprintf("destination-%02d", i)
		_, err := b.DeclareQueue(name, true, false, false, nil)
		require.NoError(t, err)
		require.NoError(t, b.BindQueue(name, dlx, "", nil))
	}
	require.NoError(t, b.PublishMessage("", source, &protocol.Message{Body: []byte("rejected")}))
	_, tag, _, err := b.GetMessageForGetOwned(source, false, "reader")
	require.NoError(t, err)
	t.Cleanup(func() { b.RequeueGetDeliveries("reader") })
	require.NoError(t, b.NackGetDelivery(tag, false))

	// The plan commits, then cancellation interrupts the first target.
	attempt, cancel := context.WithCancel(ctx)
	defer cancel()
	f.cancel = cancel
	_, progress := b.advanceClusterDeadLetter(attempt, f, 1, deadLetterCursor{})
	f.cancel = nil
	require.True(t, progress)
	require.Equal(t, 1, f.attempts)
	require.True(t, f.machine.queues.HasDeadLetters())
}

const deadLetterBatchSource, deadLetterBatchTarget = "source", "destination"

func stageDeadLetterPage(t *testing.T, count int) (*ClusterBroker, *deadLetterWorkerFixture) {
	t.Helper()
	const source, target = deadLetterBatchSource, deadLetterBatchTarget
	f := &deadLetterWorkerFixture{}
	b := NewClusterBroker(f)
	_, err := b.DeclareQueue(source, true, false, false, map[string]interface{}{
		"x-dead-letter-exchange": "", "x-dead-letter-routing-key": target,
		"x-queue-type": "quorum", "x-dead-letter-strategy": "at-least-once", "x-overflow": "reject-publish",
	})
	require.NoError(t, err)
	_, err = b.DeclareQueue(target, true, false, false, nil)
	require.NoError(t, err)
	t.Cleanup(func() { b.RequeueGetDeliveries("reader") })
	for i := range count {
		body := make([]byte, 64<<10)
		body[0] = byte(i)
		require.NoError(t, b.PublishMessage("", source, &protocol.Message{Body: body}))
		_, tag, _, err := b.GetMessageForGetOwned(source, false, "reader")
		require.NoError(t, err)
		require.NoError(t, b.NackGetDelivery(tag, false))
	}
	return b, f
}

func TestClusterDeadLetterTransfersPageInOnePass(t *testing.T) {
	const count = 8
	b, f := stageDeadLetterPage(t, count)
	cursor, progressed := b.advanceClusterDeadLetter(t.Context(), f, 1, deadLetterCursor{})
	require.True(t, progressed)
	require.Len(t, cursor.receipts, count)
	info, err := b.describe(t.Context(), deadLetterBatchTarget)
	require.NoError(t, err)
	require.EqualValues(t, count, info.Ready)
	_, progressed = b.advanceClusterDeadLetter(t.Context(), f, 1, cursor)
	require.True(t, progressed)
	require.False(t, f.machine.queues.HasDeadLetters())
}

func TestClusterDeadLetterOversizedPageWaitsForPayloadReservation(t *testing.T) {
	b, f := stageDeadLetterPage(t, 0)
	body := make([]byte, clusterqueue.DeadLetterPageBytes+1)
	require.NoError(t, b.PublishMessage("", deadLetterBatchSource, &protocol.Message{Body: body}))
	_, tag, _, err := b.GetMessageForGetOwned(deadLetterBatchSource, false, "reader")
	require.NoError(t, err)
	require.NoError(t, b.NackGetDelivery(tag, false))

	cursor, progress := b.advanceClusterDeadLetter(t.Context(), f, 1, deadLetterCursor{})
	require.False(t, progress)
	require.Greater(t, cursor.pageBytes, clusterqueue.DeadLetterPageBytes)
	require.Zero(t, cursor.after, "a reservation retry must not advance the sweep")
	require.Zero(t, f.encodedPages, "unreserved payload must not be read or encoded")
	require.Empty(t, f.localUpdates, "unreserved payload must not commit a destination plan")
	info, err := b.describe(t.Context(), deadLetterBatchTarget)
	require.NoError(t, err)
	require.Zero(t, info.Ready)
	require.True(t, f.machine.queues.HasDeadLetters())

	cursor, progress = b.advanceClusterDeadLetter(t.Context(), f, 1, cursor)
	require.True(t, progress)
	require.Equal(t, 1, f.encodedPages)
	require.Len(t, cursor.receipts, 1)
	require.Zero(t, cursor.pageBytes, "the larger reservation belongs only to this attempt")
	info, err = b.describe(t.Context(), deadLetterBatchTarget)
	require.NoError(t, err)
	require.EqualValues(t, 1, info.Ready)
	cursor, progress = b.advanceClusterDeadLetter(t.Context(), f, 1, cursor)
	require.False(t, progress)
	require.Greater(t, cursor.pageBytes, clusterqueue.DeadLetterPageBytes)
	_, progress = b.advanceClusterDeadLetter(t.Context(), f, 1, cursor)
	require.True(t, progress)
	require.False(t, f.machine.queues.HasDeadLetters())
}

func TestClusterDeadLetterPayloadWaitCancelsWithoutCapturing(t *testing.T) {
	b, f := stageDeadLetterPage(t, 1)
	pages := make(chan struct{}, 1)
	payload := semaphore.NewWeighted(clusterDeadLetterPayloadBudget)
	require.NoError(t, payload.Acquire(t.Context(), clusterDeadLetterPayloadBudget))
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	done := make(chan struct{})
	go func() {
		defer close(done)
		b.runClusterDeadLetterShard(ctx, f, 1, pages, payload)
	}()
	// Reaching the page gate establishes that the worker is attempting
	// admission while the entire payload budget is held elsewhere.
	require.Eventually(t, func() bool { return len(pages) == 1 }, time.Second, time.Millisecond)
	cancel()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("worker did not cancel its payload reservation")
	}
	require.Empty(t, pages)
	require.Zero(t, f.encodedPages)
	require.Empty(t, f.localUpdates)
	payload.Release(clusterDeadLetterPayloadBudget)
	require.True(t, payload.TryAcquire(clusterDeadLetterPayloadBudget), "cancellation must not leak payload permits")
	payload.Release(clusterDeadLetterPayloadBudget)
}

func TestClusterDeadLetterRetriesAnAmbiguousTargetBatch(t *testing.T) {
	const count = 8
	b, f := stageDeadLetterPage(t, count)
	f.lostReceipt = true
	cursor, progress := b.advanceClusterDeadLetter(t.Context(), f, 1, deadLetterCursor{})
	require.True(t, progress, "the plan was committed")
	target, err := b.describe(t.Context(), deadLetterBatchTarget)
	require.NoError(t, err)
	require.EqualValues(t, count, target.Ready)
	require.True(t, f.machine.queues.HasDeadLetters(), "uncertain batches must retain the source")
	cursor, progress = b.advanceClusterDeadLetter(t.Context(), f, 1, cursor)
	require.True(t, progress)
	require.Len(t, cursor.receipts, count)
	_, progress = b.advanceClusterDeadLetter(t.Context(), f, 1, cursor)
	require.True(t, progress)
	require.False(t, f.machine.queues.HasDeadLetters())
	target, err = b.describe(t.Context(), deadLetterBatchTarget)
	require.NoError(t, err)
	require.EqualValues(t, count, target.Ready, "a resent cross-shard copy names its source, so it stores once")
}

func TestClusterDeadLetterBlockedExchangeDoesNotStallPage(t *testing.T) {
	for _, blockedFirst := range []bool{true, false} {
		t.Run(fmt.Sprint(blockedFirst), func(t *testing.T) {
			f := &deadLetterWorkerFixture{blockedExchange: "blocked"}
			b := NewClusterBroker(f)
			target := "available"
			_, err := b.DeclareQueue(target, true, false, false, nil)
			require.NoError(t, err)
			t.Cleanup(func() { b.RequeueGetDeliveries("reader") })
			for i, blocked := range []bool{blockedFirst, !blockedFirst} {
				exchange := ""
				if blocked {
					exchange = f.blockedExchange
				}
				queue := fmt.Sprintf("source-%d", i)
				_, err := b.DeclareQueue(queue, true, false, false, map[string]interface{}{
					"x-dead-letter-exchange": exchange, "x-dead-letter-routing-key": target,
					"x-queue-type": "quorum", "x-dead-letter-strategy": "at-least-once", "x-overflow": "reject-publish",
				})
				require.NoError(t, err)
				require.NoError(t, b.PublishMessage("", queue, &protocol.Message{Body: []byte(queue)}))
				_, tag, _, err := b.GetMessageForGetOwned(queue, false, "reader")
				require.NoError(t, err)
				require.NoError(t, b.NackGetDelivery(tag, false))
			}
			page, cancel := context.WithTimeout(t.Context(), time.Second)
			defer cancel()
			_, progress := b.advanceClusterDeadLetter(page, f, 1, deadLetterCursor{})
			require.True(t, progress)
			info, err := b.describe(t.Context(), target)
			require.NoError(t, err)
			require.EqualValues(t, 1, info.Ready)
			require.True(t, f.machine.queues.HasDeadLetters(), "blocked transfer must remain pending")
		})
	}
}

func TestClusterDeadLetterCoalescesSourceReceiptsAndPlans(t *testing.T) {
	b, f := stageDeadLetterPage(t, 40)
	cursor, progress := b.advanceClusterDeadLetter(t.Context(), f, 1, deadLetterCursor{})
	require.True(t, progress)
	firstCount := len(cursor.receipts)
	require.Greater(t, firstCount, 1)
	require.Less(t, firstCount, 40)
	cursor, progress = b.advanceClusterDeadLetter(t.Context(), f, 1, cursor)
	require.True(t, progress)
	require.Len(t, cursor.receipts, 40-firstCount)
	require.Equal(t, [][2]int{{firstCount, 0}, {40 - firstCount, firstCount}}, f.localUpdates)
	_, progress = b.advanceClusterDeadLetter(t.Context(), f, 1, cursor)
	require.True(t, progress)
	require.False(t, f.machine.queues.HasDeadLetters())
}

func TestClusterDeadLetterRetriesSourceProgressWithoutRepublishing(t *testing.T) {
	for _, committed := range []bool{false, true} {
		t.Run(fmt.Sprintf("committed=%t", committed), func(t *testing.T) {
			const count = 8
			b, f := stageDeadLetterPage(t, count)
			cursor, progress := b.advanceClusterDeadLetter(t.Context(), f, 1, deadLetterCursor{})
			require.True(t, progress)
			f.lostSourceReceipt = true
			f.commitSourceUpdate = committed
			cursor, progress = b.advanceClusterDeadLetter(t.Context(), f, 1, cursor)
			require.False(t, progress)
			require.Len(t, cursor.receipts, count)
			require.Equal(t, !committed, f.machine.queues.HasDeadLetters())
			cursor, progress = b.advanceClusterDeadLetter(t.Context(), f, 1, cursor)
			require.True(t, progress)
			require.Empty(t, cursor.receipts)
			require.False(t, f.machine.queues.HasDeadLetters())
			info, err := b.describe(t.Context(), deadLetterBatchTarget)
			require.NoError(t, err)
			require.EqualValues(t, count, info.Ready)
		})
	}
}

func TestClusterDeadLetterWorkerDropsVolatileReceiptsAfterLeadershipLoss(t *testing.T) {
	for _, cause := range []error{clusterraft.ErrNotLeader, clusterraft.ErrLeadershipLost, clusterraft.ErrStopped} {
		t.Run(cause.Error(), func(t *testing.T) {
			b, f := stageDeadLetterPage(t, 2)
			cursor, progress := b.advanceClusterDeadLetter(t.Context(), f, 1, deadLetterCursor{})
			require.True(t, progress)
			require.Len(t, cursor.receipts, 2)
			f.readErr = cause
			cursor, progress = b.advanceClusterDeadLetter(t.Context(), f, 1, cursor)
			require.False(t, progress)
			require.Equal(t, deadLetterCursor{}, cursor)
			require.Len(t, f.localUpdates, 1, "a follower must not retry source progress")
			require.True(t, f.machine.queues.HasDeadLetters(), "the replicated source retains ownership")
		})
	}
}

func TestClusterDeadLetterAuthorizationAloneDoesNotReportProgress(t *testing.T) {
	b, f := stageDeadLetterPage(t, 2)
	_, err := b.DeleteQueue(deadLetterBatchTarget, false, false)
	require.NoError(t, err)
	cursor, progress := b.advanceClusterDeadLetter(t.Context(), f, 1, deadLetterCursor{})
	require.True(t, progress, "the plan was installed")
	require.Empty(t, cursor.receipts)
	_, progress = b.advanceClusterDeadLetter(t.Context(), f, 1, cursor)
	require.False(t, progress, "an unavailable destination needs retry backoff")
	require.True(t, f.machine.queues.HasDeadLetters())
}

func TestClusterDeadLetterAuthorizationRejectsStaleCapturedPlan(t *testing.T) {
	const count = 2
	b, f := stageDeadLetterPage(t, count)
	f.lostReceipt = true
	cursor, progress := b.advanceClusterDeadLetter(t.Context(), f, 1, deadLetterCursor{})
	require.True(t, progress)
	require.Empty(t, cursor.receipts)
	f.beforeSourceUpdate = func(updates []clusterqueue.DeadLetterUpdate) {
		require.Len(t, updates, count)
		completed := make([]clusterqueue.DeadLetterUpdate, count)
		for i, update := range updates {
			require.Equal(t, deadLetterBatchTarget, update.Authorize)
			completed[i] = clusterqueue.DeadLetterUpdate{ID: update.ID, Completed: update.Authorize}
		}
		command, err := clusterqueue.EncodeDeadLetterUpdates(completed)
		require.NoError(t, err)
		f.machine.Apply(command)
	}
	_, progress = b.advanceClusterDeadLetter(t.Context(), f, 1, cursor)
	require.False(t, progress, "a stale local capture cannot authorize a send")
	info, err := b.describe(t.Context(), deadLetterBatchTarget)
	require.NoError(t, err)
	require.EqualValues(t, count, info.Ready)
}

func TestClusterDeadLetterDestinationGroupingPreservesLimitsAndOrder(t *testing.T) {
	worker := &deadLetterWorkerFixture{}
	a := clusterTarget{Queue: "a", Incarnation: 1}
	b := clusterTarget{Queue: "b", Incarnation: 1}
	b2 := clusterTarget{Queue: "b", Incarnation: 2}
	// Two records fit exactly; an interleaved third must start a new
	// batch for its destination without resetting another target's total.
	headerBytes := (clusterqueue.DeadLetterPublishRecord{}).WireBytes()
	record := clusterqueue.PublishRecord{Body: make([]byte, clusterqueue.MaxDeadLetterPublishBatchBytes/2-headerBytes)}
	candidates := []deadLetterCandidate{
		{id: 1, planIndex: 0, target: a, record: record},
		{id: 2, planIndex: 1, target: b, record: record},
		{id: 3, planIndex: 2, target: a, record: record},
		{id: 4, planIndex: 3, target: b2, record: record},
		{id: 5, planIndex: 4, target: a, record: record},
		{id: 6, planIndex: 5, target: b, record: record}, // not authorized
	}
	for _, shard := range []uint64{1, 2} {
		batches := groupClusterDeadLetterDestinations(candidates, 0b11111, worker, shard)
		require.Len(t, batches, 4)
		for i, want := range []struct {
			target clusterTarget
			ids    []uint64
		}{{a, []uint64{1, 3}}, {b, []uint64{2}}, {b2, []uint64{4}}, {a, []uint64{5}}} {
			batch := batches[i]
			require.Equal(t, want.target, batch.target)
			require.Equal(t, want.ids, batch.ids)
			require.Len(t, batch.moves, len(want.ids))
			bytes := 0
			for j, move := range batch.moves {
				bytes += move.WireBytes()
				wantMove := uint64(0)
				if shard == worker.WorkShard(batch.target.Queue) {
					wantMove = want.ids[j]
				}
				require.Equal(t, wantMove, move.Move)
			}
			require.LessOrEqual(t, bytes, clusterqueue.MaxDeadLetterPublishBatchBytes)
		}
	}

	candidates = make([]deadLetterCandidate, clusterqueue.MaxDeadLetterPublishBatchMessages+1)
	for i := range candidates {
		candidates[i] = deadLetterCandidate{id: uint64(i + 1), target: a}
	}
	batches := groupClusterDeadLetterDestinations(candidates, 1, worker, 1)
	require.Len(t, batches, 2)
	require.Len(t, batches[0].moves, clusterqueue.MaxDeadLetterPublishBatchMessages)
	require.Equal(t, []uint64{uint64(len(candidates))}, batches[1].ids)
}

// projectedDeadLetterFixture is a dead-letter worker node that also runs a replica of the
// exchanges' shard and publishes it to the node's exchange projection.
type projectedDeadLetterFixture struct {
	*deadLetterWorkerFixture
	views *ExchangeProjection
}

func (f *projectedDeadLetterFixture) LocalReplica(string) (shard uint64, hosted, running bool) {
	return 1, true, true
}

func (f *projectedDeadLetterFixture) ShardViews() any { return f.views }

// A dead letter routes on the node's applied copy of its exchange, as RabbitMQ's
// dead-letter worker routes on its node's projection. Here the exchange's fenced read
// never answers within any deadline, which is what a fenced read slower than the lookup
// deadline is to the worker: before routing used the local copy, every round planned
// nothing, and the dead letter stayed pending while publishes kept routing.
func TestClusterDeadLetterRoutesOnTheLocalExchangeCopy(t *testing.T) {
	const source, dlq, dlx = "source", "dlq", "dlx"
	f := &projectedDeadLetterFixture{deadLetterWorkerFixture: &deadLetterWorkerFixture{}, views: NewExchangeProjection()}
	f.views.Attach(1, &f.machine)
	b := NewClusterBroker(f)
	require.NoError(t, b.DeclareExchange(dlx, "direct", true, false, false, nil))
	_, err := b.DeclareQueue(dlq, true, false, false, nil)
	require.NoError(t, err)
	require.NoError(t, b.BindQueue(dlq, dlx, "dead", nil))
	_, err = b.DeclareQueue(source, true, false, false, map[string]interface{}{
		"x-dead-letter-exchange": dlx, "x-dead-letter-routing-key": "dead",
		"x-queue-type": "quorum", "x-dead-letter-strategy": "at-least-once", "x-overflow": "reject-publish",
	})
	require.NoError(t, err)
	t.Cleanup(func() { b.RequeueGetDeliveries("reader") })
	require.NoError(t, b.PublishMessage("", source, &protocol.Message{Body: []byte("rejected")}))
	_, tag, _, err := b.GetMessageForGetOwned(source, false, "reader")
	require.NoError(t, err)
	require.NoError(t, b.NackGetDelivery(tag, false))
	require.True(t, f.machine.queues.HasDeadLetters())

	f.blockedExchange = dlx
	var cursor deadLetterCursor
	for round := 0; round < 3 && f.machine.queues.HasDeadLetters(); round++ {
		cursor, _ = b.advanceClusterDeadLetter(t.Context(), f, 1, cursor)
	}
	info, err := b.describe(t.Context(), dlq)
	require.NoError(t, err)
	require.EqualValues(t, 1, info.Ready, "the dead letter reached its DLQ without a fenced exchange read")
	require.False(t, f.machine.queues.HasDeadLetters(), "the source settled the dead letter")
}

// A route read that fails says nothing about the route. Here the dead-letter
// exchange routes to dlq-direct and, through the exchange "hop", to dlq-hop, and
// the read of hop answers only after the rounds stop waiting for it. Routing on
// the part that answered would plan the dead letter for dlq-direct alone, copy
// it there and settle it, and dlq-hop would never get it. The entry must
// instead wait, unplanned, until every read on its route answers. An unknown
// route is not an empty one, so an at-most-once dead letter is not dropped
// for it either.
func TestClusterDeadLetterFailedRouteReadPlansNothing(t *testing.T) {
	t.Run("at-least-once", func(t *testing.T) { testFailedRouteReadPlansNothing(t, sourceArgs(false)) })
	t.Run("at-most-once", func(t *testing.T) { testFailedRouteReadPlansNothing(t, sourceArgs(true)) })
}

func testFailedRouteReadPlansNothing(t *testing.T, sourceArguments map[string]interface{}) {
	const source, dlx, hop = "source", "dlx", "hop"
	f := newSlowCommitFixture(false, false)
	b := NewClusterBroker(f)
	require.NoError(t, b.DeclareExchange(dlx, "direct", true, false, false, nil))
	require.NoError(t, b.DeclareExchange(hop, "direct", true, false, false, nil))
	for _, q := range []string{"dlq-direct", "dlq-hop"} {
		_, err := b.DeclareQueue(q, true, false, false, nil)
		require.NoError(t, err)
	}
	require.NoError(t, b.BindQueue("dlq-direct", dlx, "dead", nil))
	require.NoError(t, b.BindExchange(hop, dlx, "dead", nil))
	require.NoError(t, b.BindQueue("dlq-hop", hop, "dead", nil))
	_, err := b.DeclareQueue(source, true, false, false, sourceArguments)
	require.NoError(t, err)
	t.Cleanup(func() { b.RequeueGetDeliveries("reader") })
	require.NoError(t, b.PublishMessage("", source, &protocol.Message{Body: []byte("rejected")}))
	_, tag, _, err := b.GetMessageForGetOwned(source, false, "reader")
	require.NoError(t, err)
	require.NoError(t, b.NackGetDelivery(tag, false))

	f.fenced = hop
	var cursor deadLetterCursor
	for range 3 {
		cursor, _ = b.advanceClusterDeadLetter(t.Context(), f, 1, cursor)
	}
	for _, q := range []string{"dlq-direct", "dlq-hop"} {
		info, err := b.describe(t.Context(), q)
		require.NoError(t, err)
		require.Zero(t, info.Ready, "%s got a dead letter routed on a partial route", q)
	}
	require.True(t, f.machine.queues.HasDeadLetters(), "the dead letter stays pending")
	require.Zero(t, b.DeadLetterDrops(), "an unknown route drops nothing")
	for _, operations := range f.localUpdates {
		require.Zero(t, operations[0], "no plan is committed while a route read fails")
	}

	select {
	case <-f.waiting:
		close(f.release)
	case <-time.After(10 * time.Second):
		t.Fatal("no read of hop is in flight")
	}
	// A round sends an entry to one destination, so two destinations and their
	// receipts take a few rounds.
	for round := 0; round < 10 && f.machine.queues.HasDeadLetters(); round++ {
		cursor, _ = b.advanceClusterDeadLetter(t.Context(), f, 1, cursor)
	}
	require.False(t, f.machine.queues.HasDeadLetters(), "once the read answers, the dead letter moves")
	for _, q := range []string{"dlq-direct", "dlq-hop"} {
		info, err := b.describe(t.Context(), q)
		require.NoError(t, err)
		require.EqualValues(t, 1, info.Ready, "%s got its dead letter", q)
	}
}

// slowCommitFixture holds the source's dead-letter updates (source), the
// destination's dead-letter copies (target) or the fenced read of one exchange
// (fenced) longer than any deadline their caller sets. A caller with a deadline sees it expire, and the command still
// commits afterwards, as a slow Raft commit does. A caller without one waits
// until the test releases the command.
type slowCommitFixture struct {
	*deadLetterWorkerFixture
	source, target bool
	fenced         string
	waiting        chan struct{}
	release        chan struct{}
}

func newSlowCommitFixture(source, target bool) *slowCommitFixture {
	return &slowCommitFixture{deadLetterWorkerFixture: &deadLetterWorkerFixture{}, source: source, target: target,
		waiting: make(chan struct{}, 1), release: make(chan struct{})}
}

// hold blocks one command and reports whether its caller's deadline ran out.
func (f *slowCommitFixture) hold(ctx context.Context) bool {
	if _, bounded := ctx.Deadline(); bounded {
		<-ctx.Done()
		return true
	}
	select {
	case f.waiting <- struct{}{}:
	default:
	}
	select {
	case <-f.release:
	case <-ctx.Done():
	}
	return ctx.Err() != nil
}

func (f *slowCommitFixture) SubmitLocalWork(ctx context.Context, shard uint64, data []byte) ([]byte, error) {
	command, err := clusterqueue.DecodeCommand(data)
	if err != nil || !f.source || command.DeadLetterUpdates == nil {
		return f.deadLetterWorkerFixture.SubmitLocalWork(ctx, shard, data)
	}
	late := f.hold(ctx)
	reply, err := f.deadLetterWorkerFixture.SubmitLocalWork(context.WithoutCancel(ctx), shard, data)
	if late {
		return nil, ctx.Err()
	}
	return reply, err
}

func (f *slowCommitFixture) Query(ctx context.Context, key string, data []byte) ([]byte, error) {
	if f.fenced == "" || key != exchangeShardKey(f.fenced) {
		return f.deadLetterWorkerFixture.Query(ctx, key, data)
	}
	late := f.hold(ctx)
	reply, err := f.deadLetterWorkerFixture.Query(context.WithoutCancel(ctx), key, data)
	if late {
		return nil, ctx.Err()
	}
	return reply, err
}

func (f *slowCommitFixture) Submit(ctx context.Context, key string, data []byte) ([]byte, error) {
	command, err := clusterqueue.DecodeCommand(data)
	if err != nil || !f.target || command.Kind != clusterqueue.PublishDeadLetter && command.Kind != clusterqueue.PublishDeadLetterBatch {
		return f.deadLetterWorkerFixture.Submit(ctx, key, data)
	}
	late := f.hold(ctx)
	reply, err := f.deadLetterWorkerFixture.Submit(context.WithoutCancel(ctx), key, data)
	if late {
		return nil, ctx.Err()
	}
	return reply, err
}

// A round waits for its commits however long they take. Before, the source's
// plan had 500 ms and the destination's copy 750 ms: a commit slower than that
// landed after its round had given up, every round ended the same way, and the
// dead letter never settled while its source shard kept committing.
func TestClusterDeadLetterSlowCommitsStillSettle(t *testing.T) {
	for _, slow := range []string{"source", "target"} {
		t.Run(slow, func(t *testing.T) {
			const count = 4
			f := newSlowCommitFixture(slow == "source", slow == "target")
			b := NewClusterBroker(f)
			_, err := b.DeclareQueue(deadLetterBatchSource, true, false, false, map[string]interface{}{
				"x-dead-letter-exchange": "", "x-dead-letter-routing-key": deadLetterBatchTarget,
				"x-queue-type": "quorum", "x-dead-letter-strategy": "at-least-once", "x-overflow": "reject-publish",
			})
			require.NoError(t, err)
			_, err = b.DeclareQueue(deadLetterBatchTarget, true, false, false, nil)
			require.NoError(t, err)
			t.Cleanup(func() { b.RequeueGetDeliveries("reader") })
			for i := range count {
				require.NoError(t, b.PublishMessage("", deadLetterBatchSource, &protocol.Message{Body: []byte{byte(i)}}))
				_, tag, _, err := b.GetMessageForGetOwned(deadLetterBatchSource, false, "reader")
				require.NoError(t, err)
				require.NoError(t, b.NackGetDelivery(tag, false))
			}

			finished := make(chan struct{})
			go func() {
				defer close(finished)
				var cursor deadLetterCursor
				for round := 0; round < 6 && f.machine.queues.HasDeadLetters(); round++ {
					cursor, _ = b.advanceClusterDeadLetter(t.Context(), f, 1, cursor)
				}
			}()
			select {
			case <-f.waiting:
				// The commit is in flight and its round is waiting for it.
				close(f.release)
			case <-finished:
			}
			select {
			case <-finished:
			case <-time.After(30 * time.Second):
				t.Fatal("the worker rounds never finished")
			}
			require.False(t, f.machine.queues.HasDeadLetters(), "every dead letter settled")
			info, err := b.describe(t.Context(), deadLetterBatchTarget)
			require.NoError(t, err)
			require.EqualValues(t, count, info.Ready, "each dead letter is stored once")
		})
	}
}

// The fenced read of a dead-letter exchange that this node holds no copy of
// is slower than any wait a round gives it. Before, each round cut its read off
// at 125 ms and started over, so the dead letter never routed. Now the read
// goes on and a later round takes its answer.
func TestClusterDeadLetterSlowFencedReadStillRoutes(t *testing.T) {
	const source, dlq, dlx = "source", "dlq", "dlx"
	f := newSlowCommitFixture(false, false)
	b := NewClusterBroker(f)
	require.NoError(t, b.DeclareExchange(dlx, "direct", true, false, false, nil))
	_, err := b.DeclareQueue(dlq, true, false, false, nil)
	require.NoError(t, err)
	require.NoError(t, b.BindQueue(dlq, dlx, "dead", nil))
	_, err = b.DeclareQueue(source, true, false, false, map[string]interface{}{
		"x-dead-letter-exchange": dlx, "x-dead-letter-routing-key": "dead",
		"x-queue-type": "quorum", "x-dead-letter-strategy": "at-least-once", "x-overflow": "reject-publish",
	})
	require.NoError(t, err)
	t.Cleanup(func() { b.RequeueGetDeliveries("reader") })
	require.NoError(t, b.PublishMessage("", source, &protocol.Message{Body: []byte("rejected")}))
	_, tag, _, err := b.GetMessageForGetOwned(source, false, "reader")
	require.NoError(t, err)
	require.NoError(t, b.NackGetDelivery(tag, false))

	f.fenced = dlx
	var cursor deadLetterCursor
	cursor, _ = b.advanceClusterDeadLetter(t.Context(), f, 1, cursor)
	require.True(t, f.machine.queues.HasDeadLetters(), "the first round stops waiting for the read")
	select {
	case <-f.waiting:
		close(f.release)
	case <-time.After(10 * time.Second):
		t.Fatal("no fenced read is still in flight after its round")
	}
	for round := 0; round < 6 && f.machine.queues.HasDeadLetters(); round++ {
		cursor, _ = b.advanceClusterDeadLetter(t.Context(), f, 1, cursor)
	}
	require.False(t, f.machine.queues.HasDeadLetters(), "a later round routed it on the read's answer")
	info, err := b.describe(t.Context(), dlq)
	require.NoError(t, err)
	require.EqualValues(t, 1, info.Ready)
}
