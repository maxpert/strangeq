package mqtt

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	"github.com/maxpert/amqp-go/internal/cluster"
	"github.com/maxpert/amqp-go/internal/clusterqueue"
	"github.com/maxpert/amqp-go/internal/clusterraft"
	"github.com/maxpert/amqp-go/protocol"
	"github.com/maxpert/amqp-go/server"
	"github.com/stretchr/testify/require"
)

type gatedQueuePublishSubmitter struct {
	node        *cluster.Node
	started     chan struct{}
	release     chan struct{}
	batches     atomic.Int32
	settlements atomic.Int32
	holdSingles bool
}

func (s *gatedQueuePublishSubmitter) Submit(ctx context.Context, key string, wire []byte) ([]byte, error) {
	command, err := clusterqueue.DecodeCommand(wire)
	if err == nil && (command.Kind == clusterqueue.AckMessage || command.Kind == clusterqueue.SettleBatch && command.Settlement == clusterqueue.AckMessage) {
		s.settlements.Add(1)
	}
	if err == nil && (command.Kind == clusterqueue.PublishBatch || s.holdSingles && command.Kind == clusterqueue.PublishMessage) {
		if command.Kind == clusterqueue.PublishBatch {
			s.batches.Add(1)
		}
		select {
		case s.started <- struct{}{}:
		default:
		}
		select {
		case <-s.release:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	return s.node.Submit(ctx, key, wire)
}

func TestClusterQueuePublishBatchDoesNotReturnBeforeDurableSubmit(t *testing.T) {
	const queue = "\x00mqtt.publish-barrier"
	node, err := cluster.OpenLocal(cluster.Config{
		Directory: t.TempDir(), Shards: 1, ProcessDurability: true,
		NewMachine: func(uint64) clusterraft.Machine { return server.NewClusterHotPayloadMachine(nil) },
	})
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, node.Close()) })
	submitter := &gatedQueuePublishSubmitter{
		node: node, started: make(chan struct{}, 1), release: make(chan struct{}),
	}
	store := NewClusterQueueStore(server.NewClusterBroker(submitter))
	require.NoError(t, store.EnsureQueue(t.Context(), queue, nil))

	requests := []*clusterQueuePublishRequest{
		{message: &protocol.Message{Body: []byte("first"), Mandatory: true}, bytes: 5, result: make(chan error, 1)},
		{message: &protocol.Message{Body: []byte("second"), Mandatory: true}, bytes: 6, result: make(chan error, 1)},
	}
	q := &clusterQueuePublishQueue{}
	for _, req := range requests {
		q.stage(req)
	}
	store.publish[queue] = q
	go store.runPublishQueue(queue, q)

	select {
	case <-submitter.started:
	case <-time.After(time.Second):
		t.Fatal("batch submission did not start")
	}
	for _, req := range requests {
		select {
		case err := <-req.result:
			t.Fatalf("caller returned before durable submission completed: %v", err)
		default:
		}
	}
	close(submitter.release)
	for _, req := range requests {
		select {
		case err := <-req.result:
			require.NoError(t, err)
		case <-time.After(time.Second):
			t.Fatal("caller did not receive its durable result")
		}
	}
	require.EqualValues(t, 1, submitter.batches.Load())
}

func TestClusterQueuePublishAdmissionCancellationWinsSpaceWake(t *testing.T) {
	const queue = "bounded"
	store := &ClusterQueueStore{publish: make(map[string]*clusterQueuePublishQueue)}
	q := &clusterQueuePublishQueue{
		space: make(chan struct{}), pendingCount: clusterQueuePublishPendingMessages,
	}
	store.publish[queue] = q
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() {
		_, err := store.submitPublish(ctx, queue, &protocol.Message{Body: []byte("waiting")}, nil, nil, nil)
		done <- err
	}()

	// Cancellation and a capacity wake may become selectable together. The
	// admission loop must recheck cancellation before reserving the free slot.
	time.Sleep(10 * time.Millisecond)
	cancel()
	store.publishMu.Lock()
	q.pendingCount--
	close(q.space)
	q.space = make(chan struct{})
	store.publishMu.Unlock()
	require.ErrorIs(t, <-done, context.Canceled)
	store.publishMu.Lock()
	require.Equal(t, clusterQueuePublishPendingMessages-1, q.pendingCount)
	store.publishMu.Unlock()
}

func TestClusterQueueStagesNextBatchDuringCommit(t *testing.T) {
	const queue = "\x00mqtt.publish-overlap"
	node, err := cluster.OpenLocal(cluster.Config{
		Directory: t.TempDir(), Shards: 1,
		NewMachine: func(uint64) clusterraft.Machine { return server.NewClusterHotPayloadMachine(nil) },
	})
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, node.Close()) })
	submitter := &gatedQueuePublishSubmitter{
		node: node, started: make(chan struct{}, 1), release: make(chan struct{}), holdSingles: true,
	}
	t.Cleanup(func() { close(submitter.release) })
	store := NewClusterQueueStore(server.NewClusterBroker(submitter))
	require.NoError(t, store.EnsureQueue(t.Context(), queue, nil))

	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	submit := func(body string) <-chan error {
		result, err := store.submitPublish(ctx, queue, &protocol.Message{Body: []byte(body), Mandatory: true}, nil, nil, nil)
		require.NoError(t, err)
		return result
	}
	waitForSubmit := func() {
		t.Helper()
		select {
		case <-submitter.started:
		case <-ctx.Done():
			t.Fatal("publish submission did not start")
		}
	}
	release := func() {
		t.Helper()
		select {
		case submitter.release <- struct{}{}:
		case <-ctx.Done():
			t.Fatal("publish submission was not waiting")
		}
	}
	checkPending := func(results ...<-chan error) {
		t.Helper()
		for _, result := range results {
			select {
			case err := <-result:
				t.Fatalf("publish returned before its durable submission completed: %v", err)
			default:
			}
		}
	}
	await := func(result <-chan error) {
		t.Helper()
		select {
		case err := <-result:
			require.NoError(t, err)
		case <-ctx.Done():
			t.Fatal("publish result did not arrive")
		}
	}

	first := submit("first")
	waitForSubmit()
	second, third := submit("second"), submit("third")
	store.publishMu.Lock()
	q := store.publish[queue]
	queuedBatches, pending := len(q.batches), q.pendingCount
	bodies := make([]string, 0, 2)
	for _, batch := range q.batches {
		for _, msg := range batch.messages[:batch.count] {
			bodies = append(bodies, string(msg.Body))
		}
	}
	store.publishMu.Unlock()
	require.Equal(t, 3, pending, "admission includes the publishing batch")
	require.Equal(t, 1, queuedBatches)
	require.Equal(t, []string{"second", "third"}, bodies)
	checkPending(first, second, third)

	release()
	await(first)
	waitForSubmit()
	checkPending(second, third)
	release()
	await(second)
	await(third)
	require.EqualValues(t, 1, submitter.batches.Load())
}

// publishEntrySubmitter records when each single publish reaches the broker.
type publishEntrySubmitter struct {
	node    *cluster.Node
	entered chan time.Time
}

func (s *publishEntrySubmitter) Submit(ctx context.Context, key string, wire []byte) ([]byte, error) {
	if command, err := clusterqueue.DecodeCommand(wire); err == nil && command.Kind == clusterqueue.PublishMessage {
		s.entered <- time.Now()
	}
	return s.node.Submit(ctx, key, wire)
}

// Messages gather only while a commit is in flight: an idle queue issues an
// isolated publish at once. The replaced 150 us gather timer put a floor
// under admission-to-submit for every isolated publish, so a single trial
// under it disproves a timer, and the best of several absorbs scheduler noise.
func TestClusterQueueIdlePublishIssuesWithoutGatherDelay(t *testing.T) {
	const queue = "\x00mqtt.publish-idle"
	const formerGatherWindow = 150 * time.Microsecond
	node, err := cluster.OpenLocal(cluster.Config{
		Directory: t.TempDir(), Shards: 1,
		NewMachine: func(uint64) clusterraft.Machine { return server.NewClusterHotPayloadMachine(nil) },
	})
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, node.Close()) })
	submitter := &publishEntrySubmitter{node: node, entered: make(chan time.Time, 1)}
	store := NewClusterQueueStore(server.NewClusterBroker(submitter))
	require.NoError(t, store.EnsureQueue(t.Context(), queue, nil))

	best := time.Hour
	for trial := 0; trial < 50 && best >= formerGatherWindow; trial++ {
		start := time.Now()
		result, err := store.submitPublish(t.Context(), queue, &protocol.Message{Body: []byte("idle"), Mandatory: true}, nil, nil, nil)
		require.NoError(t, err)
		best = min(best, (<-submitter.entered).Sub(start))
		require.NoError(t, <-result)
	}
	require.Less(t, best, formerGatherWindow, "an idle queue must not hold an isolated publish for a gather window")
}
