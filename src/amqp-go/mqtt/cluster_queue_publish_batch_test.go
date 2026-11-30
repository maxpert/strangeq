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
	q := &clusterQueuePublishQueue{
		requests: make(chan *clusterQueuePublishRequest, clusterQueuePublishPendingMessages),
		space:    make(chan struct{}), pendingCount: len(requests), pendingBytes: 11,
	}
	for _, req := range requests {
		q.requests <- req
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
		requests: make(chan *clusterQueuePublishRequest, clusterQueuePublishPendingMessages),
		space:    make(chan struct{}), pendingCount: clusterQueuePublishPendingMessages,
	}
	store.publish[queue] = q
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() {
		_, err := store.submitPublish(ctx, queue, &protocol.Message{Body: []byte("waiting")}, nil, false)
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
