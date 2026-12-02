package server

import (
	"context"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/maxpert/amqp-go/internal/clusterqueue"
	"github.com/maxpert/amqp-go/protocol"
	"github.com/stretchr/testify/require"
)

func TestExpiredManualGetLeaseRemovesCachedSessionAndTags(t *testing.T) {
	const queue = "expired-get-lease"
	b, _, _ := newClusterGetBatchBroker(t, queue, "message")
	messages, _, err := b.GetMessagesForGet(t.Context(), queue, 1, clusterqueue.MaxClaimBatchBytes)
	require.NoError(t, err)
	require.Len(t, messages, 1)
	tag := messages[0].DeliveryTag
	key := clusterGetKey{Queue: queue}

	b.mu.Lock()
	session := b.gets[key]
	b.mu.Unlock()
	require.NotNil(t, session)
	session.cancel()

	require.Eventually(t, func() bool {
		b.mu.Lock()
		defer b.mu.Unlock()
		_, sessionCached := b.gets[key]
		_, tagCached := b.deliveries[tag]
		return !sessionCached && !tagCached
	}, time.Second, time.Millisecond)
}

func newClusterGetBatchBroker(
	t *testing.T,
	queue string,
	bodies ...string,
) (clusterBroker *ClusterBroker, batches, singles *atomic.Int32) {
	t.Helper()
	state := &localClusterMachine{}
	var batchCount, singleCount atomic.Int32
	b := NewClusterBroker(clusterSubmitFunc(func(ctx context.Context, key string, request []byte) ([]byte, error) {
		if command, err := clusterqueue.DecodeCommand(request); err == nil {
			switch command.Kind {
			case clusterqueue.ClaimBatch:
				batchCount.Add(1)
			case clusterqueue.ClaimMessage:
				singleCount.Add(1)
			}
		}
		return state.Submit(ctx, key, request)
	}))
	_, err := b.DeclareQueue(queue, true, false, false, nil)
	require.NoError(t, err)
	for _, body := range bodies {
		require.NoError(t, b.PublishMessage("", queue, &protocol.Message{Body: []byte(body)}))
	}
	return b, &batchCount, &singleCount
}

func messageBodies(messages []*protocol.Message) []string {
	bodies := make([]string, len(messages))
	for i := range messages {
		bodies[i] = string(messages[i].Body)
	}
	return bodies
}

func deliveryTags(messages []*protocol.Message) []uint64 {
	tags := make([]uint64, len(messages))
	for i := range messages {
		tags[i] = messages[i].DeliveryTag
	}
	return tags
}

func TestClusterGetBatchClaimsFIFOAndKeepsDurableOwnership(t *testing.T) {
	const queue = "get-batch"
	b, batches, singles := newClusterGetBatchBroker(t, queue, "one", "two", "three", "four", "five")
	ctx := t.Context()

	messages, ready, err := b.GetMessagesForGet(ctx, queue, 4, clusterqueue.MaxClaimBatchBytes)
	require.NoError(t, err)
	require.Equal(t, []string{"one", "two", "three", "four"}, messageBodies(messages))
	require.EqualValues(t, 1, ready)
	require.EqualValues(t, 1, batches.Load(), "one replicated ClaimBatch reserves the page")
	require.Zero(t, singles.Load())
	for _, message := range messages {
		require.NotZero(t, message.DeliveryTag)
	}
	info, err := b.describe(ctx, queue)
	require.NoError(t, err)
	require.EqualValues(t, 1, info.Ready)
	require.EqualValues(t, 4, info.Unacknowledged, "returned tags retain replicated unacked ownership")

	tags := deliveryTags(messages)
	require.NoError(t, b.AcknowledgeGetDeliveries(ctx, tags[:2]))
	info, err = b.describe(ctx, queue)
	require.NoError(t, err)
	require.EqualValues(t, 1, info.Ready)
	require.EqualValues(t, 2, info.Unacknowledged, "the batched ACK settles only its prefix")
	for _, tag := range tags[2:] {
		require.NoError(t, b.RejectGetDelivery(tag, true))
	}

	recovered, ready, err := b.GetMessagesForGet(ctx, queue, 3, clusterqueue.MaxClaimBatchBytes)
	require.NoError(t, err)
	require.Zero(t, ready)
	require.Equal(t, []string{"three", "four", "five"}, messageBodies(recovered), "requeues go back to their places")
	require.True(t, recovered[0].Redelivered)
	require.True(t, recovered[1].Redelivered)
	require.False(t, recovered[2].Redelivered)
	require.NoError(t, b.AcknowledgeGetDeliveries(ctx, deliveryTags(recovered)))
	info, err = b.describe(ctx, queue)
	require.NoError(t, err)
	require.Zero(t, info.Ready)
	require.Zero(t, info.Unacknowledged)

	// The new page API does not alter the existing basic.get claim path.
	require.NoError(t, b.PublishMessage("", queue, &protocol.Message{Body: []byte("basic-get")}))
	message, tag, ready, err := b.GetMessageForGet(queue, false)
	require.NoError(t, err)
	require.Equal(t, "basic-get", string(message.Body))
	require.Zero(t, ready)
	require.NotZero(t, tag)
	require.EqualValues(t, 1, singles.Load())
	require.NoError(t, b.AcknowledgeGetDelivery(tag))
}

func TestClusterGetBatchHonorsCountAndByteBounds(t *testing.T) {
	const queue = "get-batch-bounds"
	large := strings.Repeat("x", 600<<10)
	b, batches, _ := newClusterGetBatchBroker(t, queue, large, large, "tail")

	first, ready, err := b.GetMessagesForGet(t.Context(), queue, 2, 700<<10)
	require.NoError(t, err)
	require.Len(t, first, 1, "the second body would exceed the ClaimBatch byte budget")
	require.Equal(t, large, string(first[0].Body))
	require.EqualValues(t, 2, ready)
	require.NoError(t, b.AcknowledgeGetDeliveries(t.Context(), deliveryTags(first)))

	second, ready, err := b.GetMessagesForGet(t.Context(), queue, 1, clusterqueue.MaxClaimBatchBytes)
	require.NoError(t, err)
	require.Len(t, second, 1, "the caller count bound is independent of available bytes")
	require.Equal(t, large, string(second[0].Body))
	require.EqualValues(t, 1, ready)
	require.EqualValues(t, 2, batches.Load())
	require.NoError(t, b.AcknowledgeGetDeliveries(t.Context(), deliveryTags(second)))
}

func TestClusterGetBatchCorruptPayloadRollsBackWholePage(t *testing.T) {
	const queue = "get-batch-corrupt"
	b, batches, singles := newClusterGetBatchBroker(t, queue, "valid")
	ctx := t.Context()
	_, err := b.queue(ctx, clusterqueue.QueueCommand{Kind: clusterqueue.PublishMessage, Queue: queue, Body: []byte{0xff}})
	require.NoError(t, err)

	canceled, cancel := context.WithCancel(ctx)
	cancel()
	_, _, err = b.GetMessagesForGet(canceled, queue, 2, clusterqueue.MaxClaimBatchBytes)
	require.ErrorIs(t, err, context.Canceled)
	info, err := b.describe(ctx, queue)
	require.NoError(t, err)
	require.EqualValues(t, 2, info.Ready)
	require.Zero(t, info.Unacknowledged, "a canceled call claims nothing")

	messages, _, err := b.GetMessagesForGet(ctx, queue, 2, clusterqueue.MaxClaimBatchBytes)
	require.Error(t, err, "the second stored envelope is corrupt")
	require.Nil(t, messages)
	info, err = b.describe(ctx, queue)
	require.NoError(t, err)
	require.EqualValues(t, 2, info.Ready)
	require.Zero(t, info.Unacknowledged, "a partial decode requeues every claimed attempt")
	require.EqualValues(t, 1, batches.Load())

	message, tag, _, err := b.GetMessageForGet(queue, false)
	require.NoError(t, err)
	require.Equal(t, "valid", string(message.Body))
	require.False(t, message.Redelivered, "the rolled-back prefix is returned unflagged: no client saw it")
	require.EqualValues(t, 1, singles.Load())
	require.NoError(t, b.RejectGetDelivery(tag, true))
}
