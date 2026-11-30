package mqtt

import (
	"context"
	"sync/atomic"
	"testing"

	"github.com/maxpert/amqp-go/internal/cluster"
	"github.com/maxpert/amqp-go/internal/clusterqueue"
	"github.com/maxpert/amqp-go/internal/clusterraft"
	"github.com/maxpert/amqp-go/protocol"
	"github.com/maxpert/amqp-go/server"
	"github.com/stretchr/testify/require"
)

type countingQueueSubmitter struct {
	node    *cluster.Node
	batches atomic.Int32
	singles atomic.Int32
}

func (s *countingQueueSubmitter) Submit(ctx context.Context, key string, request []byte) ([]byte, error) {
	if command, err := clusterqueue.DecodeCommand(request); err == nil {
		switch command.Kind {
		case clusterqueue.ClaimBatch:
			s.batches.Add(1)
		case clusterqueue.ClaimMessage:
			s.singles.Add(1)
		}
	}
	return s.node.Submit(ctx, key, request)
}

func newClusterQueueStoreTestRig(t *testing.T) (*ClusterQueueStore, *server.ClusterBroker, *countingQueueSubmitter) {
	t.Helper()
	node, err := cluster.OpenLocal(cluster.Config{
		Directory: t.TempDir(), Shards: 1, ProcessDurability: true,
		NewMachine: func(uint64) clusterraft.Machine { return server.NewClusterHotPayloadMachine(nil) },
	})
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, node.Close()) })
	submitter := &countingQueueSubmitter{node: node}
	b := server.NewClusterBroker(submitter)
	return NewClusterQueueStore(b), b, submitter
}

func TestClusterQueueStoreDrainUsesOneClaimBatchWithoutEmptyTail(t *testing.T) {
	const queue = "\x00mqtt.batch-test"
	store, _, submitter := newClusterQueueStoreTestRig(t)
	require.NoError(t, store.EnsureQueue(t.Context(), queue, nil))
	for i := range offlineReplayBatch {
		require.NoError(t, store.Enqueue(t.Context(), queue, OfflineMessage{Topic: "jobs", Payload: []byte{byte(i)}, QoS: 1}, 0))
	}

	messages, err := store.Drain(t.Context(), queue, offlineReplayBatch)
	require.NoError(t, err)
	require.Len(t, messages, offlineReplayBatch)
	for i := range messages {
		require.Equal(t, []byte{byte(i)}, messages[i].Payload)
		require.NotZero(t, messages[i].DeliveryID)
	}
	require.EqualValues(t, 1, submitter.batches.Load(), "the ready=0 reply prevents a trailing empty claim")
	require.Zero(t, submitter.singles.Load())
	require.NoError(t, store.AckBatch(t.Context(), queue, func() []uint64 {
		ids := make([]uint64, len(messages))
		for i := range messages {
			ids[i] = messages[i].DeliveryID
		}
		return ids
	}()))
}

func TestClusterQueueStoreDrainCorruptJSONRollsBackClaimedPage(t *testing.T) {
	const queue = "\x00mqtt.batch-corrupt"
	store, b, submitter := newClusterQueueStoreTestRig(t)
	require.NoError(t, store.EnsureQueue(t.Context(), queue, nil))
	for _, topic := range []string{"first", "second"} {
		require.NoError(t, store.Enqueue(t.Context(), queue, OfflineMessage{Topic: topic, Payload: []byte(topic), QoS: 1}, 0))
	}
	require.NoError(t, b.PublishMessage("", queue, &protocol.Message{Body: []byte("{"), DeliveryMode: 2}))

	cancelled, cancel := context.WithCancel(t.Context())
	cancel()
	_, err := store.Drain(cancelled, queue, 3)
	require.ErrorIs(t, err, context.Canceled)
	require.Zero(t, submitter.batches.Load())

	messages, err := store.Drain(t.Context(), queue, 3)
	require.Error(t, err)
	require.Nil(t, messages)
	counts := b.QueueMessageCounts(queue)
	require.True(t, counts.Known)
	require.EqualValues(t, 3, counts.Ready)
	require.Zero(t, counts.Unacked, "valid JSON decoded before the failure must also be requeued")
	require.EqualValues(t, 1, submitter.batches.Load())
	require.Zero(t, submitter.singles.Load())

	recovered, err := store.Drain(t.Context(), queue, 1)
	require.NoError(t, err)
	require.Len(t, recovered, 1)
	require.Equal(t, "first", recovered[0].Topic)
	require.NoError(t, store.Requeue(t.Context(), queue, recovered[0].DeliveryID))
}
