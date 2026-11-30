package mqtt

import (
	"context"
	"encoding/json"
	"sync/atomic"
	"testing"
	"time"

	"github.com/maxpert/amqp-go/internal/cluster"
	"github.com/maxpert/amqp-go/internal/clustermqtt"
	"github.com/maxpert/amqp-go/internal/clusterqueue"
	"github.com/maxpert/amqp-go/internal/clusterraft"
	"github.com/maxpert/amqp-go/protocol"
	"github.com/maxpert/amqp-go/server"
	"github.com/stretchr/testify/require"
)

func TestOfflineMessageJSONPreservesStoredFields(t *testing.T) {
	message := OfflineMessage{Topic: "jobs", Payload: []byte("body"), QoS: 1}
	wire, err := json.Marshal(message)
	require.NoError(t, err)
	require.JSONEq(t, `{"Topic":"jobs","Payload":"Ym9keQ==","QoS":1}`, string(wire))

	var decoded OfflineMessage
	require.NoError(t, json.Unmarshal([]byte(`{
		"Topic":"jobs","Payload":"Ym9keQ==","QoS":1,"Retain":false,
		"Properties":{"ContentType":"","UserProperties":null},"ExpiresAtUnixNS":0
	}`), &decoded))
	require.Equal(t, message, decoded)

	message.Retain = true
	message.Properties.ContentType = "text/plain"
	message.ExpiresAtUnixNS = 123
	wire, err = json.Marshal(message)
	require.NoError(t, err)
	decoded = OfflineMessage{}
	require.NoError(t, json.Unmarshal(wire, &decoded))
	require.Equal(t, message, decoded)
}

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
		require.NotZero(t, messages[i].QueueMessageID)
		require.False(t, messages[i].Redelivered)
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

func TestClusterQueueStoreRequeuePreservesStableMessageIdentity(t *testing.T) {
	const queue = "\x00mqtt.identity-test"
	store, _, _ := newClusterQueueStoreTestRig(t)
	require.NoError(t, store.EnsureQueue(t.Context(), queue, nil))
	require.NoError(t, store.Enqueue(t.Context(), queue, OfflineMessage{Topic: "jobs", QoS: 1}, 0))

	first, err := store.Drain(t.Context(), queue, 1)
	require.NoError(t, err)
	require.Len(t, first, 1)
	require.NotZero(t, first[0].QueueMessageID)
	require.False(t, first[0].Redelivered)
	require.NoError(t, store.Requeue(t.Context(), queue, first[0].DeliveryID))

	replayed, err := store.Drain(t.Context(), queue, 1)
	require.NoError(t, err)
	require.Len(t, replayed, 1)
	require.Equal(t, first[0].QueueMessageID, replayed[0].QueueMessageID)
	require.NotEqual(t, first[0].DeliveryID, replayed[0].DeliveryID)
	require.True(t, replayed[0].Redelivered)
	require.NoError(t, store.Ack(t.Context(), queue, replayed[0].DeliveryID))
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

func TestClusterQueueMQTTAckDoesNotWriteAnEmptyClaim(t *testing.T) {
	queueStore, broker, submitter := newClusterQueueStoreTestRig(t)
	store := newTestClusterStore(t, 7, clustermqtt.NewMachine(nil), queueStore)
	claim := claimPersistentTestSession(t, store, "ready-depth")
	srv := NewServer(Config{PersistentStore: store})
	sess := readyPersistentTestSession("ready-depth", claim)
	registerRegularTestSession(srv, sess, "jobs/#", 1)

	count, err := srv.route("jobs/one", []byte("one"), 1, Properties{})
	require.NoError(t, err)
	require.Equal(t, 1, count)
	select {
	case publication := <-sess.outbox:
		require.True(t, srv.handlePubAck(sess, publication.PacketID))
	case <-time.After(3 * time.Second):
		t.Fatal("MQTT subscriber did not receive the queued payload")
	}

	require.Eventually(t, func() bool { return sess.offlineWork.Load() == 0 }, 3*time.Second, time.Millisecond)
	queue := OfflineSessionQueueNameForGeneration(sess.clientID, sess.queueGeneration)
	counts := broker.QueueMessageCounts(queue)
	require.Zero(t, counts.Unacked)
	require.Zero(t, counts.Ready)
	require.EqualValues(t, 1, submitter.batches.Load(), "acknowledging the last message must not propose an empty claim")
}
