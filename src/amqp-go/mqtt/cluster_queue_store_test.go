package mqtt

import (
	"context"
	"fmt"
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

func TestClusterQueueStoreReplaysMixedFormatsAfterRestart(t *testing.T) {
	const queue = "\x00mqtt.mixed-formats"
	cfg := cluster.Config{
		Directory: t.TempDir(), Shards: 1,
		NewMachine: func(uint64) clusterraft.Machine { return server.NewClusterHotPayloadMachine(nil) },
	}
	node, err := cluster.OpenLocal(cfg)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, node.Close()) })
	broker := server.NewClusterBroker(node)
	store := NewClusterQueueStore(broker)
	require.NoError(t, store.EnsureQueue(t.Context(), queue, nil))
	require.NoError(t, broker.PublishMessage("", queue, &protocol.Message{
		Body:        []byte(`{"Topic":"jobs/old","Payload":"AP8=","QoS":1,"Properties":{"ContentType":"legacy"}}`),
		ContentType: offlineJSONContentType, DeliveryMode: 2,
	}))
	newMessage := OfflineMessage{Topic: "jobs/new", Payload: []byte{0xff, 0}, QoS: 2}
	require.NoError(t, store.Enqueue(t.Context(), queue, newMessage, 0))
	require.NoError(t, node.Close())

	reopened, err := cluster.OpenLocal(cfg)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, reopened.Close()) })
	broker = server.NewClusterBroker(reopened)
	store = NewClusterQueueStore(broker)
	messages, err := store.Drain(t.Context(), queue, 2)
	require.NoError(t, err)
	require.Len(t, messages, 2)
	want := []OfflineMessage{
		{Topic: "jobs/old", Payload: []byte{0, 0xff}, QoS: 1, Properties: Properties{ContentType: "legacy"}},
		newMessage,
	}
	for i, message := range messages {
		require.NotZero(t, message.DeliveryID)
		require.NotZero(t, message.QueueMessageID)
		want[i].DeliveryID, want[i].QueueMessageID = message.DeliveryID, message.QueueMessageID
		require.Equal(t, want[i], message)
	}
	require.NoError(t, store.AckBatch(t.Context(), queue, []uint64{messages[0].DeliveryID, messages[1].DeliveryID}))

	require.NoError(t, store.Enqueue(t.Context(), queue, newMessage, 0))
	claims, _, err := broker.GetMessagesForGetWithIdentity(t.Context(), queue, 1, DefaultMaxPacketSize)
	require.NoError(t, err)
	require.Len(t, claims, 1)
	packet := claims[0].Message
	defer packet.ReleaseBody()
	require.Equal(t, offlineMsgpContentType, packet.ContentType)
	require.EqualValues(t, 2, packet.DeliveryMode)
	require.NoError(t, store.Ack(t.Context(), queue, packet.DeliveryTag))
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
	for i := range DefaultPrefetch {
		require.NoError(t, store.Enqueue(t.Context(), queue, OfflineMessage{Topic: "jobs", Payload: []byte{byte(i)}, QoS: 1}, 0))
	}

	messages, err := store.Drain(t.Context(), queue, DefaultPrefetch)
	require.NoError(t, err)
	require.Len(t, messages, DefaultPrefetch)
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

func TestClusterQueueStoreDrainCorruptMsgpRollsBackClaimedPage(t *testing.T) {
	const queue = "\x00mqtt.batch-corrupt"
	store, b, submitter := newClusterQueueStoreTestRig(t)
	require.NoError(t, store.EnsureQueue(t.Context(), queue, nil))
	for _, topic := range []string{"first", "second"} {
		require.NoError(t, store.Enqueue(t.Context(), queue, OfflineMessage{Topic: topic, Payload: []byte(topic), QoS: 1}, 0))
	}
	require.NoError(t, b.PublishMessage("", queue, &protocol.Message{Body: []byte{0x83}, ContentType: offlineMsgpContentType, DeliveryMode: 2}))

	canceled, cancel := context.WithCancel(t.Context())
	cancel()
	_, err := store.Drain(canceled, queue, 3)
	require.ErrorIs(t, err, context.Canceled)
	require.Zero(t, submitter.batches.Load())

	messages, err := store.Drain(t.Context(), queue, 3)
	require.Error(t, err)
	require.Nil(t, messages)
	counts := b.QueueMessageCounts(queue)
	require.True(t, counts.Known)
	require.EqualValues(t, 3, counts.Ready)
	require.Zero(t, counts.Unacked, "valid messages decoded before the failure must also be requeued")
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
	sess := readyPersistentTestSession("ready-depth", &claim)
	registerRegularTestSession(srv, sess, "jobs/#")

	count, err := srv.route("jobs/one", []byte("one"), 1, Properties{})
	require.NoError(t, err)
	require.Equal(t, 1, count)
	publication := sess.outbox.pop(3 * time.Second)
	require.NotNil(t, publication, "MQTT subscriber did not receive the queued payload")
	require.True(t, srv.handlePubAck(sess, publication.PacketID))

	require.Eventually(t, func() bool { return sess.offlineWork.Load() == 0 }, 3*time.Second, time.Millisecond)
	queue := clustermqtt.SessionQueueName(sess.clientID, sess.queueGeneration)
	counts := broker.QueueMessageCounts(queue)
	require.Zero(t, counts.Unacked)
	require.Zero(t, counts.Ready)
	require.EqualValues(t, 1, submitter.batches.Load(), "acknowledging the last message must not propose an empty claim")
}

// uncertainDeclareSubmitter answers the first session-queue declare with an
// uncertain outcome, as a shard leader that steps down for a preferred-leader
// move fails its pending proposals; committed says whether that declare
// reached the log first. With refusal set it answers that instead, as a
// leader that refuses the declare does. Every other command goes to the node.
type uncertainDeclareSubmitter struct {
	*cluster.Node
	committed bool
	refusal   error
	declares  atomic.Int32
}

func (s *uncertainDeclareSubmitter) Submit(ctx context.Context, key string, request []byte) ([]byte, error) {
	if command, err := clusterqueue.DecodeCommand(request); err == nil && command.Kind == clusterqueue.DeclareQueue {
		if s.declares.Add(1) == 1 {
			if s.refusal != nil {
				return nil, s.refusal
			}
			if s.committed {
				if _, err := s.Node.Submit(ctx, key, request); err != nil {
					return nil, err
				}
			}
			return nil, fmt.Errorf("%w: leadership moved", cluster.ErrUncertain)
		}
	}
	return s.Node.Submit(ctx, key, request)
}

// A session-queue declare whose outcome a leadership move left uncertain is
// declared again: the replay of one that committed finds the same queue and
// one that did not creates it, so the claim gets exactly one queue with the
// session's spec, never an error.
func TestClusterQueueStoreEnsureQueueReplaysAnUncertainDeclare(t *testing.T) {
	for _, committed := range []bool{true, false} {
		t.Run(fmt.Sprintf("committed=%v", committed), func(t *testing.T) {
			submitter := &uncertainDeclareSubmitter{Node: openDeclareNode(t), committed: committed}
			b := server.NewClusterBroker(submitter)
			store := NewClusterQueueStore(b)
			args := (&ClusterSessionStore{defaultMessageTTL: time.Minute}).offlineQueueArgs()
			queue := clustermqtt.SessionQueueName("replayed", 1)

			require.NoError(t, store.EnsureQueue(t.Context(), queue, args), "an uncertain declare fails the claim")
			require.EqualValues(t, 2, submitter.declares.Load(), "declares submitted")
			queues := b.GetQueues()
			require.Len(t, queues, 1, "queues after the replay")
			q := queues[queue]
			require.NotNil(t, q, "the session queue")
			require.True(t, q.Durable)
			require.False(t, q.AutoDelete)
			require.False(t, q.Exclusive)
			require.Empty(t, q.OwnerConnID)
			require.EqualValues(t, time.Minute.Milliseconds(), q.Arguments["x-message-ttl"])
		})
	}
}

func openDeclareNode(t *testing.T) *cluster.Node {
	t.Helper()
	node, err := cluster.OpenLocal(cluster.Config{
		Directory: t.TempDir(), Shards: 1, ProcessDurability: true,
		NewMachine: func(uint64) clusterraft.Machine { return server.NewClusterHotPayloadMachine(nil) },
	})
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, node.Close()) })
	return node
}

// A declare the leader refuses, rather than one left uncertain, fails the
// claim at once: only an uncertain outcome is declared again.
func TestClusterQueueStoreEnsureQueueDoesNotReplayARefusal(t *testing.T) {
	submitter := &uncertainDeclareSubmitter{Node: openDeclareNode(t), refusal: clusterqueue.ErrResourceLocked}
	b := server.NewClusterBroker(submitter)
	store := NewClusterQueueStore(b)
	args := (&ClusterSessionStore{defaultMessageTTL: time.Minute}).offlineQueueArgs()

	err := store.EnsureQueue(t.Context(), clustermqtt.SessionQueueName("refused", 1), args)
	require.Error(t, err, "a refused declare succeeds")
	require.NotErrorIs(t, err, cluster.ErrUncertain)
	require.EqualValues(t, 1, submitter.declares.Load(), "declares submitted for a refusal")
	require.Empty(t, b.GetQueues(), "queues after a refusal")
}
