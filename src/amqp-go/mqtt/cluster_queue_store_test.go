package mqtt

import (
	"context"
	"fmt"
	"maps"
	"slices"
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

// uncertainDeclareSubmitter answers the first uncertain session-queue
// declares with an uncertain outcome, as a shard leader that steps down for a
// preferred-leader move fails its pending proposals; committed says whether
// the last of them reached the log first. With refusal
// set it answers the first declare that instead, as a leader that refuses the
// declare does. beforeDeclare, when set, runs with each declare's number
// just before that declare reaches the log. Every other command goes to the
// node.
type uncertainDeclareSubmitter struct {
	*cluster.Node
	uncertain     int32
	committed     bool
	refusal       error
	beforeDeclare func(n int32)
	declares      atomic.Int32
}

func (s *uncertainDeclareSubmitter) Submit(ctx context.Context, key string, request []byte) ([]byte, error) {
	if command, err := clusterqueue.DecodeCommand(request); err == nil && command.Kind == clusterqueue.DeclareQueue {
		n := s.declares.Add(1)
		if n == 1 && s.refusal != nil {
			return nil, s.refusal
		}
		if s.beforeDeclare != nil {
			s.beforeDeclare(n)
		}
		if n > s.uncertain {
			return s.Node.Submit(ctx, key, request)
		}
		if s.committed && n == s.uncertain {
			if _, err := s.Node.Submit(ctx, key, request); err != nil {
				return nil, err
			}
		}
		return nil, fmt.Errorf("%w: leadership moved", cluster.ErrUncertain)
	}
	return s.Node.Submit(ctx, key, request)
}

// declareClaimFixture is a session store whose session queues live on a
// one-shard queue node behind an uncertainDeclareSubmitter.
type declareClaimFixture struct {
	machine   *clustermqtt.Machine
	submitter *uncertainDeclareSubmitter
	broker    *server.ClusterBroker
	queues    *ClusterQueueStore
	store     *ClusterSessionStore
}

func newDeclareClaimFixture(t *testing.T, submitter *uncertainDeclareSubmitter) *declareClaimFixture {
	t.Helper()
	submitter.Node = openDeclareNode(t)
	f := &declareClaimFixture{machine: clustermqtt.NewMachine(nil), submitter: submitter}
	f.broker = server.NewClusterBroker(submitter)
	f.queues = NewClusterQueueStore(f.broker)
	f.store = newTestClusterStore(t, 1, f.machine, f.queues)
	return f
}

// claim connects client with a persistent session from the fixture's node.
func (f *declareClaimFixture) claim(t *testing.T, client string, cleanStart bool) (ClaimSessionResult, error) {
	t.Helper()
	return f.store.ClaimSession(t.Context(), ClaimSessionRequest{
		ClientID: client, CleanSession: cleanStart, SessionExpiryNS: int64(time.Hour), NowUnixNS: 1,
	})
}

func (f *declareClaimFixture) queueNames() []string {
	return slices.Sorted(maps.Keys(f.broker.GetQueues()))
}

// A session-queue declare whose outcome a leadership move left uncertain is
// declared again: the replay of one that committed finds the same queue and
// one that did not creates it, so the claim gets exactly one queue with the
// session's spec, never an error.
func TestClusterSessionStoreReplaysAnUncertainSessionQueueDeclare(t *testing.T) {
	for _, committed := range []bool{true, false} {
		t.Run(fmt.Sprintf("committed=%v", committed), func(t *testing.T) {
			f := newDeclareClaimFixture(t, &uncertainDeclareSubmitter{uncertain: 1, committed: committed})

			claim, err := f.claim(t, "replayed", true)
			require.NoError(t, err, "an uncertain declare fails the claim")
			require.EqualValues(t, 2, f.submitter.declares.Load(), "declares submitted")
			queue := clustermqtt.SessionQueueName("replayed", claim.QueueGeneration)
			require.Equal(t, []string{queue}, f.queueNames(), "queues after the replay")
			q := f.broker.GetQueues()[queue]
			require.True(t, q.Durable)
			require.False(t, q.AutoDelete)
			require.False(t, q.Exclusive)
			require.Empty(t, q.OwnerConnID)
			require.EqualValues(t, (5 * time.Minute).Milliseconds(), q.Arguments["x-message-ttl"])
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
func TestClusterSessionStoreDoesNotReplayARefusedSessionQueueDeclare(t *testing.T) {
	f := newDeclareClaimFixture(t, &uncertainDeclareSubmitter{refusal: clusterqueue.ErrResourceLocked})

	_, err := f.claim(t, "refused", true)
	require.Error(t, err, "a refused declare succeeds")
	require.NotErrorIs(t, err, cluster.ErrUncertain)
	require.EqualValues(t, 1, f.submitter.declares.Load(), "declares submitted for a refusal")
	require.Empty(t, f.queueNames(), "queues after a refusal")
}

// A clean-start takeover from another node that lands while the first claim
// is declaring its queue deletes the first generation's queue and declares
// the next. The first claim must not leave its generation's queue behind:
// nothing references it any more, so it would be a durable queue nothing
// deletes, and RabbitMQ leaves none. The takeover lands just before declare
// number takeoverAt, after the claim's local check passed: a declare that
// then lands creates the queue after the delete, so the claim must delete it
// once it sees itself superseded, whether that declare answered at once or
// was uncertain, and must send no replay after it has seen that.
func TestClusterSessionStoreLeavesNoQueueOfASupersededGeneration(t *testing.T) {
	cases := []struct {
		name       string
		takeoverAt int32
		uncertain  int32
		committed  bool
		declares   int32 // the claim's and the takeover's
	}{
		{"takeover before the uncertain declare, committed", 1, 1, true, 2},
		{"takeover before the uncertain declare, not committed", 1, 1, false, 2},
		{"takeover before the replay", 2, 1, false, 3},
		{"takeover before an uncertain replay that committed", 2, 2, true, 3},
		{"takeover before a declare that answers at once", 1, 0, false, 2},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			submitter := &uncertainDeclareSubmitter{uncertain: tc.uncertain, committed: tc.committed}
			f := newDeclareClaimFixture(t, submitter)
			takeover := newTestClusterStore(t, 2, f.machine, f.queues)
			var next ClaimSessionResult
			submitter.beforeDeclare = func(n int32) {
				if n != tc.takeoverAt {
					return
				}
				var err error
				next, err = takeover.ClaimSession(t.Context(), ClaimSessionRequest{
					ClientID: "taken", CleanSession: true, SessionExpiryNS: int64(time.Hour), NowUnixNS: 2,
				})
				require.NoError(t, err, "the takeover's claim")
			}

			claim, err := f.claim(t, "taken", true)
			require.NotZero(t, next.QueueGeneration, "the takeover ran")
			require.Greater(t, next.QueueGeneration, claim.QueueGeneration)
			require.Equal(t, []string{clustermqtt.SessionQueueName("taken", next.QueueGeneration)}, f.queueNames(),
				"queues after the takeover: only the takeover's generation may remain")
			require.ErrorIs(t, err, ErrSessionQueueSuperseded, "the superseded claim")
			require.Equal(t, tc.declares, submitter.declares.Load(), "declares: none once the claim saw the takeover")
		})
	}
}

// The claim's local replica can lag the takeover: here it applies nothing
// until the claim's commit barrier, so every check before the barrier passes
// and the claim replays its uncertain declare. Only the barrier lets the
// check after it see the takeover and delete the queue the uncertain declare
// created after the takeover's delete.
func TestClusterSessionStoreLeavesNoQueueOfASupersededGenerationOnALaggingReplica(t *testing.T) {
	submitter := &uncertainDeclareSubmitter{uncertain: 1, committed: true}
	f := newDeclareClaimFixture(t, submitter)
	follower := clustermqtt.NewMachine(nil)
	claimant, err := NewClusterSessionStore(ClusterStoreConfig{
		NodeID: 1, Machine: follower,
		Submitter:         &barrierCatchupSubmitter{leader: f.machine, follower: follower},
		OfflineQueues:     f.queues,
		DefaultMessageTTL: 5 * time.Minute,
		Now:               func() time.Time { return time.Unix(0, 10_000) },
	})
	require.NoError(t, err)
	takeover := newTestClusterStore(t, 2, f.machine, f.queues)
	var next ClaimSessionResult
	submitter.beforeDeclare = func(n int32) {
		if n != 1 {
			return
		}
		next, err = takeover.ClaimSession(t.Context(), ClaimSessionRequest{
			ClientID: "lagged", CleanSession: true, SessionExpiryNS: int64(time.Hour), NowUnixNS: 2,
		})
		require.NoError(t, err, "the takeover's claim")
	}

	_, err = claimant.ClaimSession(t.Context(), ClaimSessionRequest{
		ClientID: "lagged", CleanSession: true, SessionExpiryNS: int64(time.Hour), NowUnixNS: 1,
	})
	require.NotZero(t, next.QueueGeneration, "the takeover ran")
	require.Equal(t, []string{clustermqtt.SessionQueueName("lagged", next.QueueGeneration)}, f.queueNames(),
		"queues after the takeover: only the takeover's generation may remain")
	require.ErrorIs(t, err, ErrSessionQueueSuperseded, "the superseded claim")
	require.EqualValues(t, 3, submitter.declares.Load(), "declares: the claim's, the takeover's and the claim's replay")
}

// A takeover that resumes the session keeps its generation, so the queue the
// replay declared is the session's own and stays.
func TestClusterSessionStoreKeepsTheQueueOfAResumedGeneration(t *testing.T) {
	submitter := &uncertainDeclareSubmitter{uncertain: 1}
	f := newDeclareClaimFixture(t, submitter)
	resume := newTestClusterStore(t, 2, f.machine, f.queues)
	var next ClaimSessionResult
	submitter.beforeDeclare = func(n int32) {
		if n != 2 {
			return
		}
		var err error
		next, err = resume.ClaimSession(t.Context(), ClaimSessionRequest{
			ClientID: "resumed", SessionExpiryNS: int64(time.Hour), NowUnixNS: 2,
		})
		require.NoError(t, err, "the resuming claim")
	}

	claim, err := f.claim(t, "resumed", true)
	require.NoError(t, err)
	require.True(t, next.SessionPresent, "the takeover resumed the session")
	require.Equal(t, claim.QueueGeneration, next.QueueGeneration)
	require.Equal(t, []string{clustermqtt.SessionQueueName("resumed", claim.QueueGeneration)}, f.queueNames())
}
