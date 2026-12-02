package mqtt

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/maxpert/amqp-go/internal/clustermqtt"
	"github.com/stretchr/testify/require"
)

func readyPersistentTestSession(clientID string, claim *ClaimSessionResult) *clientSession {
	ready := make(chan struct{})
	close(ready)
	return &clientSession{
		clientID:          clientID,
		epoch:             claim.Epoch,
		claimEpoch:        claim.ClaimEpoch,
		queueGeneration:   claim.QueueGeneration,
		sessionExpiryNS:   int64(time.Hour),
		receiveMaximum:    16,
		subscriptions:     make(map[string]SubscriptionOptions),
		outbox:            newPublishOutbox(defaultOutboxSize),
		done:              make(chan struct{}),
		ready:             ready,
		inflightQoS1:      make(map[uint16]struct{}),
		inflightQoS2:      make(map[uint16]struct{}),
		inflightQoS2Rel:   make(map[uint16]struct{}),
		durableQoS2:       make(map[uint16]struct{}),
		qos2Sent:          make(map[uint16]struct{}),
		offlineDeliveries: make(map[uint16]offlineDelivery),
	}
}

func claimPersistentTestSession(t *testing.T, store *ClusterSessionStore, clientID string) ClaimSessionResult {
	t.Helper()
	claim, err := store.ClaimSession(t.Context(), ClaimSessionRequest{
		ClientID: clientID, SessionExpiryNS: int64(time.Hour), NowUnixNS: time.Now().UnixNano(),
	})
	require.NoError(t, err)
	return claim
}

func registerRegularTestSession(server *Server, sess *clientSession, filter string) {
	server.clients[sess.clientID] = sess
	sess.subscriptions[filter] = SubscriptionOptions{QoS: 1}
	server.trie.Subscribe(sess.clientID, filter, SubscriptionOptions{QoS: 1})
}

func TestLivePersistentRegularQoS1SurvivesUnacknowledgedRestart(t *testing.T) {
	machine := clustermqtt.NewMachine(nil)
	offline := newMemOfflineStore()
	store := newTestClusterStore(t, 7, machine, offline)
	claim := claimPersistentTestSession(t, store, "durable-live")

	server := NewServer(Config{PersistentStore: store})
	sess := readyPersistentTestSession("durable-live", &claim)
	registerRegularTestSession(server, sess, "jobs/#")

	const count = 8
	reservations := make([]offlineDelivery, 0, count)
	packetIDs := make([]uint16, 0, count)
	for i := 0; i < count; i++ {
		payload := []byte(fmt.Sprintf("unsettled-%d", i))
		delivered, err := server.route("jobs/one", payload, 1, Properties{})
		require.NoError(t, err)
		require.Equal(t, 1, delivered)
		publish := outboxNext(t, sess)
		require.Equal(t, byte(1), publish.QoS)
		require.Equal(t, payload, publish.Payload)
		require.False(t, publish.Dup)
		packetIDs = append(packetIDs, publish.PacketID)

		sess.inflightMu.Lock()
		reservation := sess.offlineDeliveries[publish.PacketID]
		sess.inflightMu.Unlock()
		require.NotZero(t, reservation.deliveryID)
		reservations = append(reservations, reservation)
	}
	// The test double prepends requeues, so reverse process-loss recovery keeps
	// the original FIFO order.
	for i := len(reservations) - 1; i >= 0; i-- {
		require.NoError(t, offline.Requeue(t.Context(), "", reservations[i].deliveryID))
	}

	resumedClaim := claimPersistentTestSession(t, store, "durable-live")
	resumedServer := NewServer(Config{PersistentStore: store})
	resumed := readyPersistentTestSession("durable-live", &resumedClaim)
	require.True(t, resumedServer.refillOffline(resumed))
	for i := 0; i < count; i++ {
		replayed := outboxNext(t, resumed)
		require.Equal(t, "jobs/one", replayed.Topic)
		require.Equal(t, []byte(fmt.Sprintf("unsettled-%d", i)), replayed.Payload)
		require.Equal(t, packetIDs[i], replayed.PacketID)
		require.True(t, replayed.Dup)
		require.True(t, resumedServer.settleOffline(resumed, replayed.PacketID))
	}

	offline.mu.Lock()
	require.Empty(t, offline.queues[OfflineSessionQueueNameForGeneration("durable-live", resumedClaim.QueueGeneration)])
	require.Empty(t, offline.inflight)
	offline.mu.Unlock()
}

func TestLiveQoS1RegistersDurableReservationBeforeFastPubAck(t *testing.T) {
	machine := clustermqtt.NewMachine(nil)
	offline := newMemOfflineStore()
	store := newTestClusterStore(t, 7, machine, offline)
	claim := claimPersistentTestSession(t, store, "fast-ack")
	server := NewServer(Config{PersistentStore: store})
	sess := readyPersistentTestSession("fast-ack", &claim)
	registerRegularTestSession(server, sess, "jobs/#")

	result := make(chan error, 1)
	go func() {
		_, err := server.route("jobs/fast", []byte("ack"), 1, Properties{})
		result <- err
	}()
	publish := outboxNext(t, sess)
	require.True(t, server.settleOffline(sess, publish.PacketID))
	require.NoError(t, <-result)

	offline.mu.Lock()
	require.Empty(t, offline.inflight)
	offline.mu.Unlock()
}

func TestOfflineAckWakeWithoutSettlementsDoesNotRefill(t *testing.T) {
	offline := newMemOfflineStore()
	store := newTestClusterStore(t, 7, clustermqtt.NewMachine(nil), offline)
	claim := claimPersistentTestSession(t, store, "redundant-ack-wake")
	server := NewServer(Config{PersistentStore: store})
	sess := readyPersistentTestSession("redundant-ack-wake", &claim)
	sess.offlineMore = true
	require.NoError(t, store.EnqueueOffline(t.Context(), sess.clientID, sess.queueGeneration, OfflineMessage{
		Topic: "jobs/one", Payload: []byte("new"), QoS: 1,
	}))

	require.True(t, server.advanceOffline(sess, false))
	require.Zero(t, sess.outbox.len())

	require.True(t, server.advanceOffline(sess, true))
	require.Equal(t, 1, sess.outbox.len())
	require.Equal(t, []byte("new"), outboxNext(t, sess).Payload)
}

func TestLivePersistentQoS1HonorsBoundedReceiveWindow(t *testing.T) {
	machine := clustermqtt.NewMachine(nil)
	offline := newMemOfflineStore()
	store := newTestClusterStore(t, 7, machine, offline)
	claim := claimPersistentTestSession(t, store, "bounded-window")
	server := NewServer(Config{PersistentStore: store})
	sess := readyPersistentTestSession("bounded-window", &claim)
	sess.receiveMaximum = 3
	registerRegularTestSession(server, sess, "jobs/#")

	for i := 0; i < 8; i++ {
		delivered, err := server.route("jobs/one", []byte(fmt.Sprintf("message-%d", i)), 1, Properties{})
		require.NoError(t, err)
		require.Equal(t, 1, delivered)
	}
	require.Eventually(t, func() bool { return sess.outbox.len() == 3 }, time.Second, time.Millisecond)
	require.Eventually(t, func() bool {
		sess.inflightMu.Lock()
		defer sess.inflightMu.Unlock()
		return len(sess.offlineDeliveries) == 3
	}, time.Second, time.Millisecond)
	offline.mu.Lock()
	require.Len(t, offline.queues[OfflineSessionQueueNameForGeneration("bounded-window", claim.QueueGeneration)], 5)
	offline.mu.Unlock()
}

func TestDurableQoS1WrapCollisionWaitsForPacketIDSettlement(t *testing.T) {
	offline := newMemOfflineStore()
	store := newTestClusterStore(t, 7, clustermqtt.NewMachine(nil), offline)
	claim := claimPersistentTestSession(t, store, "wrapped-packet-id")
	server := NewServer(Config{PersistentStore: store})
	sess := readyPersistentTestSession("wrapped-packet-id", &claim)
	sess.receiveMaximum = 2

	for _, msg := range []OfflineMessage{
		{QueueMessageID: 1, Topic: "jobs/one", Payload: []byte("first"), QoS: 1},
		{QueueMessageID: 65536, Topic: "jobs/one", Payload: []byte("wrapped"), QoS: 1},
	} {
		require.NoError(t, store.EnqueueOffline(t.Context(), sess.clientID, sess.queueGeneration, msg))
	}
	require.True(t, server.refillOffline(sess))
	first := outboxNext(t, sess)
	require.Equal(t, []byte("first"), first.Payload)
	require.Equal(t, uint16(1), first.PacketID)
	require.False(t, first.Dup)
	if packet := sess.outbox.pop(0); packet != nil {
		t.Fatalf("wrapped identity was sent concurrently as packet %d", packet.PacketID)
	}

	// Settling the current owner wakes refill. The wrapped queue identity can
	// now safely reuse packet 1, and its prior claim makes the retry DUP.
	require.True(t, server.handlePubAck(sess, first.PacketID))
	require.Eventually(t, func() bool { return sess.outbox.len() == 1 }, time.Second, time.Millisecond)
	wrapped := outboxNext(t, sess)
	require.Equal(t, []byte("wrapped"), wrapped.Payload)
	require.Equal(t, first.PacketID, wrapped.PacketID)
	require.True(t, wrapped.Dup)
}

func TestDurableQoS1IdentityWaitsForRestoredQoS2PacketID(t *testing.T) {
	offline := newMemOfflineStore()
	store := newTestClusterStore(t, 7, clustermqtt.NewMachine(nil), offline)
	claim := claimPersistentTestSession(t, store, "qos2-packet-id")
	server := NewServer(Config{PersistentStore: store})
	sess := readyPersistentTestSession("qos2-packet-id", &claim)
	sess.inflightQoS2[7] = struct{}{}
	require.NoError(t, store.EnqueueOffline(t.Context(), sess.clientID, sess.queueGeneration, OfflineMessage{
		QueueMessageID: 7, Topic: "jobs/one", Payload: []byte("blocked"), QoS: 1,
	}))

	require.True(t, server.refillOffline(sess))
	require.Zero(t, sess.outbox.len())
	sess.inflightMu.Lock()
	delete(sess.inflightQoS2, 7)
	sess.inflightMu.Unlock()
	require.True(t, server.refillOffline(sess))
	publish := outboxNext(t, sess)
	require.Equal(t, uint16(7), publish.PacketID)
	require.Equal(t, []byte("blocked"), publish.Payload)
	require.True(t, publish.Dup)
}

func TestOfflineRefillWaitsForOlderDeliveriesToReleaseCredit(t *testing.T) {
	offline := newMemOfflineStore()
	store := newTestClusterStore(t, 7, clustermqtt.NewMachine(nil), offline)
	claim := claimPersistentTestSession(t, store, "occupied-receive-credit")
	server := NewServer(Config{PersistentStore: store, MaxPacketSize: 64 << 10})
	sess := readyPersistentTestSession("occupied-receive-credit", &claim)
	sess.receiveMaximum = 4
	for id := uint16(100); id < 104; id++ {
		sess.qos2Sent[id] = struct{}{}
	}
	for i := 0; i < 80; i++ {
		require.NoError(t, store.EnqueueOffline(t.Context(), sess.clientID, sess.queueGeneration, OfflineMessage{
			Topic: "jobs/one", Payload: make([]byte, 4<<10), QoS: 1,
		}))
	}
	require.True(t, server.refillOffline(sess))
	require.Empty(t, sess.offlineDeliveries, "still-queued payloads should not be claimed")
	require.Empty(t, sess.pendingQoS2)
	require.True(t, sess.offlineMore)

	delete(sess.qos2Sent, 100)
	require.True(t, server.refillOffline(sess))
	require.Len(t, sess.offlineDeliveries, 1)
	require.Equal(t, 1, sess.outbox.len())
	require.Empty(t, sess.pendingQoS2)
}

func TestDurableQoS1CollisionRefillsAfterDirectQoS1Ack(t *testing.T) {
	offline := newMemOfflineStore()
	store := newTestClusterStore(t, 7, clustermqtt.NewMachine(nil), offline)
	claim := claimPersistentTestSession(t, store, "direct-packet-id")
	server := NewServer(Config{PersistentStore: store})
	sess := readyPersistentTestSession("direct-packet-id", &claim)
	// Retained and other non-queue QoS 1 deliveries share the packet ID space.
	sess.inflightQoS1[11] = struct{}{}
	require.NoError(t, store.EnqueueOffline(t.Context(), sess.clientID, sess.queueGeneration, OfflineMessage{
		QueueMessageID: 11, Topic: "jobs/one", Payload: []byte("waiting"), QoS: 1,
	}))

	require.True(t, server.refillOffline(sess))
	require.Zero(t, sess.outbox.len())
	require.True(t, sess.offlineMore)
	require.True(t, server.handlePubAck(sess, 11))
	publish := outboxNext(t, sess)
	require.Equal(t, uint16(11), publish.PacketID)
	require.Equal(t, []byte("waiting"), publish.Payload)
	require.True(t, publish.Dup)
}

type gatedEnqueueStore struct {
	*memOfflineStore
	entered chan struct{}
	release chan struct{}
}

//nolint:gocritic // Test double must implement the value-based OfflineQueueStore contract.
func (g *gatedEnqueueStore) Enqueue(ctx context.Context, queue string, msg OfflineMessage, ttl time.Duration) error {
	g.entered <- struct{}{}
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-g.release:
	}
	return g.memOfflineStore.Enqueue(ctx, queue, msg, ttl)
}

func TestConcurrentLiveQoS1EnqueuesAreNotSerializedByDeliveryLock(t *testing.T) {
	machine := clustermqtt.NewMachine(nil)
	offline := &gatedEnqueueStore{
		memOfflineStore: newMemOfflineStore(), entered: make(chan struct{}, 2), release: make(chan struct{}),
	}
	store := newTestClusterStore(t, 7, machine, offline)
	claim := claimPersistentTestSession(t, store, "concurrent-enqueue")
	server := NewServer(Config{PersistentStore: store})
	sess := readyPersistentTestSession("concurrent-enqueue", &claim)
	registerRegularTestSession(server, sess, "jobs/#")

	results := make(chan error, 2)
	for i := 0; i < 2; i++ {
		go func(i int) {
			_, err := server.route("jobs/one", []byte(fmt.Sprintf("message-%d", i)), 1, Properties{})
			results <- err
		}(i)
	}
	for i := 0; i < 2; i++ {
		select {
		case <-offline.entered:
		case <-time.After(time.Second):
			t.Fatal("durable enqueues were serialized by the session delivery lock")
		}
	}
	close(offline.release)
	require.NoError(t, <-results)
	require.NoError(t, <-results)
}

type failingEnqueueStore struct {
	*memOfflineStore
}

func (f *failingEnqueueStore) Enqueue(context.Context, string, OfflineMessage, time.Duration) error {
	return errors.New("injected durable enqueue failure")
}

// A peer's receiver delivers live only: a persistent session's regular QoS 1
// delivery was enqueued by the origin (cluster-arch.md 4.3), so the receiver
// neither enqueues it again (the failing store would report it) nor sends it.
// A shared delivery stays direct.
func TestPeerReceiverLeavesQueuedDeliveriesToTheOriginButSharedDeliveryStaysDirect(t *testing.T) {
	machine := clustermqtt.NewMachine(nil)
	offline := &failingEnqueueStore{memOfflineStore: newMemOfflineStore()}
	store := newTestClusterStore(t, 7, machine, offline)

	t.Run("regular", func(t *testing.T) {
		claim := claimPersistentTestSession(t, store, "regular")
		server := NewServer(Config{PersistentStore: store})
		sess := readyPersistentTestSession("regular", &claim)
		registerRegularTestSession(server, sess, "jobs/#")
		wire, err := EncodePeerPublish("jobs/one", []byte("payload"), 1, false, Properties{}, nil)
		require.NoError(t, err)
		delivered, err := server.ReceivePeerPublish(t.Context(), wire)
		require.NoError(t, err)
		require.Zero(t, delivered)
		require.Zero(t, sess.outbox.len())
	})

	t.Run("shared", func(t *testing.T) {
		claim := claimPersistentTestSession(t, store, "shared")
		server := NewServer(Config{PersistentStore: store})
		sess := readyPersistentTestSession("shared", &claim)
		registerRegularTestSession(server, sess, "$share/workers/jobs/#")
		target := SharedTarget{ClientID: "shared", Filter: "$share/workers/jobs/#", QoS: 1}
		wire, err := EncodePeerPublish("jobs/one", []byte("payload"), 1, false, Properties{}, []SharedTarget{target})
		require.NoError(t, err)
		delivered, err := server.ReceivePeerPublish(t.Context(), wire)
		require.NoError(t, err)
		require.Equal(t, 1, delivered)
		require.Equal(t, []byte("payload"), outboxNext(t, sess).Payload)
	})
}

type recordingOfflineBatchStore struct {
	*memOfflineStore
	started chan struct{}
	release chan struct{}
	batch   chan int
	once    sync.Once
}

func (s *recordingOfflineBatchStore) Ack(ctx context.Context, queue string, id uint64) error {
	s.once.Do(func() {
		close(s.started)
		select {
		case <-s.release:
		case <-ctx.Done():
		}
	})
	return s.memOfflineStore.Ack(ctx, queue, id)
}

func (s *recordingOfflineBatchStore) AckBatch(ctx context.Context, queue string, ids []uint64) error {
	for _, id := range ids {
		if err := s.memOfflineStore.Ack(ctx, queue, id); err != nil {
			return err
		}
	}
	s.batch <- len(ids)
	return nil
}

func TestDurableQoS1AcksBatchWhileSettlementIsInFlight(t *testing.T) {
	offline := &recordingOfflineBatchStore{
		memOfflineStore: newMemOfflineStore(),
		started:         make(chan struct{}),
		release:         make(chan struct{}),
		batch:           make(chan int, 1),
	}
	release := sync.OnceFunc(func() { close(offline.release) })
	t.Cleanup(release)
	store := newTestClusterStore(t, 7, clustermqtt.NewMachine(nil), offline)
	claim := claimPersistentTestSession(t, store, "batched-ack")
	srv := NewServer(Config{PersistentStore: store})
	sess := readyPersistentTestSession("batched-ack", &claim)
	registerRegularTestSession(srv, sess, "jobs/#")
	var ids []uint16
	for range 3 {
		_, err := srv.route("jobs/batched", []byte("ack"), 1, Properties{})
		require.NoError(t, err)
		packet := sess.outbox.pop(time.Second)
		require.NotNil(t, packet, "timed out waiting for a durable publish")
		ids = append(ids, packet.PacketID)
	}
	require.True(t, srv.handlePubAck(sess, ids[0]))
	select {
	case <-offline.started:
	case <-time.After(time.Second):
		t.Fatal("first ACK did not begin settlement")
	}
	require.True(t, srv.handlePubAck(sess, ids[1]))
	require.True(t, srv.handlePubAck(sess, ids[2]))
	require.True(t, srv.handlePubAck(sess, ids[2])) // duplicate ACK takes no window credit
	release()
	select {
	case count := <-offline.batch:
		require.Equal(t, 2, count)
	case <-time.After(time.Second):
		t.Fatal("pending ACKs were not settled as a batch")
	}
	require.Eventually(t, func() bool {
		sess.inflightMu.Lock()
		defer sess.inflightMu.Unlock()
		return len(sess.offlineDeliveries) == 0 && len(sess.inflightQoS1) == 0
	}, time.Second, time.Millisecond)
}

type firstDrainGate struct {
	*memOfflineStore
	claimed chan struct{}
	release chan struct{}
	once    sync.Once
}

func (s *firstDrainGate) Drain(ctx context.Context, queue string, count int) ([]OfflineMessage, error) {
	messages, err := s.memOfflineStore.Drain(ctx, queue, count)
	s.once.Do(func() {
		close(s.claimed)
		select {
		case <-s.release:
		case <-ctx.Done():
		}
	})
	return messages, err
}

func TestLiveQoS1RefillDeliversEnqueueDuringClaim(t *testing.T) {
	offline := &firstDrainGate{
		memOfflineStore: newMemOfflineStore(),
		claimed:         make(chan struct{}),
		release:         make(chan struct{}),
	}
	release := sync.OnceFunc(func() { close(offline.release) })
	t.Cleanup(release)
	store := newTestClusterStore(t, 7, clustermqtt.NewMachine(nil), offline)
	claim := claimPersistentTestSession(t, store, "refill-during-claim")
	srv := NewServer(Config{PersistentStore: store})
	sess := readyPersistentTestSession("refill-during-claim", &claim)
	registerRegularTestSession(srv, sess, "jobs/#")

	for _, payload := range []string{"first", "second"} {
		result := make(chan error, 1)
		go func() {
			_, err := srv.route("jobs/live", []byte(payload), 1, Properties{})
			result <- err
		}()
		select {
		case err := <-result:
			require.NoError(t, err)
		case <-time.After(time.Second):
			t.Fatal("publishing waited on the subscriber's durable claim")
		}
		select {
		case <-offline.claimed:
		case <-time.After(time.Second):
			t.Fatal("subscriber did not claim the first publish")
		}
	}
	release()
	for _, payload := range []string{"first", "second"} {
		packet := sess.outbox.pop(time.Second)
		require.NotNil(t, packet, "subscriber did not receive %q", payload)
		require.Equal(t, payload, string(packet.Payload))
	}
}

// A session queue keeps at most mqtt.prefetch QoS 1 deliveries unacknowledged
// under a larger Receive Maximum, as RabbitMQ's mqtt.prefetch does
// (https://www.rabbitmq.com/docs/mqtt, Flow Control); the setting raises or
// lowers it.
func TestPersistentQoS1WindowIsMQTTPrefetch(t *testing.T) {
	for _, tc := range []struct {
		prefetch, want int
	}{{0, DefaultPrefetch}, {4, 4}, {10, 10}, {defaultOutboxSize + 1, defaultOutboxSize + 1}, {2000, 2000}} {
		t.Run(fmt.Sprint(tc.prefetch), func(t *testing.T) {
			require.Equal(t, 16, DefaultPrefetch)
			store := newTestClusterStore(t, 7, clustermqtt.NewMachine(nil), newMemOfflineStore())
			claim := claimPersistentTestSession(t, store, "prefetch-window")
			server := NewServer(Config{PersistentStore: store, Prefetch: tc.prefetch})
			sess := readyPersistentTestSession("prefetch-window", &claim)
			sess.receiveMaximum = uint16(max(2*DefaultPrefetch, tc.want+1))
			require.Greater(t, int(sess.receiveMaximum), tc.want, "the client's Receive Maximum does not bind")
			// No writer runs, so the whole window waits in the outbox the
			// gateway sizes for this session: above defaultOutboxSize too.
			sess.outbox = server.newSessionOutbox(sess)
			for i := range max(20, tc.want+1) {
				require.NoError(t, store.EnqueueOffline(t.Context(), sess.clientID, sess.queueGeneration,
					OfflineMessage{QueueMessageID: uint64(i + 1), Topic: "jobs/one", Payload: []byte{byte(i)}, QoS: 1}))
			}
			require.True(t, server.refillOffline(sess))
			require.Equal(t, tc.want, sess.outbox.len())
			sess.inflightMu.Lock()
			defer sess.inflightMu.Unlock()
			require.Len(t, sess.offlineDeliveries, tc.want)
		})
	}
}
