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

// directSubmitter applies commands directly to a local clustermqtt.Machine (simulating committed Raft apply).
type directSubmitter struct {
	mu      sync.Mutex
	machine *clustermqtt.Machine
}

func (d *directSubmitter) SubmitMQTT(_ context.Context, cmd []byte) ([]byte, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.machine.Apply(cmd), nil
}

// memOfflineStore is an in-memory OfflineQueueStore test double modeling clusterqueue semantics.
type memOfflineStore struct {
	mu     sync.Mutex
	queues map[string][]OfflineMessage
	args   map[string]map[string]any
}

func newMemOfflineStore() *memOfflineStore {
	return &memOfflineStore{
		queues: make(map[string][]OfflineMessage),
		args:   make(map[string]map[string]any),
	}
}

func (m *memOfflineStore) EnsureQueue(_ context.Context, queueName string, args map[string]any) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if _, ok := m.queues[queueName]; !ok {
		m.queues[queueName] = nil
	}
	cp := make(map[string]any, len(args))
	for k, v := range args {
		cp[k] = v
	}
	m.args[queueName] = cp
	return nil
}

func (m *memOfflineStore) DeleteQueue(_ context.Context, queueName string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	delete(m.queues, queueName)
	delete(m.args, queueName)
	return nil
}

func (m *memOfflineStore) Enqueue(_ context.Context, queueName string, msg OfflineMessage, _ time.Duration) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.queues[queueName] = append(m.queues[queueName], msg)
	return nil
}

func (m *memOfflineStore) Drain(_ context.Context, queueName string, maxCount int) ([]OfflineMessage, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	q := m.queues[queueName]
	if len(q) == 0 {
		return nil, nil
	}
	n := len(q)
	if maxCount > 0 && maxCount < n {
		n = maxCount
	}
	out := make([]OfflineMessage, n)
	copy(out, q[:n])
	m.queues[queueName] = q[n:]
	return out, nil
}

func newTestClusterStore(t testing.TB, nodeID uint64, machine *clustermqtt.Machine, offline OfflineQueueStore) *ClusterSessionStore {
	t.Helper()
	store, err := NewClusterSessionStore(ClusterStoreConfig{
		NodeID:            nodeID,
		Machine:           machine,
		Submitter:         &directSubmitter{machine: machine},
		OfflineQueues:     offline,
		DefaultMessageTTL: 5 * time.Minute,
		Now:               func() time.Time { return time.Unix(0, 10_000) },
	})
	require.NoError(t, err)
	return store
}

func TestClusterStoreSessionTakeoverAndOfflineQueue(t *testing.T) {
	var store1 *ClusterSessionStore
	machine := clustermqtt.NewMachine(func(ev clustermqtt.ChangeEvent) {
		if store1 != nil {
			store1.OnChange(ev)
		}
	})
	offline := newMemOfflineStore()
	store1 = newTestClusterStore(t, 1, machine, offline)
	store2 := newTestClusterStore(t, 2, machine, offline)

	ctx := context.Background()

	// Node 1 claims persistent session with 60s expiry.
	res1, err := store1.ClaimSession(ctx, ClaimSessionRequest{
		ClientID:        "sensor-42",
		CleanSession:    false,
		SessionExpiryNS: int64(60 * time.Second),
		NowUnixNS:       1_000,
	})
	require.NoError(t, err)
	require.Equal(t, uint64(1), res1.Epoch)
	require.False(t, res1.SessionPresent)
	require.Equal(t, uint64(0), res1.PrevOwnerNodeID)

	// Verify offline queue was created with x-expires and x-message-ttl.
	qName := OfflineSessionQueueName("sensor-42")
	require.Contains(t, offline.args, qName)
	require.Equal(t, int64(60_000), offline.args[qName]["x-expires"])
	require.Equal(t, int64(300_000), offline.args[qName]["x-message-ttl"])

	// Save subscription and QoS 2 inbound PID.
	fenced, err := store1.SaveSubscription(ctx, "sensor-42", res1.Epoch, clustermqtt.SubscriptionRecord{
		Filter: "factory/+/alerts",
		QoS:    2,
	}, 1_500)
	require.NoError(t, err)
	require.False(t, fenced)

	dup, fenced, err := store1.RecordQoS2Inbound(ctx, "sensor-42", res1.Epoch, 17, 1_600)
	require.NoError(t, err)
	require.False(t, dup)
	require.False(t, fenced)

	// Enqueue offline messages: QoS 0 ignored, QoS 1 & 2 persisted.
	require.NoError(t, store1.EnqueueOffline(ctx, "sensor-42", OfflineMessage{Topic: "t", Payload: []byte("q0"), QoS: 0}))
	require.NoError(t, store1.EnqueueOffline(ctx, "sensor-42", OfflineMessage{Topic: "t", Payload: []byte("q1"), QoS: 1}))
	require.NoError(t, store1.EnqueueOffline(ctx, "sensor-42", OfflineMessage{Topic: "t", Payload: []byte("q2"), QoS: 2}))

	// Node 2 takes over the session without Node 1 having disconnected yet.
	res2, err := store2.ClaimSession(ctx, ClaimSessionRequest{
		ClientID:        "sensor-42",
		CleanSession:    false,
		SessionExpiryNS: int64(60 * time.Second),
		NowUnixNS:       2_000,
	})
	require.NoError(t, err)
	require.Equal(t, uint64(2), res2.Epoch)
	require.Equal(t, uint64(1), res2.PrevOwnerNodeID)
	require.Equal(t, uint64(1), res2.PrevEpoch)
	require.True(t, res2.PrevConnected)
	require.True(t, res2.SessionPresent)
	require.Contains(t, res2.Subscriptions, "factory/+/alerts")
	require.Contains(t, res2.QoS2InboundPIDs, uint16(17))

	// Node 1's stale disconnect is fenced and does NOT tear down Node 2's session or queue.
	fenced, err = store1.Disconnect(ctx, DisconnectRequest{
		ClientID:  "sensor-42",
		Epoch:     res1.Epoch,
		NowUnixNS: 2_500,
	})
	require.NoError(t, err)
	require.True(t, fenced)

	// Node 2 drains the 2 durable offline messages in FIFO order.
	drained, err := store2.DrainOffline(ctx, "sensor-42", 10)
	require.NoError(t, err)
	require.Len(t, drained, 2)
	require.Equal(t, []byte("q1"), drained[0].Payload)
	require.Equal(t, []byte("q2"), drained[1].Payload)

	// CleanSession=true deletes the offline queue.
	res3, err := store2.ClaimSession(ctx, ClaimSessionRequest{
		ClientID:     "sensor-42",
		CleanSession: true,
		NowUnixNS:    3_000,
	})
	require.NoError(t, err)
	require.False(t, res3.SessionPresent)
	require.NotContains(t, offline.queues, qName)
}

func TestClusterStoreSharedSubscriptionQueues(t *testing.T) {
	machine := clustermqtt.NewMachine(nil)
	offline := newMemOfflineStore()
	store := newTestClusterStore(t, 1, machine, offline)

	ctx := context.Background()
	require.NoError(t, store.EnqueueShared(ctx, "workers", "jobs/#", OfflineMessage{
		Topic:   "jobs/resize",
		Payload: []byte("img-1"),
		QoS:     1,
	}))
	require.NoError(t, store.EnqueueShared(ctx, "workers", "jobs/#", OfflineMessage{
		Topic:   "jobs/resize",
		Payload: []byte("img-2"),
		QoS:     1,
	}))

	batch, err := store.DrainShared(ctx, "workers", "jobs/#", 1)
	require.NoError(t, err)
	require.Len(t, batch, 1)
	require.Equal(t, []byte("img-1"), batch[0].Payload)

	batch, err = store.DrainShared(ctx, "workers", "jobs/#", 5)
	require.NoError(t, err)
	require.Len(t, batch, 1)
	require.Equal(t, []byte("img-2"), batch[0].Payload)
}

func TestClusterStoreRetainedTrieSyncAndRestore(t *testing.T) {
	var store *ClusterSessionStore
	machine := clustermqtt.NewMachine(func(ev clustermqtt.ChangeEvent) {
		if store != nil {
			store.OnChange(ev)
		}
	})
	store = newTestClusterStore(t, 1, machine, nil)

	ctx := context.Background()
	pf := byte(1)
	require.NoError(t, store.SetRetained(ctx, RetainedMessage{
		Topic:   "sensors/floor1/temp",
		Payload: []byte("21.4"),
		QoS:     1,
		Properties: Properties{
			PayloadFormatIndicator: &pf,
			ContentType:            "text/plain",
		},
		TimestampUnixNS: 1_000,
		ExpiresAtUnixNS: 50_000,
	}))
	require.NoError(t, store.SetRetained(ctx, RetainedMessage{
		Topic:           "sensors/floor2/temp",
		Payload:         []byte("23.0"),
		QoS:             1,
		TimestampUnixNS: 1_000,
	}))

	// 0-RTT wildcard match via local trie.
	matched := store.MatchRetained("sensors/+/temp", 2_000)
	require.Len(t, matched, 2)
	require.Equal(t, "sensors/floor1/temp", matched[0].Topic)
	require.Equal(t, "sensors/floor2/temp", matched[1].Topic)

	// Expire removes expired retained message from both Raft machine and local trie.
	expSess, expRet, err := store.Expire(ctx, 50_000)
	require.NoError(t, err)
	require.Equal(t, uint32(0), expSess)
	require.Equal(t, uint32(1), expRet)

	matched = store.MatchRetained("sensors/+/temp", 50_000)
	require.Len(t, matched, 1)
	require.Equal(t, "sensors/floor2/temp", matched[0].Topic)

	// Snapshot + Restore onto a fresh replica rebuilds local trie automatically.
	snap, err := machine.Snapshot()
	require.NoError(t, err)

	var replicaStore *ClusterSessionStore
	replicaMachine := clustermqtt.NewMachine(func(ev clustermqtt.ChangeEvent) {
		if replicaStore != nil {
			replicaStore.OnChange(ev)
		}
	})
	replicaStore = newTestClusterStore(t, 2, replicaMachine, nil)
	require.NoError(t, replicaMachine.Restore(snap))

	got, ok := replicaStore.GetRetained("sensors/floor2/temp", 50_000)
	require.True(t, ok)
	require.Equal(t, []byte("23.0"), got.Payload)
}

func TestClusterStoreFollowerStaleMachineClaimSessionReturnsRestoredState(t *testing.T) {
	leaderMachine := clustermqtt.NewMachine(nil)
	followerMachine := clustermqtt.NewMachine(nil) // Intentionally lags behind leaderMachine.

	leaderSubmitter := &directSubmitter{machine: leaderMachine}
	leaderStore, err := NewClusterSessionStore(ClusterStoreConfig{
		NodeID:    1,
		Machine:   leaderMachine,
		Submitter: leaderSubmitter,
		Now:       func() time.Time { return time.Unix(0, 10_000) },
	})
	require.NoError(t, err)

	// Follower store submits Raft proposals to leaderMachine, while its local followerMachine
	// has NOT yet applied OpClaimSession or any prior entries.
	followerStore, err := NewClusterSessionStore(ClusterStoreConfig{
		NodeID:    2,
		Machine:   followerMachine,
		Submitter: leaderSubmitter,
		Now:       func() time.Time { return time.Unix(0, 10_000) },
	})
	require.NoError(t, err)

	ctx := context.Background()
	res1, err := leaderStore.ClaimSession(ctx, ClaimSessionRequest{
		ClientID:        "stale-follower-client",
		CleanSession:    false,
		SessionExpiryNS: clustermqtt.SessionNeverExpires,
		NowUnixNS:       1_000,
	})
	require.NoError(t, err)

	fenced, err := leaderStore.SaveSubscription(ctx, "stale-follower-client", res1.Epoch, clustermqtt.SubscriptionRecord{
		Filter: "telemetry/+/metrics",
		QoS:    2,
		SubID:  7,
	}, 1_100)
	require.NoError(t, err)
	require.False(t, fenced)

	fenced, err = leaderStore.SaveSubscription(ctx, "stale-follower-client", res1.Epoch, clustermqtt.SubscriptionRecord{
		Filter: "alerts/#",
		QoS:    1,
	}, 1_200)
	require.NoError(t, err)
	require.False(t, fenced)

	dup, fenced, err := leaderStore.RecordQoS2Inbound(ctx, "stale-follower-client", res1.Epoch, 101, 1_300)
	require.NoError(t, err)
	require.False(t, dup)
	require.False(t, fenced)

	dup, fenced, err = leaderStore.RecordQoS2Inbound(ctx, "stale-follower-client", res1.Epoch, 202, 1_400)
	require.NoError(t, err)
	require.False(t, dup)
	require.False(t, fenced)

	// Sanity check: followerMachine has zero sessions locally.
	require.Equal(t, 0, followerMachine.SessionCount())

	// Follower claims the session; ClaimSession MUST return all restored Subscriptions
	// and QoS2InboundPIDs from the Raft Reply despite followerMachine being stale.
	res2, err := followerStore.ClaimSession(ctx, ClaimSessionRequest{
		ClientID:        "stale-follower-client",
		CleanSession:    false,
		SessionExpiryNS: clustermqtt.SessionNeverExpires,
		NowUnixNS:       2_000,
	})
	require.NoError(t, err)
	require.Equal(t, uint64(2), res2.Epoch)
	require.True(t, res2.SessionPresent)
	require.Equal(t, uint64(1), res2.PrevOwnerNodeID)
	require.Len(t, res2.Subscriptions, 2)
	require.Equal(t, clustermqtt.SubscriptionRecord{Filter: "telemetry/+/metrics", QoS: 2, SubID: 7}, res2.Subscriptions["telemetry/+/metrics"])
	require.Equal(t, clustermqtt.SubscriptionRecord{Filter: "alerts/#", QoS: 1}, res2.Subscriptions["alerts/#"])
	require.Len(t, res2.QoS2InboundPIDs, 2)
	require.Contains(t, res2.QoS2InboundPIDs, uint16(101))
	require.Contains(t, res2.QoS2InboundPIDs, uint16(202))
}

func TestClusterStoreMQTT5DisconnectExpiryZeroDeletesSessionAndOfflineQueue(t *testing.T) {
	machine := clustermqtt.NewMachine(nil)
	offline := newMemOfflineStore()
	store := newTestClusterStore(t, 1, machine, offline)

	ctx := context.Background()
	res, err := store.ClaimSession(ctx, ClaimSessionRequest{
		ClientID:        "mqtt5-client",
		CleanSession:    false,
		SessionExpiryNS: int64(60 * time.Second),
		NowUnixNS:       1_000,
	})
	require.NoError(t, err)

	qName := OfflineSessionQueueName("mqtt5-client")
	require.Contains(t, offline.queues, qName)
	require.NoError(t, store.EnqueueOffline(ctx, "mqtt5-client", OfflineMessage{
		Topic:   "events/1",
		Payload: []byte("queued"),
		QoS:     1,
	}))

	// MQTT 5.0 DISCONNECT with SessionExpiryInterval=0 override MUST delete both
	// the Raft session record and the offline queue immediately.
	fenced, err := store.Disconnect(ctx, DisconnectRequest{
		ClientID:                 "mqtt5-client",
		Epoch:                    res.Epoch,
		CleanSession:             false,
		ClearWill:                true,
		HasSessionExpiryOverride: true,
		SessionExpiryNS:          0,
		NowUnixNS:                2_000,
	})
	require.NoError(t, err)
	require.False(t, fenced)

	_, ok := store.Session("mqtt5-client")
	require.False(t, ok, "Raft session must be deleted immediately on SessionExpiryInterval=0 disconnect")
	require.NotContains(t, offline.queues, qName, "offline queue must be deleted immediately on SessionExpiryInterval=0 disconnect")
}

type failingOfflineStore struct {
	*memOfflineStore
	ensureErr error
	deleteErr error
}

func (f *failingOfflineStore) EnsureQueue(ctx context.Context, queueName string, args map[string]any) error {
	if f.ensureErr != nil {
		return f.ensureErr
	}
	return f.memOfflineStore.EnsureQueue(ctx, queueName, args)
}

func (f *failingOfflineStore) DeleteQueue(ctx context.Context, queueName string) error {
	if f.deleteErr != nil {
		return f.deleteErr
	}
	return f.memOfflineStore.DeleteQueue(ctx, queueName)
}

func TestClusterStoreClaimSessionOfflineErrorRollsBackAndReturnsEpoch(t *testing.T) {
	ctx := context.Background()

	t.Run("persistent EnsureQueue failure rolls back to disconnected and returns committed epoch", func(t *testing.T) {
		machine := clustermqtt.NewMachine(nil)
		offline := &failingOfflineStore{
			memOfflineStore: newMemOfflineStore(),
			ensureErr:       errors.New("queue backend unavailable"),
		}
		store := newTestClusterStore(t, 1, machine, offline)

		res, err := store.ClaimSession(ctx, ClaimSessionRequest{
			ClientID:        "rollback-persist",
			CleanSession:    false,
			SessionExpiryNS: int64(30 * time.Second),
			Will:            &clustermqtt.WillRecord{Topic: "status/c", Payload: []byte("down"), QoS: 1},
			NowUnixNS:       1_000,
		})
		require.Error(t, err)
		require.Equal(t, uint64(1), res.Epoch)

		sess, ok := machine.Session("rollback-persist")
		require.True(t, ok)
		require.False(t, sess.Connected, "failed claim must roll back Connected=false so session is not stranded")
		require.Nil(t, sess.Will, "rollback must clear Will to avoid spurious LWT")
	})

	t.Run("clean DeleteQueue failure rolls back and deletes ephemeral session", func(t *testing.T) {
		machine := clustermqtt.NewMachine(nil)
		offline := &failingOfflineStore{
			memOfflineStore: newMemOfflineStore(),
			deleteErr:       errors.New("delete failed"),
		}
		store := newTestClusterStore(t, 1, machine, offline)

		res, err := store.ClaimSession(ctx, ClaimSessionRequest{
			ClientID:     "rollback-clean",
			CleanSession: true,
			NowUnixNS:    1_000,
		})
		require.Error(t, err)
		require.Equal(t, uint64(1), res.Epoch)

		_, ok := machine.Session("rollback-clean")
		require.False(t, ok, "failed clean claim rollback must delete ephemeral session")
	})
}

func BenchmarkClusterStore_ClaimSession(b *testing.B) {
	machine := clustermqtt.NewMachine(nil)
	offline := newMemOfflineStore()
	store := newTestClusterStore(b, 1, machine, offline)
	ctx := context.Background()

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		_, err := store.ClaimSession(ctx, ClaimSessionRequest{
			ClientID:        fmt.Sprintf("bench-client-%04d", i&255),
			CleanSession:    false,
			SessionExpiryNS: int64(time.Minute),
			NowUnixNS:       int64(i + 1),
		})
		if err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkClusterStore_SetRetained(b *testing.B) {
	var store *ClusterSessionStore
	machine := clustermqtt.NewMachine(func(ev clustermqtt.ChangeEvent) {
		if store != nil {
			store.OnChange(ev)
		}
	})
	store = newTestClusterStore(b, 1, machine, nil)
	ctx := context.Background()
	payload := make([]byte, 128)
	topics := make([]string, 256)
	for i := range topics {
		topics[i] = fmt.Sprintf("telemetry/rack-%d/node-%d/cpu", i%16, i)
	}

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		err := store.SetRetained(ctx, RetainedMessage{
			Topic:           topics[i&255],
			Payload:         payload,
			QoS:             1,
			TimestampUnixNS: int64(i + 1),
		})
		if err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkClusterStore_MatchRetained(b *testing.B) {
	var store *ClusterSessionStore
	machine := clustermqtt.NewMachine(func(ev clustermqtt.ChangeEvent) {
		if store != nil {
			store.OnChange(ev)
		}
	})
	store = newTestClusterStore(b, 1, machine, nil)
	ctx := context.Background()
	payload := []byte("42.0")
	for i := 0; i < 500; i++ {
		if err := store.SetRetained(ctx, RetainedMessage{
			Topic:           fmt.Sprintf("sensors/floor-%d/room-%d/temp", i%10, i),
			Payload:         payload,
			QoS:             1,
			TimestampUnixNS: 1_000,
		}); err != nil {
			b.Fatal(err)
		}
	}

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		res := store.MatchRetained("sensors/floor-3/+/temp", 2_000)
		if len(res) == 0 {
			b.Fatal("expected matches")
		}
	}
}

func BenchmarkClusterStore_OfflineDrain(b *testing.B) {
	machine := clustermqtt.NewMachine(nil)
	offline := newMemOfflineStore()
	store := newTestClusterStore(b, 1, machine, offline)
	ctx := context.Background()
	msg := OfflineMessage{
		Topic:   "orders/new",
		Payload: make([]byte, 128),
		QoS:     1,
	}

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		for j := 0; j < 16; j++ {
			if err := store.EnqueueOffline(ctx, "offline-client", msg); err != nil {
				b.Fatal(err)
			}
		}
		msgs, err := store.DrainOffline(ctx, "offline-client", 16)
		if err != nil || len(msgs) != 16 {
			b.Fatalf("drain failed: len=%d err=%v", len(msgs), err)
		}
	}
}
