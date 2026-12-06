package mqtt

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/maxpert/amqp-go/interfaces"
	"github.com/maxpert/amqp-go/internal/clustermqtt"
	"github.com/stretchr/testify/require"
)

// directSubmitter applies commands directly to a local clustermqtt.Machine (simulating committed Raft apply).
type directSubmitter struct {
	mu      sync.Mutex
	machine *clustermqtt.Machine
}

type expiryCountingSubmitter struct {
	mu      sync.Mutex
	machine *clustermqtt.Machine
	count   int
}

type barrierCatchupSubmitter struct {
	leader   *clustermqtt.Machine
	follower *clustermqtt.Machine
}

type aheadBarrierSubmitter struct{}

func (aheadBarrierSubmitter) SubmitMQTT(_ context.Context, _ []byte) ([]byte, error) {
	return clustermqtt.EncodeReply(clustermqtt.Reply{Epoch: 1}), nil
}

type failSecondWillCompletionSubmitter struct {
	machine     *clustermqtt.Machine
	completions int
}

type failOnceWillBridge struct {
	mu    sync.Mutex
	calls int
}

func (b *failOnceWillBridge) PublishMQTT(string, []byte, uint8, bool) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.calls++
	if b.calls == 1 {
		return errors.New("transient bridge failure")
	}
	return nil
}

func (s *failSecondWillCompletionSubmitter) SubmitMQTT(_ context.Context, raw []byte) ([]byte, error) {
	cmd, err := clustermqtt.DecodeCommand(raw)
	if err != nil {
		return nil, err
	}
	if cmd.Op == clustermqtt.OpDisconnectSession && cmd.DisconnectSession.ClearWill {
		s.completions++
		if s.completions == 2 {
			return nil, errors.New("injected completion failure")
		}
	}
	return s.machine.Apply(raw), nil
}

func (s *barrierCatchupSubmitter) SubmitMQTT(_ context.Context, raw []byte) ([]byte, error) {
	cmd, err := clustermqtt.DecodeCommand(raw)
	if err != nil {
		return nil, err
	}
	reply := s.leader.Apply(raw)
	if cmd.Op == clustermqtt.OpRecoveryFence {
		snapshot, err := s.leader.Snapshot()
		if err != nil {
			return nil, err
		}
		if err := s.follower.Restore(snapshot); err != nil {
			return nil, err
		}
	}
	return reply, nil
}

func (d *directSubmitter) SubmitMQTT(_ context.Context, cmd []byte) ([]byte, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.machine.Apply(cmd), nil
}

func (s *expiryCountingSubmitter) SubmitMQTT(_ context.Context, command []byte) ([]byte, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.count++
	return s.machine.Apply(command), nil
}

func (s *expiryCountingSubmitter) Count() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.count
}

// memOfflineStore is an in-memory OfflineQueueStore test double modeling clusterqueue semantics.
type memOfflineStore struct {
	mu            sync.Mutex
	queues        map[string][]OfflineMessage
	args          map[string]map[string]any
	nextID        uint64
	nextMessageID uint64
	inflight      map[uint64]struct {
		queue string
		msg   OfflineMessage
	}
	beforeDelete func(string)
}

func newMemOfflineStore() *memOfflineStore {
	return &memOfflineStore{
		queues: make(map[string][]OfflineMessage),
		args:   make(map[string]map[string]any),
		inflight: make(map[uint64]struct {
			queue string
			msg   OfflineMessage
		}),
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
	if m.beforeDelete != nil {
		m.beforeDelete(queueName)
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	delete(m.queues, queueName)
	delete(m.args, queueName)
	return nil
}

func (m *memOfflineStore) Enqueue(_ context.Context, queueName string, msg OfflineMessage, _ time.Duration) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if msg.QueueMessageID == 0 {
		m.nextMessageID++
		msg.QueueMessageID = m.nextMessageID
	} else if msg.QueueMessageID > m.nextMessageID {
		m.nextMessageID = msg.QueueMessageID
	}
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
	for i := range out {
		if out[i].QueueMessageID == 0 {
			m.nextMessageID++
			out[i].QueueMessageID = m.nextMessageID
		} else if out[i].QueueMessageID > m.nextMessageID {
			m.nextMessageID = out[i].QueueMessageID
		}
		m.nextID++
		out[i].DeliveryID = m.nextID
		m.inflight[m.nextID] = struct {
			queue string
			msg   OfflineMessage
		}{queueName, out[i]}
	}
	return out, nil
}

func (m *memOfflineStore) Ack(_ context.Context, _ string, deliveryID uint64) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	delete(m.inflight, deliveryID)
	return nil
}

func (m *memOfflineStore) Requeue(_ context.Context, _ string, deliveryID uint64) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	delivery, ok := m.inflight[deliveryID]
	if !ok {
		return nil
	}
	delete(m.inflight, deliveryID)
	delivery.msg.DeliveryID = 0
	delivery.msg.Redelivered = true
	m.queues[delivery.queue] = append([]OfflineMessage{delivery.msg}, m.queues[delivery.queue]...)
	return nil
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

// subscribeOnPeer connects a clean session to node nodeID with a QoS 0
// subscription to filter: a live interest that makes publishes elsewhere
// forward to that node.
func subscribeOnPeer(t testing.TB, machine *clustermqtt.Machine, nodeID uint64, clientID, filter string) {
	t.Helper()
	peer := newTestClusterStore(t, nodeID, machine, nil)
	claim, err := peer.ClaimSession(context.Background(), ClaimSessionRequest{ClientID: clientID, CleanSession: true, NowUnixNS: 1})
	require.NoError(t, err)
	fenced, err := peer.SaveSubscription(context.Background(), clientID, claim.Epoch, clustermqtt.SubscriptionRecord{Filter: filter}, 1)
	require.NoError(t, err)
	require.False(t, fenced)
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

	// The expiry sweep removes session queues relative to disconnect time;
	// x-expires would incorrectly run while the client is connected.
	qName := clustermqtt.SessionQueueName("sensor-42", res1.QueueGeneration)
	require.Contains(t, offline.args, qName)
	require.NotContains(t, offline.args[qName], "x-expires")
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

	// Enqueue offline messages: a persistent session's queue keeps every QoS
	// (RabbitMQ: a classic queue when the session expiry is not 0).
	require.NoError(t, store1.EnqueueOffline(ctx, "sensor-42", res1.QueueGeneration, OfflineMessage{Topic: "t", Payload: []byte("q0"), QoS: 0}))
	require.NoError(t, store1.EnqueueOffline(ctx, "sensor-42", res1.QueueGeneration, OfflineMessage{Topic: "t", Payload: []byte("q1"), QoS: 1}))
	require.NoError(t, store1.EnqueueOffline(ctx, "sensor-42", res1.QueueGeneration, OfflineMessage{Topic: "t", Payload: []byte("q2"), QoS: 2}))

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
	require.Equal(t, res1.QueueGeneration, res2.QueueGeneration)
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

	// Node 2 drains the 3 durable offline messages in FIFO order.
	drained, err := store2.DrainOffline(ctx, "sensor-42", res2.QueueGeneration, 10)
	require.NoError(t, err)
	require.Len(t, drained, 3)
	require.Equal(t, []byte("q0"), drained[0].Payload)
	require.Equal(t, byte(0), drained[0].QoS)
	require.Equal(t, []byte("q1"), drained[1].Payload)
	require.Equal(t, []byte("q2"), drained[2].Payload)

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

	// 0-RTT lookup in the local copy.
	_, ok := store.GetRetained("sensors/floor1/temp", 2_000)
	require.True(t, ok)
	_, ok = store.GetRetained("sensors/floor2/temp", 2_000)
	require.True(t, ok)

	// Expire removes expired retained message from both Raft machine and local trie.
	expSess, expRet, err := store.Expire(ctx, 50_000)
	require.NoError(t, err)
	require.Equal(t, uint32(0), expSess)
	require.Equal(t, uint32(1), expRet)

	_, ok = store.GetRetained("sensors/floor1/temp", 50_000)
	require.False(t, ok)
	_, ok = store.GetRetained("sensors/floor2/temp", 50_000)
	require.True(t, ok)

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

func TestClusterStoreExpiryDeletesDurableOfflineQueue(t *testing.T) {
	machine := clustermqtt.NewMachine(nil)
	offline := newMemOfflineStore()
	store := newTestClusterStore(t, 1, machine, offline)
	ctx := context.Background()
	claim, err := store.ClaimSession(ctx, ClaimSessionRequest{
		ClientID: "expires", SessionExpiryNS: 10, NowUnixNS: 100,
	})
	require.NoError(t, err)
	qName := clustermqtt.SessionQueueName("expires", claim.QueueGeneration)
	_, ok := offline.queues[qName]
	require.True(t, ok)
	_, err = store.Disconnect(ctx, DisconnectRequest{ClientID: "expires", Epoch: claim.Epoch, NowUnixNS: 200})
	require.NoError(t, err)
	expired, _, err := store.Expire(ctx, 210)
	require.NoError(t, err)
	require.Equal(t, uint32(1), expired)
	_, ok = offline.queues[qName]
	require.False(t, ok)
}

func TestClusterStoreExpireDueSkipsIdleConsensusAndKeepsManualSemantics(t *testing.T) {
	machine := clustermqtt.NewMachine(nil)
	submitter := &expiryCountingSubmitter{machine: machine}
	offline := newMemOfflineStore()
	store, err := NewClusterSessionStore(ClusterStoreConfig{
		NodeID:        1,
		Machine:       machine,
		Submitter:     submitter,
		OfflineQueues: offline,
		Now:           func() time.Time { return time.Unix(0, 1_000) },
	})
	require.NoError(t, err)
	ctx := context.Background()

	// With no configured deadline, the periodic operation is entirely local.
	expiredSessions, expiredRetained, err := store.ExpireDue(ctx, 100)
	require.NoError(t, err)
	require.Zero(t, expiredSessions)
	require.Zero(t, expiredRetained)
	require.Zero(t, submitter.Count())

	claim, err := store.ClaimSession(ctx, ClaimSessionRequest{
		ClientID: "due", SessionExpiryNS: 10, NowUnixNS: 100,
	})
	require.NoError(t, err)
	_, err = store.Disconnect(ctx, DisconnectRequest{ClientID: "due", Epoch: claim.Epoch, NowUnixNS: 200})
	require.NoError(t, err)
	require.Equal(t, 2, submitter.Count())

	queue := clustermqtt.SessionQueueName("due", claim.QueueGeneration)
	_, ok := offline.queues[queue]
	require.True(t, ok)

	_, _, err = store.ExpireDue(ctx, 209)
	require.NoError(t, err)
	require.Equal(t, 2, submitter.Count(), "future deadline must not propose an expiry command")

	expiredSessions, expiredRetained, err = store.ExpireDue(ctx, 210)
	require.NoError(t, err)
	require.Equal(t, uint32(1), expiredSessions)
	require.Zero(t, expiredRetained)
	require.Equal(t, 3, submitter.Count())
	_, ok = offline.queues[queue]
	require.False(t, ok, "due periodic expiry must retain offline queue cleanup")

	_, _, err = store.ExpireDue(ctx, 220)
	require.NoError(t, err)
	require.Equal(t, 3, submitter.Count(), "idle sweep after cleanup must remain local")

	// Explicit/manual expiry remains unconditional even with no deadline.
	_, _, err = store.Expire(ctx, 220)
	require.NoError(t, err)
	require.Equal(t, 4, submitter.Count())
}

func TestClusterStoreStaleExpiryDeletionCannotDeleteReplacementQueue(t *testing.T) {
	machine := clustermqtt.NewMachine(nil)
	offline := newMemOfflineStore()
	store := newTestClusterStore(t, 1, machine, offline)
	ctx := context.Background()

	old, err := store.ClaimSession(ctx, ClaimSessionRequest{
		ClientID: "replaced", SessionExpiryNS: 10, NowUnixNS: 100,
	})
	require.NoError(t, err)
	_, err = store.Disconnect(ctx, DisconnectRequest{ClientID: "replaced", Epoch: old.Epoch, NowUnixNS: 200})
	require.NoError(t, err)

	oldQueue := clustermqtt.SessionQueueName("replaced", old.QueueGeneration)
	deleteStarted := make(chan struct{})
	allowDelete := make(chan struct{})
	var started sync.Once
	offline.beforeDelete = func(queueName string) {
		if queueName != oldQueue {
			return
		}
		started.Do(func() { close(deleteStarted) })
		<-allowDelete
	}

	expireDone := make(chan error, 1)
	go func() {
		_, _, err := store.Expire(ctx, 210)
		expireDone <- err
	}()
	<-deleteStarted

	replacement, err := store.ClaimSession(ctx, ClaimSessionRequest{
		ClientID: "replaced", SessionExpiryNS: 10, NowUnixNS: 220,
	})
	require.NoError(t, err)
	require.Greater(t, replacement.Epoch, old.Epoch)
	require.Greater(t, replacement.QueueGeneration, old.QueueGeneration)
	require.NoError(t, store.EnqueueOffline(ctx, "replaced", replacement.QueueGeneration, OfflineMessage{
		Topic: "alerts/one", Payload: []byte("replacement"), QoS: 1,
	}))

	close(allowDelete)
	require.NoError(t, <-expireDone)
	drained, err := store.DrainOffline(ctx, "replaced", replacement.QueueGeneration, 10)
	require.NoError(t, err)
	require.Len(t, drained, 1)
	require.Equal(t, []byte("replacement"), drained[0].Payload)
}

func TestClusterStoreRecoverOwnedSessionsAfterProcessRestart(t *testing.T) {
	machine := clustermqtt.NewMachine(nil)
	offline := newMemOfflineStore()
	before := newTestClusterStore(t, 7, machine, offline)
	ctx := context.Background()
	claim, err := before.ClaimSession(ctx, ClaimSessionRequest{
		ClientID: "crashed", SessionExpiryNS: clustermqtt.SessionNeverExpires, NowUnixNS: 100,
	})
	require.NoError(t, err)
	fenced, err := before.SaveSubscription(ctx, "crashed", claim.Epoch, clustermqtt.SubscriptionRecord{
		Filter: "jobs/#", QoS: 1,
	}, 110)
	require.NoError(t, err)
	require.False(t, fenced)
	require.Equal(t, RemoteRoute{}, before.MatchRemote("jobs/one", 1, 120, nil, ""), "connected here: the local trie routes it")
	require.Equal(t, []OfflineTarget{{ClientID: "crashed", QueueGeneration: claim.QueueGeneration, QoS: 1, Filters: []string{"jobs/#"}}},
		newTestClusterStore(t, 8, machine, offline).MatchRemote("jobs/one", 1, 120, nil, "").Durable, "connected elsewhere: the origin enqueues")

	after := newTestClusterStore(t, 7, machine, offline)
	recovered, err := after.RecoverOwnedSessions(ctx, 200)
	require.NoError(t, err)
	require.Empty(t, recovered.Wills)
	session, ok := machine.Session("crashed")
	require.True(t, ok)
	require.False(t, session.Connected)
	require.Equal(t, []OfflineTarget{{ClientID: "crashed", QueueGeneration: claim.QueueGeneration, QoS: 1, Filters: []string{"jobs/#"}}}, after.MatchRemote("jobs/one", 1, 201, nil, "").Durable)
}

func TestRecoverOwnedSessionsWaitsForLocalCommittedCatchUp(t *testing.T) {
	leader := clustermqtt.NewMachine(nil)
	seed := newTestClusterStore(t, 7, leader, nil)
	claim, err := seed.ClaimSession(context.Background(), ClaimSessionRequest{
		ClientID: "latest-on-leader", CleanSession: true,
		Will:      &clustermqtt.WillRecord{Topic: "status/latest", Payload: []byte("offline")},
		NowUnixNS: 100,
	})
	require.NoError(t, err)

	follower := clustermqtt.NewMachine(nil) // Deliberately starts behind.
	store, err := NewClusterSessionStore(ClusterStoreConfig{
		NodeID: 7, Machine: follower,
		Submitter: &barrierCatchupSubmitter{leader: leader, follower: follower},
	})
	require.NoError(t, err)
	pending, err := store.RecoverOwnedSessions(context.Background(), 200)
	require.NoError(t, err)
	require.Len(t, pending.Wills, 1)
	require.Equal(t, "latest-on-leader", pending.Wills[0].ClientID)
	require.Equal(t, claim.Epoch, pending.Wills[0].Epoch)
	session, ok := leader.Session("latest-on-leader")
	require.True(t, ok)
	require.False(t, session.Connected)
}

func TestRecoverStoredWillsFailsBeforeListenWhenLocalReplicaCannotCatchUp(t *testing.T) {
	store, err := NewClusterSessionStore(ClusterStoreConfig{
		NodeID: 1, Machine: clustermqtt.NewMachine(nil), Submitter: aheadBarrierSubmitter{},
	})
	require.NoError(t, err)
	server := NewServer(Config{Address: "127.0.0.1:0", PersistentStore: store})
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	err = server.RecoverStoredWills(ctx)
	require.ErrorIs(t, err, context.DeadlineExceeded)
	require.Nil(t, server.Addr(), "startup must not listen after recovery catch-up fails")
}

type recordingWillAuthenticator struct {
	username string
	clientID string
	topic    string
	allow    bool
}

func (a *recordingWillAuthenticator) Authenticate(_, _ string) (*interfaces.User, error) {
	return &interfaces.User{}, nil
}

func (a *recordingWillAuthenticator) AuthorizeMQTT(username, clientID, action, topic string, _ uint8, _ bool) bool {
	if action == "publish" {
		a.username, a.clientID, a.topic = username, clientID, topic
	}
	return a.allow
}

func TestRecoveredWillIsDurableUntilPublishedAndUsesOriginalACLIdentity(t *testing.T) {
	machine := clustermqtt.NewMachine(nil)
	store := newTestClusterStore(t, 7, machine, newMemOfflineStore())
	ctx := context.Background()
	claim, err := store.ClaimSession(ctx, ClaimSessionRequest{
		ClientID: "crashed-with-will", CleanSession: true, NowUnixNS: 100,
		Will: &clustermqtt.WillRecord{
			Username: "device-owner", Topic: "status/crashed-with-will",
			Payload: []byte("offline"), QoS: 1, Retain: true, DelayIntervalSec: 23,
		},
	})
	require.NoError(t, err)

	pending, err := store.RecoverOwnedSessions(ctx, 200)
	require.NoError(t, err)
	require.Len(t, pending.Wills, 1)
	require.Equal(t, claim.Epoch, pending.Wills[0].Epoch)

	// A crash after the recovery transition but before publication must expose
	// the same pending Will on the next startup, including for clean sessions.
	retried, err := store.RecoverOwnedSessions(ctx, 300)
	require.NoError(t, err)
	require.Len(t, retried.Wills, 1)
	require.Equal(t, pending.Wills[0], retried.Wills[0])
	session, ok := machine.Session("crashed-with-will")
	require.True(t, ok)
	require.False(t, session.Connected)
	require.NotNil(t, session.Will)
	_, _, err = store.Expire(ctx, 250)
	require.NoError(t, err)
	_, ok = machine.Session("crashed-with-will")
	require.True(t, ok, "expiry must not discard an unacknowledged recovered Will")

	auth := &recordingWillAuthenticator{allow: true}
	var forwarded Properties
	subscribeOnPeer(t, machine, 8, "peer-watcher", "#")
	server := NewServer(Config{
		PersistentStore: store, Authenticator: auth,
		ForwardLive: func(_ []uint64, _ string, _ []byte, _ byte, _ bool, properties Properties, _ []SharedTarget) int {
			forwarded = properties.Clone()
			return 0
		},
	})
	require.NoError(t, server.PublishRecoveredWills(ctx, retried.Wills))
	require.Equal(t, "device-owner", auth.username)
	require.Equal(t, "crashed-with-will", auth.clientID)
	require.Equal(t, "status/crashed-with-will", auth.topic)
	require.Nil(t, forwarded.WillDelayInterval, "Will Delay Interval must not leak into PUBLISH properties")
	require.Equal(t, uint32(23), retried.Wills[0].Will.DelayIntervalSec, "stored retry metadata must remain untouched")
	retained, ok := machine.Retained("status/crashed-with-will")
	require.True(t, ok)
	require.Equal(t, []byte("offline"), retained.Payload)

	// Completion removes the ephemeral session and prevents a normal second
	// restart from replaying the Will again.
	_, ok = machine.Session("crashed-with-will")
	require.False(t, ok)
	afterAck, err := store.RecoverOwnedSessions(ctx, 500)
	require.NoError(t, err)
	require.Empty(t, afterAck.Wills)
}

func TestWillRecordRoundTripPreservesExpiryAndOrderedUserProperties(t *testing.T) {
	expiry := uint32(41)
	delay := uint32(7)
	want := []UserProperty{
		{Key: "trace", Value: "first"},
		{Key: "trace", Value: "second"},
		{Key: "region", Value: "central"},
	}
	record := willToRecord(&willMessage{
		Topic: "status/device", Payload: []byte("offline"), QoS: 1, Retain: true,
		Properties: Properties{
			MessageExpiryInterval: &expiry, WillDelayInterval: &delay,
			UserProperties: append([]UserProperty(nil), want...),
		},
	}, "owner")
	require.True(t, record.HasMessageExpiry)
	require.Equal(t, expiry, record.MessageExpirySec)
	require.Equal(t, []clustermqtt.WillUserProperty{
		{Key: "trace", Value: "first"},
		{Key: "trace", Value: "second"},
		{Key: "region", Value: "central"},
	}, record.UserProperties)

	restored := willFromRecord(record)
	require.NotNil(t, restored.Properties.MessageExpiryInterval)
	require.Equal(t, expiry, *restored.Properties.MessageExpiryInterval)
	require.Equal(t, want, restored.Properties.UserProperties)
	require.Equal(t, delay, *restored.Properties.WillDelayInterval)
}

func TestRecoveredWillWaitsForEarlierSessionExpiryThenPublishesProperties(t *testing.T) {
	machine := clustermqtt.NewMachine(nil)
	store := newTestClusterStore(t, 7, machine, nil)
	now := time.Now()
	expiry := uint32(19)
	wantUserProperties := []clustermqtt.WillUserProperty{
		{Key: "order", Value: "one"},
		{Key: "order", Value: "two"},
	}
	_, err := store.ClaimSession(t.Context(), ClaimSessionRequest{
		ClientID: "delayed-crash", SessionExpiryNS: int64(60 * time.Millisecond), NowUnixNS: now.UnixNano(),
		Will: &clustermqtt.WillRecord{
			Username: "owner", Topic: "status/delayed", Payload: []byte("offline"), QoS: 1,
			DelayIntervalSec: 1, MessageExpirySec: expiry, HasMessageExpiry: true,
			UserProperties: wantUserProperties,
		},
	})
	require.NoError(t, err)

	published := make(chan Properties, 1)
	subscribeOnPeer(t, machine, 8, "peer-watcher", "#")
	server := NewServer(Config{
		PersistentStore: store,
		ForwardLive: func(_ []uint64, _ string, _ []byte, _ byte, _ bool, properties Properties, _ []SharedTarget) int {
			published <- properties.Clone()
			return 0
		},
	})
	require.NoError(t, server.RecoverStoredWills(t.Context()))
	t.Cleanup(func() { require.NoError(t, server.Close()) })
	select {
	case <-published:
		t.Fatal("Will published before original Session Expiry Interval")
	case <-time.After(20 * time.Millisecond):
	}
	select {
	case props := <-published:
		require.Nil(t, props.WillDelayInterval)
		require.NotNil(t, props.MessageExpiryInterval)
		require.Equal(t, expiry, *props.MessageExpiryInterval)
		require.Equal(t, []UserProperty{
			{Key: "order", Value: "one"},
			{Key: "order", Value: "two"},
		}, props.UserProperties)
	case <-time.After(time.Second):
		t.Fatal("Will was not published when the original session expired")
	}
}

func TestRecoverStoredWillsPaginatesFutureBacklogOnce(t *testing.T) {
	machine := clustermqtt.NewMachine(nil)
	store := newTestClusterStore(t, 7, machine, nil)
	now := time.Now()
	for i := 0; i < recoveryBatchMaxWills+9; i++ {
		_, err := store.ClaimSession(t.Context(), ClaimSessionRequest{
			ClientID: fmt.Sprintf("future-%03d", i), SessionExpiryNS: int64(time.Minute), NowUnixNS: now.UnixNano(),
			Will: &clustermqtt.WillRecord{Topic: fmt.Sprintf("status/future/%03d", i), DelayIntervalSec: 30},
		})
		require.NoError(t, err)
	}

	server := NewServer(Config{PersistentStore: store})
	t.Cleanup(func() { require.NoError(t, server.Close()) })
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	require.NoError(t, server.RecoverStoredWills(ctx))

	disconnected := 0
	machine.VisitSessions(func(session *clustermqtt.SessionRecord) {
		if !session.Connected && session.Will != nil {
			disconnected++
		}
	})
	require.Equal(t, recoveryBatchMaxWills+9, disconnected)
}

func TestScheduledWillRetriesTransientRouteFailure(t *testing.T) {
	machine := clustermqtt.NewMachine(nil)
	store := newTestClusterStore(t, 7, machine, nil)
	now := time.Now()
	claim, err := store.ClaimSession(t.Context(), ClaimSessionRequest{
		ClientID: "retry-will", SessionExpiryNS: int64(time.Minute), NowUnixNS: now.UnixNano(),
		Will: &clustermqtt.WillRecord{Topic: "status/retry", Payload: []byte("offline")},
	})
	require.NoError(t, err)
	fenced, err := store.Disconnect(t.Context(), DisconnectRequest{
		ClientID: "retry-will", Epoch: claim.Epoch, NowUnixNS: now.UnixNano(),
	})
	require.NoError(t, err)
	require.False(t, fenced)

	bridge := &failOnceWillBridge{}
	published := make(chan struct{}, 1)
	subscribeOnPeer(t, machine, 8, "peer-watcher", "#")
	completing := &willCompleteSignalStore{ClusterSessionStore: store, done: make(chan struct{}, 1)}
	server := NewServer(Config{
		PersistentStore: completing, BridgePublisher: bridge,
		ForwardLive: func([]uint64, string, []byte, byte, bool, Properties, []SharedTarget) int {
			published <- struct{}{}
			return 0
		},
	})
	t.Cleanup(func() { require.NoError(t, server.Close()) })
	server.dispatchRecoveredWill(RecoveredWill{
		ClientID: "retry-will", Epoch: claim.Epoch,
		Will:            &clustermqtt.WillRecord{Topic: "status/retry", Payload: []byte("offline")},
		PublishAtUnixNS: now.UnixNano(),
	})
	select {
	case <-published:
	case <-time.After(time.Second):
		t.Fatal("Will was not retried after transient route failure")
	}
	// The Will is routed before its completion commits; wait for the commit
	// before asserting that it cleared the stored Will.
	select {
	case <-completing.done:
	case <-time.After(5 * time.Second):
		t.Fatal("Will publish was not completed after routing")
	}
	_, ok := machine.Session("retry-will")
	require.True(t, ok)
	require.Nil(t, machine.View().Sessions["retry-will"].Will)
}

// willCompleteSignalStore reports each finished CompleteWillPublish, so a test
// can assert on the committed state instead of racing the commit.
type willCompleteSignalStore struct {
	*ClusterSessionStore
	done chan struct{}
}

func (s *willCompleteSignalStore) CompleteWillPublish(ctx context.Context, pending RecoveredWill, nowUnixNS int64) (bool, error) {
	fenced, err := s.ClusterSessionStore.CompleteWillPublish(ctx, pending, nowUnixNS)
	select {
	case s.done <- struct{}{}:
	default:
	}
	return fenced, err
}

func TestRecoverySchedulesActiveLeaseWithoutBlockingStartup(t *testing.T) {
	machine := clustermqtt.NewMachine(nil)
	store := newTestClusterStore(t, 7, machine, nil)
	now := time.Now()
	claim, err := store.ClaimSession(t.Context(), ClaimSessionRequest{
		ClientID: "leased-recovery", SessionExpiryNS: int64(time.Minute), NowUnixNS: now.UnixNano(),
		Will: &clustermqtt.WillRecord{Topic: "status/leased"},
	})
	require.NoError(t, err)
	_, err = store.Disconnect(t.Context(), DisconnectRequest{
		ClientID: "leased-recovery", Epoch: claim.Epoch, NowUnixNS: now.UnixNano(),
	})
	require.NoError(t, err)
	attempt, ready, fenced, err := store.BeginWillPublish(t.Context(), RecoveredWill{
		ClientID: "leased-recovery", Epoch: claim.Epoch,
		Will: &clustermqtt.WillRecord{Topic: "status/leased"}, PublishAtUnixNS: now.UnixNano(),
	}, now.UnixNano())
	require.NoError(t, err)
	require.True(t, ready)
	require.False(t, fenced)
	require.NotZero(t, attempt)

	server := NewServer(Config{PersistentStore: store})
	t.Cleanup(func() { require.NoError(t, server.Close()) })
	ctx, cancel := context.WithTimeout(t.Context(), 200*time.Millisecond)
	defer cancel()
	require.NoError(t, server.RecoverStoredWills(ctx), "an active publication lease must not gate startup")
}

func TestReplacementClaimCancelsObsoleteWillWorker(t *testing.T) {
	machine := clustermqtt.NewMachine(nil)
	store := newTestClusterStore(t, 7, machine, nil)
	now := time.Now()
	first, err := store.ClaimSession(t.Context(), ClaimSessionRequest{
		ClientID: "timer-reconnect", SessionExpiryNS: int64(time.Minute), NowUnixNS: now.UnixNano(),
		Will: &clustermqtt.WillRecord{Topic: "status/timer", DelayIntervalSec: 30},
	})
	require.NoError(t, err)
	_, err = store.Disconnect(t.Context(), DisconnectRequest{
		ClientID: "timer-reconnect", Epoch: first.Epoch, NowUnixNS: now.UnixNano(),
	})
	require.NoError(t, err)

	server := NewServer(Config{PersistentStore: store})
	t.Cleanup(func() { require.NoError(t, server.Close()) })
	pending := RecoveredWill{
		ClientID: "timer-reconnect", Epoch: first.Epoch,
		Will:            &clustermqtt.WillRecord{Topic: "status/timer", DelayIntervalSec: 30},
		PublishAtUnixNS: now.Add(30 * time.Second).UnixNano(),
	}
	server.dispatchRecoveredWill(pending)
	server.dispatchRecoveredWill(pending)
	server.willMu.Lock()
	require.Len(t, server.willTimers, 1, "duplicate scheduling must replace the existing worker")
	server.willMu.Unlock()

	resumed, err := store.ClaimSession(t.Context(), ClaimSessionRequest{
		ClientID: "timer-reconnect", SessionExpiryNS: int64(time.Minute), NowUnixNS: now.Add(time.Second).UnixNano(),
	})
	require.NoError(t, err)
	require.True(t, resumed.SessionPresent)
	server.FenceSupersededSession("timer-reconnect", resumed.Epoch)
	server.dispatchRecoveredWill(pending) // A late disconnect result cannot recreate the old timer.
	require.Eventually(t, func() bool {
		server.willMu.Lock()
		defer server.willMu.Unlock()
		return len(server.willTimers) == 0
	}, time.Second, 10*time.Millisecond)
}

func TestCompleteRecoveredWillIsFencedByReplacementClaim(t *testing.T) {
	machine := clustermqtt.NewMachine(nil)
	store := newTestClusterStore(t, 7, machine, newMemOfflineStore())
	ctx := context.Background()
	old, err := store.ClaimSession(ctx, ClaimSessionRequest{
		ClientID: "taken-over", SessionExpiryNS: clustermqtt.SessionNeverExpires,
		Will: &clustermqtt.WillRecord{Username: "old", Topic: "status/old", DelayIntervalSec: 30}, NowUnixNS: 100,
	})
	require.NoError(t, err)
	pending, err := store.RecoverOwnedSessions(ctx, 200)
	require.NoError(t, err)
	require.Len(t, pending.Wills, 1)

	replacement, err := store.ClaimSession(ctx, ClaimSessionRequest{
		ClientID: "taken-over", SessionExpiryNS: clustermqtt.SessionNeverExpires,
		Will: &clustermqtt.WillRecord{Username: "new", Topic: "status/new"}, NowUnixNS: 300,
	})
	require.NoError(t, err)
	require.Greater(t, replacement.Epoch, old.Epoch)

	fenced, err := store.CompleteRecoveredWill(ctx, "taken-over", old.Epoch, 400)
	require.NoError(t, err)
	require.True(t, fenced)
	session, ok := machine.Session("taken-over")
	require.True(t, ok)
	require.True(t, session.Connected)
	require.Equal(t, "status/new", session.Will.Topic)
}

func TestRecoveredWillBatchMakesProgressAcrossPartialCompletionFailure(t *testing.T) {
	machine := clustermqtt.NewMachine(nil)
	submitter := &failSecondWillCompletionSubmitter{machine: machine}
	store, err := NewClusterSessionStore(ClusterStoreConfig{
		NodeID: 1, Machine: machine, Submitter: submitter,
	})
	require.NoError(t, err)
	ctx := context.Background()
	for _, clientID := range []string{"first", "second"} {
		_, err := store.ClaimSession(ctx, ClaimSessionRequest{
			ClientID: clientID, CleanSession: true,
			Will:      &clustermqtt.WillRecord{Topic: "status/" + clientID, Payload: []byte("offline")},
			NowUnixNS: 100,
		})
		require.NoError(t, err)
	}
	batch, err := store.RecoverOwnedSessions(ctx, 200)
	require.NoError(t, err)
	require.Len(t, batch.Wills, 2)
	gateway := NewServer(Config{PersistentStore: store})
	require.ErrorContains(t, gateway.PublishRecoveredWills(ctx, batch.Wills), "injected completion failure")
	require.Equal(t, 1, machine.SessionCount(), "the first completed Will must not be replayed")

	retry, err := store.RecoverOwnedSessions(ctx, 300)
	require.NoError(t, err)
	require.Len(t, retry.Wills, 1)
	require.NoError(t, gateway.PublishRecoveredWills(ctx, retry.Wills))
	require.Zero(t, machine.SessionCount())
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
	require.False(t, followerStore.SessionSuperseded("stale-follower-client", res2.Epoch, res2.ClaimEpoch))
	require.True(t, leaderStore.SessionSuperseded("stale-follower-client", res1.Epoch, res1.ClaimEpoch))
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

	qName := clustermqtt.SessionQueueName("mqtt5-client", res.QueueGeneration)
	require.Contains(t, offline.queues, qName)
	require.NoError(t, store.EnqueueOffline(ctx, "mqtt5-client", res.QueueGeneration, OfflineMessage{
		Topic:   "events/1",
		Payload: []byte("queued"),
		QoS:     1,
	}))

	// MQTT 5.0 DISCONNECT with SessionExpiryInterval=0 override MUST delete both
	// the Raft session record and the offline queue immediately.
	fenced, err := store.Disconnect(ctx, DisconnectRequest{
		ClientID:                 "mqtt5-client",
		Epoch:                    res.Epoch,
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
			if err := store.EnqueueOffline(ctx, "offline-client", 0, msg); err != nil {
				b.Fatal(err)
			}
		}
		msgs, err := store.DrainOffline(ctx, "offline-client", 0, 16)
		if err != nil || len(msgs) != 16 {
			b.Fatalf("drain failed: len=%d err=%v", len(msgs), err)
		}
		for i := range msgs {
			if err := store.AckOffline(ctx, "offline-client", 0, msgs[i].DeliveryID); err != nil {
				b.Fatal(err)
			}
		}
	}
}

// The ephemeral flag follows the node's first and last ephemeral subscriber,
// and a flag left by a crashed run is cleared at the next start, beside Will
// recovery (cluster-arch.md 4.3).
func TestEphemeralFlagFollowsSubscribersAndClearsAtBoot(t *testing.T) {
	machine := clustermqtt.NewMachine(nil)
	store := newTestClusterStore(t, 7, machine, nil)
	server := NewServer(Config{PersistentStore: store})
	t.Cleanup(func() { require.NoError(t, server.Close()) })

	_, cancelFirst, err := server.SubscribeEphemeral("a/#")
	require.NoError(t, err)
	require.Equal(t, []uint64{7}, machine.EphemeralNodes(nil))
	_, cancelSecond, err := server.SubscribeEphemeral("b/#")
	require.NoError(t, err)
	cancelFirst()
	require.Equal(t, []uint64{7}, machine.EphemeralNodes(nil), "one subscriber remains")
	cancelSecond()
	require.Empty(t, machine.EphemeralNodes(nil))

	require.NoError(t, store.SetEphemeral(t.Context(), true), "the flag of a run that crashed")
	restarted := NewServer(Config{PersistentStore: newTestClusterStore(t, 7, machine, nil)})
	t.Cleanup(func() { require.NoError(t, restarted.Close()) })
	require.NoError(t, restarted.RecoverStoredWills(t.Context()))
	require.Empty(t, machine.EphemeralNodes(nil))
}
