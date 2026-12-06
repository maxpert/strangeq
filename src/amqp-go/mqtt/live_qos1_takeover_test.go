package mqtt

import (
	"bufio"
	"context"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/maxpert/amqp-go/internal/clustermqtt"
	"github.com/stretchr/testify/require"
)

type takeoverRequeueGate struct {
	*memOfflineStore
	entered chan struct{}
	release chan struct{}
	once    sync.Once
}

type peerTakeoverRequeueGate struct {
	*takeoverRequeueGate
	ready         chan struct{}
	sequenceMu    sync.Mutex
	sequence      int
	secondEntered chan struct{}
	secondRelease chan struct{}
	waitCalls     atomic.Int32
	unackChecks   atomic.Int32
	// waited, when set, is closed on the first WaitReady call: the watcher
	// arms on its own goroutine, after a refill may already have replayed.
	waited     chan struct{}
	waitedOnce sync.Once
	// checked, when set, is closed on the first QueueDepth call, so a test can
	// hold the old reservation until the replacement has compared it.
	checked     chan struct{}
	checkedOnce sync.Once
}

func (s *peerTakeoverRequeueGate) Requeue(ctx context.Context, queue string, deliveryID uint64) error {
	s.sequenceMu.Lock()
	sequence := s.sequence
	s.sequence++
	s.sequenceMu.Unlock()
	var wait <-chan struct{}
	switch sequence {
	case 0:
		s.once.Do(func() { close(s.entered) })
		wait = s.release
	case 1:
		close(s.secondEntered)
		wait = s.secondRelease
	}
	if wait != nil {
		select {
		case <-wait:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	if err := s.memOfflineStore.Requeue(ctx, queue, deliveryID); err != nil {
		return err
	}
	select {
	case s.ready <- struct{}{}:
	default:
	}
	return nil
}

func (s *peerTakeoverRequeueGate) WaitReady(ctx context.Context, queue string) error {
	s.waitCalls.Add(1)
	if s.waited != nil {
		s.waitedOnce.Do(func() { close(s.waited) })
	}
	s.mu.Lock()
	ready := len(s.queues[queue]) != 0
	s.mu.Unlock()
	if ready {
		return nil
	}
	select {
	case <-s.ready:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (s *peerTakeoverRequeueGate) RequeueRecoveryWindow() time.Duration { return 2 * time.Second }

func (s *peerTakeoverRequeueGate) QueueDepth(
	_ context.Context,
	queue string,
) (ready, unacknowledged uint64, err error) {
	s.unackChecks.Add(1)
	if s.checked != nil {
		s.checkedOnce.Do(func() { close(s.checked) })
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	ready = uint64(len(s.queues[queue]))
	for id := range s.inflight {
		if s.inflight[id].queue == queue {
			unacknowledged++
		}
	}
	return ready, unacknowledged, nil
}

func (s *takeoverRequeueGate) Requeue(ctx context.Context, queue string, deliveryID uint64) error {
	s.once.Do(func() {
		close(s.entered)
		select {
		case <-s.release:
		case <-ctx.Done():
		}
	})
	return s.memOfflineStore.Requeue(ctx, queue, deliveryID)
}

type takeoverTestClient struct {
	conn   net.Conn
	reader *bufio.Reader
}

func connectTakeoverTestClient(t *testing.T, srv *Server) *takeoverTestClient {
	t.Helper()
	conn, err := net.DialTimeout("tcp", srv.Addr().String(), time.Second)
	require.NoError(t, err)
	t.Cleanup(func() { _ = conn.Close() })
	client := &takeoverTestClient{conn: conn, reader: bufio.NewReader(conn)}
	client.send(t, &ConnectPacket{
		ProtocolName: "MQTT", ProtocolLevel: ProtocolMQTT311,
		ClientID: "takeover-refill", CleanStart: false,
	})
	ack, ok := client.recv(t).(*ConnAckPacket)
	require.True(t, ok)
	require.Equal(t, ConnAckAccepted, ack.ReasonCode)
	return client
}

func (c *takeoverTestClient) send(t *testing.T, packet Packet) {
	t.Helper()
	require.NoError(t, c.conn.SetWriteDeadline(time.Now().Add(time.Second)))
	require.NoError(t, WritePacket(c.conn, packet, ProtocolMQTT311))
}

func (c *takeoverTestClient) recv(t *testing.T) Packet {
	t.Helper()
	require.NoError(t, c.conn.SetReadDeadline(time.Now().Add(time.Second)))
	packet, err := ReadPacket(c.reader, ProtocolMQTT311, DefaultMaxPacketSize)
	require.NoError(t, err)
	return packet
}

func TestLiveQoS1ReplacementRefillsAfterOldConnectionRequeues(t *testing.T) {
	for _, closePath := range []string{"takeover", "transport-drop", "peer-fence"} {
		t.Run(closePath, func(t *testing.T) {
			offline := &takeoverRequeueGate{
				memOfflineStore: newMemOfflineStore(),
				entered:         make(chan struct{}),
				release:         make(chan struct{}),
			}
			release := sync.OnceFunc(func() { close(offline.release) })
			machine := clustermqtt.NewMachine(nil)
			store := newTestClusterStore(t, 7, machine, offline)
			srv := NewServer(Config{Address: "127.0.0.1:0", PersistentStore: store})
			require.NoError(t, srv.Start())
			t.Cleanup(func() { require.NoError(t, srv.Stop()) })
			t.Cleanup(release)

			old := connectTakeoverTestClient(t, srv)
			old.send(t, &SubscribePacket{PacketID: 1, Subscriptions: []Subscription{{TopicFilter: "jobs/#", QoS: 1}}})
			require.IsType(t, &SubAckPacket{}, old.recv(t))
			count, err := srv.route("jobs/one", []byte("unacknowledged"), 1, Properties{})
			require.NoError(t, err)
			require.Equal(t, 1, count)
			require.IsType(t, &PublishPacket{}, old.recv(t))

			switch closePath {
			case "transport-drop":
				require.NoError(t, old.conn.Close())
			case "peer-fence":
				peer := newTestClusterStore(t, 8, machine, offline)
				claim := claimPersistentTestSession(t, peer, "takeover-refill")
				srv.FenceSupersededSession("takeover-refill", claim.Epoch)
			}
			if closePath != "takeover" {
				select {
				case <-offline.entered:
				case <-time.After(time.Second):
					t.Fatal("old connection did not start releasing its reservation")
				}
			}

			replacement := connectTakeoverTestClient(t, srv)
			// The old message remains reserved, so initial replay sees an empty
			// queue. PING proves replay finished before the held requeue proceeds.
			replacement.send(t, &PingReqPacket{})
			require.IsType(t, &PingRespPacket{}, replacement.recv(t))
			select {
			case <-offline.entered:
			case <-time.After(time.Second):
				t.Fatal("old connection did not start releasing its reservation")
			}
			release()
			replayed, ok := replacement.recv(t).(*PublishPacket)
			require.True(t, ok)
			require.Equal(t, "unacknowledged", string(replayed.Payload))
			replacement.send(t, &PubAckPacket{PacketID: replayed.PacketID})
		})
	}
}

func TestLiveQoS1CrossPeerTakeoverWakesReplacementAfterRequeue(t *testing.T) {
	gate := &takeoverRequeueGate{
		memOfflineStore: newMemOfflineStore(),
		entered:         make(chan struct{}),
		release:         make(chan struct{}),
	}
	offline := &peerTakeoverRequeueGate{
		takeoverRequeueGate: gate,
		ready:               make(chan struct{}, 1),
		secondEntered:       make(chan struct{}),
		secondRelease:       make(chan struct{}),
	}
	releaseFirst := sync.OnceFunc(func() { close(gate.release) })
	releaseSecond := sync.OnceFunc(func() { close(offline.secondRelease) })
	release := sync.OnceFunc(func() {
		releaseFirst()
		releaseSecond()
	})
	machine := clustermqtt.NewMachine(nil)
	oldStore := newTestClusterStore(t, 7, machine, offline)
	replacementStore := newTestClusterStore(t, 8, machine, offline)
	oldServer := NewServer(Config{Address: "127.0.0.1:0", PersistentStore: oldStore})
	replacementServer := NewServer(Config{Address: "127.0.0.1:0", PersistentStore: replacementStore})
	require.NoError(t, oldServer.Start())
	require.NoError(t, replacementServer.Start())
	t.Cleanup(func() { require.NoError(t, replacementServer.Stop()) })
	t.Cleanup(func() { require.NoError(t, oldServer.Stop()) })
	t.Cleanup(release)

	old := connectTakeoverTestClient(t, oldServer)
	old.send(t, &SubscribePacket{PacketID: 1, Subscriptions: []Subscription{{TopicFilter: "jobs/#", QoS: 1}}})
	require.IsType(t, &SubAckPacket{}, old.recv(t))
	for _, payload := range []string{"cross-peer-one", "cross-peer-two"} {
		count, err := oldServer.route("jobs/peer", []byte(payload), 1, Properties{})
		require.NoError(t, err)
		require.Equal(t, 1, count)
		require.IsType(t, &PublishPacket{}, old.recv(t))
	}

	replacement := connectTakeoverTestClient(t, replacementServer)
	replacement.send(t, &PingReqPacket{})
	require.IsType(t, &PingRespPacket{}, replacement.recv(t))
	oldServer.FenceSupersededSession("takeover-refill", replacementStore.LocalSessionEpoch("takeover-refill"))
	select {
	case <-gate.entered:
	case <-time.After(time.Second):
		t.Fatal("old peer did not begin releasing its queue reservation")
	}
	releaseFirst()
	replayed, ok := replacement.recv(t).(*PublishPacket)
	require.True(t, ok)
	require.Equal(t, "cross-peer-one", string(replayed.Payload))
	select {
	case <-offline.secondEntered:
	case <-time.After(time.Second):
		t.Fatal("old peer did not proceed to its second reservation")
	}
	releaseSecond()
	replayed, ok = replacement.recv(t).(*PublishPacket)
	require.True(t, ok)
	require.Equal(t, "cross-peer-two", string(replayed.Payload))
	replacement.send(t, &PubAckPacket{PacketID: replayed.PacketID})
}

func TestLiveQoS1RecoveryDisconnectStillWatchesOldQueueReservations(t *testing.T) {
	gate := &takeoverRequeueGate{
		memOfflineStore: newMemOfflineStore(),
		entered:         make(chan struct{}),
		release:         make(chan struct{}),
	}
	offline := &peerTakeoverRequeueGate{
		takeoverRequeueGate: gate,
		ready:               make(chan struct{}, 1),
		secondEntered:       make(chan struct{}),
		secondRelease:       make(chan struct{}),
		waited:              make(chan struct{}),
		checked:             make(chan struct{}),
	}
	releaseFirst := sync.OnceFunc(func() { close(gate.release) })
	releaseSecond := sync.OnceFunc(func() { close(offline.secondRelease) })
	release := sync.OnceFunc(func() {
		releaseFirst()
		releaseSecond()
	})
	machine := clustermqtt.NewMachine(nil)
	oldStore := newTestClusterStore(t, 7, machine, offline)
	recoveryStore := newTestClusterStore(t, 7, machine, offline)
	replacementStore := newTestClusterStore(t, 8, machine, offline)
	oldServer := NewServer(Config{Address: "127.0.0.1:0", PersistentStore: oldStore})
	replacementServer := NewServer(Config{Address: "127.0.0.1:0", PersistentStore: replacementStore})
	require.NoError(t, oldServer.Start())
	require.NoError(t, replacementServer.Start())
	t.Cleanup(func() { require.NoError(t, replacementServer.Stop()) })
	t.Cleanup(func() { require.NoError(t, oldServer.Stop()) })
	t.Cleanup(release)

	old := connectTakeoverTestClient(t, oldServer)
	old.send(t, &SubscribePacket{PacketID: 1, Subscriptions: []Subscription{{TopicFilter: "jobs/#", QoS: 1}}})
	require.IsType(t, &SubAckPacket{}, old.recv(t))
	count, err := oldServer.route("jobs/recovered", []byte("recovered-owner"), 1, Properties{})
	require.NoError(t, err)
	require.Equal(t, 1, count)
	require.IsType(t, &PublishPacket{}, old.recv(t))

	_, err = recoveryStore.RecoverOwnedSessions(t.Context(), time.Now().UnixNano())
	require.NoError(t, err)
	recovered, ok := machine.Session("takeover-refill")
	require.True(t, ok)
	require.False(t, recovered.Connected)
	require.Equal(t, uint64(7), recovered.OwnerNodeID)

	replacement := connectTakeoverTestClient(t, replacementServer)
	replacement.send(t, &PingReqPacket{})
	require.IsType(t, &PingRespPacket{}, replacement.recv(t))
	oldServer.FenceSupersededSession("takeover-refill", replacementStore.LocalSessionEpoch("takeover-refill"))
	select {
	case <-gate.entered:
	case <-time.After(time.Second):
		t.Fatal("recovered old owner did not begin releasing its queue reservation")
	}
	// Keep the old reservation held until the replacement has compared the
	// queue's unacked count with its own: released first, the count is zero
	// and a one-shot refill, not a watch, is the correct answer.
	select {
	case <-offline.checked:
	case <-time.After(5 * time.Second):
		t.Fatal("replacement did not compare the old queue reservations")
	}
	releaseFirst()

	replayed, ok := replacement.recv(t).(*PublishPacket)
	require.True(t, ok)
	require.Equal(t, "recovered-owner", string(replayed.Payload))
	select {
	case <-offline.waited:
	case <-time.After(5 * time.Second):
		t.Fatal("disconnected recovery metadata must still arm the queue watcher")
	}
	replacement.send(t, &PubAckPacket{PacketID: replayed.PacketID})
}

func TestGracefulPersistentResumeSkipsPeerWatcherWithoutOldReservations(t *testing.T) {
	offline := &peerTakeoverRequeueGate{
		takeoverRequeueGate: &takeoverRequeueGate{
			memOfflineStore: newMemOfflineStore(), entered: make(chan struct{}), release: make(chan struct{}),
		},
		ready: make(chan struct{}, 1),
	}
	machine := clustermqtt.NewMachine(nil)
	oldStore := newTestClusterStore(t, 7, machine, offline)
	oldClaim := claimPersistentTestSession(t, oldStore, "graceful-resume")
	fenced, err := oldStore.Disconnect(t.Context(), DisconnectRequest{
		ClientID: "graceful-resume", Epoch: oldClaim.Epoch, ClearWill: true, NowUnixNS: time.Now().UnixNano(),
	})
	require.NoError(t, err)
	require.False(t, fenced)

	replacementStore := newTestClusterStore(t, 8, machine, offline)
	replacementClaim := claimPersistentTestSession(t, replacementStore, "graceful-resume")
	require.True(t, replacementClaim.SessionPresent)
	require.False(t, replacementClaim.PrevConnected)
	srv := NewServer(Config{PersistentStore: replacementStore})
	replacement := readyPersistentTestSession("graceful-resume", &replacementClaim)
	srv.clients[replacement.clientID] = replacement
	require.NoError(t, replacementStore.EnqueueOffline(t.Context(), replacement.clientID, replacement.queueGeneration, OfflineMessage{
		Topic: "jobs/ready-race", Payload: []byte("ready-race"), QoS: 1,
	}))

	srv.watchPeerRequeues(replacement, &replacementClaim)
	require.Eventually(t, func() bool { return offline.unackChecks.Load() != 0 }, time.Second, time.Millisecond)
	packet := replacement.outbox.pop(time.Second)
	require.NotNil(t, packet, "ready work appearing between replay and the depth check was not refilled")
	require.Equal(t, "ready-race", string(packet.Payload))
	require.Zero(t, offline.waitCalls.Load(), "an authoritative zero excess-unacked count avoids a takeover watch")
}

func TestCommittedPublishRefillsReadyReplacementWithSameQueueGeneration(t *testing.T) {
	for _, sameGeneration := range []bool{true, false} {
		t.Run(map[bool]string{true: "wait-for-ready", false: "clean-start"}[sameGeneration], func(t *testing.T) {
			offline := newMemOfflineStore()
			store := newTestClusterStore(t, 7, clustermqtt.NewMachine(nil), offline)
			claim := claimPersistentTestSession(t, store, "replacement")
			srv := NewServer(Config{PersistentStore: store})
			previous := readyPersistentTestSession("replacement", &claim)
			if !sameGeneration {
				claim.QueueGeneration++
			}
			replacement := readyPersistentTestSession("replacement", &claim)
			replacement.ready = make(chan struct{})
			t.Cleanup(replacement.markReady)
			srv.clients[replacement.clientID] = replacement
			require.NoError(t, store.EnqueueOffline(t.Context(), replacement.clientID, replacement.queueGeneration, OfflineMessage{
				Topic: "jobs/one", Payload: []byte("ready"), QoS: 1,
			}))
			close(previous.done)
			srv.scheduleCommittedOfflineRefill(previous)
			require.Nil(t, replacement.outbox.pop(25*time.Millisecond), "cleanup started replay before the replacement became ready")
			replacement.markReady()
			if sameGeneration {
				packet := replacement.outbox.pop(time.Second)
				require.NotNil(t, packet, "cleanup did not wake the ready replacement")
				require.Equal(t, "ready", string(packet.Payload))
			} else {
				require.Nil(t, replacement.outbox.pop(25*time.Millisecond), "old-generation cleanup woke a clean-start session")
			}
		})
	}
}
