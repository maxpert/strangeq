package mqtt

import (
	"bufio"
	"context"
	"net"
	"sync"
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
	require.Equal(t, byte(ConnAckAccepted), ack.ReasonCode)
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

func TestReplacementRefillWaitsForReadyAndPreservesQueueGeneration(t *testing.T) {
	for _, sameGeneration := range []bool{true, false} {
		t.Run(map[bool]string{true: "wait-for-ready", false: "clean-start"}[sameGeneration], func(t *testing.T) {
			offline := newMemOfflineStore()
			store := newTestClusterStore(t, 7, clustermqtt.NewMachine(nil), offline)
			claim := claimPersistentTestSession(t, store, "replacement")
			srv := NewServer(Config{PersistentStore: store})
			previous := readyPersistentTestSession("replacement", claim)
			if !sameGeneration {
				claim.QueueGeneration++
			}
			replacement := readyPersistentTestSession("replacement", claim)
			replacement.ready = make(chan struct{})
			t.Cleanup(replacement.markReady)
			srv.clients[replacement.clientID] = replacement
			require.NoError(t, store.EnqueueOffline(t.Context(), replacement.clientID, replacement.queueGeneration, OfflineMessage{
				Topic: "jobs/one", Payload: []byte("ready"), QoS: 1,
			}))
			srv.refillReplacementAfterRequeue(previous)
			select {
			case <-replacement.outbox:
				t.Fatal("cleanup started replay before the replacement became ready")
			case <-time.After(25 * time.Millisecond):
			}
			replacement.markReady()
			if sameGeneration {
				select {
				case packet := <-replacement.outbox:
					require.Equal(t, "ready", string(packet.Payload))
				case <-time.After(time.Second):
					t.Fatal("cleanup did not wake the ready replacement")
				}
			} else {
				select {
				case <-replacement.outbox:
					t.Fatal("old-generation cleanup woke a clean-start session")
				case <-time.After(25 * time.Millisecond):
				}
			}
		})
	}
}
