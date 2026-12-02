package main

import (
	"bufio"
	"context"
	"fmt"
	"net"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/maxpert/amqp-go/internal/cluster"
	"github.com/maxpert/amqp-go/internal/clustermqtt"
	"github.com/maxpert/amqp-go/internal/clusterqueue"
	"github.com/maxpert/amqp-go/mqtt"
	"github.com/maxpert/amqp-go/server"
	"github.com/stretchr/testify/require"
)

// claimCountingNode counts the claim commands a gateway sends for MQTT session
// queues, and holds their session releases while its releaseGate is armed.
type claimCountingNode struct {
	*cluster.Node
	claims   *atomic.Int64
	releases *releaseGate
}

// releaseGate holds every MQTT session-queue release a gateway submits, from
// arm until open: a slow release, as when the queue's leader is far away.
type releaseGate struct {
	armed   atomic.Bool
	reached chan struct{} // closed when the first release is held
	once    sync.Once
	opened  chan struct{}
}

func newReleaseGate() *releaseGate {
	return &releaseGate{reached: make(chan struct{}), opened: make(chan struct{})}
}

func (g *releaseGate) arm()  { g.armed.Store(true) }
func (g *releaseGate) open() { close(g.opened) }

func (g *releaseGate) hold(ctx context.Context) {
	if !g.armed.Load() {
		return
	}
	g.once.Do(func() { close(g.reached) })
	select {
	case <-g.opened:
	case <-ctx.Done():
	}
}

func (n claimCountingNode) count(ctx context.Context, data []byte) {
	command, err := clusterqueue.DecodeCommand(data)
	if err != nil || !strings.HasPrefix(command.Queue, clustermqtt.OfflineSessionQueuePrefix) {
		return
	}
	switch command.Kind {
	case clusterqueue.ClaimMessage, clusterqueue.ClaimBatch, clusterqueue.AckAndClaim:
		n.claims.Add(1)
	case clusterqueue.ReleaseQueueSession:
		n.releases.hold(ctx)
	}
}

func (n claimCountingNode) Submit(ctx context.Context, queue string, data []byte) ([]byte, error) {
	n.count(ctx, data)
	return n.Node.Submit(ctx, queue, data)
}

func (n claimCountingNode) SubmitOrdered(ctx context.Context, queue string, data []byte) (func(context.Context) ([]byte, error), error) {
	n.count(ctx, data)
	return n.Node.SubmitOrdered(ctx, queue, data)
}

func (n claimCountingNode) TrySubmitOrderedLocal(ctx context.Context, queue string, data []byte) (func(context.Context) ([]byte, error), error) {
	n.count(ctx, data)
	return n.Node.TrySubmitOrderedLocal(ctx, queue, data)
}

func startMQTTPushFixture(t *testing.T) ([]*cluster.Node, []*mqtt.Server, *atomic.Int64, *releaseGate) {
	t.Helper()
	claims := new(atomic.Int64)
	releases := newReleaseGate()
	t.Cleanup(func() {
		select {
		case <-releases.opened:
		default:
			releases.open()
		}
	})
	nodes, gateways := startMQTTPeerFixtureWithSubmitter(t, nil, func(node *cluster.Node) server.ClusterSubmitter {
		return claimCountingNode{Node: node, claims: claims, releases: releases}
	})
	return nodes, gateways, claims, releases
}

type pushTestClient struct {
	t    *testing.T
	conn net.Conn
	r    *bufio.Reader
}

// connectPushClient connects a persistent MQTT 5 session with receiveMaximum,
// or the protocol's default when it is 0.
func connectPushClient(t *testing.T, gateway *mqtt.Server, clientID string, cleanStart bool, receiveMaximum uint16) (*pushTestClient, bool) {
	t.Helper()
	conn, err := net.DialTimeout("tcp", gateway.Addr().String(), 5*time.Second)
	require.NoError(t, err)
	t.Cleanup(func() { _ = conn.Close() })
	c := &pushTestClient{t: t, conn: conn, r: bufio.NewReader(conn)}
	expiry := uint32(300)
	props := mqtt.Properties{SessionExpiryInterval: &expiry}
	if receiveMaximum != 0 {
		props.ReceiveMaximum = &receiveMaximum
	}
	c.send(&mqtt.ConnectPacket{
		ProtocolName: "MQTT", ProtocolLevel: mqtt.ProtocolMQTT50, CleanStart: cleanStart, ClientID: clientID,
		KeepAlive: 60, Properties: props,
	})
	ack, ok := c.recv(5 * time.Second).(*mqtt.ConnAckPacket)
	require.True(t, ok)
	require.Equal(t, mqtt.ConnAckAccepted, ack.ReasonCode)
	return c, ack.SessionPresent
}

func (c *pushTestClient) send(p mqtt.Packet) {
	c.t.Helper()
	require.NoError(c.t, c.conn.SetWriteDeadline(time.Now().Add(5*time.Second)))
	require.NoError(c.t, mqtt.WritePacket(c.conn, p, mqtt.ProtocolMQTT50))
}

func (c *pushTestClient) recv(d time.Duration) mqtt.Packet {
	c.t.Helper()
	p, err := c.tryRecv(d)
	require.NoError(c.t, err)
	return p
}

func (c *pushTestClient) tryRecv(d time.Duration) (mqtt.Packet, error) {
	require.NoError(c.t, c.conn.SetReadDeadline(time.Now().Add(d)))
	return mqtt.ReadPacket(c.r, mqtt.ProtocolMQTT50, mqtt.DefaultMaxPacketSize)
}

// publishes reads PUBLISH packets until none arrives for quiet.
func (c *pushTestClient) publishes(quiet time.Duration) []*mqtt.PublishPacket {
	c.t.Helper()
	var out []*mqtt.PublishPacket
	for {
		p, err := c.tryRecv(quiet)
		if err != nil {
			var timeout net.Error
			require.ErrorAs(c.t, err, &timeout)
			require.True(c.t, timeout.Timeout(), "%v", err)
			return out
		}
		publish, ok := p.(*mqtt.PublishPacket)
		require.True(c.t, ok, "got %T", p)
		out = append(out, publish)
	}
}

func (c *pushTestClient) subscribe(filter string) {
	c.t.Helper()
	c.send(&mqtt.SubscribePacket{PacketID: 1, Subscriptions: []mqtt.Subscription{{TopicFilter: filter, QoS: 1}}})
	ack, ok := c.recv(5 * time.Second).(*mqtt.SubAckPacket)
	require.True(c.t, ok)
	require.Equal(c.t, []byte{1}, ack.ReasonCodes)
}

func (c *pushTestClient) ack(packets []*mqtt.PublishPacket) {
	c.t.Helper()
	for _, p := range packets {
		c.send(&mqtt.PubAckPacket{PacketID: p.PacketID})
	}
}

// publishPushMessages publishes n QoS 1 messages "m00".. on topic from a
// client of gateway and waits for every PUBACK.
func publishPushMessages(t *testing.T, gateway *mqtt.Server, topic string, n int) []string {
	t.Helper()
	pub, _ := connectPushClient(t, gateway, "push-publisher-"+topic, true, 0)
	want := make([]string, n)
	for i := range want {
		want[i] = fmt.Sprintf("m%02d", i)
		pub.send(&mqtt.PublishPacket{Topic: topic, Payload: []byte(want[i]), QoS: 1, PacketID: uint16(i + 1)})
	}
	for range want {
		_, ok := pub.recv(5 * time.Second).(*mqtt.PubAckPacket)
		require.True(t, ok)
	}
	return want
}

func payloads(packets []*mqtt.PublishPacket) []string {
	out := make([]string, len(packets))
	for i, p := range packets {
		out[i] = string(p.Payload)
	}
	return out
}

func waitMQTTSubscription(t *testing.T, nodes []*cluster.Node, clientID string) {
	t.Helper()
	for _, node := range nodes {
		require.Eventually(t, func() bool {
			rec, ok := node.MQTTMachine().Session(clientID)
			return ok && rec.Connected && len(rec.Subscriptions) == 1
		}, 5*time.Second, 10*time.Millisecond)
	}
}

// In a cluster a persistent session's queue is consumed by a push session: the
// client never holds more than min(mqtt.prefetch, Receive Maximum) unacked,
// every message arrives exactly once and in order, no claim command is sent,
// and the PUBACKs read before DISCONNECT commit before the session releases.
func TestMQTTClusterSessionQueuePushesWithinTheWindow(t *testing.T) {
	for _, tc := range []struct {
		name           string
		receiveMaximum uint16
		window         int
	}{
		{"prefetch", 0, mqtt.DefaultPrefetch},
		{"receive_maximum", 3, 3},
	} {
		t.Run(tc.name, func(t *testing.T) {
			nodes, gateways, claims, _ := startMQTTPushFixture(t)
			clientID, topic := "push-window-"+tc.name, "push/window/"+tc.name
			sub, present := connectPushClient(t, gateways[1], clientID, true, tc.receiveMaximum)
			require.False(t, present)
			sub.subscribe(topic)
			waitMQTTSubscription(t, nodes, clientID)
			want := publishPushMessages(t, gateways[0], topic, 3*tc.window+2)

			var got []string
			for len(got) < len(want) {
				held := sub.publishes(150 * time.Millisecond)
				require.Len(t, held, min(tc.window, len(want)-len(got)), "the client holds the window, no more")
				for _, p := range held {
					require.False(t, p.Dup)
				}
				got = append(got, payloads(held)...)
				sub.ack(held)
			}
			require.Equal(t, want, got, "every message once, in order")
			sub.send(&mqtt.DisconnectPacket{})
			require.Eventually(t, func() bool {
				rec, ok := nodes[1].MQTTMachine().Session(clientID)
				return ok && !rec.Connected
			}, 5*time.Second, 10*time.Millisecond)
			require.Zero(t, claims.Load(), "a cluster session queue is pushed, never claimed")

			again, present := connectPushClient(t, gateways[1], clientID, false, tc.receiveMaximum)
			require.True(t, present)
			require.Empty(t, again.publishes(200*time.Millisecond), "the PUBACKs read before DISCONNECT committed")
		})
	}
}

// A takeover with messages in flight, on the session's node and on another:
// what the old connection held arrives exactly once more, with DUP and ahead of
// the rest; nothing is lost; and the old connection gets nothing after the new
// CONNACK. The old connection's release is held until the new session has had
// time to consume: messages published before the takeover wait behind it.
func TestMQTTClusterPushTakeoverRedeliversInFlightOnce(t *testing.T) {
	for _, tc := range []struct {
		name string
		to   int
	}{{"same_node", 1}, {"cross_node", 0}} {
		t.Run(tc.name, func(t *testing.T) {
			nodes, gateways, claims, releases := startMQTTPushFixture(t)
			clientID, topic := "push-takeover-"+tc.name, "push/takeover/"+tc.name
			const window = 3
			old, _ := connectPushClient(t, gateways[1], clientID, true, window)
			old.subscribe(topic)
			waitMQTTSubscription(t, nodes, clientID)
			want := publishPushMessages(t, gateways[0], topic, 2*window+1)
			held := old.publishes(150 * time.Millisecond)
			require.Equal(t, want[:window], payloads(held))

			releases.arm()
			replacement, present := connectPushClient(t, gateways[tc.to], clientID, false, window)
			require.True(t, present)
			for {
				p, err := old.tryRecv(time.Second)
				if err != nil {
					break
				}
				disconnect, ok := p.(*mqtt.DisconnectPacket)
				require.True(t, ok, "the superseded connection got %T after the new CONNACK", p)
				require.Equal(t, mqtt.ReasonSessionTakenOver, disconnect.ReasonCode)
			}
			select {
			case <-releases.reached:
			case <-time.After(5 * time.Second):
				t.Fatal("the old connection never released its session")
			}
			// Whatever the new session receives while the release is held.
			got := replacement.publishes(300 * time.Millisecond)
			require.LessOrEqual(t, len(got), window)
			replacement.ack(got)
			releases.open()

			for len(got) < len(want) {
				batch := replacement.publishes(300 * time.Millisecond)
				require.NotEmpty(t, batch, "received %d of %d", len(got), len(want))
				require.LessOrEqual(t, len(batch), window)
				got = append(got, batch...)
				replacement.ack(batch)
			}
			require.Empty(t, replacement.publishes(200*time.Millisecond), "nothing more")
			// As in RabbitMQ, the old connection is gone before the new session
			// consumes, so its flights are back in place first: same order.
			require.Equal(t, want, payloads(got), "each message once, in queue order")
			for i, p := range got {
				require.Equal(t, i < window, p.Dup, "%s: DUP only on what the old connection held", p.Payload)
			}
			require.Zero(t, claims.Load())
		})
	}
}
