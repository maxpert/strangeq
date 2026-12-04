package main

import (
	"bufio"
	"context"
	"errors"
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
	"github.com/maxpert/amqp-go/internal/clusterraft"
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
// arm until open: a slow release, as when the queue's leader is far away. While
// a release is held it also records what the session's queue is asked: a
// replacement that waits for the release polls the queue's depth; one that
// does not opens a consumer.
type releaseGate struct {
	armed    atomic.Bool
	reached  chan struct{} // closed when the first release is held
	once     sync.Once
	opened   chan struct{}
	polls    atomic.Int64
	polled   chan struct{} // closed at the pollsWaiting-th describe after reached
	consumed chan struct{} // closed when a consumer opens while armed
	consume  sync.Once
}

func newReleaseGate() *releaseGate {
	return &releaseGate{
		reached: make(chan struct{}), opened: make(chan struct{}),
		polled: make(chan struct{}), consumed: make(chan struct{}),
	}
}

func (g *releaseGate) arm()  { g.armed.Store(true) }
func (g *releaseGate) open() { close(g.opened) }

func closedChan(c chan struct{}) bool {
	select {
	case <-c:
		return true
	default:
		return false
	}
}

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

// pollsWaiting is how many describes of the session queue, after the release
// is held, show a replacement polling for it. Opening a push session describes
// the queue once per attempt and then opens; a replacement that waits for the
// release describes it without end.
const pollsWaiting = 5

// observe records a command on a session queue while the gate is armed and
// not yet open.
func (g *releaseGate) observe(kind clusterqueue.QueueCommandKind) {
	if !g.armed.Load() || closedChan(g.opened) {
		return
	}
	switch kind {
	case clusterqueue.DescribeQueue:
		if closedChan(g.reached) && g.polls.Add(1) == pollsWaiting {
			close(g.polled)
		}
	case clusterqueue.OpenQueueSession:
		g.consume.Do(func() { close(g.consumed) })
	}
}

func (n claimCountingNode) count(ctx context.Context, data []byte) {
	command, err := clusterqueue.DecodeCommand(data)
	if err != nil || !strings.HasPrefix(command.Queue, clustermqtt.OfflineSessionQueuePrefix) {
		return
	}
	n.releases.observe(command.Kind)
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

// recvPublishes reads exactly n PUBLISH packets.
func (c *pushTestClient) recvPublishes(n int) []*mqtt.PublishPacket {
	c.t.Helper()
	out := make([]*mqtt.PublishPacket, n)
	for i := range out {
		packet := c.recv(10 * time.Second)
		p, ok := packet.(*mqtt.PublishPacket)
		require.True(c.t, ok, "got %T", packet)
		out[i] = p
	}
	return out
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

// expectNothingBefore shows that the session gets nothing more: it publishes a
// marker on topic through gateway and requires the marker to be the next
// PUBLISH. The session must have room in its window for one more delivery.
func (c *pushTestClient) expectNothingBefore(gateway *mqtt.Server, topic, what string) {
	c.t.Helper()
	publishMarker(c.t, gateway, topic)
	c.expectMarkerNext(what)
}

// publishMarker publishes "marker" at QoS 1 on topic through gateway and waits
// for its PUBACK. A gateway routes a publish before it acknowledges it: the
// live forward waits for the peer's reply (Node.ForwardMQTT), which comes
// after the peer queued the delivery to its local sessions, and the enqueue
// into a session queue commits. Each path to a session is FIFO, a session
// queue and the forward lane to one peer alike, so whatever an earlier,
// acknowledged publish delivers or enqueues to a session reaches it ahead of
// the marker.
func publishMarker(t *testing.T, gateway *mqtt.Server, topic string) {
	t.Helper()
	pub, _ := connectPushClient(t, gateway, "push-marker-"+topic, true, 0)
	pub.send(&mqtt.PublishPacket{Topic: topic, Payload: []byte("marker"), QoS: 1, PacketID: 1})
	_, ok := pub.recv(10 * time.Second).(*mqtt.PubAckPacket)
	require.True(t, ok)
}

// expectMarkerNext requires the session's next PUBLISH to be the marker, and
// acknowledges it.
func (c *pushTestClient) expectMarkerNext(what string) {
	c.t.Helper()
	got := c.recvPublishes(1)
	require.Equal(c.t, "marker", string(got[0].Payload), "%s: %s arrived before the marker", what, got[0].Payload)
	c.ack(got)
}

// readAcked reads n PUBLISH packets, acknowledging each as it arrives.
func (c *pushTestClient) readAcked(n int) []*mqtt.PublishPacket {
	c.t.Helper()
	got := make([]*mqtt.PublishPacket, 0, n)
	for len(got) < n {
		p := c.recvPublishes(1)
		c.ack(p)
		got = append(got, p...)
	}
	return got
}

// sessionQueueReady is the committed ready count of clientID's session queue,
// read through node's log: a describe is applied behind every command the
// queue committed before it.
func sessionQueueReady(t *testing.T, node *cluster.Node, clientID string) uint64 {
	t.Helper()
	rec, ok := node.MQTTMachine().Session(clientID)
	require.True(t, ok)
	queue := clustermqtt.SessionQueueName(clientID, rec.QueueGeneration)
	request, err := clusterqueue.EncodeCommand(clusterqueue.QueueCommand{Kind: clusterqueue.DescribeQueue, Queue: queue})
	require.NoError(t, err)
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	// The fixture's leader rebalancing can transfer the shard while the
	// describe is proposed; the old leader then refuses it before appending
	// (ErrBusy), so nothing was applied and the read is simply proposed again.
	raw, err := node.Submit(ctx, queue, request)
	for errors.Is(err, clusterraft.ErrBusy) {
		raw, err = node.Submit(ctx, queue, request)
	}
	require.NoError(t, err)
	response, err := clusterqueue.DecodeResponse(raw)
	require.NoError(t, err)
	require.NoError(t, response.Err())
	return response.Queue.Ready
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

			// The machine assigns a session-queue delivery only while the push
			// session has credit, opened at the window, and credit returns only
			// when a settlement commits. Every message is enqueued before the
			// first read (each PUBACK was seen), and a full window of new
			// deliveries needs every settlement of the previous window
			// committed, so once the client holds a window nothing on the queue
			// is pending: the committed ready count is final until the client
			// acks, and it counts exactly what was not assigned. A delivery
			// past the window, read now or later, shows as a ready count short
			// by it.
			var got []string
			for len(got) < len(want) {
				k := min(tc.window, len(want)-len(got))
				held := sub.recvPublishes(k)
				require.EqualValues(t, len(want)-len(got)-k, sessionQueueReady(t, nodes[1], clientID),
					"the client holds the window, no more")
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
			again.expectNothingBefore(gateways[0], topic, "the PUBACKs read before DISCONNECT committed")
		})
	}
}

// A takeover with messages in flight, on the session's node and on another:
// what the old connection held arrives exactly once more, with DUP and ahead of
// the rest; nothing is lost; and the old connection gets nothing after the new
// CONNACK. The old connection's release is held until the new session is seen
// waiting for it, polling the queue: it opens no consumer while the release is
// held, so messages published before the takeover wait behind it.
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
			require.Equal(t, want[:window], payloads(old.recvPublishes(window)))

			releases.arm()
			replacement, present := connectPushClient(t, gateways[tc.to], clientID, false, window)
			require.True(t, present)
			// The superseded connection gets DISCONNECT and is closed: nothing
			// after the new CONNACK, the rest of the window included.
			for {
				p, err := old.tryRecv(10 * time.Second)
				if err != nil {
					var timeout net.Error
					require.False(t, errors.As(err, &timeout) && timeout.Timeout(), "the superseded connection stays open")
					break
				}
				disconnect, ok := p.(*mqtt.DisconnectPacket)
				require.True(t, ok, "the superseded connection got %T after the new CONNACK", p)
				require.Equal(t, mqtt.ReasonSessionTakenOver, disconnect.ReasonCode)
			}
			select {
			case <-releases.reached:
			case <-time.After(10 * time.Second):
				t.Fatal("the old connection never released its session")
			}
			select {
			case <-releases.consumed:
				t.Fatal("the new session opened a consumer while the old one's release was held")
			case <-releases.polled:
			case <-time.After(10 * time.Second):
				t.Fatal("the new session neither waited for the release nor consumed")
			}
			// Both may have happened; a consumer opened while held decides.
			require.False(t, closedChan(releases.consumed), "the new session opened a consumer while the old one's release was held")
			releases.open()

			got := make([]*mqtt.PublishPacket, 0, len(want))
			for len(got) < len(want) {
				p := replacement.recvPublishes(1)
				replacement.ack(p)
				got = append(got, p...)
			}
			// As in RabbitMQ, the old connection is gone before the new session
			// consumes, so its flights are back in place first: same order.
			require.Equal(t, want, payloads(got), "each message once, in queue order")
			for i, p := range got {
				require.Equal(t, i < window, p.Dup, "%s: DUP only on what the old connection held", p.Payload)
			}
			// Nothing more: a message published now is the next delivery.
			marker := publishPushMessages(t, gateways[0], topic, 1)
			next := replacement.recvPublishes(1)
			require.Equal(t, marker, payloads(next), "no message arrives twice")
			require.False(t, next[0].Dup)
			replacement.ack(next)
			require.Zero(t, claims.Load())
		})
	}
}
