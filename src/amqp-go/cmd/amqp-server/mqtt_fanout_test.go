package main

import (
	"bufio"
	"context"
	"net"
	"slices"
	"sync/atomic"
	"testing"
	"time"

	"github.com/maxpert/amqp-go/internal/cluster"
	"github.com/maxpert/amqp-go/mqtt"
	"github.com/stretchr/testify/require"
)

// countPeerPublishes puts a counter in front of node's peer receiver; deliver
// is the receiver it had, nil for a node without an MQTT listener.
func countPeerPublishes(node *cluster.Node, deliver func(context.Context, []byte) (int, error)) *atomic.Int64 {
	n := new(atomic.Int64)
	node.SetMQTTLiveReceiver(func(ctx context.Context, wire []byte) (int, error) {
		n.Add(1)
		if deliver == nil {
			return 0, nil
		}
		return deliver(ctx, wire)
	})
	return n
}

// A persistent QoS 1 session connected to another node gets every message
// once, from the origin's enqueue into its session queue, and no node is sent
// the publish: nothing on any other node needs a live delivery
// (cluster-arch.md 4.3).
func TestMQTTPersistentDeliveryAcrossNodesHasOneProducerAndNoForward(t *testing.T) {
	nodes, gateways := startMQTTPeerFixture(t)
	var received [3]*atomic.Int64
	for i, node := range nodes {
		var deliver func(context.Context, []byte) (int, error)
		if i < len(gateways) {
			deliver = gateways[i].ReceivePeerPublish
		}
		received[i] = countPeerPublishes(node, deliver)
	}

	sub, _ := connectPushClient(t, gateways[1], "fanout-subscriber", true, 0)
	sub.subscribe("fanout/#")
	waitMQTTSubscription(t, nodes, "fanout-subscriber")
	want := publishPushMessages(t, gateways[0], "fanout/a", 20)

	got := sub.readAcked(len(want))
	require.Equal(t, want, payloads(got), "every message, in order")
	sub.expectNothingBefore(gateways[0], "fanout/a", "exactly once")
	for _, p := range got {
		require.False(t, p.Dup, "first delivery of %s", p.Payload)
	}
	for i, n := range received {
		require.Zero(t, n.Load(), "peer publishes received by node %d", i)
	}
}

// connectCleanClient connects an MQTT 5 session that ends with its connection.
func connectCleanClient(t *testing.T, gateway *mqtt.Server, clientID string) *pushTestClient {
	t.Helper()
	conn, err := net.DialTimeout("tcp", gateway.Addr().String(), 5*time.Second)
	require.NoError(t, err)
	t.Cleanup(func() { _ = conn.Close() })
	c := &pushTestClient{t: t, conn: conn, r: bufio.NewReader(conn)}
	c.send(&mqtt.ConnectPacket{ProtocolName: "MQTT", ProtocolLevel: mqtt.ProtocolMQTT50, CleanStart: true, ClientID: clientID, KeepAlive: 60})
	ack, ok := c.recv(5 * time.Second).(*mqtt.ConnAckPacket)
	require.True(t, ok)
	require.Equal(t, mqtt.ConnAckAccepted, ack.ReasonCode)
	return c
}

// A session that needs a live delivery (here a clean session) is reached by a
// forward to its own node and to no other (cluster-arch.md 4.3).
func TestMQTTLiveForwardGoesOnlyToTheSubscribersNode(t *testing.T) {
	nodes, gateways := startMQTTPeerFixture(t)
	var received [3]*atomic.Int64
	for i, node := range nodes {
		var deliver func(context.Context, []byte) (int, error)
		if i < len(gateways) {
			deliver = gateways[i].ReceivePeerPublish
		}
		received[i] = countPeerPublishes(node, deliver)
	}

	sub := connectCleanClient(t, gateways[1], "live-subscriber")
	sub.subscribe("live/#")
	waitMQTTSubscription(t, nodes, "live-subscriber")
	want := publishPushMessages(t, gateways[0], "live/a", 10)

	got := sub.readAcked(len(want))
	require.Equal(t, want, payloads(got), "every message, in order")
	sub.expectNothingBefore(gateways[0], "live/a", "exactly once")
	require.Positive(t, received[1].Load(), "the subscriber's node is sent the publishes")
	require.Zero(t, received[0].Load(), "the origin forwards to no one about itself")
	require.Zero(t, received[2].Load(), "a node with no live interest is sent nothing")
}

// A live forward that reaches a node does not deliver again what the origin
// enqueued: a persistent QoS 1 session beside a clean one on the forwarded-to
// node gets every message exactly once (cluster-arch.md 4.4, no duplicate).
func TestMQTTPersistentDeliveryIsNotDuplicatedByALiveForward(t *testing.T) {
	nodes, gateways := startMQTTPeerFixture(t)
	received := countPeerPublishes(nodes[1], gateways[1].ReceivePeerPublish)

	live := connectCleanClient(t, gateways[1], "dup-live")
	live.subscribe("dup/#")
	waitMQTTSubscription(t, nodes, "dup-live")
	persistent, _ := connectPushClient(t, gateways[1], "dup-persistent", true, 0)
	persistent.subscribe("dup/#")
	waitMQTTSubscription(t, nodes, "dup-persistent")
	want := publishPushMessages(t, gateways[0], "dup/a", 10)

	got := persistent.readAcked(len(want))
	require.Equal(t, want, payloads(got), "every message, in order")
	liveGot := live.readAcked(len(want))
	require.Equal(t, want, payloads(liveGot))
	// One marker reaches both sessions, each by its own path, behind every
	// copy of the messages before it.
	publishMarker(t, gateways[0], "dup/a")
	persistent.expectMarkerNext("persistent session, exactly once")
	live.expectMarkerNext("live session, exactly once")
	require.Equal(t, int64(len(want)+1), received.Load(), "the live session's node is sent each publish")
}

func nodeID(node *cluster.Node) uint64 {
	_, id := node.Identity()
	return id
}

func waitEphemeralNodes(t *testing.T, nodes []*cluster.Node, want []uint64) {
	t.Helper()
	for _, node := range nodes {
		require.Eventually(t, func() bool {
			return slices.Equal(node.MQTTMachine().EphemeralNodes(nil), want)
		}, 10*time.Second, 10*time.Millisecond)
	}
}

// An ephemeral (SSE) subscriber on another node gets every publish once, by a
// forward to its node only, which every node learns from the replicated
// ephemeral flag; the flag clears with the last subscriber and the forwards
// stop (cluster-arch.md 4.3).
func TestMQTTEphemeralSubscriberAcrossNodesIsForwardedOnlyWhileFlagged(t *testing.T) {
	nodes, gateways := startMQTTPeerFixture(t)
	var received [3]*atomic.Int64
	for i, node := range nodes {
		var deliver func(context.Context, []byte) (int, error)
		if i < len(gateways) {
			deliver = gateways[i].ReceivePeerPublish
		}
		received[i] = countPeerPublishes(node, deliver)
	}

	live, cancel, err := gateways[1].SubscribeEphemeral("sse/#")
	require.NoError(t, err)
	waitEphemeralNodes(t, nodes, []uint64{nodeID(nodes[1])})
	want := publishPushMessages(t, gateways[0], "sse/a", 10)
	var got []string
	var batch []*mqtt.LiveMessage
	for len(got) < len(want) {
		select {
		case <-live.Ready():
		case <-time.After(10 * time.Second):
			t.Fatalf("ephemeral subscriber got %d of %d", len(got), len(want))
		}
		batch, _ = live.Take(batch[:0])
		for _, m := range batch {
			got = append(got, string(m.Payload))
		}
		live.Written()
	}
	require.Equal(t, want, got, "every message, in order")
	// No extra delivery: a marker published now is the next one.
	publishMarker(t, gateways[0], "sse/a")
	batch = batch[:0]
	for len(batch) == 0 {
		select {
		case <-live.Ready():
		case <-time.After(10 * time.Second):
			t.Fatal("ephemeral subscriber never got the marker")
		}
		batch, _ = live.Take(batch[:0])
		live.Written()
	}
	require.Equal(t, "marker", string(batch[0].Payload), "no extra delivery ahead of the marker")
	require.Len(t, batch, 1, "nothing after the marker")
	require.Equal(t, int64(len(want)+1), received[1].Load(), "the flagged node is sent each publish")
	require.Zero(t, received[0].Load())
	require.Zero(t, received[2].Load(), "a node with no interest is sent nothing")

	cancel()
	waitEphemeralNodes(t, nodes, nil)
	publishPushMessages(t, gateways[0], "sse/b", 3)
	// Each publish was routed, its forwards answered, before its PUBACK.
	require.Equal(t, int64(len(want)+1), received[1].Load(), "no forward after the last subscriber leaves")
}
