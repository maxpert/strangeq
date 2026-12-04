package main

import (
	"bufio"
	"net"
	"slices"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/maxpert/amqp-go/internal/cluster"
	"github.com/maxpert/amqp-go/mqtt"
)

// peerClient is a raw MQTT 5 connection to one gateway of the peer fixture.
type peerClient struct {
	conn   net.Conn
	reader *bufio.Reader
}

func dialPeerClient(t *testing.T, gateway *mqtt.Server, connect *mqtt.ConnectPacket) (*peerClient, *mqtt.ConnAckPacket) {
	t.Helper()
	conn, err := net.DialTimeout("tcp", gateway.Addr().String(), 5*time.Second)
	require.NoError(t, err)
	t.Cleanup(func() { _ = conn.Close() })
	connect.ProtocolName, connect.ProtocolLevel, connect.KeepAlive = "MQTT", mqtt.ProtocolMQTT50, 30
	require.NoError(t, mqtt.WritePacket(conn, connect, mqtt.ProtocolMQTT50))
	c := &peerClient{conn: conn, reader: bufio.NewReader(conn)}
	ack, ok := c.read(t, 5*time.Second).(*mqtt.ConnAckPacket)
	require.True(t, ok)
	require.Equal(t, mqtt.ConnAckAccepted, ack.ReasonCode)
	return c, ack
}

func (c *peerClient) read(t *testing.T, wait time.Duration) mqtt.Packet {
	t.Helper()
	require.NoError(t, c.conn.SetReadDeadline(time.Now().Add(wait)))
	packet, err := mqtt.ReadPacket(c.reader, mqtt.ProtocolMQTT50, mqtt.DefaultMaxPacketSize)
	require.NoError(t, err)
	return packet
}

func (c *peerClient) subscribe(t *testing.T, packetID uint16, id uint32, sub mqtt.Subscription) {
	t.Helper()
	p := &mqtt.SubscribePacket{PacketID: packetID, Subscriptions: []mqtt.Subscription{sub}}
	if id != 0 {
		p.Properties.SubscriptionIdentifiers = []uint32{id}
	}
	require.NoError(t, mqtt.WritePacket(c.conn, p, mqtt.ProtocolMQTT50))
	ack, ok := c.read(t, 5*time.Second).(*mqtt.SubAckPacket)
	require.True(t, ok)
	require.Equal(t, []byte{sub.QoS}, ack.ReasonCodes)
}

// publishesBefore reads PUBLISH packets, acknowledging QoS 1, until copies
// of the marker have arrived, and returns the others. Every path from a
// gateway to a session is FIFO, and a publish is routed before its PUBACK
// (see publishMarker), so a copy of an earlier publish cannot arrive after its
// path's marker.
func (c *peerClient) publishesBefore(t *testing.T, copies int) []*mqtt.PublishPacket {
	t.Helper()
	var out []*mqtt.PublishPacket
	for markers := 0; markers < copies; {
		publish, ok := c.read(t, 10*time.Second).(*mqtt.PublishPacket)
		require.True(t, ok, "expected a PUBLISH")
		if publish.QoS == 1 {
			require.NoError(t, mqtt.WritePacket(c.conn, &mqtt.PubAckPacket{PacketID: publish.PacketID}, mqtt.ProtocolMQTT50))
		}
		if string(publish.Payload) == "marker" {
			markers++
			continue
		}
		out = append(out, publish)
	}
	return out
}

func waitSubscriptions(t *testing.T, node *cluster.Node, want map[string]int) {
	t.Helper()
	require.Eventually(t, func() bool {
		for id, n := range want {
			session, ok := node.MQTTMachine().Session(id)
			if !ok || len(session.Subscriptions) != n {
				return false
			}
		}
		return true
	}, 10*time.Second, 20*time.Millisecond)
}

// A publish forwarded to a peer, or enqueued by the origin for a persistent
// session elsewhere, reaches each session as RabbitMQ 4.4 delivers it from
// that session's queues: one delivery per QoS queue the message lands in,
// RETAIN kept where a filter of that queue has Retain As Published, and the
// identifiers of that queue's filters (rabbit_mqtt_processor
// maybe_publish_to_client/4, retain/3, maybe_add_subscription_ids/3).
func TestMQTTPeerDeliveryResolvesSubscriptionOptions(t *testing.T) {
	nodes, gateways := startMQTTPeerFixture(t)
	expiry := uint32(60)
	clean, _ := dialPeerClient(t, gateways[1], &mqtt.ConnectPacket{CleanStart: true, ClientID: "opt-clean"})
	clean.subscribe(t, 1, 11, mqtt.Subscription{TopicFilter: "opt/#", QoS: 0, RetainAsPublished: true})
	persistent, _ := dialPeerClient(t, gateways[1], &mqtt.ConnectPacket{
		CleanStart: true, ClientID: "opt-persistent", Properties: mqtt.Properties{SessionExpiryInterval: &expiry},
	})
	persistent.subscribe(t, 1, 22, mqtt.Subscription{TopicFilter: "opt/#", QoS: 1, RetainAsPublished: true})
	persistent.subscribe(t, 2, 33, mqtt.Subscription{TopicFilter: "opt/a", QoS: 0})
	persistent.subscribe(t, 3, 55, mqtt.Subscription{TopicFilter: "opt/+", QoS: 1})
	shared, _ := dialPeerClient(t, gateways[1], &mqtt.ConnectPacket{CleanStart: true, ClientID: "opt-shared"})
	shared.subscribe(t, 1, 44, mqtt.Subscription{TopicFilter: "$share/g/opt/a", QoS: 1, RetainAsPublished: true})
	waitSubscriptions(t, nodes[0], map[string]int{"opt-clean": 1, "opt-persistent": 3, "opt-shared": 1})

	pub, _ := dialPeerClient(t, gateways[0], &mqtt.ConnectPacket{CleanStart: true, ClientID: "opt-pub"})
	require.NoError(t, mqtt.WritePacket(pub.conn, &mqtt.PublishPacket{
		Topic: "opt/a", Payload: []byte("x"), QoS: 1, PacketID: 1, Retain: true,
	}, mqtt.ProtocolMQTT50))
	require.IsType(t, &mqtt.PubAckPacket{}, pub.read(t, 5*time.Second))
	// The marker lands where the message did: once for the clean session and
	// the shared member, once in each of the persistent session's QoS queues.
	require.NoError(t, mqtt.WritePacket(pub.conn, &mqtt.PublishPacket{
		Topic: "opt/a", Payload: []byte("marker"), QoS: 1, PacketID: 2,
	}, mqtt.ProtocolMQTT50))
	require.IsType(t, &mqtt.PubAckPacket{}, pub.read(t, 5*time.Second))

	got := clean.publishesBefore(t, 1)
	require.Len(t, got, 1, "clean session")
	require.True(t, got[0].Retain, "clean session: Retain As Published on a forwarded publish")
	require.Equal(t, []uint32{11}, got[0].Properties.SubscriptionIdentifiers)

	got = shared.publishesBefore(t, 1)
	require.Len(t, got, 1, "shared member")
	require.True(t, got[0].Retain, "shared member: Retain As Published")
	require.Equal(t, []uint32{44}, got[0].Properties.SubscriptionIdentifiers)

	got = persistent.publishesBefore(t, 2)
	slices.SortFunc(got, func(a, b *mqtt.PublishPacket) int { return int(a.QoS) - int(b.QoS) })
	require.Len(t, got, 2, "persistent session: one delivery per QoS queue")
	require.Equal(t, byte(0), got[0].QoS)
	require.False(t, got[0].Retain, "QoS 0 queue: its filter has no Retain As Published")
	require.Equal(t, []uint32{33}, got[0].Properties.SubscriptionIdentifiers)
	require.Equal(t, byte(1), got[1].QoS)
	require.True(t, got[1].Retain, "QoS 1 queue: Retain As Published on the origin-enqueued delivery")
	require.Equal(t, []uint32{22, 55}, slices.Sorted(slices.Values(got[1].Properties.SubscriptionIdentifiers)))
}

// A persistent session's Will is published as that client
// (rabbit_mqtt_processor maybe_send_will/2 -> publish_to_queues_with_checks),
// so No Local drops it from the client's own queue (drop_local/2) even though
// the client is disconnected by then. Others still receive it.
func TestMQTTPeerWillHonoursTheClientsOwnNoLocal(t *testing.T) {
	nodes, gateways := startMQTTPeerFixture(t)
	expiry := uint32(60)
	observer, _ := dialPeerClient(t, gateways[0], &mqtt.ConnectPacket{CleanStart: true, ClientID: "will-observer"})
	observer.subscribe(t, 1, 0, mqtt.Subscription{TopicFilter: "will/#", QoS: 1})
	connect := func(gateway int, clean bool) (*peerClient, *mqtt.ConnAckPacket) {
		return dialPeerClient(t, gateways[gateway], &mqtt.ConnectPacket{
			CleanStart: clean, ClientID: "will-self", Properties: mqtt.Properties{SessionExpiryInterval: &expiry},
			WillFlag: true, WillQoS: 1, WillTopic: "will/self", WillPayload: []byte("gone"),
		})
	}
	self, _ := connect(1, true)
	self.subscribe(t, 1, 0, mqtt.Subscription{TopicFilter: "will/#", QoS: 1, NoLocal: true})
	waitSubscriptions(t, nodes[0], map[string]int{"will-observer": 1, "will-self": 1})

	require.NoError(t, self.conn.Close())
	// The Will is cleared from the session once it has been routed
	// (publishClaimedWill completes it after routing), so from here on its
	// copies are all delivered or enqueued.
	require.Eventually(t, func() bool {
		session, ok := nodes[0].MQTTMachine().Session("will-self")
		return ok && !session.Connected && session.Will == nil
	}, 10*time.Second, 20*time.Millisecond, "the Will is published and completed")
	pub, _ := dialPeerClient(t, gateways[0], &mqtt.ConnectPacket{CleanStart: true, ClientID: "will-marker"})
	require.NoError(t, mqtt.WritePacket(pub.conn, &mqtt.PublishPacket{
		Topic: "will/marker", Payload: []byte("marker"), QoS: 1, PacketID: 1,
	}, mqtt.ProtocolMQTT50))
	require.IsType(t, &mqtt.PubAckPacket{}, pub.read(t, 5*time.Second))
	got := observer.publishesBefore(t, 1)
	require.Len(t, got, 1, "the Will is published once")
	require.Equal(t, "will/self", got[0].Topic)

	// will-self's queue holds what was enqueued to it while it was away: the
	// marker, and the Will only if No Local failed to drop it.
	resumed, ack := connect(0, false)
	require.True(t, ack.SessionPresent)
	require.Empty(t, resumed.publishesBefore(t, 1), "No Local: the client's own Will is not queued to it")
}
