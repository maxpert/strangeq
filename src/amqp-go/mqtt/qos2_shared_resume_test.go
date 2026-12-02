package mqtt_test

import (
	"testing"
	"time"

	"github.com/maxpert/amqp-go/internal/cluster"
	"github.com/maxpert/amqp-go/internal/clustermqtt"
	"github.com/maxpert/amqp-go/internal/clusterraft"
	"github.com/maxpert/amqp-go/mqtt"
	"github.com/maxpert/amqp-go/server"
	"github.com/stretchr/testify/require"
)

func TestSharedQoS2ResumesOriginalPacketAndStage(t *testing.T) {
	node, err := cluster.OpenLocal(cluster.Config{
		Directory: t.TempDir(), Shards: 1, EnableMQTTGroup: true, ProcessDurability: true,
		NewMachine: func(uint64) clusterraft.Machine { return server.NewClusterHotPayloadMachine(nil) },
	})
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, node.Close()) })
	srv := newDurableMQTTServer(t, node, nil, 0)
	t.Cleanup(func() { require.NoError(t, srv.Stop()) })

	const clientID = "durable-shared-worker"
	connect := func(c *testClient, receiveMaximum uint16) *mqtt.ConnAckPacket {
		never := ^uint32(0)
		c.send(&mqtt.ConnectPacket{
			ProtocolName: "MQTT", ProtocolLevel: mqtt.ProtocolMQTT50, ClientID: clientID,
			CleanStart: false, KeepAlive: 30,
			Properties: mqtt.Properties{SessionExpiryInterval: &never, ReceiveMaximum: &receiveMaximum},
		})
		return c.mustRecv(5 * time.Second).(*mqtt.ConnAckPacket)
	}
	sub := dialMQTT(t, srv.Addr().String(), mqtt.ProtocolMQTT50)
	require.False(t, connect(sub, 1).SessionPresent)
	sub.send(&mqtt.SubscribePacket{PacketID: 1, Subscriptions: []mqtt.Subscription{{
		TopicFilter: "$share/workers/jobs/#", QoS: 2,
	}}})
	require.IsType(t, &mqtt.SubAckPacket{}, sub.mustRecv(5*time.Second))

	pub := dialMQTT(t, srv.Addr().String(), mqtt.ProtocolMQTT50)
	pub.connect("shared-publisher", "", "", nil)
	expired := uint32(0)
	pub.send(&mqtt.PublishPacket{
		Topic: "jobs/one", Payload: []byte("once"), QoS: 2, PacketID: 9,
		Properties: mqtt.Properties{MessageExpiryInterval: &expired},
	})
	require.Equal(t, uint16(9), pub.mustRecv(5*time.Second).(*mqtt.PubRecPacket).PacketID)
	pub.send(&mqtt.PubRelPacket{PacketID: 9})
	require.Equal(t, uint16(9), pub.mustRecv(5*time.Second).(*mqtt.PubCompPacket).PacketID)

	first := sub.mustRecv(5 * time.Second).(*mqtt.PublishPacket)
	require.Equal(t, byte(2), first.QoS)
	require.False(t, first.Dup)
	require.NoError(t, sub.conn.Close())
	require.Eventually(t, func() bool {
		session, ok := node.MQTTMachine().Session(clientID)
		return ok && !session.Connected && session.QoS2Outgoing[first.PacketID].Stage == clustermqtt.QoS2OutgoingPublish
	}, 5*time.Second, 20*time.Millisecond)

	resumed := dialMQTT(t, srv.Addr().String(), mqtt.ProtocolMQTT50)
	require.True(t, connect(resumed, 1).SessionPresent)
	publishAgain := resumed.mustRecv(5 * time.Second).(*mqtt.PublishPacket)
	require.Equal(t, first.PacketID, publishAgain.PacketID)
	require.True(t, publishAgain.Dup)
	require.Equal(t, []byte("once"), publishAgain.Payload)
	require.NotNil(t, publishAgain.Properties.MessageExpiryInterval)
	require.Zero(t, *publishAgain.Properties.MessageExpiryInterval)
	resumed.send(&mqtt.PubRecPacket{PacketID: first.PacketID})
	require.Equal(t, first.PacketID, resumed.mustRecv(5*time.Second).(*mqtt.PubRelPacket).PacketID)
	require.NoError(t, resumed.conn.Close())
	require.Eventually(t, func() bool {
		session, ok := node.MQTTMachine().Session(clientID)
		return ok && !session.Connected && session.QoS2Outgoing[first.PacketID].Stage == clustermqtt.QoS2OutgoingPubRel
	}, 5*time.Second, 20*time.Millisecond)

	final := dialMQTT(t, srv.Addr().String(), mqtt.ProtocolMQTT50)
	require.True(t, connect(final, 1).SessionPresent)
	require.Equal(t, first.PacketID, final.mustRecv(5*time.Second).(*mqtt.PubRelPacket).PacketID)
	final.send(&mqtt.PubCompPacket{PacketID: first.PacketID})
	final.send(&mqtt.PingReqPacket{})
	require.IsType(t, &mqtt.PingRespPacket{}, final.mustRecv(5*time.Second))
	require.Eventually(t, func() bool {
		session, ok := node.MQTTMachine().Session(clientID)
		return ok && len(session.QoS2Outgoing) == 0
	}, 5*time.Second, 20*time.Millisecond)

	// An assignment that expires while still waiting for quota was never sent:
	// settle it in place without selecting another group member.
	pub.send(&mqtt.PublishPacket{Topic: "jobs/one", Payload: []byte("quota-blocker"), QoS: 2, PacketID: 13})
	require.Equal(t, uint16(13), pub.mustRecv(5*time.Second).(*mqtt.PubRecPacket).PacketID)
	pub.send(&mqtt.PubRelPacket{PacketID: 13})
	require.Equal(t, uint16(13), pub.mustRecv(5*time.Second).(*mqtt.PubCompPacket).PacketID)
	blocker := final.mustRecv(5 * time.Second).(*mqtt.PublishPacket)
	pub.send(&mqtt.PublishPacket{
		Topic: "jobs/one", Payload: []byte("expire-before-send"), QoS: 2, PacketID: 14,
		Properties: mqtt.Properties{MessageExpiryInterval: &expired},
	})
	require.Equal(t, uint16(14), pub.mustRecv(5*time.Second).(*mqtt.PubRecPacket).PacketID)
	pub.send(&mqtt.PubRelPacket{PacketID: 14})
	require.Equal(t, uint16(14), pub.mustRecv(5*time.Second).(*mqtt.PubCompPacket).PacketID)
	final.send(&mqtt.PubRecPacket{PacketID: blocker.PacketID, ReasonCode: mqtt.ReasonImplSpecificError})
	if pkt, err := final.recv(150 * time.Millisecond); err == nil {
		t.Fatalf("expired never-sent shared assignment was delivered or reassigned: %T", pkt)
	}
	require.Eventually(t, func() bool {
		session, ok := node.MQTTMachine().Session(clientID)
		return ok && len(session.QoS2Outgoing) == 0
	}, 5*time.Second, 20*time.Millisecond)
	require.NoError(t, final.conn.Close())
	require.Eventually(t, func() bool {
		session, ok := node.MQTTMachine().Session(clientID)
		return ok && !session.Connected
	}, 5*time.Second, 20*time.Millisecond)

	wide := dialMQTT(t, srv.Addr().String(), mqtt.ProtocolMQTT50)
	require.True(t, connect(wide, 2).SessionPresent)

	// Two more assignments survive a disconnect. Receive Maximum=1 permits
	// only the first replay until its terminal PUBREC; the deferred replay is
	// still a retransmission and therefore retains DUP=1.
	for _, item := range []struct {
		packetID uint16
		payload  string
	}{{10, "reject"}, {11, "after"}} {
		pub.send(&mqtt.PublishPacket{Topic: "jobs/one", Payload: []byte(item.payload), QoS: 2, PacketID: item.packetID})
		require.Equal(t, item.packetID, pub.mustRecv(5*time.Second).(*mqtt.PubRecPacket).PacketID)
		pub.send(&mqtt.PubRelPacket{PacketID: item.packetID})
		require.Equal(t, item.packetID, pub.mustRecv(5*time.Second).(*mqtt.PubCompPacket).PacketID)
	}
	_ = wide.mustRecv(5 * time.Second).(*mqtt.PublishPacket)
	_ = wide.mustRecv(5 * time.Second).(*mqtt.PublishPacket)
	require.NoError(t, wide.conn.Close())
	require.Eventually(t, func() bool {
		session, ok := node.MQTTMachine().Session(clientID)
		return ok && !session.Connected && len(session.QoS2Outgoing) == 2
	}, 5*time.Second, 20*time.Millisecond)

	paced := dialMQTT(t, srv.Addr().String(), mqtt.ProtocolMQTT50)
	require.True(t, connect(paced, 1).SessionPresent)
	rejected := paced.mustRecv(5 * time.Second).(*mqtt.PublishPacket)
	require.True(t, rejected.Dup)
	if pkt, err := paced.recv(150 * time.Millisecond); err == nil {
		t.Fatalf("Receive Maximum=1 allowed a second concurrent replay: %T", pkt)
	}
	paced.send(&mqtt.PubRecPacket{PacketID: rejected.PacketID, ReasonCode: mqtt.ReasonImplSpecificError})
	next := paced.mustRecv(5 * time.Second)
	after, ok := next.(*mqtt.PublishPacket)
	require.True(t, ok, "negative PUBREC must not produce PUBREL, got %T", next)
	require.True(t, after.Dup, "quota-deferred replay remains a retransmission")
	paced.send(&mqtt.PubRecPacket{PacketID: after.PacketID})
	require.Equal(t, after.PacketID, paced.mustRecv(5*time.Second).(*mqtt.PubRelPacket).PacketID)
	pub.send(&mqtt.PublishPacket{Topic: "jobs/one", Payload: []byte("wait-for-pubcomp"), QoS: 2, PacketID: 12})
	require.Equal(t, uint16(12), pub.mustRecv(5*time.Second).(*mqtt.PubRecPacket).PacketID)
	pub.send(&mqtt.PubRelPacket{PacketID: 12})
	require.Equal(t, uint16(12), pub.mustRecv(5*time.Second).(*mqtt.PubCompPacket).PacketID)
	if pkt, err := paced.recv(150 * time.Millisecond); err == nil {
		t.Fatalf("successful PUBREC released Receive Maximum before PUBCOMP: %T", pkt)
	}
	paced.send(&mqtt.PubCompPacket{PacketID: after.PacketID})
	last := paced.mustRecv(5 * time.Second).(*mqtt.PublishPacket)
	require.Equal(t, []byte("wait-for-pubcomp"), last.Payload)
	require.False(t, last.Dup, "same-connection deferred live send is not a retransmission")
	paced.send(&mqtt.PubRecPacket{PacketID: last.PacketID})
	require.Equal(t, last.PacketID, paced.mustRecv(5*time.Second).(*mqtt.PubRelPacket).PacketID)
	paced.send(&mqtt.PubCompPacket{PacketID: last.PacketID})
	paced.send(&mqtt.PingReqPacket{})
	require.IsType(t, &mqtt.PingRespPacket{}, paced.mustRecv(5*time.Second))
	require.Eventually(t, func() bool {
		session, ok := node.MQTTMachine().Session(clientID)
		return ok && len(session.QoS2Outgoing) == 0
	}, 5*time.Second, 20*time.Millisecond)
}
