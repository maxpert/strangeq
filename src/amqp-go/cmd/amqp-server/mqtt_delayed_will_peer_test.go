package main

import (
	"bufio"
	"net"
	"testing"
	"time"

	"github.com/maxpert/amqp-go/mqtt"
	"github.com/stretchr/testify/require"
)

func TestMQTTGatewayResumeOnAnotherPeerCancelsDelayedWill(t *testing.T) {
	nodes, gateways := startMQTTPeerFixture(t)
	const clientID = "delayed-will-cross-peer"
	const willTopic = "status/delayed-will-cross-peer"
	watcher, watcherReader, ack := mqttDialAndConnect(t, gateways[1].Addr().String(), "delayed-will-watch", "", "")
	t.Cleanup(func() { _ = watcher.Close() })
	require.Equal(t, mqtt.ConnAckAccepted, ack.ReasonCode)
	require.NoError(t, mqtt.WritePacket(watcher, &mqtt.SubscribePacket{
		PacketID: 1, Subscriptions: []mqtt.Subscription{{TopicFilter: willTopic, QoS: 1}},
	}, mqtt.ProtocolMQTT50))
	packet, err := mqtt.ReadPacket(watcherReader, mqtt.ProtocolMQTT50, mqtt.DefaultMaxPacketSize)
	require.NoError(t, err)
	require.Equal(t, []byte{1}, packet.(*mqtt.SubAckPacket).ReasonCodes)

	connect := func(gateway int, clean, withWill bool) (net.Conn, *mqtt.ConnAckPacket) {
		t.Helper()
		conn, err := net.DialTimeout("tcp", gateways[gateway].Addr().String(), 10*time.Second)
		require.NoError(t, err)
		t.Cleanup(func() { _ = conn.Close() })
		// The Will's deadline, min(delay, expiry), is ten minutes out: the
		// resume lands long before it, and nothing below waits for it.
		expiry := uint32(1800)
		pkt := &mqtt.ConnectPacket{
			ProtocolName: "MQTT", ProtocolLevel: mqtt.ProtocolMQTT50,
			ClientID: clientID, CleanStart: clean,
			Properties: mqtt.Properties{SessionExpiryInterval: &expiry},
		}
		if withWill {
			delay := uint32(600)
			pkt.WillFlag, pkt.WillQoS = true, 1
			pkt.WillTopic, pkt.WillPayload = willTopic, []byte("offline")
			pkt.WillProperties = mqtt.Properties{WillDelayInterval: &delay}
		}
		require.NoError(t, conn.SetReadDeadline(time.Now().Add(10*time.Second)))
		require.NoError(t, mqtt.WritePacket(conn, pkt, mqtt.ProtocolMQTT50))
		reply, err := mqtt.ReadPacket(bufio.NewReader(conn), mqtt.ProtocolMQTT50, mqtt.DefaultMaxPacketSize)
		require.NoError(t, err)
		require.NoError(t, conn.SetReadDeadline(time.Time{}))
		ack := reply.(*mqtt.ConnAckPacket)
		require.Equal(t, mqtt.ConnAckAccepted, ack.ReasonCode)
		return conn, ack
	}

	old, ack := connect(0, true, true)
	require.False(t, ack.SessionPresent)
	require.NoError(t, old.Close())

	var oldEpoch uint64
	require.Eventually(t, func() bool {
		state, ok := nodes[0].MQTTMachine().Session(clientID)
		if !ok || state.Connected || state.Will == nil || state.WillPublishAtNS == 0 {
			return false
		}
		oldEpoch = state.Epoch
		return true
	}, 10*time.Second, 10*time.Millisecond, "the disconnected session holds its delayed Will")
	_, ack = connect(1, false, false)
	require.True(t, ack.SessionPresent, "the connection must resume the same session")

	// The resume replaces the session's record under a new epoch, without the
	// Will: a timer still armed for the old epoch is fenced when it asks to
	// publish (clustermqtt TestWillResumeBeforeDeadlineCancelsAndFencesTimer),
	// and no Will is left to publish later.
	state, ok := nodes[0].MQTTMachine().Session(clientID)
	require.True(t, ok)
	require.True(t, state.Connected)
	require.Greater(t, state.Epoch, oldEpoch, "the resume took a new epoch")
	require.Nil(t, state.Will, "a same-session reconnect before the deadline must suppress the Will")
	require.Zero(t, state.WillPublishAtNS, "no Will deadline is left armed")

	// Nothing was published on the Will topic: a marker published now is the
	// watcher's next delivery.
	marker, markerReader, markerAck := mqttDialAndConnect(t, gateways[0].Addr().String(), "delayed-will-marker", "", "")
	t.Cleanup(func() { _ = marker.Close() })
	require.Equal(t, mqtt.ConnAckAccepted, markerAck.ReasonCode)
	require.NoError(t, mqtt.WritePacket(marker, &mqtt.PublishPacket{
		Topic: willTopic, Payload: []byte("marker"), QoS: 1, PacketID: 1,
	}, mqtt.ProtocolMQTT50))
	packet, err = mqtt.ReadPacket(markerReader, mqtt.ProtocolMQTT50, mqtt.DefaultMaxPacketSize)
	require.NoError(t, err)
	require.IsType(t, &mqtt.PubAckPacket{}, packet)
	require.NoError(t, watcher.SetReadDeadline(time.Now().Add(10*time.Second)))
	packet, err = mqtt.ReadPacket(watcherReader, mqtt.ProtocolMQTT50, mqtt.DefaultMaxPacketSize)
	require.NoError(t, err)
	publish, ok := packet.(*mqtt.PublishPacket)
	require.True(t, ok, "got %T", packet)
	require.Equal(t, "marker", string(publish.Payload), "the Will was published")
}
