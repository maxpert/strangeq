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
	require.Equal(t, byte(mqtt.ConnAckAccepted), ack.ReasonCode)
	require.NoError(t, mqtt.WritePacket(watcher, &mqtt.SubscribePacket{
		PacketID: 1, Subscriptions: []mqtt.Subscription{{TopicFilter: willTopic, QoS: 1}},
	}, mqtt.ProtocolMQTT50))
	packet, err := mqtt.ReadPacket(watcherReader, mqtt.ProtocolMQTT50, mqtt.DefaultMaxPacketSize)
	require.NoError(t, err)
	require.Equal(t, []byte{1}, packet.(*mqtt.SubAckPacket).ReasonCodes)

	connect := func(gateway int, clean, withWill bool) (net.Conn, *mqtt.ConnAckPacket) {
		t.Helper()
		conn, err := net.DialTimeout("tcp", gateways[gateway].Addr().String(), time.Second)
		require.NoError(t, err)
		t.Cleanup(func() { _ = conn.Close() })
		expiry := uint32(30)
		pkt := &mqtt.ConnectPacket{
			ProtocolName: "MQTT", ProtocolLevel: mqtt.ProtocolMQTT50,
			ClientID: clientID, CleanStart: clean,
			Properties: mqtt.Properties{SessionExpiryInterval: &expiry},
		}
		if withWill {
			delay := uint32(3)
			pkt.WillFlag, pkt.WillQoS = true, 1
			pkt.WillTopic, pkt.WillPayload = willTopic, []byte("offline")
			pkt.WillProperties = mqtt.Properties{WillDelayInterval: &delay}
		}
		require.NoError(t, conn.SetReadDeadline(time.Now().Add(2*time.Second)))
		require.NoError(t, mqtt.WritePacket(conn, pkt, mqtt.ProtocolMQTT50))
		reply, err := mqtt.ReadPacket(bufio.NewReader(conn), mqtt.ProtocolMQTT50, mqtt.DefaultMaxPacketSize)
		require.NoError(t, err)
		require.NoError(t, conn.SetReadDeadline(time.Time{}))
		ack := reply.(*mqtt.ConnAckPacket)
		require.Equal(t, byte(mqtt.ConnAckAccepted), ack.ReasonCode)
		return conn, ack
	}

	old, ack := connect(0, true, true)
	require.False(t, ack.SessionPresent)
	require.NoError(t, old.Close())

	var due int64
	require.Eventually(t, func() bool {
		state, ok := nodes[0].MQTTMachine().Session(clientID)
		if !ok || state.Connected || state.Will == nil {
			return false
		}
		due = state.WillPublishAtNS
		return due > 0
	}, 2*time.Second, 10*time.Millisecond)
	_, ack = connect(1, false, false)
	require.True(t, ack.SessionPresent, "the connection must resume the same session")
	require.Less(t, time.Now().UnixNano(), due, "the test must reconnect before the persisted Will deadline")

	require.NoError(t, watcher.SetReadDeadline(time.Unix(0, due).Add(250*time.Millisecond)))
	_, err = mqtt.ReadPacket(watcherReader, mqtt.ProtocolMQTT50, mqtt.DefaultMaxPacketSize)
	var timeout net.Error
	require.ErrorAs(t, err, &timeout)
	require.True(t, timeout.Timeout(), "a same-session reconnect before the deadline must suppress the Will")
}
