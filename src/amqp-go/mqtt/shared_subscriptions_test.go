package mqtt_test

import (
	"sync/atomic"
	"testing"
	"time"

	"github.com/maxpert/amqp-go/mqtt"
	"github.com/stretchr/testify/require"
)

func TestServer_SharedAndRegularSubscriptionsDeliverIndependently(t *testing.T) {
	srv := startTestServer(t, nil)
	addr := srv.Addr().String()
	sub := dialMQTT(t, addr, mqtt.ProtocolMQTT50)
	sub.connect("overlapping-subscriptions", "", "", nil)
	sub.send(&mqtt.SubscribePacket{
		PacketID: 1,
		Subscriptions: []mqtt.Subscription{
			{TopicFilter: "jobs/#", QoS: 0},
			{TopicFilter: "jobs/+", QoS: 1},
			{TopicFilter: "$share/workers/jobs/#", QoS: 0},
			{TopicFilter: "$share/workers/jobs/+", QoS: 1},
		},
	})
	require.Equal(t, []byte{0, 1, 0, 1}, sub.mustRecv(time.Second).(*mqtt.SubAckPacket).ReasonCodes)

	pub := dialMQTT(t, addr, mqtt.ProtocolMQTT50)
	pub.connect("publisher-overlapping-subscriptions", "", "", nil)
	pub.send(&mqtt.PublishPacket{Topic: "jobs/one", Payload: []byte("task"), QoS: 1, PacketID: 1})
	require.IsType(t, &mqtt.PubAckPacket{}, pub.mustRecv(time.Second))

	// The regular filters give one delivery per QoS queue, as in RabbitMQ
	// (queue_name/2); each shared group gives one more.
	var receivedQoS []byte
	for range 4 {
		publish := sub.mustRecv(time.Second).(*mqtt.PublishPacket)
		require.Equal(t, []byte("task"), publish.Payload)
		receivedQoS = append(receivedQoS, publish.QoS)
		if publish.QoS == 1 {
			sub.send(&mqtt.PubAckPacket{PacketID: publish.PacketID})
		}
	}
	require.ElementsMatch(t, []byte{0, 0, 1, 1}, receivedQoS)
	_, err := sub.recv(100 * time.Millisecond)
	require.Error(t, err, "regular filters of one QoS queue merge")
}

func TestServer_SharedSubscriptionRejectsNoLocal(t *testing.T) {
	srv := startTestServer(t, nil)
	sub := dialMQTT(t, srv.Addr().String(), mqtt.ProtocolMQTT50)
	sub.connect("shared-no-local", "", "", nil)
	sub.send(&mqtt.SubscribePacket{
		PacketID: 1,
		Subscriptions: []mqtt.Subscription{
			{TopicFilter: "$share/workers/jobs/#", QoS: 1, NoLocal: true},
		},
	})
	disconnect := sub.mustRecv(time.Second).(*mqtt.DisconnectPacket)
	require.Equal(t, mqtt.ReasonProtocolError, disconnect.ReasonCode)
}

func TestServer_SharedAndRegularCopiesShareReceiveMaximum(t *testing.T) {
	srv := startTestServer(t, nil)
	addr := srv.Addr().String()
	sub := dialMQTT(t, addr, mqtt.ProtocolMQTT50)
	receiveMaximum := uint16(1)
	sub.send(&mqtt.ConnectPacket{
		ProtocolName: "MQTT", ProtocolLevel: mqtt.ProtocolMQTT50,
		ClientID: "one-slot-overlap", CleanStart: true,
		Properties: mqtt.Properties{ReceiveMaximum: &receiveMaximum},
	})
	require.Equal(t, mqtt.ConnAckAccepted, sub.mustRecv(time.Second).(*mqtt.ConnAckPacket).ReasonCode)
	sub.send(&mqtt.SubscribePacket{
		PacketID: 1,
		Subscriptions: []mqtt.Subscription{
			{TopicFilter: "jobs/#", QoS: 1},
			{TopicFilter: "$share/workers/jobs/+", QoS: 1},
		},
	})
	require.Equal(t, []byte{1, 1}, sub.mustRecv(time.Second).(*mqtt.SubAckPacket).ReasonCodes)

	pub := dialMQTT(t, addr, mqtt.ProtocolMQTT50)
	pub.connect("one-slot-overlap-publisher", "", "", nil)
	pub.send(&mqtt.PublishPacket{Topic: "jobs/one", Payload: []byte("task"), QoS: 1, PacketID: 1})
	require.IsType(t, &mqtt.PubAckPacket{}, pub.mustRecv(time.Second))
	first := sub.mustRecv(time.Second).(*mqtt.PublishPacket)
	_, err := sub.recv(100 * time.Millisecond)
	require.Error(t, err, "the second copy must wait until the first copy is acknowledged")
	sub.send(&mqtt.PubAckPacket{PacketID: first.PacketID})
	second := sub.mustRecv(time.Second).(*mqtt.PublishPacket)
	require.NotEqual(t, first.PacketID, second.PacketID)
	require.Equal(t, first.Payload, second.Payload)
	sub.send(&mqtt.PubAckPacket{PacketID: second.PacketID})
}

func TestServer_RejectsZeroReceiveMaximum(t *testing.T) {
	srv := startTestServer(t, nil)
	client := dialMQTT(t, srv.Addr().String(), mqtt.ProtocolMQTT50)
	zero := uint16(0)
	client.send(&mqtt.ConnectPacket{
		ProtocolName: "MQTT", ProtocolLevel: mqtt.ProtocolMQTT50,
		ClientID: "invalid-receive-window", CleanStart: true,
		Properties: mqtt.Properties{ReceiveMaximum: &zero},
	})
	_, err := client.recv(time.Second)
	require.Error(t, err, "a zero receive window must not establish a session")
}

func TestServer_ReceiveWindowDiscardsExpiredOrdinaryDelivery(t *testing.T) {
	var now atomic.Int64
	now.Store(time.Now().UnixNano())
	srv := mqtt.NewServer(mqtt.Config{
		Address: "127.0.0.1:0",
		Now:     func() time.Time { return time.Unix(0, now.Load()) },
	})
	require.NoError(t, srv.Start())
	t.Cleanup(func() { require.NoError(t, srv.Stop()) })
	addr := srv.Addr().String()
	sub := dialMQTT(t, addr, mqtt.ProtocolMQTT50)
	maximum := uint16(1)
	sub.send(&mqtt.ConnectPacket{
		ProtocolName: "MQTT", ProtocolLevel: mqtt.ProtocolMQTT50,
		ClientID: "expiring-window", CleanStart: true,
		Properties: mqtt.Properties{ReceiveMaximum: &maximum},
	})
	require.Equal(t, mqtt.ConnAckAccepted, sub.mustRecv(time.Second).(*mqtt.ConnAckPacket).ReasonCode)
	sub.send(&mqtt.SubscribePacket{PacketID: 1, Subscriptions: []mqtt.Subscription{{TopicFilter: "jobs/#", QoS: 1}}})
	require.Equal(t, []byte{1}, sub.mustRecv(time.Second).(*mqtt.SubAckPacket).ReasonCodes)

	pub := dialMQTT(t, addr, mqtt.ProtocolMQTT50)
	pub.connect("expiring-window-publisher", "", "", nil)
	send := func(id uint16, body string, expiry *uint32) {
		pub.send(&mqtt.PublishPacket{
			Topic: "jobs/one", Payload: []byte(body), QoS: 1, PacketID: id,
			Properties: mqtt.Properties{MessageExpiryInterval: expiry},
		})
		require.Equal(t, mqtt.ReasonSuccess, pub.mustRecv(time.Second).(*mqtt.PubAckPacket).ReasonCode)
	}
	send(1, "occupies slot", nil)
	first := sub.mustRecv(time.Second).(*mqtt.PublishPacket)
	expires := uint32(1)
	send(2, "expires while queued", &expires)
	kept := uint32(4)
	send(3, "still valid", &kept)

	now.Add(int64(2 * time.Second))
	sub.send(&mqtt.PubAckPacket{PacketID: first.PacketID})
	next := sub.mustRecv(time.Second).(*mqtt.PublishPacket)
	require.Equal(t, "still valid", string(next.Payload))
	require.NotNil(t, next.Properties.MessageExpiryInterval)
	require.Equal(t, uint32(2), *next.Properties.MessageExpiryInterval)
	sub.send(&mqtt.PubAckPacket{PacketID: next.PacketID})
}
