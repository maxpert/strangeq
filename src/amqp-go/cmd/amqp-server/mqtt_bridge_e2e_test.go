package main

import (
	"bufio"
	"context"
	"net"
	"path/filepath"
	"testing"
	"time"

	"github.com/maxpert/amqp-go/config"
	"github.com/maxpert/amqp-go/mqtt"
	"github.com/maxpert/amqp-go/server"
	amqp "github.com/rabbitmq/amqp091-go"
	"github.com/stretchr/testify/require"
)

func TestAMQPMQTTBridgeBothDirectionsWithoutLoop(t *testing.T) {
	cfg := config.DefaultConfig()
	cfg.Server.LogLevel = "silent"
	cfg.Network.Address = "127.0.0.1:0"
	cfg.Storage.Path = filepath.Join(t.TempDir(), "data")

	node, err := openCluster(cfg, false)
	require.NoError(t, err)
	require.Eventually(t, func() bool { return node.Ready() == nil }, 15*time.Second, 20*time.Millisecond)
	clusterBroker := server.NewClusterBroker(node)
	amqpServer, err := server.NewServerBuilder().WithConfig(cfg).WithUnifiedBroker(clusterBroker).Build()
	require.NoError(t, err)
	go func() { _ = amqpServer.Start() }()
	require.Eventually(t, amqpServer.IsListening, 10*time.Second, 10*time.Millisecond)

	mqttConfig := mqtt.Config{Address: "127.0.0.1:0"}
	mqttServer, err := newMQTTGateway(&mqttConfig, node, clusterBroker)
	require.NoError(t, err)
	disabledBridge, err := configureMQTTBridge(false, clusterBroker, mqttServer, nil)
	require.NoError(t, err)
	require.Nil(t, disabledBridge, "disabled option must not install bridge topology")
	ingressReady := make(chan struct{})
	bridge, err := configureMQTTBridge(true, clusterBroker, mqttServer, ingressReady)
	require.NoError(t, err)
	require.NoError(t, mqttServer.Start())

	t.Cleanup(func() {
		require.NoError(t, bridge.Stop())
		require.NoError(t, mqttServer.Stop())
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		require.NoError(t, amqpServer.Shutdown(ctx))
		require.NoError(t, node.Close())
	})

	amqpConn, err := amqp.Dial("amqp://guest:guest@" + amqpServer.Listener.Addr().String() + "/")
	require.NoError(t, err)
	defer amqpConn.Close()
	ch, err := amqpConn.Channel()
	require.NoError(t, err)
	defer ch.Close()

	err = ch.ExchangeDeclarePassive(mqtt.BridgeIngressExchange, "topic", true, false, false, false, nil)
	require.NoError(t, err)
	err = ch.ExchangeDeclarePassive(mqtt.BridgeEgressExchange, "topic", true, false, false, false, nil)
	require.NoError(t, err)
	egress, err := ch.QueueDeclare("", false, true, true, false, nil)
	require.NoError(t, err)
	require.NoError(t, ch.QueueBind(egress.Name, "#", mqtt.BridgeEgressExchange, false, nil))
	egressDeliveries, err := ch.Consume(egress.Name, "", false, false, false, false, nil)
	require.NoError(t, err)

	subConn, subReader, subAck := mqttDialAndConnect(t, mqttServer.Addr().String(), "bridge-sub", "", "")
	defer subConn.Close()
	require.Equal(t, mqtt.ReasonSuccess, subAck.ReasonCode)
	require.NoError(t, mqtt.WritePacket(subConn, &mqtt.SubscribePacket{
		PacketID: 1, Subscriptions: []mqtt.Subscription{{TopicFilter: "from/amqp", QoS: 1}},
	}, mqtt.ProtocolMQTT50))
	_, err = mqtt.ReadPacket(subReader, mqtt.ProtocolMQTT50, mqtt.DefaultMaxPacketSize)
	require.NoError(t, err)

	pubConn, pubReader, pubAck := mqttDialAndConnect(t, mqttServer.Addr().String(), "bridge-pub", "", "")
	defer pubConn.Close()
	require.Equal(t, mqtt.ReasonSuccess, pubAck.ReasonCode)
	require.NoError(t, mqtt.WritePacket(pubConn, &mqtt.PublishPacket{
		Topic: "from/mqtt", Payload: []byte("mqtt-to-amqp"), QoS: 1, PacketID: 10,
	}, mqtt.ProtocolMQTT50))
	ack, err := mqtt.ReadPacket(pubReader, mqtt.ProtocolMQTT50, mqtt.DefaultMaxPacketSize)
	require.NoError(t, err)
	require.Equal(t, mqtt.ReasonSuccess, ack.(*mqtt.PubAckPacket).ReasonCode)
	select {
	case delivery := <-egressDeliveries:
		require.Equal(t, "from.mqtt", delivery.RoutingKey)
		require.Equal(t, []byte("mqtt-to-amqp"), delivery.Body)
		require.NoError(t, delivery.Ack(false))
	case <-time.After(10 * time.Second):
		t.Fatal("MQTT publish did not reach AMQP egress")
	}

	// A literal dot makes this valid MQTT topic unrepresentable by the bridge's
	// reversible AMQP mapping. MQTT delivery must still succeed while the AMQP
	// copy is omitted.
	dotSubConn, dotSubReader, dotSubAck := mqttDialAndConnect(t, mqttServer.Addr().String(), "bridge-dot-sub", "", "")
	defer dotSubConn.Close()
	require.Equal(t, mqtt.ReasonSuccess, dotSubAck.ReasonCode)
	require.NoError(t, mqtt.WritePacket(dotSubConn, &mqtt.SubscribePacket{
		PacketID: 2, Subscriptions: []mqtt.Subscription{{TopicFilter: "mqtt.only/#", QoS: 1}},
	}, mqtt.ProtocolMQTT50))
	_, err = mqtt.ReadPacket(dotSubReader, mqtt.ProtocolMQTT50, mqtt.DefaultMaxPacketSize)
	require.NoError(t, err)
	require.NoError(t, mqtt.WritePacket(pubConn, &mqtt.PublishPacket{
		Topic: "mqtt.only/v1.2", Payload: []byte("mqtt-only"), QoS: 1, PacketID: 11,
	}, mqtt.ProtocolMQTT50))
	ack, err = mqtt.ReadPacket(pubReader, mqtt.ProtocolMQTT50, mqtt.DefaultMaxPacketSize)
	require.NoError(t, err)
	require.Equal(t, mqtt.ReasonSuccess, ack.(*mqtt.PubAckPacket).ReasonCode)
	dotPublish, err := mqtt.ReadPacket(dotSubReader, mqtt.ProtocolMQTT50, mqtt.DefaultMaxPacketSize)
	require.NoError(t, err)
	require.Equal(t, "mqtt.only/v1.2", dotPublish.(*mqtt.PublishPacket).Topic)
	// The bridge copies an MQTT publish to egress before routing it and before
	// its PUBACK, and egress is one FIFO queue, so a copy of the dotted topic
	// would be delivered ahead of a marker published after that PUBACK.
	expectEgressMarker(t, pubConn, pubReader, 12, egressDeliveries, "unrepresentable MQTT topic reached AMQP egress")

	require.NoError(t, ch.PublishWithContext(context.Background(), mqtt.BridgeIngressExchange, "from.amqp", false, false, amqp.Publishing{
		DeliveryMode: amqp.Persistent,
		Headers:      amqp.Table{"x-mqtt-qos": int32(1), "x-mqtt-retain": false},
		Body:         []byte("amqp-to-mqtt"),
	}))
	// That ingress waits for the startup gate is TestMQTTBridgeIngressWaitsForTheGate.
	close(ingressReady)
	require.NoError(t, subConn.SetReadDeadline(time.Now().Add(10*time.Second)))
	packet, err := mqtt.ReadPacket(subReader, mqtt.ProtocolMQTT50, mqtt.DefaultMaxPacketSize)
	require.NoError(t, err)
	publish := packet.(*mqtt.PublishPacket)
	require.Equal(t, "from/amqp", publish.Topic)
	require.Equal(t, []byte("amqp-to-mqtt"), publish.Payload)
	require.NoError(t, mqtt.WritePacket(subConn, &mqtt.PubAckPacket{PacketID: publish.PacketID}, mqtt.ProtocolMQTT50))

	// A looped copy would have been published to egress before the ingress
	// message was routed to the subscriber, ahead of the marker.
	expectEgressMarker(t, pubConn, pubReader, 13, egressDeliveries, "AMQP ingress looped to egress")
}

// expectEgressMarker publishes a marker over the MQTT connection pub and
// requires it to be the next egress delivery.
func expectEgressMarker(t *testing.T, pub net.Conn, pubReader *bufio.Reader, packetID uint16, egress <-chan amqp.Delivery, what string) {
	t.Helper()
	require.NoError(t, mqtt.WritePacket(pub, &mqtt.PublishPacket{
		Topic: "from/marker", Payload: []byte("marker"), QoS: 1, PacketID: packetID,
	}, mqtt.ProtocolMQTT50))
	ack, err := mqtt.ReadPacket(pubReader, mqtt.ProtocolMQTT50, mqtt.DefaultMaxPacketSize)
	require.NoError(t, err)
	require.Equal(t, mqtt.ReasonSuccess, ack.(*mqtt.PubAckPacket).ReasonCode)
	select {
	case delivery := <-egress:
		require.Equal(t, "from.marker", delivery.RoutingKey, "%s: %q", what, delivery.Body)
		require.NoError(t, delivery.Ack(false))
	case <-time.After(10 * time.Second):
		t.Fatal("the egress marker never arrived")
	}
}
