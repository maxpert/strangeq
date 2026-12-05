package mqtt_test

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"net"
	"path/filepath"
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

func TestLivePersistentQoS1ReplaysAfterBrokerRestart(t *testing.T) {
	t.Run("manual-get", func(t *testing.T) {
		testLivePersistentQoS1ReplaysAfterBrokerRestart(t, false)
	})
	t.Run("registered-assignment-barrier", func(t *testing.T) {
		testLivePersistentQoS1ReplaysAfterBrokerRestart(t, true)
	})
}

func testLivePersistentQoS1ReplaysAfterBrokerRestart(t *testing.T, assigned bool) {
	t.Helper()
	directory := filepath.Join(t.TempDir(), "cluster")
	open := func() (*cluster.Node, *mqtt.Server) {
		cache := clusterqueue.NewShardedHotPayloadCache(clusterqueue.NodeHotPayloadBytes)
		node, err := cluster.OpenLocal(cluster.Config{
			Directory: directory, Shards: 1, EnableMQTTGroup: true, ProcessDurability: !assigned,
			ExperimentalAssignments: assigned,
			NewMachine: func(shard uint64) clusterraft.Machine {
				return server.NewClusterHotPayloadMachine(cache.ForShard(shard))
			},
		})
		require.NoError(t, err)
		return node, newDurableMQTTServer(t, node, nil, 0)
	}

	node, gateway := open()
	subscriber := dialMQTT(t, gateway.Addr().String(), mqtt.ProtocolMQTT311)
	require.False(t, connectPersistent(t, subscriber, "live-restart", "", "").SessionPresent)
	subscriber.send(&mqtt.SubscribePacket{
		PacketID: 1, Subscriptions: []mqtt.Subscription{{TopicFilter: "jobs/#", QoS: 1}},
	})
	require.IsType(t, &mqtt.SubAckPacket{}, subscriber.mustRecv(5*time.Second))

	publisher := dialMQTT(t, gateway.Addr().String(), mqtt.ProtocolMQTT311)
	publisher.connect("publisher", "", "", nil)
	const count = 8
	packetIDs := make([]uint16, 0, count)
	for i := 0; i < count; i++ {
		payload := []byte(fmt.Sprintf("unacknowledged-%d", i))
		publisher.send(&mqtt.PublishPacket{Topic: "jobs/one", Payload: payload, QoS: 1, PacketID: uint16(i + 1)})
		require.IsType(t, &mqtt.PubAckPacket{}, publisher.mustRecv(5*time.Second))
		first := subscriber.mustRecv(5 * time.Second).(*mqtt.PublishPacket)
		require.Equal(t, payload, first.Payload)
		require.False(t, first.Dup)
		packetIDs = append(packetIDs, first.PacketID)
	}
	// Deliberately omit PUBACK before restarting the broker.

	require.NoError(t, gateway.Stop())
	require.NoError(t, node.Close())
	node, gateway = open()
	t.Cleanup(func() {
		require.NoError(t, gateway.Stop())
		require.NoError(t, node.Close())
	})

	resumed := dialMQTT(t, gateway.Addr().String(), mqtt.ProtocolMQTT311)
	require.True(t, connectPersistent(t, resumed, "live-restart", "", "").SessionPresent)
	for i := 0; i < count; i++ {
		replayed := resumed.mustRecv(5 * time.Second).(*mqtt.PublishPacket)
		require.Equal(t, "jobs/one", replayed.Topic)
		require.Equal(t, []byte(fmt.Sprintf("unacknowledged-%d", i)), replayed.Payload)
		require.Equal(t, packetIDs[i], replayed.PacketID)
		require.True(t, replayed.Dup)
		resumed.send(&mqtt.PubAckPacket{PacketID: replayed.PacketID})
	}

	// A packet after the PUBACKs proves the read loop accepted them. Shutdown
	// must settle that batch before it releases the remaining reservations.
	resumed.send(&mqtt.PingReqPacket{})
	require.IsType(t, &mqtt.PingRespPacket{}, resumed.mustRecv(5*time.Second))
	require.NoError(t, gateway.Stop())
	require.NoError(t, node.Close())
	node, gateway = open()

	resumed = dialMQTT(t, gateway.Addr().String(), mqtt.ProtocolMQTT311)
	require.True(t, connectPersistent(t, resumed, "live-restart", "", "").SessionPresent)
	publisher = dialMQTT(t, gateway.Addr().String(), mqtt.ProtocolMQTT311)
	publisher.connect("publisher", "", "", nil)
	publisher.send(&mqtt.PublishPacket{Topic: "jobs/one", Payload: []byte("after-settlement"), QoS: 1, PacketID: 1})
	require.IsType(t, &mqtt.PubAckPacket{}, publisher.mustRecv(5*time.Second))
	next := resumed.mustRecv(5 * time.Second).(*mqtt.PublishPacket)
	require.Equal(t, []byte("after-settlement"), next.Payload)
}

func TestLiveRegisteredQoS1RefillsOnSettlementAtReceiveMaximum(t *testing.T) {
	_, gateway := newRegisteredMQTTTestGateway(t, 0)

	subscriber := dialMQTT(t, gateway.Addr().String(), mqtt.ProtocolMQTT50)
	receiveMaximum, expiry := uint16(1), uint32(60)
	subscriber.send(&mqtt.ConnectPacket{
		ProtocolName: "MQTT", ProtocolLevel: mqtt.ProtocolMQTT50, ClientID: "registered-window",
		Properties: mqtt.Properties{ReceiveMaximum: &receiveMaximum, SessionExpiryInterval: &expiry},
	})
	require.Equal(t, mqtt.ConnAckAccepted, subscriber.mustRecv(5*time.Second).(*mqtt.ConnAckPacket).ReasonCode)
	subscriber.send(&mqtt.SubscribePacket{
		PacketID: 1, Subscriptions: []mqtt.Subscription{{TopicFilter: "window/#", QoS: 1}},
	})
	require.IsType(t, &mqtt.SubAckPacket{}, subscriber.mustRecv(5*time.Second))

	publisher := dialMQTT(t, gateway.Addr().String(), mqtt.ProtocolMQTT50)
	publisher.connect("registered-window-publisher", "", "", nil)
	for i, payload := range []string{"first", "second", "third"} {
		publisher.send(&mqtt.PublishPacket{Topic: "window/one", Payload: []byte(payload), QoS: 1, PacketID: uint16(i + 1)})
		require.Equal(t, uint16(i+1), publisher.mustRecv(5*time.Second).(*mqtt.PubAckPacket).PacketID)
	}

	first := subscriber.mustRecv(5 * time.Second).(*mqtt.PublishPacket)
	require.Equal(t, "first", string(first.Payload))
	_, err := subscriber.recv(100 * time.Millisecond)
	require.Error(t, err, "a second publish cannot exceed the subscriber's receive maximum")
	subscriber.send(&mqtt.PubAckPacket{PacketID: first.PacketID})

	for _, payload := range []string{"second", "third"} {
		next := subscriber.mustRecv(5 * time.Second).(*mqtt.PublishPacket)
		require.Equal(t, payload, string(next.Payload))
		require.False(t, next.Dup)
		subscriber.send(&mqtt.PubAckPacket{PacketID: next.PacketID})
	}
}

func TestLiveRegisteredQoS1FillsReceiveCreditAcrossAssignmentPages(t *testing.T) {
	// The window is min(mqtt.prefetch, Receive Maximum), as in RabbitMQ
	// (https://www.rabbitmq.com/docs/mqtt, Flow Control); the gateway's
	// prefetch is raised so the client's credit spans several assignment pages.
	// 256 is the outbox's live room, 257 one past it, and 2000 the largest
	// mqtt.prefetch.
	for _, maximum := range []uint16{100, 256, 257, clusterqueue.MaxConsumerCredit} {
		t.Run(fmt.Sprint(maximum), func(t *testing.T) {
			testLiveRegisteredQoS1FillsReceiveCredit(t, maximum)
		})
	}
}

func testLiveRegisteredQoS1FillsReceiveCredit(t *testing.T, maximum uint16) {
	expiry := uint32(60)
	node, gateway := newRegisteredMQTTTestGateway(t, int(maximum))
	const clientID, topic = "registered-page-window", "assignment-pages"
	payload := func(i uint16) []byte { return binary.BigEndian.AppendUint16(nil, i) }
	connect := func() (*testClient, bool) {
		t.Helper()
		sub := dialMQTT(t, gateway.Addr().String(), mqtt.ProtocolMQTT50)
		sub.send(&mqtt.ConnectPacket{
			ProtocolName: "MQTT", ProtocolLevel: mqtt.ProtocolMQTT50, ClientID: clientID,
			Properties: mqtt.Properties{ReceiveMaximum: &maximum, SessionExpiryInterval: &expiry},
		})
		ack := sub.mustRecv(5 * time.Second).(*mqtt.ConnAckPacket)
		require.Equal(t, mqtt.ConnAckAccepted, ack.ReasonCode)
		return sub, ack.SessionPresent
	}
	waitDisconnected := func() {
		t.Helper()
		require.Eventually(t, func() bool {
			record, ok := node.MQTTMachine().Session(clientID)
			return ok && !record.Connected
		}, 5*time.Second, 20*time.Millisecond)
	}
	sub, present := connect()
	require.False(t, present)
	sub.send(&mqtt.SubscribePacket{PacketID: 1, Subscriptions: []mqtt.Subscription{{TopicFilter: topic, QoS: 1}}})
	require.IsType(t, &mqtt.SubAckPacket{}, sub.mustRecv(5*time.Second))
	sub.send(&mqtt.DisconnectPacket{})
	waitDisconnected()

	// The publisher pipelines its messages: the subject is the subscriber.
	pub := dialMQTT(t, gateway.Addr().String(), mqtt.ProtocolMQTT50)
	pub.connect("assignment-page-publisher", "", "", nil)
	var publishes bytes.Buffer
	for packetID := uint16(1); packetID <= maximum+1; packetID++ {
		require.NoError(t, mqtt.WritePacket(&publishes,
			&mqtt.PublishPacket{Topic: topic, QoS: 1, PacketID: packetID, Payload: payload(packetID)}, mqtt.ProtocolMQTT50))
	}
	require.NoError(t, pub.conn.SetWriteDeadline(time.Now().Add(5*time.Second)))
	_, err := pub.conn.Write(publishes.Bytes())
	require.NoError(t, err)
	acked := make(map[uint16]bool, int(maximum)+1)
	for range int(maximum) + 1 {
		acked[pub.mustRecv(5*time.Second).(*mqtt.PubAckPacket).PacketID] = true
	}
	require.Len(t, acked, int(maximum)+1, "every publish is acknowledged once")

	resumed, present := connect()
	require.True(t, present)
	var firstID uint16
	var acks bytes.Buffer
	for i := uint16(1); i <= maximum; i++ {
		p := resumed.mustRecv(5 * time.Second).(*mqtt.PublishPacket)
		require.Equal(t, payload(i), p.Payload)
		if i == 1 {
			firstID = p.PacketID
		} else {
			require.NoError(t, mqtt.WritePacket(&acks, &mqtt.PubAckPacket{PacketID: p.PacketID}, mqtt.ProtocolMQTT50))
		}
	}
	_, err = resumed.recv(100 * time.Millisecond)
	require.Error(t, err, "no delivery exceeds the client's receive credit")
	resumed.send(&mqtt.PubAckPacket{PacketID: firstID})
	last := resumed.mustRecv(5 * time.Second).(*mqtt.PublishPacket)
	require.Equal(t, payload(maximum+1), last.Payload)
	require.NoError(t, mqtt.WritePacket(&acks, &mqtt.PubAckPacket{PacketID: last.PacketID}, mqtt.ProtocolMQTT50))
	require.NoError(t, mqtt.WritePacket(&acks, &mqtt.DisconnectPacket{}, mqtt.ProtocolMQTT50))
	require.NoError(t, resumed.conn.SetWriteDeadline(time.Now().Add(2*time.Second)))
	_, err = resumed.conn.Write(acks.Bytes())
	require.NoError(t, err)
	waitDisconnected()

	reconnected, present := connect()
	require.True(t, present)
	_, err = reconnected.recv(100 * time.Millisecond)
	require.Error(t, err, "all acknowledgments before DISCONNECT must commit before the lease is released")
}

// A registered session queue keeps at most mqtt.prefetch QoS 1 deliveries
// unacknowledged when the client's Receive Maximum is larger, as RabbitMQ's
// mqtt.prefetch does (https://www.rabbitmq.com/docs/mqtt, Flow Control); an
// acknowledgment frees the next.
func TestLiveRegisteredQoS1WindowIsMQTTPrefetch(t *testing.T) {
	const prefetch, messages = 4, 6
	node, gateway := newRegisteredMQTTTestGateway(t, prefetch)
	const clientID, topic = "registered-prefetch-window", "prefetch-window"
	maximum, expiry := uint16(100), uint32(60)
	connect := func() *testClient {
		t.Helper()
		sub := dialMQTT(t, gateway.Addr().String(), mqtt.ProtocolMQTT50)
		sub.send(&mqtt.ConnectPacket{
			ProtocolName: "MQTT", ProtocolLevel: mqtt.ProtocolMQTT50, ClientID: clientID,
			Properties: mqtt.Properties{ReceiveMaximum: &maximum, SessionExpiryInterval: &expiry},
		})
		require.Equal(t, mqtt.ConnAckAccepted, sub.mustRecv(5*time.Second).(*mqtt.ConnAckPacket).ReasonCode)
		return sub
	}
	sub := connect()
	sub.send(&mqtt.SubscribePacket{PacketID: 1, Subscriptions: []mqtt.Subscription{{TopicFilter: topic, QoS: 1}}})
	require.IsType(t, &mqtt.SubAckPacket{}, sub.mustRecv(5*time.Second))
	sub.send(&mqtt.DisconnectPacket{})
	require.Eventually(t, func() bool {
		record, ok := node.MQTTMachine().Session(clientID)
		return ok && !record.Connected
	}, 5*time.Second, 20*time.Millisecond)

	pub := dialMQTT(t, gateway.Addr().String(), mqtt.ProtocolMQTT50)
	pub.connect("prefetch-window-publisher", "", "", nil)
	for packetID := uint16(1); packetID <= messages; packetID++ {
		pub.send(&mqtt.PublishPacket{Topic: topic, QoS: 1, PacketID: packetID, Payload: []byte{byte(packetID)}})
		require.Equal(t, packetID, pub.mustRecv(5*time.Second).(*mqtt.PubAckPacket).PacketID)
	}
	resumed := connect()
	var firstID uint16
	for i := range prefetch {
		p := resumed.mustRecv(5 * time.Second).(*mqtt.PublishPacket)
		require.Equal(t, []byte{byte(i + 1)}, p.Payload)
		if i == 0 {
			firstID = p.PacketID
		}
	}
	_, err := resumed.recv(100 * time.Millisecond)
	require.Error(t, err, "mqtt.prefetch bounds the deliveries below the client's Receive Maximum")
	record, ok := node.MQTTMachine().Session(clientID)
	require.True(t, ok)
	counts := server.NewClusterBroker(node).QueueMessageCounts(clustermqtt.SessionQueueName(clientID, record.QueueGeneration))
	require.True(t, counts.Known)
	require.EqualValues(t, messages-prefetch, counts.Ready, "the queue assigns the session no more than mqtt.prefetch")
	resumed.send(&mqtt.PubAckPacket{PacketID: firstID})
	next := resumed.mustRecv(5 * time.Second).(*mqtt.PublishPacket)
	require.Equal(t, []byte{byte(prefetch + 1)}, next.Payload)
}

func newRegisteredMQTTTestGateway(t *testing.T, prefetch int) (*cluster.Node, *mqtt.Server) {
	t.Helper()
	node, err := cluster.OpenLocal(cluster.Config{
		Directory: t.TempDir(), Shards: 1, EnableMQTTGroup: true, ExperimentalAssignments: true,
		NewMachine: func(uint64) clusterraft.Machine { return server.NewClusterHotPayloadMachine(nil) },
	})
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, node.Close()) })
	gateway := newDurableMQTTServer(t, node, nil, prefetch)
	t.Cleanup(func() { require.NoError(t, gateway.Stop()) })
	return node, gateway
}

func TestRegisteredOfflineQueueSettlesMixedQoS(t *testing.T) {
	node, gateway := newRegisteredMQTTTestGateway(t, 0)
	const clientID = "registered-mixed-qos"
	subscriber := dialMQTT(t, gateway.Addr().String(), mqtt.ProtocolMQTT311)
	require.False(t, connectPersistent(t, subscriber, clientID, "", "").SessionPresent)
	subscriber.send(&mqtt.SubscribePacket{
		PacketID: 1, Subscriptions: []mqtt.Subscription{{TopicFilter: "mixed/#", QoS: 2}},
	})
	require.IsType(t, &mqtt.SubAckPacket{}, subscriber.mustRecv(5*time.Second))
	waitDisconnected := func() {
		t.Helper()
		require.Eventually(t, func() bool {
			session, ok := node.MQTTMachine().Session(clientID)
			return ok && !session.Connected
		}, 5*time.Second, 20*time.Millisecond)
	}
	subscriber.send(&mqtt.DisconnectPacket{})
	waitDisconnected()

	publisher := dialMQTT(t, gateway.Addr().String(), mqtt.ProtocolMQTT311)
	publisher.connect("mixed-qos-publisher", "", "", nil)
	publisher.send(&mqtt.PublishPacket{Topic: "mixed/qos1", QoS: 1, PacketID: 1})
	require.IsType(t, &mqtt.PubAckPacket{}, publisher.mustRecv(5*time.Second))
	publisher.send(&mqtt.PublishPacket{Topic: "mixed/qos2", QoS: 2, PacketID: 2})
	require.IsType(t, &mqtt.PubRecPacket{}, publisher.mustRecv(5*time.Second))
	publisher.send(&mqtt.PubRelPacket{PacketID: 2})
	require.IsType(t, &mqtt.PubCompPacket{}, publisher.mustRecv(5*time.Second))

	resumed := dialMQTT(t, gateway.Addr().String(), mqtt.ProtocolMQTT311)
	require.True(t, connectPersistent(t, resumed, clientID, "", "").SessionPresent)
	first := resumed.mustRecv(5 * time.Second).(*mqtt.PublishPacket)
	require.Equal(t, "mixed/qos1", first.Topic)
	require.Equal(t, byte(1), first.QoS)
	resumed.send(&mqtt.PubAckPacket{PacketID: first.PacketID})
	second := resumed.mustRecv(5 * time.Second).(*mqtt.PublishPacket)
	require.Equal(t, "mixed/qos2", second.Topic)
	require.Equal(t, byte(2), second.QoS)
	resumed.send(&mqtt.PubRecPacket{PacketID: second.PacketID})
	require.Equal(t, second.PacketID, resumed.mustRecv(5*time.Second).(*mqtt.PubRelPacket).PacketID)
	resumed.send(&mqtt.PubCompPacket{PacketID: second.PacketID})
	resumed.send(&mqtt.DisconnectPacket{})
	waitDisconnected()

	again := dialMQTT(t, gateway.Addr().String(), mqtt.ProtocolMQTT311)
	require.True(t, connectPersistent(t, again, clientID, "", "").SessionPresent)
	again.send(&mqtt.PingReqPacket{})
	require.IsType(t, &mqtt.PingRespPacket{}, again.mustRecv(5*time.Second))
}

// A persistent session keeps QoS 0 while disconnected and delivers it on
// reconnect, at most once: RabbitMQ stores it in the session's classic queue
// (rabbit_mqtt_processor queue_type/3) and consumes QoS 0 without
// acknowledgement, so a second resume finds nothing.
func TestPersistentSessionKeepsQoS0WhileDisconnected(t *testing.T) {
	node, gateway := newRegisteredMQTTTestGateway(t, 0)
	const clientID = "registered-qos0-kept"
	subscriber := dialMQTT(t, gateway.Addr().String(), mqtt.ProtocolMQTT311)
	require.False(t, connectPersistent(t, subscriber, clientID, "", "").SessionPresent)
	subscriber.send(&mqtt.SubscribePacket{
		PacketID: 1, Subscriptions: []mqtt.Subscription{{TopicFilter: "kept/#", QoS: 0}},
	})
	require.IsType(t, &mqtt.SubAckPacket{}, subscriber.mustRecv(5*time.Second))
	waitDisconnected := func() {
		t.Helper()
		require.Eventually(t, func() bool {
			session, ok := node.MQTTMachine().Session(clientID)
			return ok && !session.Connected
		}, 5*time.Second, 20*time.Millisecond)
	}
	subscriber.send(&mqtt.DisconnectPacket{})
	waitDisconnected()

	// More than one window, so replay that never settles QoS 0 stalls.
	const count = 2*mqtt.DefaultPrefetch + 1
	publisher := dialMQTT(t, gateway.Addr().String(), mqtt.ProtocolMQTT311)
	publisher.connect("qos0-kept-publisher", "", "", nil)
	for i := range count {
		// QoS 1 publishes confirm the enqueue before the subscriber resumes;
		// the subscription downgrades them to QoS 0.
		publisher.send(&mqtt.PublishPacket{Topic: "kept/a", Payload: fmt.Appendf(nil, "%d", i), QoS: 1, PacketID: uint16(i + 1)})
		require.IsType(t, &mqtt.PubAckPacket{}, publisher.mustRecv(5*time.Second))
	}

	resumed := dialMQTT(t, gateway.Addr().String(), mqtt.ProtocolMQTT311)
	require.True(t, connectPersistent(t, resumed, clientID, "", "").SessionPresent)
	for i := range count {
		delivery, ok := resumed.mustRecv(5 * time.Second).(*mqtt.PublishPacket)
		require.True(t, ok)
		require.Equal(t, fmt.Sprintf("%d", i), string(delivery.Payload))
		require.Equal(t, byte(0), delivery.QoS)
	}
	resumed.send(&mqtt.DisconnectPacket{})
	waitDisconnected()

	again := dialMQTT(t, gateway.Addr().String(), mqtt.ProtocolMQTT311)
	require.True(t, connectPersistent(t, again, clientID, "", "").SessionPresent)
	// Replay is asynchronous: wait out a window in which a copy would arrive.
	packet, err := again.recv(500 * time.Millisecond)
	var netErr net.Error
	require.ErrorAs(t, err, &netErr, "got %T", packet)
	require.True(t, netErr.Timeout())
}

// A QoS 0 backlog larger than the session's outbox, read by a client that
// stalls first while QoS 1 publishes keep arriving for it, arrives whole and
// in order: the queue releases QoS 0 to the connection a window at a time, as
// it is written, and never drops it. A connection lost mid-backlog leaves the
// unwritten rest in the queue for the next one.
func TestPersistentSessionQoS0BacklogSurvivesSlowReader(t *testing.T) {
	node, gateway := newRegisteredMQTTTestGateway(t, 0)
	const clientID = "registered-qos0-slow"
	waitDisconnected := func() {
		t.Helper()
		require.Eventually(t, func() bool {
			session, ok := node.MQTTMachine().Session(clientID)
			return ok && !session.Connected
		}, 5*time.Second, 20*time.Millisecond)
	}
	subscriber := dialMQTT(t, gateway.Addr().String(), mqtt.ProtocolMQTT311)
	require.False(t, connectPersistent(t, subscriber, clientID, "", "").SessionPresent)
	subscriber.send(&mqtt.SubscribePacket{PacketID: 1, Subscriptions: []mqtt.Subscription{
		{TopicFilter: "slow/q0", QoS: 0}, {TopicFilter: "slow/q1", QoS: 1},
	}})
	require.IsType(t, &mqtt.SubAckPacket{}, subscriber.mustRecv(5*time.Second))
	subscriber.send(&mqtt.DisconnectPacket{})
	waitDisconnected()

	// Large enough to fill the socket buffers and then the outbox.
	const backlog, reliable, size = 400, 40, 64 << 10
	payload := make([]byte, size)
	publisher := dialMQTT(t, gateway.Addr().String(), mqtt.ProtocolMQTT311)
	publisher.connect("qos0-slow-publisher", "", "", nil)
	packetID := uint16(0)
	publish := func(topic string, seq int) {
		t.Helper()
		packetID++
		payload[0], payload[1] = byte(seq>>8), byte(seq)
		publisher.send(&mqtt.PublishPacket{Topic: topic, Payload: payload, QoS: 1, PacketID: packetID})
		require.IsType(t, &mqtt.PubAckPacket{}, publisher.mustRecv(5*time.Second))
	}
	for i := range backlog {
		publish("slow/q0", i)
	}

	resumed := dialMQTT(t, gateway.Addr().String(), mqtt.ProtocolMQTT311)
	require.True(t, connectPersistent(t, resumed, clientID, "", "").SessionPresent)
	// Each committed enqueue wakes the stalled session's queue consumer.
	for i := range reliable {
		publish("slow/q1", i)
	}
	next := map[string]int{}
	read := func(c *testClient) {
		t.Helper()
		delivery, ok := c.mustRecv(5 * time.Second).(*mqtt.PublishPacket)
		require.True(t, ok)
		seq := int(delivery.Payload[0])<<8 | int(delivery.Payload[1])
		if delivery.QoS == 1 {
			c.send(&mqtt.PubAckPacket{PacketID: delivery.PacketID})
			if delivery.Dup && seq < next[delivery.Topic] {
				return
			}
		}
		require.Equal(t, next[delivery.Topic], seq, "%s", delivery.Topic)
		next[delivery.Topic]++
	}
	for range backlog / 4 {
		read(resumed)
	}
	// Gone with QoS 0 written to its socket and more queued behind it.
	resumed.send(&mqtt.DisconnectPacket{})
	require.NoError(t, resumed.conn.Close())
	waitDisconnected()
	written := next["slow/q0"]

	again := dialMQTT(t, gateway.Addr().String(), mqtt.ProtocolMQTT311)
	require.True(t, connectPersistent(t, again, clientID, "", "").SessionPresent)
	first, ok := again.mustRecv(5 * time.Second).(*mqtt.PublishPacket)
	require.True(t, ok)
	require.Equal(t, "slow/q0", first.Topic)
	// QoS 0 written to the lost socket is gone, as in RabbitMQ; the rest follows
	// without a gap.
	resumedAt := int(first.Payload[0])<<8 | int(first.Payload[1])
	require.GreaterOrEqual(t, resumedAt, written)
	next["slow/q0"] = resumedAt + 1
	for next["slow/q0"] < backlog || next["slow/q1"] < reliable {
		read(again)
	}
}
