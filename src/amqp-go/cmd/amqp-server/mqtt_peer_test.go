package main

import (
	"bufio"
	"bytes"
	"io"
	"net"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/maxpert/amqp-go/interfaces"
	"github.com/maxpert/amqp-go/internal/cluster"
	"github.com/maxpert/amqp-go/mqtt"
	"github.com/maxpert/amqp-go/server"
	"github.com/stretchr/testify/require"
)

func startMQTTPeerFixture(t *testing.T) ([]*cluster.Node, []*mqtt.Server) {
	return startMQTTPeerFixtureWithAuth(t, nil)
}

func startMQTTPeerFixtureWithAuth(t *testing.T, auth mqtt.Authenticator) ([]*cluster.Node, []*mqtt.Server) {
	return startMQTTPeerFixtureWithSubmitter(t, auth, func(node *cluster.Node) server.ClusterSubmitter { return node })
}

// startMQTTPeerFixtureWithSubmitter gives each gateway's broker the submitter
// submit makes of its node. Each configure sees a gateway and its broker
// before the gateway starts.
func startMQTTPeerFixtureWithSubmitter(
	t *testing.T,
	auth mqtt.Authenticator,
	submit func(*cluster.Node) server.ClusterSubmitter,
	configure ...func(*server.ClusterBroker, *mqtt.Server),
) ([]*cluster.Node, []*mqtt.Server) {
	t.Helper()
	fixtures := newTestCluster(t, 3, 3, 1)
	for _, fixture := range fixtures {
		_, err := openCluster(fixture.config, true)
		require.NoError(t, err)
	}

	nodes := make([]*cluster.Node, len(fixtures))
	for i, fixture := range fixtures {
		node, err := openCluster(fixture.config, false)
		require.NoError(t, err)
		nodes[i] = node
		t.Cleanup(func() { require.NoError(t, node.Close()) })
	}
	for _, node := range nodes {
		require.Eventually(t, func() bool { return node.Ready() == nil }, 10*time.Second, 20*time.Millisecond)
	}

	gateways := make([]*mqtt.Server, 2)
	for i := range gateways {
		node := nodes[i]
		cfg := mqtt.Config{Address: "127.0.0.1:0", Authenticator: auth}
		broker := server.NewClusterBroker(submit(node))
		gateway, err := newMQTTGateway(&cfg, node, broker)
		require.NoError(t, err)
		for _, f := range configure {
			f(broker, gateway)
		}
		require.NoError(t, gateway.Start())
		gateways[i] = gateway
		t.Cleanup(func() {
			node.SetMQTTLiveReceiver(nil)
			require.NoError(t, gateway.Stop())
		})
	}

	return nodes, gateways
}

type sharedPeerACL struct {
	mu         sync.Mutex
	deliveries map[string]int
}

func (a *sharedPeerACL) Authenticate(username, _ string) (*interfaces.User, error) {
	return &interfaces.User{Username: username}, nil
}

func (a *sharedPeerACL) AuthorizeMQTT(_, clientID, action, topic string, _ uint8, _ bool) bool {
	if action == "subscribe" && topic == "jobs/one" {
		a.mu.Lock()
		a.deliveries[clientID]++
		a.mu.Unlock()
	}
	return true
}

func (a *sharedPeerACL) deliveryCount(clientID string) int {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.deliveries[clientID]
}

func TestMQTTGatewayRoutesOneSharedMemberPerGroupAcrossPeers(t *testing.T) {
	acl := &sharedPeerACL{deliveries: make(map[string]int)}
	nodes, gateways := startMQTTPeerFixtureWithAuth(t, acl)

	type subscriber struct {
		id     string
		conn   net.Conn
		reader *bufio.Reader
	}
	subscribe := func(gateway int, id, filter string, qos byte) subscriber {
		t.Helper()
		conn, reader, ack := mqttDialAndConnect(t, gateways[gateway].Addr().String(), id, "user", "secret")
		t.Cleanup(func() { _ = conn.Close() })
		require.Equal(t, mqtt.ConnAckAccepted, ack.ReasonCode)
		require.NoError(t, mqtt.WritePacket(conn, &mqtt.SubscribePacket{
			PacketID: 1, Subscriptions: []mqtt.Subscription{{TopicFilter: filter, QoS: qos}},
		}, mqtt.ProtocolMQTT50))
		packet, err := mqtt.ReadPacket(reader, mqtt.ProtocolMQTT50, mqtt.DefaultMaxPacketSize)
		require.NoError(t, err)
		require.Equal(t, []byte{qos}, packet.(*mqtt.SubAckPacket).ReasonCodes)
		return subscriber{id: id, conn: conn, reader: reader}
	}

	workerA := subscribe(0, "shared-worker-a", "$share/workers/jobs/+", 2)
	workerB := subscribe(1, "shared-worker-b", "$share/workers/jobs/+", 2)
	auditor := subscribe(1, "shared-auditor", "$share/audit/jobs/#", 0)
	regularLocal := subscribe(0, "regular-local", "jobs/+", 1)
	regularRemote := subscribe(1, "regular-remote", "jobs/+", 2)

	// The origin selects from replicated session state. Wait for the follower
	// used by the publisher to have all subscriptions before exercising the
	// live peer transport.
	require.Eventually(t, func() bool {
		for _, id := range []string{workerA.id, workerB.id, auditor.id, regularLocal.id, regularRemote.id} {
			session, ok := nodes[0].MQTTMachine().Session(id)
			if !ok || !session.Connected || len(session.Subscriptions) != 1 {
				return false
			}
		}
		return true
	}, 10*time.Second, 20*time.Millisecond)

	publisher, publisherReader, ack := mqttDialAndConnect(t, gateways[0].Addr().String(), "shared-publisher", "user", "secret")
	t.Cleanup(func() { _ = publisher.Close() })
	require.Equal(t, mqtt.ConnAckAccepted, ack.ReasonCode)

	for i := 0; i < 4; i++ {
		body := []byte{byte('0' + i)}
		selectedA, selectedB := acl.deliveryCount(workerA.id), acl.deliveryCount(workerB.id)
		require.NoError(t, mqtt.WritePacket(publisher, &mqtt.PublishPacket{
			Topic: "jobs/one", Payload: body, QoS: 1, PacketID: uint16(i + 1),
		}, mqtt.ProtocolMQTT50))
		confirmed, err := mqtt.ReadPacket(publisherReader, mqtt.ProtocolMQTT50, mqtt.DefaultMaxPacketSize)
		require.NoError(t, err)
		require.Equal(t, uint16(i+1), confirmed.(*mqtt.PubAckPacket).PacketID)

		// Exactly one member receives this group publication, even though they
		// live on different brokers. The origin routes a publish before its
		// PUBACK, a forward included (Node.ForwardMQTT waits for the peer's
		// reply), and each delivery is authorized as it is made, so the ACL's
		// counts already say which members were given it.
		selectedA, selectedB = acl.deliveryCount(workerA.id)-selectedA, acl.deliveryCount(workerB.id)-selectedB
		require.Equal(t, 1, selectedA+selectedB, "shared group delivery %d goes to exactly one member", i)
		member := workerA
		if selectedB == 1 {
			member = workerB
		}
		require.NoError(t, member.conn.SetReadDeadline(time.Now().Add(10*time.Second)))
		packet, err := mqtt.ReadPacket(member.reader, mqtt.ProtocolMQTT50, mqtt.DefaultMaxPacketSize)
		require.NoError(t, err)
		require.NoError(t, member.conn.SetReadDeadline(time.Time{}))
		delivered, ok := packet.(*mqtt.PublishPacket)
		require.True(t, ok, "got %T", packet)
		require.Equal(t, body, delivered.Payload)
		require.Equal(t, byte(1), delivered.QoS, "publish QoS caps granted QoS")
		if delivered.PacketID != 0 {
			require.NoError(t, mqtt.WritePacket(member.conn, &mqtt.PubAckPacket{PacketID: delivered.PacketID}, mqtt.ProtocolMQTT50))
		}

		for _, expected := range []struct {
			sub subscriber
			qos byte
		}{{auditor, 0}, {regularLocal, 1}, {regularRemote, 1}} {
			packet, err := mqtt.ReadPacket(expected.sub.reader, mqtt.ProtocolMQTT50, mqtt.DefaultMaxPacketSize)
			require.NoError(t, err)
			publish := packet.(*mqtt.PublishPacket)
			require.Equal(t, body, publish.Payload)
			require.Equal(t, expected.qos, publish.QoS)
			if publish.PacketID != 0 {
				require.NoError(t, mqtt.WritePacket(expected.sub.conn, &mqtt.PubAckPacket{PacketID: publish.PacketID}, mqtt.ProtocolMQTT50))
			}
		}
	}

	require.Equal(t, 4, acl.deliveryCount(workerA.id)+acl.deliveryCount(workerB.id))
	require.Equal(t, 4, acl.deliveryCount(auditor.id))
	require.Equal(t, 4, acl.deliveryCount(regularLocal.id))
	require.Equal(t, 4, acl.deliveryCount(regularRemote.id))
}

func TestMQTTLiveSharedEnvelopeOverflowPreservesRegularPacket(t *testing.T) {
	wire, err := mqtt.EncodePeerPublish("jobs/one", []byte("regular-still-fans-out"), 1, false, mqtt.Properties{}, []mqtt.SharedTarget{{
		ClientID: "worker", Filter: "$share/workers/" + strings.Repeat("x", 0x10000), QoS: 1,
	}})
	require.NoError(t, err)
	packet, err := mqtt.ReadPacket(bytes.NewReader(wire), mqtt.ProtocolMQTT50, mqtt.DefaultMaxPacketSize)
	require.NoError(t, err)
	publish := packet.(*mqtt.PublishPacket)
	require.Equal(t, "jobs/one", publish.Topic)
	require.Equal(t, []byte("regular-still-fans-out"), publish.Payload)
}

func TestMQTTGatewayRoutesLivePublicationAcrossPeers(t *testing.T) {
	_, gateways := startMQTTPeerFixture(t)

	sub, sr, subAck := mqttDialAndConnect(t, gateways[1].Addr().String(), "remote-subscriber", "user", "secret")
	t.Cleanup(func() { _ = sub.Close() })
	require.Equal(t, mqtt.ConnAckAccepted, subAck.ReasonCode)
	require.NoError(t, mqtt.WritePacket(sub, &mqtt.SubscribePacket{
		PacketID:      1,
		Subscriptions: []mqtt.Subscription{{TopicFilter: "plant/+/temp", QoS: 1}},
	}, mqtt.ProtocolMQTT50))
	subscribed, err := mqtt.ReadPacket(sr, mqtt.ProtocolMQTT50, mqtt.DefaultMaxPacketSize)
	require.NoError(t, err)
	require.Equal(t, []byte{1}, subscribed.(*mqtt.SubAckPacket).ReasonCodes)

	pub, pr, pubAck := mqttDialAndConnect(t, gateways[0].Addr().String(), "publisher", "user", "secret")
	t.Cleanup(func() { _ = pub.Close() })
	require.Equal(t, mqtt.ConnAckAccepted, pubAck.ReasonCode)

	const topic = "plant/one/temp"
	for i, body := range []string{"19.8", "20.0"} {
		id := uint16(i + 1)
		require.NoError(t, mqtt.WritePacket(pub, &mqtt.PublishPacket{
			Topic: topic, Payload: []byte(body), QoS: 1, PacketID: id,
			Properties: mqtt.Properties{ContentType: "text/plain"},
		}, mqtt.ProtocolMQTT50))
		confirmed, err := mqtt.ReadPacket(pr, mqtt.ProtocolMQTT50, mqtt.DefaultMaxPacketSize)
		require.NoError(t, err)
		require.Equal(t, id, confirmed.(*mqtt.PubAckPacket).PacketID)

		packet, err := mqtt.ReadPacket(sr, mqtt.ProtocolMQTT50, mqtt.DefaultMaxPacketSize)
		require.NoError(t, err)
		message, ok := packet.(*mqtt.PublishPacket)
		require.True(t, ok, "got %T", packet)
		require.Equal(t, topic, message.Topic)
		require.Equal(t, body, string(message.Payload))
		require.Equal(t, "text/plain", message.Properties.ContentType)
		require.NoError(t, mqtt.WritePacket(sub, &mqtt.PubAckPacket{PacketID: message.PacketID}, mqtt.ProtocolMQTT50))
	}

	// The next packet is our ping reply, so the last publish did not bounce
	// between peers. The third enrolled broker needs no MQTT listener.
	require.NoError(t, mqtt.WritePacket(sub, &mqtt.PingReqPacket{}, mqtt.ProtocolMQTT50))
	packet, err := mqtt.ReadPacket(sr, mqtt.ProtocolMQTT50, mqtt.DefaultMaxPacketSize)
	require.NoError(t, err)
	require.IsType(t, &mqtt.PingRespPacket{}, packet)

	// The old connection is idle. A claim on another broker must fence it
	// when the Raft change applies, without waiting for it to send a packet.
	replacement, _, replacementAck := mqttDialAndConnect(t, gateways[0].Addr().String(), "remote-subscriber", "user", "secret")
	t.Cleanup(func() { _ = replacement.Close() })
	require.Equal(t, mqtt.ConnAckAccepted, replacementAck.ReasonCode)
	require.NoError(t, sub.SetReadDeadline(time.Now().Add(5*time.Second)))
	packet, err = mqtt.ReadPacket(sr, mqtt.ProtocolMQTT50, mqtt.DefaultMaxPacketSize)
	if err == nil {
		disconnect, ok := packet.(*mqtt.DisconnectPacket)
		require.True(t, ok, "got %T", packet)
		require.Equal(t, mqtt.ReasonSessionTakenOver, disconnect.ReasonCode)
	} else {
		require.ErrorIs(t, err, io.EOF)
	}
}

func TestMQTTGatewayQueuesPersistentDeliveryDuringPeerOutage(t *testing.T) {
	nodes, gateways := startMQTTPeerFixture(t)
	const clientID = "persistent-peer-client"
	connect := func(gateway *mqtt.Server, cleanStart bool) (net.Conn, *bufio.Reader, *mqtt.ConnAckPacket) {
		t.Helper()
		conn, err := net.DialTimeout("tcp", gateway.Addr().String(), 5*time.Second)
		require.NoError(t, err)
		t.Cleanup(func() { _ = conn.Close() })
		require.NoError(t, conn.SetDeadline(time.Now().Add(10*time.Second)))
		reader := bufio.NewReader(conn)
		expiry := uint32(60)
		require.NoError(t, mqtt.WritePacket(conn, &mqtt.ConnectPacket{
			ProtocolName: "MQTT", ProtocolLevel: mqtt.ProtocolMQTT50, CleanStart: cleanStart, ClientID: clientID,
			Properties: mqtt.Properties{SessionExpiryInterval: &expiry},
		}, mqtt.ProtocolMQTT50))
		packet, err := mqtt.ReadPacket(reader, mqtt.ProtocolMQTT50, mqtt.DefaultMaxPacketSize)
		require.NoError(t, err)
		ack, ok := packet.(*mqtt.ConnAckPacket)
		require.True(t, ok, "got %T", packet)
		require.Equal(t, mqtt.ConnAckAccepted, ack.ReasonCode)
		return conn, reader, ack
	}
	sub, reader, connAck := connect(gateways[1], true)
	require.False(t, connAck.SessionPresent)
	const topic = "after/peer-outage"
	require.NoError(t, mqtt.WritePacket(sub, &mqtt.SubscribePacket{
		PacketID:      1,
		Subscriptions: []mqtt.Subscription{{TopicFilter: topic, QoS: 1}},
	}, mqtt.ProtocolMQTT50))
	packet, err := mqtt.ReadPacket(reader, mqtt.ProtocolMQTT50, mqtt.DefaultMaxPacketSize)
	require.NoError(t, err)
	require.Equal(t, []byte{1}, packet.(*mqtt.SubAckPacket).ReasonCodes)

	require.Eventually(t, func() bool {
		rec, ok := nodes[0].MQTTMachine().Session(clientID)
		return ok && rec.Connected && len(rec.Subscriptions) == 1
	}, 10*time.Second, 20*time.Millisecond)
	// Stop the node's transport and state machine before ending the socket.
	// The surviving voters still think this subscriber is attached to it.
	require.NoError(t, nodes[1].Close())
	require.NoError(t, sub.Close())

	pub, pr, pubAck := mqttDialAndConnect(t, gateways[0].Addr().String(), "outage-publisher", "user", "secret")
	t.Cleanup(func() { _ = pub.Close() })
	require.Equal(t, mqtt.ConnAckAccepted, pubAck.ReasonCode)
	require.NoError(t, mqtt.WritePacket(pub, &mqtt.PublishPacket{
		Topic: topic, Payload: []byte("queued during outage"), QoS: 1, PacketID: 1,
	}, mqtt.ProtocolMQTT50))
	packet, err = mqtt.ReadPacket(pr, mqtt.ProtocolMQTT50, mqtt.DefaultMaxPacketSize)
	require.NoError(t, err)
	require.Equal(t, mqtt.ReasonSuccess, packet.(*mqtt.PubAckPacket).ReasonCode)

	resumed, rr, resumedAck := connect(gateways[0], false)
	require.True(t, resumedAck.SessionPresent)
	packet, err = mqtt.ReadPacket(rr, mqtt.ProtocolMQTT50, mqtt.DefaultMaxPacketSize)
	require.NoError(t, err)
	deferred, ok := packet.(*mqtt.PublishPacket)
	require.True(t, ok, "got %T", packet)
	require.Equal(t, topic, deferred.Topic)
	require.Equal(t, "queued during outage", string(deferred.Payload))
	require.NoError(t, mqtt.WritePacket(resumed, &mqtt.PubAckPacket{PacketID: deferred.PacketID}, mqtt.ProtocolMQTT50))
}

func TestMQTTGatewayDeliversOverlappingSharedGroupsIndependently(t *testing.T) {
	nodes, gateways := startMQTTPeerFixture(t)
	const subscriberID = "overlapping-peer-subscriptions"
	sub, subReader, ack := mqttDialAndConnect(t, gateways[1].Addr().String(), subscriberID, "", "")
	t.Cleanup(func() { _ = sub.Close() })
	require.Equal(t, mqtt.ConnAckAccepted, ack.ReasonCode)
	subscriptions := []mqtt.Subscription{
		{TopicFilter: "jobs/#", QoS: 0},
		{TopicFilter: "jobs/+", QoS: 1},
		{TopicFilter: "$share/team/jobs/#", QoS: 0},
		{TopicFilter: "$share/team/jobs/+", QoS: 1},
	}
	require.NoError(t, mqtt.WritePacket(sub, &mqtt.SubscribePacket{PacketID: 1, Subscriptions: subscriptions}, mqtt.ProtocolMQTT50))
	packet, err := mqtt.ReadPacket(subReader, mqtt.ProtocolMQTT50, mqtt.DefaultMaxPacketSize)
	require.NoError(t, err)
	require.Equal(t, []byte{0, 1, 0, 1}, packet.(*mqtt.SubAckPacket).ReasonCodes)
	require.Eventually(t, func() bool {
		session, ok := nodes[0].MQTTMachine().Session(subscriberID)
		return ok && len(session.Subscriptions) == len(subscriptions)
	}, 10*time.Second, 20*time.Millisecond)

	pub, pubReader, ack := mqttDialAndConnect(t, gateways[0].Addr().String(), "publisher-overlap-peer", "", "")
	t.Cleanup(func() { _ = pub.Close() })
	require.Equal(t, mqtt.ConnAckAccepted, ack.ReasonCode)
	require.NoError(t, mqtt.WritePacket(pub, &mqtt.PublishPacket{
		PacketID: 1, Topic: "jobs/one", QoS: 1, Payload: []byte("peer task"),
	}, mqtt.ProtocolMQTT50))
	packet, err = mqtt.ReadPacket(pubReader, mqtt.ProtocolMQTT50, mqtt.DefaultMaxPacketSize)
	require.NoError(t, err)
	require.Equal(t, mqtt.ReasonSuccess, packet.(*mqtt.PubAckPacket).ReasonCode)

	require.NoError(t, sub.SetReadDeadline(time.Now().Add(10*time.Second)))
	// Regular filters give one delivery per QoS queue, as in RabbitMQ; each
	// shared group gives one more.
	var received []byte
	for range 4 {
		packet, err := mqtt.ReadPacket(subReader, mqtt.ProtocolMQTT50, mqtt.DefaultMaxPacketSize)
		require.NoError(t, err)
		publish := packet.(*mqtt.PublishPacket)
		require.Equal(t, []byte("peer task"), publish.Payload)
		received = append(received, publish.QoS)
		if publish.QoS == 1 {
			require.NoError(t, mqtt.WritePacket(sub, &mqtt.PubAckPacket{PacketID: publish.PacketID}, mqtt.ProtocolMQTT50))
		}
	}
	require.ElementsMatch(t, []byte{0, 0, 1, 1}, received)
	// Only the overlapping regular matches are merged: a marker published
	// now lands as four copies too, and every copy of the task comes ahead of
	// them, since the origin routed the task, its forward answered, before its
	// PUBACK and the forward lane to the subscriber's node is FIFO.
	require.NoError(t, mqtt.WritePacket(pub, &mqtt.PublishPacket{
		PacketID: 2, Topic: "jobs/one", QoS: 1, Payload: []byte("marker"),
	}, mqtt.ProtocolMQTT50))
	packet, err = mqtt.ReadPacket(pubReader, mqtt.ProtocolMQTT50, mqtt.DefaultMaxPacketSize)
	require.NoError(t, err)
	require.Equal(t, mqtt.ReasonSuccess, packet.(*mqtt.PubAckPacket).ReasonCode)
	for range 4 {
		packet, err := mqtt.ReadPacket(subReader, mqtt.ProtocolMQTT50, mqtt.DefaultMaxPacketSize)
		require.NoError(t, err)
		publish := packet.(*mqtt.PublishPacket)
		require.Equal(t, "marker", string(publish.Payload), "a fifth copy of the task arrived before the marker")
		if publish.QoS == 1 {
			require.NoError(t, mqtt.WritePacket(sub, &mqtt.PubAckPacket{PacketID: publish.PacketID}, mqtt.ProtocolMQTT50))
		}
	}
}
