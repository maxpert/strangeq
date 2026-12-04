package mqtt

import (
	"bufio"
	"bytes"
	"net"
	"sync"
	"testing"
	"time"

	"github.com/maxpert/amqp-go/internal/cluster"
	"github.com/maxpert/amqp-go/internal/clustermqtt"
	"github.com/maxpert/amqp-go/internal/clusterraft"
	"github.com/maxpert/amqp-go/server"
	"github.com/stretchr/testify/require"
)

func TestAppendBarePubAckMatchesCodec(t *testing.T) {
	var wire, expected []byte
	for i, reason := range []byte{ReasonSuccess, ReasonNotAuthorized, ReasonUnspecifiedError} {
		id := uint16(257 + i)
		wire = appendBarePubAck(wire, id, reason)
		packet, err := EncodePacket(&PubAckPacket{PacketID: id, ReasonCode: reason}, ProtocolMQTT50)
		require.NoError(t, err)
		expected = append(expected, packet...)
	}
	require.Equal(t, expected, wire)
}

func TestReadBufferedQoS1PreservesPacketBoundaries(t *testing.T) {
	packet := &PublishPacket{Topic: "jobs", QoS: 1, PacketID: 3, Payload: []byte("body")}
	publish, err := EncodePacket(packet, ProtocolMQTT50)
	require.NoError(t, err)
	ping, err := EncodePacket(&PingReqPacket{}, ProtocolMQTT50)
	require.NoError(t, err)
	wire := make([]byte, 0, len(publish)+len(ping))
	wire = append(wire, publish...)
	wire = append(wire, ping...)
	reader := bufio.NewReader(bytes.NewReader(wire))
	_, err = reader.Peek(len(wire))
	require.NoError(t, err)
	sess := &clientSession{reader: reader, protocolLevel: ProtocolMQTT50}
	srv := NewServer(Config{})

	result, buffered := srv.readBufferedQoS1(sess, len(publish)-1)
	require.True(t, buffered && result.barrier)
	require.Equal(t, len(wire), reader.Buffered())

	result, buffered = srv.readBufferedQoS1(sess, len(publish))
	require.True(t, buffered)
	require.NoError(t, result.err)
	require.Equal(t, len(publish), result.packetBytes)
	require.Equal(t, packet, result.packet)

	result, buffered = srv.readBufferedQoS1(sess, len(publish))
	require.True(t, buffered && result.barrier)
	next, err := ReadPacket(reader, ProtocolMQTT50, DefaultMaxPacketSize)
	require.NoError(t, err)
	require.IsType(t, &PingReqPacket{}, next)
}

type clusterMQTTHarness struct {
	srv   *Server
	node  *cluster.Node
	queue *ClusterQueueStore
}

// startClusterMQTT serves MQTT over a local cluster node. The offline queues
// submit through wrap's submitter, so a test can hold chosen commands.
func startClusterMQTT(t testing.TB, cfg *cluster.Config, wrap func(*cluster.Node) server.ClusterSubmitter, opts ...func(*Config)) *clusterMQTTHarness {
	t.Helper()
	cfg.Directory, cfg.Shards, cfg.EnableMQTTGroup = t.TempDir(), 1, true
	cfg.NewMachine = func(uint64) clusterraft.Machine { return server.NewClusterHotPayloadMachine(nil) }
	node, err := cluster.OpenLocal(*cfg)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, node.Close()) })
	queue := NewClusterQueueStore(server.NewClusterBroker(wrap(node)))
	_, nodeID := node.Identity()
	store, err := NewClusterSessionStore(ClusterStoreConfig{
		NodeID: nodeID, Machine: node.MQTTMachine(), Submitter: node, OfflineQueues: queue,
	})
	require.NoError(t, err)
	node.SetMQTTOnChange(store.OnChange)
	config := Config{Address: "127.0.0.1:0", PersistentStore: store}
	for _, opt := range opts {
		opt(&config)
	}
	srv := NewServer(config)
	require.NoError(t, srv.Start())
	t.Cleanup(func() { require.NoError(t, srv.Stop()) })
	return &clusterMQTTHarness{srv: srv, node: node, queue: queue}
}

func (h *clusterMQTTHarness) dial(t testing.TB, clientID string, expiry uint32) (net.Conn, *bufio.Reader) {
	t.Helper()
	return h.connect(t, clientID, &Properties{SessionExpiryInterval: &expiry})
}

// connect opens an MQTT 5 session with the given CONNECT properties.
func (h *clusterMQTTHarness) connect(t testing.TB, clientID string, props *Properties) (net.Conn, *bufio.Reader) {
	t.Helper()
	conn, err := net.DialTimeout("tcp", h.srv.Addr().String(), 5*time.Second)
	require.NoError(t, err)
	t.Cleanup(func() { _ = conn.Close() })
	require.NoError(t, conn.SetDeadline(time.Now().Add(10*time.Second)))
	reader := bufio.NewReader(conn)
	require.NoError(t, WritePacket(conn, &ConnectPacket{
		ProtocolName: "MQTT", ProtocolLevel: ProtocolMQTT50, ClientID: clientID, CleanStart: true,
		Properties: *props,
	}, ProtocolMQTT50))
	reply, err := ReadPacket(reader, ProtocolMQTT50, DefaultMaxPacketSize)
	require.NoError(t, err)
	require.Equal(t, ConnAckAccepted, reply.(*ConnAckPacket).ReasonCode)
	return conn, reader
}

// subscribe returns the name of the durable session queue behind clientID.
func (h *clusterMQTTHarness) subscribe(t testing.TB, conn net.Conn, reader *bufio.Reader, clientID, topic string) string {
	t.Helper()
	require.NoError(t, WritePacket(conn, &SubscribePacket{
		PacketID: 1, Subscriptions: []Subscription{{TopicFilter: topic, QoS: 1}},
	}, ProtocolMQTT50))
	reply, err := ReadPacket(reader, ProtocolMQTT50, DefaultMaxPacketSize)
	require.NoError(t, err)
	require.IsType(t, &SubAckPacket{}, reply)
	record, ok := h.node.MQTTMachine().Session(clientID)
	require.True(t, ok)
	return clustermqtt.SessionQueueName(clientID, record.QueueGeneration)
}

func (h *clusterMQTTHarness) session(t *testing.T, clientID string) *clientSession {
	t.Helper()
	h.srv.clientsMu.RLock()
	defer h.srv.clientsMu.RUnlock()
	sess := h.srv.clients[clientID]
	require.NotNil(t, sess)
	return sess
}

func TestBufferedQoS1PublishesWaitForDurabilityAndKeepPacketOrder(t *testing.T) {
	var gated *gatedQueuePublishSubmitter
	h := startClusterMQTT(t, &cluster.Config{}, func(node *cluster.Node) server.ClusterSubmitter {
		gated = &gatedQueuePublishSubmitter{
			node: node, holdSingles: true, started: make(chan struct{}, 1), release: make(chan struct{}),
		}
		return gated
	})
	queue := h.queue
	var releaseOnce sync.Once
	release := func() { releaseOnce.Do(func() { close(gated.release) }) }
	t.Cleanup(release)

	const clientID = "batch-subscriber"
	const topic = "batched/publish"
	sub, subReader := h.dial(t, clientID, 60)
	queueName := h.subscribe(t, sub, subReader, clientID, topic)

	pub, pubReader := h.dial(t, "batch-publisher", 0)
	var wire [][]byte
	ids := []uint16{8, 3, 17}
	for i, id := range ids {
		packet, err := EncodePacket(&PublishPacket{Topic: topic, QoS: 1, PacketID: id, Payload: []byte{byte(i)}}, ProtocolMQTT50)
		require.NoError(t, err)
		wire = append(wire, packet)
	}
	ping, err := EncodePacket(&PingReqPacket{}, ProtocolMQTT50)
	require.NoError(t, err)
	_, err = pub.Write(wire[0])
	require.NoError(t, err)

	select {
	case <-gated.started:
	case <-time.After(5 * time.Second):
		t.Fatal("durable publish did not reach the barrier")
	}
	// The remaining packets are separate network reads, and the second is
	// fragmented after its fixed header. They must still join the first
	// publish's durability window instead of waiting for its PUBACK.
	_, err = pub.Write(wire[1][:1])
	require.NoError(t, err)
	time.Sleep(time.Millisecond)
	_, err = pub.Write(wire[1][1:])
	require.NoError(t, err)
	_, err = pub.Write(wire[2])
	require.NoError(t, err)
	_, err = pub.Write(ping)
	require.NoError(t, err)
	require.Eventually(t, func() bool {
		queue.publishMu.Lock()
		defer queue.publishMu.Unlock()
		return queue.publish[queueName] != nil && queue.publish[queueName].pendingCount == len(ids)
	}, 2*time.Second, time.Millisecond, "later publishes must be admitted while the first durable commit is blocked")
	require.NoError(t, pub.SetReadDeadline(time.Now().Add(30*time.Millisecond)))
	_, err = pubReader.Peek(1)
	require.Error(t, err, "PUBACK cannot precede durable commit")
	require.NoError(t, pub.SetReadDeadline(time.Now().Add(5*time.Second)))
	release()
	var subscriberAcks []byte
	for i, id := range ids {
		reply, err := ReadPacket(pubReader, ProtocolMQTT50, DefaultMaxPacketSize)
		require.NoError(t, err)
		ack := reply.(*PubAckPacket)
		require.Equal(t, id, ack.PacketID)
		require.Equal(t, ReasonSuccess, ack.ReasonCode)
		delivery, err := ReadPacket(subReader, ProtocolMQTT50, DefaultMaxPacketSize)
		require.NoError(t, err)
		publish := delivery.(*PublishPacket)
		require.Equal(t, []byte{byte(i)}, publish.Payload)
		ackWire, err := EncodePacket(&PubAckPacket{PacketID: publish.PacketID}, ProtocolMQTT50)
		require.NoError(t, err)
		subscriberAcks = append(subscriberAcks, ackWire...)
	}
	subscriberSession := h.session(t, clientID)
	require.Eventually(t, func() bool { return subscriberSession.offlineWork.Load() == 0 }, time.Second, time.Millisecond)
	_, err = sub.Write(subscriberAcks)
	require.NoError(t, err)
	require.Eventually(t, func() bool {
		subscriberSession.inflightMu.Lock()
		defer subscriberSession.inflightMu.Unlock()
		return len(subscriberSession.offlineDeliveries) == 0
	}, time.Second, time.Millisecond)
	require.EqualValues(t, 1, gated.settlements.Load(), "the buffered subscriber ACKs settle together")
	reply, err := ReadPacket(pubReader, ProtocolMQTT50, DefaultMaxPacketSize)
	require.NoError(t, err)
	require.IsType(t, &PingRespPacket{}, reply)
}

// A 64 KiB client window of 32 publishes is 2 MiB. The reader must stage all
// of it while the first commit is in flight; a 1 MiB reader limit stopped at
// 15 packets and waited for their outcomes (rca-large M-1).
func TestBufferedQoS1ReaderStagesLargeWindowDuringFirstCommit(t *testing.T) {
	var gated *gatedQueuePublishSubmitter
	h := startClusterMQTT(t, &cluster.Config{}, func(node *cluster.Node) server.ClusterSubmitter {
		gated = &gatedQueuePublishSubmitter{
			node: node, holdSingles: true, started: make(chan struct{}, 1), release: make(chan struct{}),
		}
		return gated
	})
	var releaseOnce sync.Once
	release := func() { releaseOnce.Do(func() { close(gated.release) }) }
	t.Cleanup(release)

	const clientID, topic = "large-window-subscriber", "large/window"
	sub, subReader := h.dial(t, clientID, 60)
	queueName := h.subscribe(t, sub, subReader, clientID, topic)
	pub, pubReader := h.dial(t, "large-window-publisher", 0)
	payload := bytes.Repeat([]byte{'x'}, 64<<10)
	var window []byte
	for id := uint16(1); id <= mqttPublishBatchLimit; id++ {
		packet, err := EncodePacket(&PublishPacket{Topic: topic, QoS: 1, PacketID: id, Payload: payload}, ProtocolMQTT50)
		require.NoError(t, err)
		window = append(window, packet...)
	}
	go func() { _, _ = pub.Write(window) }()
	select {
	case <-gated.started:
	case <-time.After(5 * time.Second):
		t.Fatal("durable publish did not reach the barrier")
	}
	require.Eventually(t, func() bool {
		h.queue.publishMu.Lock()
		defer h.queue.publishMu.Unlock()
		q := h.queue.publish[queueName]
		return q != nil && q.pendingCount == mqttPublishBatchLimit
	}, 5*time.Second, time.Millisecond, "the whole 2 MiB window must be admitted while the first commit is held")
	release()
	for id := uint16(1); id <= mqttPublishBatchLimit; id++ {
		reply, err := ReadPacket(pubReader, ProtocolMQTT50, DefaultMaxPacketSize)
		require.NoError(t, err)
		require.Equal(t, id, reply.(*PubAckPacket).PacketID)
	}
}
