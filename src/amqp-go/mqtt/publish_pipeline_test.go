package mqtt

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/maxpert/amqp-go/broker"
	"github.com/maxpert/amqp-go/interfaces"
	"github.com/maxpert/amqp-go/internal/cluster"
	"github.com/maxpert/amqp-go/internal/clustermqtt"
	"github.com/maxpert/amqp-go/internal/clusterqueue"
	"github.com/maxpert/amqp-go/server"
	"github.com/stretchr/testify/require"
)

// heldPublishSubmitter holds every session-queue publish until release, then
// fails the ones fail names.
type heldPublishSubmitter struct {
	node    *cluster.Node
	started chan struct{}
	release chan struct{}
	once    sync.Once
	fail    func(queue string, kind clusterqueue.QueueCommandKind) error
}

func (s *heldPublishSubmitter) Submit(ctx context.Context, key string, wire []byte) ([]byte, error) {
	command, err := clusterqueue.DecodeCommand(wire)
	if err == nil && (command.Kind == clusterqueue.PublishBatch || command.Kind == clusterqueue.PublishMessage) {
		select {
		case s.started <- struct{}{}:
		default:
		}
		select {
		case <-s.release:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
		if s.fail != nil {
			if err := s.fail(key, command.Kind); err != nil {
				return nil, err
			}
		}
	}
	return s.node.Submit(ctx, key, wire)
}

func (s *heldPublishSubmitter) open() { s.once.Do(func() { close(s.release) }) }

func (s *heldPublishSubmitter) awaitHeld(t *testing.T) {
	t.Helper()
	select {
	case <-s.started:
	case <-time.After(5 * time.Second):
		t.Fatal("durable publish did not reach the barrier")
	}
}

func startHeldMQTT(t *testing.T, opts ...func(*Config)) (*clusterMQTTHarness, *heldPublishSubmitter) {
	t.Helper()
	var held *heldPublishSubmitter
	h := startClusterMQTT(t, &cluster.Config{}, func(node *cluster.Node) server.ClusterSubmitter {
		held = &heldPublishSubmitter{node: node, started: make(chan struct{}, 1), release: make(chan struct{})}
		return held
	}, opts...)
	t.Cleanup(held.open)
	return h, held
}

// open connects at level. A durable session keeps its queue: MQTT 3.1.1 by
// clean session = false, MQTT 5 by a session expiry.
func (h *clusterMQTTHarness) open(t *testing.T, level byte, clientID string, durable bool) (net.Conn, *bufio.Reader) {
	t.Helper()
	conn, err := net.DialTimeout("tcp", h.srv.Addr().String(), 5*time.Second)
	require.NoError(t, err)
	t.Cleanup(func() { _ = conn.Close() })
	require.NoError(t, conn.SetDeadline(time.Now().Add(20*time.Second)))
	reader := bufio.NewReader(conn)
	connect := &ConnectPacket{
		ProtocolName: "MQTT", ProtocolLevel: level, ClientID: clientID, CleanStart: true,
		UsernameFlag: true, Username: "user", PasswordFlag: true, Password: []byte("password"),
	}
	if durable && level == ProtocolMQTT50 {
		expiry := uint32(60)
		connect.Properties.SessionExpiryInterval = &expiry
	} else if durable {
		connect.CleanStart = false
	}
	require.NoError(t, WritePacket(conn, connect, level))
	reply, err := ReadPacket(reader, level, DefaultMaxPacketSize)
	require.NoError(t, err)
	require.Equal(t, ConnAckAccepted, reply.(*ConnAckPacket).ReasonCode)
	return conn, reader
}

func (h *clusterMQTTHarness) subscribeAt(t *testing.T, level byte, conn net.Conn, reader *bufio.Reader, clientID, topic string) string {
	t.Helper()
	require.NoError(t, WritePacket(conn, &SubscribePacket{
		PacketID: 1, Subscriptions: []Subscription{{TopicFilter: topic, QoS: 1}},
	}, level))
	reply, err := ReadPacket(reader, level, DefaultMaxPacketSize)
	require.NoError(t, err)
	require.IsType(t, &SubAckPacket{}, reply)
	record, ok := h.node.MQTTMachine().Session(clientID)
	require.True(t, ok)
	return clustermqtt.SessionQueueName(clientID, record.QueueGeneration)
}

func (h *clusterMQTTHarness) pending(queue string) int {
	h.queue.publishMu.Lock()
	defer h.queue.publishMu.Unlock()
	if q := h.queue.publish[queue]; q != nil {
		return q.pendingCount
	}
	return 0
}

func publishWire(t *testing.T, level byte, p *PublishPacket) []byte {
	t.Helper()
	wire, err := EncodePacket(p, level)
	require.NoError(t, err)
	return wire
}

// readBarePubAck reads the four bytes of a PUBACK that carries no reason code,
// the only form MQTT 3.1.1 has.
func readBarePubAck(t *testing.T, reader *bufio.Reader) uint16 {
	t.Helper()
	var raw [4]byte
	_, err := io.ReadFull(reader, raw[:])
	require.NoError(t, err)
	require.Equal(t, []byte{PacketPUBACK << 4, 2}, raw[:2], "a bare PUBACK")
	return uint16(raw[2])<<8 | uint16(raw[3])
}

func requireClosed(t *testing.T, reader *bufio.Reader) {
	t.Helper()
	rest, err := io.ReadAll(reader)
	require.False(t, errors.Is(err, os.ErrDeadlineExceeded), "the connection must be closed")
	require.Empty(t, rest, "nothing follows the earned acknowledgments")
}

// receive reads n deliveries and acknowledges each.
func receive(t *testing.T, level byte, conn net.Conn, reader *bufio.Reader, n int) [][]byte {
	t.Helper()
	payloads := make([][]byte, 0, n)
	for len(payloads) < n {
		packet, err := ReadPacket(reader, level, DefaultMaxPacketSize)
		require.NoError(t, err)
		publish := packet.(*PublishPacket)
		payloads = append(payloads, publish.Payload)
		if publish.QoS == 1 {
			require.NoError(t, WritePacket(conn, &PubAckPacket{PacketID: publish.PacketID}, level))
		}
	}
	return payloads
}

func requirePing(t *testing.T, level byte, conn net.Conn, reader *bufio.Reader) {
	t.Helper()
	require.NoError(t, WritePacket(conn, &PingReqPacket{}, level))
	reply, err := ReadPacket(reader, level, DefaultMaxPacketSize)
	require.NoError(t, err)
	require.IsType(t, &PingRespPacket{}, reply)
}

func levelName(level byte) string {
	if level == ProtocolMQTT50 {
		return "mqtt5"
	}
	return "mqtt311"
}

func TestQoS1AckedClassifiesPublishOutcomes(t *testing.T) {
	require.True(t, qos1Acked(nil))
	require.True(t, qos1Acked(fmt.Errorf("session queue: %w", broker.ErrNoRoute)), "RabbitMQ acknowledges a publish whose queue is gone")
	// The capacity wait reports its 30 s deadline as max-length: a publish
	// that was never stored must close, so the client sends it again.
	require.False(t, qos1Acked(broker.ErrMaxLengthExceeded))
	require.False(t, qos1Acked(context.DeadlineExceeded))
	require.False(t, qos1Acked(errors.New("commit failed")))
}

// RabbitMQ pipelines QoS 1 publishes for every protocol version and
// acknowledges them on confirm. Publishes sent before the first PUBACK join
// its durability window, and their PUBACKs follow in publish order.
func TestMQTT311QoS1PublishesArePipelinedAndAckedInPublishOrder(t *testing.T) {
	h, held := startHeldMQTT(t)
	const level, topic = ProtocolMQTT311, "pipeline/order"
	sub, subReader := h.open(t, level, "pipeline-sub", true)
	queue := h.subscribeAt(t, level, sub, subReader, "pipeline-sub", topic)
	pub, pubReader := h.open(t, level, "pipeline-pub", false)

	ids := []uint16{8, 3, 17}
	_, err := pub.Write(publishWire(t, level, &PublishPacket{Topic: topic, QoS: 1, PacketID: ids[0], Payload: []byte{0}}))
	require.NoError(t, err)
	held.awaitHeld(t)
	for i, id := range ids[1:] {
		_, err = pub.Write(publishWire(t, level, &PublishPacket{Topic: topic, QoS: 1, PacketID: id, Payload: []byte{byte(i + 1)}}))
		require.NoError(t, err)
	}
	require.Eventually(t, func() bool { return h.pending(queue) == len(ids) }, 5*time.Second, time.Millisecond,
		"later publishes are admitted while the first commit is held")
	require.NoError(t, pub.SetReadDeadline(time.Now().Add(30*time.Millisecond)))
	_, err = pubReader.Peek(1)
	require.Error(t, err, "PUBACK cannot precede the durable commit")
	require.NoError(t, pub.SetReadDeadline(time.Now().Add(10*time.Second)))
	held.open()
	for _, id := range ids {
		require.Equal(t, id, readBarePubAck(t, pubReader))
	}
	require.Equal(t, [][]byte{{0}, {1}, {2}}, receive(t, level, sub, subReader, len(ids)))
	requirePing(t, level, pub, pubReader)
}

// MQTT 3.1.1 has no Receive Maximum. The reader takes one window of
// mqttPublishBatchLimit publishes and leaves the rest in the socket until the
// window is settled.
func TestMQTT311QoS1InflightIsBoundedByTheWindow(t *testing.T) {
	h, held := startHeldMQTT(t)
	const level, topic, total = ProtocolMQTT311, "pipeline/bound", 100
	sub, subReader := h.open(t, level, "bound-sub", true)
	queue := h.subscribeAt(t, level, sub, subReader, "bound-sub", topic)
	pub, pubReader := h.open(t, level, "bound-pub", false)

	var burst []byte
	for i := range total {
		burst = append(burst, publishWire(t, level, &PublishPacket{
			Topic: topic, QoS: 1, PacketID: uint16(i + 1), Payload: append(bytes.Repeat([]byte{'x'}, 1024), byte(i)),
		})...)
	}
	_, err := pub.Write(burst)
	require.NoError(t, err)
	held.awaitHeld(t)
	// The number is written out: the bound is the behavior under test.
	const window = 32
	require.Eventually(t, func() bool { return h.pending(queue) == window }, 5*time.Second, time.Millisecond)
	require.Never(t, func() bool { return h.pending(queue) != window }, 50*time.Millisecond, time.Millisecond,
		"nothing past the window is read before it settles")
	held.open()
	received := make(chan [][]byte, 1)
	go func() { received <- receive(t, level, sub, subReader, total) }()
	for i := range total {
		require.Equal(t, uint16(i+1), readBarePubAck(t, pubReader))
	}
	for i, payload := range <-received {
		require.Equal(t, byte(i), payload[len(payload)-1], "deliveries keep publish order across windows")
	}
}

func TestMQTT311QoS1WindowIsBoundedByBytes(t *testing.T) {
	h, held := startHeldMQTT(t)
	const level, topic, total = ProtocolMQTT311, "pipeline/bytes", 24
	sub, subReader := h.open(t, level, "bytes-sub", true)
	queue := h.subscribeAt(t, level, sub, subReader, "bytes-sub", topic)
	pub, _ := h.open(t, level, "bytes-pub", false)
	payload := bytes.Repeat([]byte{'x'}, 256<<10)
	var burst []byte
	for i := range total {
		burst = append(burst, publishWire(t, level, &PublishPacket{Topic: topic, QoS: 1, PacketID: uint16(i + 1), Payload: payload})...)
	}
	go func() { _, _ = pub.Write(burst) }()
	held.awaitHeld(t)
	limit := mqttPublishBatchBytesLimit / len(payload)
	require.Eventually(t, func() bool { return h.pending(queue) >= limit-2 }, 5*time.Second, time.Millisecond)
	require.Never(t, func() bool { return h.pending(queue) > limit }, 100*time.Millisecond, time.Millisecond,
		"the window holds at most mqttPublishBatchBytesLimit")
}

// MQTT 3.1.1 cannot refuse a publish in its PUBACK. Like RabbitMQ, a failed
// publish closes the connection after the acknowledgments already earned.
func TestMQTT311QoS1CommitFailureClosesAfterEarnedAcks(t *testing.T) {
	h, held := startHeldMQTT(t)
	held.fail = func(_ string, kind clusterqueue.QueueCommandKind) error {
		if kind == clusterqueue.PublishBatch {
			return errors.New("injected commit failure")
		}
		return nil
	}
	const level, topic = ProtocolMQTT311, "pipeline/failure"
	sub, subReader := h.open(t, level, "failure-sub", true)
	queue := h.subscribeAt(t, level, sub, subReader, "failure-sub", topic)
	pub, pubReader := h.open(t, level, "failure-pub", false)
	_, err := pub.Write(publishWire(t, level, &PublishPacket{Topic: topic, QoS: 1, PacketID: 1, Payload: []byte{1}}))
	require.NoError(t, err)
	held.awaitHeld(t)
	for id := uint16(2); id <= 3; id++ {
		_, err = pub.Write(publishWire(t, level, &PublishPacket{Topic: topic, QoS: 1, PacketID: id, Payload: []byte{byte(id)}}))
		require.NoError(t, err)
	}
	require.Eventually(t, func() bool { return h.pending(queue) == 3 }, 5*time.Second, time.Millisecond)
	held.open()
	require.Equal(t, uint16(1), readBarePubAck(t, pubReader), "the committed publish is acknowledged")
	requireClosed(t, pubReader)
}

// One publish routed to two session queues is acknowledged only when both
// commit; one failure closes although the other queue stored its copy.
func TestMQTT311QoS1PublishFailsWhenAnyTargetFails(t *testing.T) {
	for _, failing := range []string{"first", "second"} {
		t.Run(failing, func(t *testing.T) {
			h, held := startHeldMQTT(t)
			const level, topic = ProtocolMQTT311, "pipeline/fanout"
			first, firstReader := h.open(t, level, "fanout-first", true)
			firstQueue := h.subscribeAt(t, level, first, firstReader, "fanout-first", topic)
			second, secondReader := h.open(t, level, "fanout-second", true)
			secondQueue := h.subscribeAt(t, level, second, secondReader, "fanout-second", topic)
			failed, okConn, okReader := firstQueue, second, secondReader
			if failing == "second" {
				failed, okConn, okReader = secondQueue, first, firstReader
			}
			held.fail = func(queue string, _ clusterqueue.QueueCommandKind) error {
				if queue == failed {
					return errors.New("injected commit failure")
				}
				return nil
			}
			pub, pubReader := h.open(t, level, "fanout-pub", false)
			_, err := pub.Write(publishWire(t, level, &PublishPacket{Topic: topic, QoS: 1, PacketID: 1, Payload: []byte("m")}))
			require.NoError(t, err)
			require.Eventually(t, func() bool { return h.pending(firstQueue) == 1 && h.pending(secondQueue) == 1 }, 5*time.Second, time.Millisecond)
			held.open()
			requireClosed(t, pubReader)
			require.Equal(t, [][]byte{[]byte("m")}, receive(t, level, okConn, okReader, 1))
		})
	}
}

// RabbitMQ acknowledges a publish whose target queue was deleted before it
// confirmed.
func TestMQTT311QoS1PublishToDeletedSessionQueueIsAcked(t *testing.T) {
	h, held := startHeldMQTT(t)
	const level, topic = ProtocolMQTT311, "pipeline/gone"
	sub, subReader := h.open(t, level, "gone-sub", true)
	queue := h.subscribeAt(t, level, sub, subReader, "gone-sub", topic)
	pub, pubReader := h.open(t, level, "gone-pub", false)
	_, err := pub.Write(publishWire(t, level, &PublishPacket{Topic: topic, QoS: 1, PacketID: 1, Payload: []byte{1}}))
	require.NoError(t, err)
	held.awaitHeld(t)
	for id := uint16(2); id <= 3; id++ {
		_, err = pub.Write(publishWire(t, level, &PublishPacket{Topic: topic, QoS: 1, PacketID: id, Payload: []byte{byte(id)}}))
		require.NoError(t, err)
	}
	require.Eventually(t, func() bool { return h.pending(queue) == 3 }, 5*time.Second, time.Millisecond)
	require.NoError(t, h.queue.DeleteQueue(context.Background(), queue))
	held.open()
	for id := uint16(1); id <= 3; id++ {
		require.Equal(t, id, readBarePubAck(t, pubReader))
	}
	requirePing(t, level, pub, pubReader)
}

type publishDenier struct{}

func (publishDenier) Authenticate(string, string) (*interfaces.User, error) {
	return &interfaces.User{}, nil
}

func (publishDenier) AuthorizeMQTT(_, _, action, topic string, _ uint8, _ bool) bool {
	return action != "publish" || !strings.HasPrefix(topic, "deny/")
}

// RabbitMQ closes a connection that publishes without permission
// (mqtt.disconnect_on_unauthorized defaults to true). MQTT 5 keeps StrangeQ's
// Not Authorized PUBACK.
func TestQoS1UnauthorizedPublishInsideAWindow(t *testing.T) {
	for _, level := range []byte{ProtocolMQTT311, ProtocolMQTT50} {
		t.Run(levelName(level), func(t *testing.T) {
			h, held := startHeldMQTT(t, func(c *Config) { c.Authenticator = publishDenier{} })
			const topic = "allow/topic"
			sub, subReader := h.open(t, level, "denied-sub", true)
			queue := h.subscribeAt(t, level, sub, subReader, "denied-sub", "#")
			pub, pubReader := h.open(t, level, "denied-pub", false)
			_, err := pub.Write(publishWire(t, level, &PublishPacket{Topic: topic, QoS: 1, PacketID: 1, Payload: []byte{1}}))
			require.NoError(t, err)
			held.awaitHeld(t)
			_, err = pub.Write(publishWire(t, level, &PublishPacket{Topic: "deny/topic", QoS: 1, PacketID: 2, Payload: []byte{2}}))
			require.NoError(t, err)
			_, err = pub.Write(publishWire(t, level, &PublishPacket{Topic: topic, QoS: 1, PacketID: 3, Payload: []byte{3}}))
			require.NoError(t, err)
			if level == ProtocolMQTT50 {
				require.Eventually(t, func() bool { return h.pending(queue) == 2 }, 5*time.Second, time.Millisecond)
				held.open()
				for _, want := range []PubAckPacket{{PacketID: 1}, {PacketID: 2, ReasonCode: ReasonNotAuthorized}, {PacketID: 3}} {
					reply, err := ReadPacket(pubReader, level, DefaultMaxPacketSize)
					require.NoError(t, err)
					ack := reply.(*PubAckPacket)
					require.Equal(t, want.PacketID, ack.PacketID)
					require.Equal(t, want.ReasonCode, ack.ReasonCode)
				}
				require.Equal(t, [][]byte{{1}, {3}}, receive(t, level, sub, subReader, 2))
				return
			}
			require.Never(t, func() bool { return h.pending(queue) != 1 }, 50*time.Millisecond, time.Millisecond,
				"nothing behind the refused publish is taken")
			held.open()
			require.Equal(t, uint16(1), readBarePubAck(t, pubReader))
			requireClosed(t, pubReader)
			require.Equal(t, [][]byte{{1}}, receive(t, level, sub, subReader, 1))
		})
	}
}

// RabbitMQ ignores a PUBLISH whose packet ID still awaits its confirm: one
// message, one PUBACK. Every packet taken counts as published.
func TestQoS1ResentPacketIDInsideAWindowIsIgnored(t *testing.T) {
	for _, level := range []byte{ProtocolMQTT311, ProtocolMQTT50} {
		t.Run(levelName(level), func(t *testing.T) {
			h, held := startHeldMQTT(t)
			const topic = "pipeline/resent"
			sub, subReader := h.open(t, level, "resent-sub", true)
			queue := h.subscribeAt(t, level, sub, subReader, "resent-sub", topic)
			pub, pubReader := h.open(t, level, "resent-pub", false)
			_, err := pub.Write(publishWire(t, level, &PublishPacket{Topic: topic, QoS: 1, PacketID: 5, Payload: []byte{1}}))
			require.NoError(t, err)
			held.awaitHeld(t)
			_, err = pub.Write(publishWire(t, level, &PublishPacket{Topic: topic, QoS: 1, PacketID: 5, Dup: true, Payload: []byte{1}}))
			require.NoError(t, err)
			_, err = pub.Write(publishWire(t, level, &PublishPacket{Topic: topic, QoS: 1, PacketID: 6, Payload: []byte{2}}))
			require.NoError(t, err)
			require.Eventually(t, func() bool { return h.pending(queue) == 2 }, 5*time.Second, time.Millisecond)
			require.Never(t, func() bool { return h.pending(queue) != 2 }, 50*time.Millisecond, time.Millisecond)
			held.open()
			require.Equal(t, uint16(5), readBarePubAck(t, pubReader))
			require.Equal(t, uint16(6), readBarePubAck(t, pubReader))
			requirePing(t, level, pub, pubReader)
			require.Equal(t, [][]byte{{1}, {2}}, receive(t, level, sub, subReader, 2))
			require.EqualValues(t, 3, h.session(t, "resent-pub").published.Load(), "an ignored PUBLISH was still read")
		})
	}
}

// An unroutable publish never waits for a confirm, so sending its packet ID
// again is a second publish with its own PUBACK.
func TestMQTT311QoS1ResentUnroutablePacketIDIsAckedTwice(t *testing.T) {
	h, held := startHeldMQTT(t)
	const level, topic = ProtocolMQTT311, "pipeline/routed"
	sub, subReader := h.open(t, level, "unroutable-sub", true)
	h.subscribeAt(t, level, sub, subReader, "unroutable-sub", topic)
	pub, pubReader := h.open(t, level, "unroutable-pub", false)
	_, err := pub.Write(publishWire(t, level, &PublishPacket{Topic: topic, QoS: 1, PacketID: 1, Payload: []byte{1}}))
	require.NoError(t, err)
	held.awaitHeld(t)
	for range 2 {
		_, err = pub.Write(publishWire(t, level, &PublishPacket{Topic: "pipeline/nobody", QoS: 1, PacketID: 7, Payload: []byte{7}}))
		require.NoError(t, err)
	}
	require.NoError(t, WritePacket(pub, &PingReqPacket{}, level))
	held.open()
	for _, id := range []uint16{1, 7, 7} {
		require.Equal(t, id, readBarePubAck(t, pubReader))
	}
	reply, err := ReadPacket(pubReader, level, DefaultMaxPacketSize)
	require.NoError(t, err)
	require.IsType(t, &PingRespPacket{}, reply)
}

// Ignored re-sends have no acknowledgment slot, so only the byte limit stops
// a client that streams them.
func TestMQTT311QoS1ResentPacketsCountTowardTheWindowBytes(t *testing.T) {
	h, held := startHeldMQTT(t)
	const level, topic = ProtocolMQTT311, "pipeline/resent-bytes"
	sub, subReader := h.open(t, level, "resent-bytes-sub", true)
	h.subscribeAt(t, level, sub, subReader, "resent-bytes-sub", topic)
	pub, _ := h.open(t, level, "resent-bytes-pub", false)
	packet := publishWire(t, level, &PublishPacket{Topic: topic, QoS: 1, PacketID: 5, Payload: bytes.Repeat([]byte{'x'}, 64<<10)})
	_, err := pub.Write(packet)
	require.NoError(t, err)
	held.awaitHeld(t)
	written := make(chan struct{})
	go func() {
		defer close(written)
		for range 512 { // 32 MiB, well past the window and both socket buffers
			if _, err := pub.Write(packet); err != nil {
				return
			}
		}
	}()
	select {
	case <-written:
		t.Fatal("the reader took re-sent publishes past the window's byte limit")
	case <-time.After(500 * time.Millisecond):
	}
}

// QoS 0 and QoS 2 publishes end a QoS 1 window and keep their own flows.
func TestMQTT311QoS0AndQoS2FollowAQoS1Window(t *testing.T) {
	h, held := startHeldMQTT(t)
	const level, topic = ProtocolMQTT311, "pipeline/mixed"
	sub, subReader := h.open(t, level, "mixed-sub", true)
	h.subscribeAt(t, level, sub, subReader, "mixed-sub", topic)
	pub, pubReader := h.open(t, level, "mixed-pub", false)
	_, err := pub.Write(publishWire(t, level, &PublishPacket{Topic: topic, QoS: 1, PacketID: 1, Payload: []byte{1}}))
	require.NoError(t, err)
	held.awaitHeld(t)
	_, err = pub.Write(publishWire(t, level, &PublishPacket{Topic: topic, QoS: 0, Payload: []byte{2}}))
	require.NoError(t, err)
	_, err = pub.Write(publishWire(t, level, &PublishPacket{Topic: topic, QoS: 2, PacketID: 2, Payload: []byte{3}}))
	require.NoError(t, err)
	held.open()
	require.Equal(t, uint16(1), readBarePubAck(t, pubReader))
	reply, err := ReadPacket(pubReader, level, DefaultMaxPacketSize)
	require.NoError(t, err)
	require.Equal(t, uint16(2), reply.(*PubRecPacket).PacketID, "QoS 2 is answered by PUBREC, never by the window's PUBACK")
	require.NoError(t, WritePacket(pub, &PubRelPacket{PacketID: 2}, level))
	reply, err = ReadPacket(pubReader, level, DefaultMaxPacketSize)
	require.NoError(t, err)
	require.Equal(t, uint16(2), reply.(*PubCompPacket).PacketID)
	require.ElementsMatch(t, [][]byte{{1}, {2}, {3}}, receive(t, level, sub, subReader, 3))
}

type failingBridge struct{ err error }

func (b failingBridge) PublishMQTT(string, []byte, uint8, bool) error { return b.err }

// A publish that fails before it stages anything is classified like one that
// fails at commit, on the window path and on the retained path.
func TestMQTT311QoS1SynchronousFailure(t *testing.T) {
	for _, retain := range []bool{false, true} {
		for name, bridgeErr := range map[string]error{"closes": errors.New("bridge down"), "acked": broker.ErrNoRoute} {
			t.Run(fmt.Sprintf("%s/retain=%v", name, retain), func(t *testing.T) {
				h, held := startHeldMQTT(t)
				held.open()
				h.srv.SetBridgePublisher(failingBridge{err: bridgeErr})
				const level = ProtocolMQTT311
				pub, pubReader := h.open(t, level, "sync-pub", false)
				_, err := pub.Write(publishWire(t, level, &PublishPacket{Topic: "pipeline/sync", QoS: 1, PacketID: 9, Retain: retain, Payload: []byte{1}}))
				require.NoError(t, err)
				if name == "closes" {
					requireClosed(t, pubReader)
					return
				}
				require.Equal(t, uint16(9), readBarePubAck(t, pubReader))
				requirePing(t, level, pub, pubReader)
			})
		}
	}
}
