package mqtt

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/maxpert/amqp-go/internal/cluster"
	"github.com/maxpert/amqp-go/internal/clusterqueue"
	"github.com/maxpert/amqp-go/internal/clusterraft"
	"github.com/maxpert/amqp-go/internal/stagetrace"
	"github.com/maxpert/amqp-go/protocol"
	"github.com/maxpert/amqp-go/server"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// traceEverything samples every publish from here to the end of the test.
func traceEverything(t *testing.T) {
	t.Helper()
	stagetrace.SetSampleEvery(1)
	stagetrace.Reset()
	t.Cleanup(func() {
		stagetrace.SetSampleEvery(0)
		stagetrace.Reset()
	})
}

func publishTraces(c *assert.CollectT) *stagetrace.Path {
	r := stagetrace.Snapshot()
	for i := range r.Paths {
		if r.Paths[i].Path == "publish" {
			return &r.Paths[i]
		}
	}
	assert.Fail(c, "no publish path")
	return nil
}

// requireTraceOutcome waits until every sampled publish trace was let go:
// recorded whole, or counted incomplete. Each is let go exactly once.
func requireTraceOutcome(t *testing.T, recorded, incomplete uint64) {
	t.Helper()
	require.EventuallyWithT(t, func(c *assert.CollectT) {
		publish := publishTraces(c)
		if publish == nil {
			return
		}
		assert.Equal(c, recorded, publish.Traces, "publish traces recorded")
		assert.Equal(c, incomplete, publish.Incomplete, "publish traces incomplete")
		assert.Zero(c, publish.OverReleased, "publish traces released past their last owner")
	}, 5*time.Second, 5*time.Millisecond)
}

// A durable QoS 1 publish on a cluster node is traced from the moment its
// PUBLISH is read off the socket to its PUBACK write: staged, proposed,
// through the node's raft and journal stages, replied, settled and
// acknowledged. MQTT has no body frame and no closed AMQP batch, so those two
// stages are never reached. Each publish waits for its PUBACK, so every
// submission is a lone message.
func TestBufferedQoS1StageTraceStampsPublishThroughPubAck(t *testing.T) {
	const messages = 8
	h := startClusterMQTT(t, &cluster.Config{}, func(node *cluster.Node) server.ClusterSubmitter { return node })
	const topic = "traced/publish"
	sub, subReader := h.dial(t, "trace-subscriber", 60)
	h.subscribe(t, sub, subReader, "trace-subscriber", topic)
	pub, pubReader := h.dial(t, "trace-publisher", 0)

	traceEverything(t)
	for i := range messages {
		id := uint16(i + 1) //nolint:gosec // i < messages
		require.NoError(t, WritePacket(pub, &PublishPacket{Topic: topic, QoS: 1, PacketID: id, Payload: []byte{byte(i)}}, ProtocolMQTT50))
		reply, err := ReadPacket(pubReader, ProtocolMQTT50, DefaultMaxPacketSize)
		require.NoError(t, err)
		require.Equal(t, id, reply.(*PubAckPacket).PacketID)
	}

	never := map[string]bool{"body": true, "closed": true}
	// The session releases a trace just after its PUBACK write returns, which
	// the client can see first.
	requireTraceOutcome(t, messages, 0)
	require.EventuallyWithT(t, func(c *assert.CollectT) {
		publish := publishTraces(c)
		if publish == nil {
			return
		}
		for _, g := range publish.Gaps {
			want := uint64(0)
			if never[g.To] {
				want = messages
			}
			assert.Equal(c, want, g.Missing, "traces that never reached %s", g.To)
		}
	}, 5*time.Second, 5*time.Millisecond)
}

// Both socket reads of a PUBLISH, the ingress goroutine's and the connection
// goroutine's buffered one, take the clock the publish's trace starts from.
func TestPublishReadsCarryTheirSocketReadClock(t *testing.T) {
	wire, err := EncodePacket(&PublishPacket{Topic: "clock", QoS: 1, PacketID: 1, Payload: []byte{1}}, ProtocolMQTT50)
	require.NoError(t, err)
	session := func() *clientSession {
		return &clientSession{
			reader:        bufio.NewReader(bytes.NewReader(bytes.Repeat(wire, 2))),
			protocolLevel: ProtocolMQTT50,
			done:          make(chan struct{}),
		}
	}
	s := NewServer(Config{})

	sess := session()
	_, readAt, err := s.readIngressPacket(sess)
	require.NoError(t, err)
	require.Zero(t, readAt, "tracing off: no clock")
	traceEverything(t)
	_, readAt, err = s.readIngressPacket(sess)
	require.NoError(t, err)
	require.NotZero(t, readAt, "direct read")

	sess = session()
	_, _ = sess.reader.Peek(1)
	result, buffered := s.readBufferedQoS1(sess, len(wire))
	require.True(t, buffered)
	require.NoError(t, result.err)
	require.NotZero(t, result.readAt, "buffered read")

	defer close(sess.done)
	s.startIngressReader(sess)
	require.True(t, requestIngress(sess, mqttIngressRequest{}))
	result = receiveIngress(sess)
	require.NoError(t, result.err)
	require.NotZero(t, result.readAt, "ingress goroutine read")
}

// A per-queue batch of several publishes carries its first traced publish's
// trace through the cluster stages, as AMQP's closeTrace does; the batch's
// other traces miss them and are counted incomplete.
func TestClusterQueueBatchCarriesItsFirstTrace(t *testing.T) {
	const queue = "\x00mqtt.publish-traced-batch"
	node, err := cluster.OpenLocal(cluster.Config{
		Directory: t.TempDir(), Shards: 1,
		NewMachine: func(uint64) clusterraft.Machine { return server.NewClusterHotPayloadMachine(nil) },
	})
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, node.Close()) })
	submitter := &gatedQueuePublishSubmitter{
		node: node, started: make(chan struct{}, 1), release: make(chan struct{}), holdSingles: true,
	}
	store := NewClusterQueueStore(server.NewClusterBroker(submitter))
	require.NoError(t, store.EnsureQueue(t.Context(), queue, nil))
	traceEverything(t)

	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	var traces []*stagetrace.Trace
	submit := func(body string) <-chan error {
		trace := stagetrace.NewPublish(stagetrace.Clock())
		require.NotNil(t, trace)
		traces = append(traces, trace)
		result, err := store.submitPublish(ctx, queue, &protocol.Message{Body: []byte(body), Mandatory: true}, trace, nil, nil)
		require.NoError(t, err)
		return result
	}
	started := func() {
		t.Helper()
		select {
		case <-submitter.started:
		case <-ctx.Done():
			t.Fatal("publish submission did not start")
		}
	}
	release := func() {
		t.Helper()
		select {
		case submitter.release <- struct{}{}:
		case <-ctx.Done():
			t.Fatal("publish submission was not waiting")
		}
	}

	first := submit("first")
	started()
	second, third := submit("second"), submit("third")
	release()
	started()
	release()
	for _, result := range []<-chan error{first, second, third} {
		require.NoError(t, <-result)
	}
	require.EqualValues(t, 1, submitter.batches.Load())
	for _, trace := range traces { // as the session does once each PUBACK is written
		trace.Mark(stagetrace.Confirmed)
		trace.Release()
	}
	requireTraceOutcome(t, 2, 1)
}

// Every sampled publish's trace is let go exactly once on the paths that do
// not write its PUBACK: refused, failed, or cut off by the connection closing.
// A publish whose PUBACK was written before the failure is recorded.
func TestQoS1StageTraceAccountsForEveryAbandonedPublish(t *testing.T) {
	const topic = "allow/topic"
	publish := func(t *testing.T, level byte, conn interface{ Write([]byte) (int, error) }, topic string, id uint16) {
		t.Helper()
		_, err := conn.Write(publishWire(t, level, &PublishPacket{Topic: topic, QoS: 1, PacketID: id, Payload: []byte{byte(id)}}))
		require.NoError(t, err)
	}

	t.Run("mqtt5 refused publish in a window", func(t *testing.T) {
		const level = ProtocolMQTT50
		h, held := startHeldMQTT(t, func(c *Config) { c.Authenticator = publishDenier{} })
		sub, subReader := h.open(t, level, "trace-denied-sub", true)
		queue := h.subscribeAt(t, level, sub, subReader, "trace-denied-sub", "#")
		pub, pubReader := h.open(t, level, "trace-denied-pub", false)
		traceEverything(t)
		publish(t, level, pub, topic, 1)
		held.awaitHeld(t)
		publish(t, level, pub, "deny/topic", 2)
		publish(t, level, pub, topic, 3)
		require.Eventually(t, func() bool { return h.pending(queue) == 2 }, 5*time.Second, time.Millisecond)
		held.open()
		for _, id := range []uint16{1, 2, 3} {
			reply, err := ReadPacket(pubReader, level, DefaultMaxPacketSize)
			require.NoError(t, err)
			require.Equal(t, id, reply.(*PubAckPacket).PacketID)
		}
		requireTraceOutcome(t, 2, 1)
	})

	t.Run("mqtt311 refused publish closes the connection", func(t *testing.T) {
		const level = ProtocolMQTT311
		h, held := startHeldMQTT(t, func(c *Config) { c.Authenticator = publishDenier{} })
		sub, subReader := h.open(t, level, "trace-closed-sub", true)
		h.subscribeAt(t, level, sub, subReader, "trace-closed-sub", "#")
		pub, pubReader := h.open(t, level, "trace-closed-pub", false)
		traceEverything(t)
		publish(t, level, pub, topic, 1)
		held.awaitHeld(t)
		publish(t, level, pub, "deny/topic", 2)
		held.open()
		require.Equal(t, uint16(1), readBarePubAck(t, pubReader))
		requireClosed(t, pubReader)
		requireTraceOutcome(t, 1, 1)
	})

	t.Run("mqtt311 queue failure writes the PUBACKs already earned", func(t *testing.T) {
		const level = ProtocolMQTT311
		h, held := startHeldMQTT(t)
		var submissions atomic.Int32
		held.fail = func(string, clusterqueue.QueueCommandKind) error {
			if submissions.Add(1) == 2 {
				return errors.New("queue refused the publish")
			}
			return nil
		}
		sub, subReader := h.open(t, level, "trace-failed-sub", true)
		queue := h.subscribeAt(t, level, sub, subReader, "trace-failed-sub", "#")
		pub, pubReader := h.open(t, level, "trace-failed-pub", false)
		traceEverything(t)
		publish(t, level, pub, topic, 1)
		held.awaitHeld(t)
		publish(t, level, pub, topic, 2)
		require.Eventually(t, func() bool { return h.pending(queue) == 2 }, 5*time.Second, time.Millisecond)
		held.open()
		require.Equal(t, uint16(1), readBarePubAck(t, pubReader))
		requireClosed(t, pubReader)
		requireTraceOutcome(t, 1, 1)
	})

	t.Run("connection closed while the publish commits", func(t *testing.T) {
		const level = ProtocolMQTT50
		h, held := startHeldMQTT(t)
		sub, subReader := h.open(t, level, "trace-gone-sub", true)
		queue := h.subscribeAt(t, level, sub, subReader, "trace-gone-sub", "#")
		pub, _ := h.open(t, level, "trace-gone-pub", false)
		traceEverything(t)
		publish(t, level, pub, topic, 1)
		held.awaitHeld(t)
		require.NoError(t, pub.Close())
		require.Eventually(t, func() bool {
			h.srv.clientsMu.RLock()
			defer h.srv.clientsMu.RUnlock()
			return h.srv.clients["trace-gone-pub"] == nil
		}, 5*time.Second, time.Millisecond, "the session ended before its publish committed")
		held.open()
		// The queue settles after the cluster let the trace go, so once it
		// is idle no owner is left to record the trace a second time.
		require.Eventually(t, func() bool { return h.pending(queue) == 0 }, 5*time.Second, time.Millisecond)
		requireTraceOutcome(t, 0, 1)
	})
}
