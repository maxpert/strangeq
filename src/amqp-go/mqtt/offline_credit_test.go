package mqtt

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/maxpert/amqp-go/internal/cluster"
	"github.com/maxpert/amqp-go/internal/clusterqueue"
	"github.com/maxpert/amqp-go/server"
	"github.com/stretchr/testify/require"
)

// settleGatedNode is a process-durability node whose acknowledgement
// commands wait for release; every other command passes through.
type settleGatedNode struct {
	*cluster.Node
	held    chan struct{}
	release chan struct{}
}

func (n *settleGatedNode) Submit(ctx context.Context, key string, wire []byte) ([]byte, error) {
	command, err := clusterqueue.DecodeCommand(wire)
	if err == nil && (command.Kind == clusterqueue.AckMessage ||
		command.Kind == clusterqueue.SettleBatch && command.Settlement == clusterqueue.AckMessage) {
		select {
		case n.held <- struct{}{}:
		default:
		}
		select {
		case <-n.release:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	return n.Node.Submit(ctx, key, wire)
}

// On a lone process-durability node a session queue settles like a RabbitMQ
// classic queue: a PUBACK returns its credit on receipt, and the next message
// is delivered while the settlement is still committing (rca-large M-5). The
// credit is both the queue's window and, when the client's Receive Maximum is
// the binding limit, its Receive Maximum slot (MQTT 5 section 4.9).
func TestClassicSessionQueueReturnsCreditAtPubAck(t *testing.T) {
	t.Run("window", func(t *testing.T) { testClassicCreditAtPubAck(t, nil) })
	receiveMaximum := uint16(DefaultPrefetch)
	t.Run("receive_maximum", func(t *testing.T) { testClassicCreditAtPubAck(t, &receiveMaximum) })
}

func testClassicCreditAtPubAck(t *testing.T, receiveMaximum *uint16) {
	var gate *settleGatedNode
	h := startClusterMQTT(t, cluster.Config{ProcessDurability: true}, func(node *cluster.Node) server.ClusterSubmitter {
		gate = &settleGatedNode{Node: node, held: make(chan struct{}, 1), release: make(chan struct{})}
		return gate
	})
	require.True(t, h.queue.broker.SettlesLikeClassicQueue())
	var releaseOnce sync.Once
	release := func() { releaseOnce.Do(func() { close(gate.release) }) }
	t.Cleanup(release)

	const clientID, topic = "classic-credit", "classic/credit"
	expiry := uint32(60)
	sub, subReader := h.connect(t, clientID, Properties{SessionExpiryInterval: &expiry, ReceiveMaximum: receiveMaximum})
	h.subscribe(t, sub, subReader, clientID, topic)
	pub, pubReader := h.dial(t, "classic-credit-publisher", 0)
	for id := uint16(1); id <= DefaultPrefetch+1; id++ {
		require.NoError(t, WritePacket(pub, &PublishPacket{Topic: topic, QoS: 1, PacketID: id, Payload: []byte{byte(id)}}, ProtocolMQTT50))
		reply, err := ReadPacket(pubReader, ProtocolMQTT50, DefaultMaxPacketSize)
		require.NoError(t, err)
		require.Equal(t, ReasonSuccess, reply.(*PubAckPacket).ReasonCode)
	}
	var first *PublishPacket
	for i := 1; i <= DefaultPrefetch; i++ {
		delivery, err := ReadPacket(subReader, ProtocolMQTT50, DefaultMaxPacketSize)
		require.NoError(t, err)
		publish := delivery.(*PublishPacket)
		require.Equal(t, []byte{byte(i)}, publish.Payload)
		if first == nil {
			first = publish
		}
	}
	sess := h.session(t, clientID)
	require.Eventually(t, func() bool {
		sess.inflightMu.Lock()
		defer sess.inflightMu.Unlock()
		return len(sess.offlineDeliveries) == DefaultPrefetch
	}, time.Second, time.Millisecond, "the window is full before the PUBACK")

	require.NoError(t, WritePacket(sub, &PubAckPacket{PacketID: first.PacketID}, ProtocolMQTT50))
	select {
	case <-gate.held:
	case <-time.After(5 * time.Second):
		t.Fatal("the PUBACK's settlement did not reach the journal")
	}
	require.NoError(t, sub.SetReadDeadline(time.Now().Add(3*time.Second)))
	delivery, err := ReadPacket(subReader, ProtocolMQTT50, DefaultMaxPacketSize)
	require.NoError(t, err, "the replacement must not wait for the settlement to commit")
	require.Equal(t, []byte{byte(DefaultPrefetch + 1)}, delivery.(*PublishPacket).Payload)
	release()
	require.Eventually(t, func() bool {
		sess.inflightMu.Lock()
		defer sess.inflightMu.Unlock()
		return len(sess.offlineAcks) == 0 && len(sess.offlineDeliveries) == DefaultPrefetch
	}, 5*time.Second, time.Millisecond)
}
