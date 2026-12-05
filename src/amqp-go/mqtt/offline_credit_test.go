package mqtt

import (
	"context"
	"encoding/binary"
	"sync"
	"testing"
	"time"

	"github.com/maxpert/amqp-go/internal/cluster"
	"github.com/maxpert/amqp-go/internal/clusterqueue"
	"github.com/maxpert/amqp-go/server"
	"github.com/stretchr/testify/require"
)

// sessionCommand is one claim or acknowledgement a queue session sent.
type sessionCommand struct {
	kind    clusterqueue.QueueCommandKind
	settles int
	// standing marks an acknowledgement that claims nothing.
	standing bool
}

// commandRecorder is a process-durability node that records, in order, the
// claims and acknowledgements its queue sessions send.
type commandRecorder struct {
	*cluster.Node
	mu       sync.Mutex
	commands []sessionCommand
}

func (n *commandRecorder) Submit(ctx context.Context, key string, wire []byte) ([]byte, error) {
	if command, err := clusterqueue.DecodeCommand(wire); err == nil {
		var recorded *sessionCommand
		switch command.Kind {
		case clusterqueue.ClaimBatch:
			recorded = &sessionCommand{kind: command.Kind}
		case clusterqueue.AckAndClaim:
			recorded = &sessionCommand{kind: command.Kind, settles: len(command.Attempts)}
		case clusterqueue.AckMessage:
			recorded = &sessionCommand{kind: command.Kind, settles: 1, standing: true}
		case clusterqueue.SettleBatch:
			if command.Settlement == clusterqueue.AckMessage {
				recorded = &sessionCommand{kind: command.Kind, settles: len(command.Attempts), standing: true}
			}
		}
		if recorded != nil {
			n.mu.Lock()
			n.commands = append(n.commands, *recorded)
			n.mu.Unlock()
		}
	}
	return n.Node.Submit(ctx, key, wire)
}

func (n *commandRecorder) mark() int {
	n.mu.Lock()
	defer n.mu.Unlock()
	return len(n.commands)
}

// since returns the commands recorded after mark.
func (n *commandRecorder) since(mark int) []sessionCommand {
	n.mu.Lock()
	defer n.mu.Unlock()
	return append([]sessionCommand(nil), n.commands[mark:]...)
}

func startRecordedClassicMQTT(t *testing.T) (*clusterMQTTHarness, *commandRecorder) {
	var recorder *commandRecorder
	h := startClusterMQTT(t, &cluster.Config{ProcessDurability: true}, func(node *cluster.Node) server.ClusterSubmitter {
		recorder = &commandRecorder{Node: node}
		return recorder
	})
	require.True(t, h.queue.broker.SettlesLikeClassicQueue())
	return h, recorder
}

// On a lone process-durability node a session queue settles like a RabbitMQ
// classic queue: a PUBACK returns its credit on receipt, so the replacement is
// claimed without first committing the settlement on its own (rca-large M-5).
// The settlement rides the replacement's claim, as a consumer's acks ride its
// next claim (AckAndClaim), so the replacement waits for its own claim's commit
// and nothing else. The credit is both the queue's window and, when the
// client's Receive Maximum is the binding limit, its Receive Maximum slot
// (MQTT 5 section 4.9).
func TestClassicSessionQueueReturnsCreditAtPubAck(t *testing.T) {
	t.Run("window", func(t *testing.T) { testClassicCreditAtPubAck(t, nil) })
	receiveMaximum := uint16(DefaultPrefetch)
	t.Run("receive_maximum", func(t *testing.T) { testClassicCreditAtPubAck(t, &receiveMaximum) })
}

func testClassicCreditAtPubAck(t *testing.T, receiveMaximum *uint16) {
	h, recorder := startRecordedClassicMQTT(t)

	const clientID, topic = "classic-credit", "classic/credit"
	expiry := uint32(60)
	sub, subReader := h.connect(t, clientID, &Properties{SessionExpiryInterval: &expiry, ReceiveMaximum: receiveMaximum})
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

	mark := recorder.mark()
	require.NoError(t, WritePacket(sub, &PubAckPacket{PacketID: first.PacketID}, ProtocolMQTT50))
	require.NoError(t, sub.SetReadDeadline(time.Now().Add(3*time.Second)))
	delivery, err := ReadPacket(subReader, ProtocolMQTT50, DefaultMaxPacketSize)
	require.NoError(t, err)
	require.Equal(t, []byte{byte(DefaultPrefetch + 1)}, delivery.(*PublishPacket).Payload)
	after := recorder.since(mark)
	require.NotEmpty(t, after)
	require.Equal(t, sessionCommand{kind: clusterqueue.AckAndClaim, settles: 1}, after[0],
		"the PUBACK's settlement must ride the replacement's claim: one commit, not a claim and a settlement")
	require.Eventually(t, func() bool {
		sess.inflightMu.Lock()
		defer sess.inflightMu.Unlock()
		return len(sess.offlineAcks) == 0 && len(sess.offlineDeliveries) == DefaultPrefetch
	}, 5*time.Second, time.Millisecond)
}

// A subscriber draining a backlog costs its session queue one commit per
// cycle: each claim carries the PUBACKs that arrived since the last one. Only
// PUBACKs that arrive once nothing is left to claim settle on their own, at
// most one window of them. Delivery stays FIFO and exactly once.
func TestClassicSessionQueueSettlesOnTheNextClaim(t *testing.T) {
	h, recorder := startRecordedClassicMQTT(t)

	const clientID, topic, backlog = "classic-fold", "classic/fold", 640
	expiry := uint32(60)
	sub, subReader := h.connect(t, clientID, &Properties{SessionExpiryInterval: &expiry})
	h.subscribe(t, sub, subReader, clientID, topic)
	pub, pubReader := h.dial(t, "classic-fold-publisher", 0)
	// The subscriber reads nothing until the backlog is queued: the first
	// window waits in its socket and the rest in the queue.
	for id := uint16(1); id <= backlog; id++ {
		payload := binary.BigEndian.AppendUint16(nil, id)
		require.NoError(t, WritePacket(pub, &PublishPacket{Topic: topic, QoS: 1, PacketID: id, Payload: payload}, ProtocolMQTT50))
		reply, err := ReadPacket(pubReader, ProtocolMQTT50, DefaultMaxPacketSize)
		require.NoError(t, err)
		require.Equal(t, ReasonSuccess, reply.(*PubAckPacket).ReasonCode)
	}
	mark := recorder.mark()
	require.NoError(t, sub.SetDeadline(time.Now().Add(20*time.Second)))
	for want := uint16(1); want <= backlog; want++ {
		packet, err := ReadPacket(subReader, ProtocolMQTT50, DefaultMaxPacketSize)
		require.NoError(t, err)
		publish := packet.(*PublishPacket)
		require.Equal(t, want, binary.BigEndian.Uint16(publish.Payload), "FIFO, once each")
		require.False(t, publish.Dup)
		require.NoError(t, WritePacket(sub, &PubAckPacket{PacketID: publish.PacketID}, ProtocolMQTT50))
	}
	sess := h.session(t, clientID)
	require.Eventually(t, func() bool {
		sess.inflightMu.Lock()
		defer sess.inflightMu.Unlock()
		return len(sess.offlineAcks) == 0 && len(sess.offlineDeliveries) == 0
	}, 5*time.Second, time.Millisecond)

	// Settlements before the last claim had a claim left to ride; those after
	// it are the tail, the PUBACKs of the last page.
	commands := recorder.since(mark)
	last := -1
	for i, command := range commands {
		if !command.standing {
			last = i
		}
	}
	var folded, early, tail, settled int
	for i, command := range commands {
		settled += command.settles
		switch {
		case command.kind == clusterqueue.AckAndClaim:
			folded++
		case command.standing && i < last:
			early++
		case command.standing:
			tail += command.settles
		}
	}
	require.Equal(t, backlog, settled, "every PUBACK settles once")
	require.Zero(t, early,
		"a PUBACK settled on its own commit while the queue still had messages: claim and settlement cost two commits per cycle")
	require.LessOrEqual(t, tail, DefaultPrefetch, "only the last page's PUBACKs settle on their own")
	require.Positive(t, folded, "PUBACKs ride the next claim")
}

// A PUBACK that arrives after the settlement worker last took its PUBACKs
// rides the next claim, however late the worker reaches the settlement it
// makes on its own, whenever a claim with room is coming: the queue has more
// ready, the worker claims next, or a claim is requested. Each case stands
// where a starved worker stands, holding deliveryMu, and hands it the PUBACK
// just before that settlement; then the worker takes its next step.
func TestClassicSessionQueueLeavesALatePubAckToTheNextClaim(t *testing.T) {
	cases := []struct {
		name string
		// claiming is what the worker passes: it claims next.
		claiming bool
		// requested marks a claim requested and not yet taken by the worker.
		requested bool
		// next is the worker's next step once it lets go of deliveryMu.
		next func(*testing.T, *Server, *clientSession)
	}{
		{name: "more_ready", next: func(_ *testing.T, s *Server, sess *clientSession) {
			s.scheduleOfflineWork(sess, offlineAckRequested) // the PUBACK's own wake
		}},
		{name: "claiming", claiming: true, next: func(t *testing.T, s *Server, sess *clientSession) {
			require.True(t, s.refillOffline(sess))
		}},
		{name: "claim_requested", requested: true, next: func(_ *testing.T, s *Server, sess *clientSession) {
			s.scheduleOfflineWork(sess, offlineClaimRequested)
		}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			h, recorder := startRecordedClassicMQTT(t)

			const clientID, topic = "classic-late", "classic/late"
			expiry := uint32(60)
			sub, subReader := h.connect(t, clientID, &Properties{SessionExpiryInterval: &expiry})
			h.subscribe(t, sub, subReader, clientID, topic)
			pub, pubReader := h.dial(t, "classic-late-publisher", 0)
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
				if first == nil {
					first = delivery.(*PublishPacket)
				}
			}
			sess := h.session(t, clientID)
			require.Eventually(t, func() bool {
				sess.deliveryMu.Lock()
				defer sess.deliveryMu.Unlock()
				return sess.offlineMore && sess.offlineWork.Load() == 0
			}, 5*time.Second, time.Millisecond, "the full window leaves the last message in the queue, and the worker is idle")

			mark := recorder.mark()
			sess.deliveryMu.Lock()
			if !tc.claiming && !tc.requested {
				require.True(t, sess.offlineMore)
			} else {
				// The worker's last page showed nothing more: the last
				// message was published after it.
				sess.offlineMore = false
			}
			if tc.requested {
				sess.offlineWork.Or(offlineClaimRequested)
			}
			queued := queueOfflineAck(sess, first.PacketID, true)
			settled, err := h.srv.flushOfflineAcksLocked(sess, tc.claiming)
			sess.deliveryMu.Unlock()
			require.True(t, queued)
			require.NoError(t, err)
			require.False(t, settled, "a PUBACK settled on its own commit while a claim could carry it")
			require.Empty(t, recorder.since(mark))

			tc.next(t, h.srv, sess)
			require.NoError(t, sub.SetReadDeadline(time.Now().Add(5*time.Second)))
			delivery, err := ReadPacket(subReader, ProtocolMQTT50, DefaultMaxPacketSize)
			require.NoError(t, err)
			require.Equal(t, []byte{byte(DefaultPrefetch + 1)}, delivery.(*PublishPacket).Payload)
			after := recorder.since(mark)
			require.NotEmpty(t, after)
			require.Equal(t, sessionCommand{kind: clusterqueue.AckAndClaim, settles: 1}, after[0],
				"the late PUBACK's settlement must ride the replacement's claim")
		})
	}
}
