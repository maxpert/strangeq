package mqtt

import (
	"testing"

	"github.com/maxpert/amqp-go/internal/clustermqtt"
	"github.com/stretchr/testify/require"
)

func TestQoSWindowRefillKeepsExistingWriterOrder(t *testing.T) {
	s := NewServer(Config{})
	sess := &clientSession{
		done:           make(chan struct{}),
		outbox:         make(chan *PublishPacket, 2),
		receiveMaximum: 2,
		qos2Sent:       map[uint16]struct{}{2: {}},
	}
	queued := &PublishPacket{QoS: 1, Topic: "shared/order", PacketID: 2}
	require.NoError(t, sess.enqueuePublish(queued))
	data, err := EncodePacket(&PublishPacket{QoS: 2, Topic: "shared/order", PacketID: 3}, ProtocolMQTT50)
	require.NoError(t, err)
	sess.pendingQoS2 = []pendingQoS2Delivery{{
		record: clustermqtt.QoS2OutgoingRecord{PacketID: 3, Stage: clustermqtt.QoS2OutgoingPublish, Publish: data},
		dup:    true,
	}}

	ok, _ := s.refillQoS2Window(sess, false)
	require.True(t, ok)
	require.Len(t, sess.outbox, 2)
	require.Equal(t, uint16(2), (<-sess.outbox).PacketID)
	replay := <-sess.outbox
	require.Equal(t, uint16(3), replay.PacketID)
	require.True(t, replay.Dup)
}
