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
		outbox:         newPublishOutbox(2),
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
	require.Equal(t, 2, sess.outbox.len())
	require.Equal(t, uint16(2), outboxNext(t, sess).PacketID)
	replay := outboxNext(t, sess)
	require.Equal(t, uint16(3), replay.PacketID)
	require.True(t, replay.Dup)
}
