package clusterqueue

import (
	"testing"

	"github.com/stretchr/testify/require"
)

// A dead-letter destination's reply carries its depth and consumer count only
// while it has consumers. The source's worker moves dead letters into such a
// queue by reference.
func TestDeadLetterDestinationReplyReportsConsumers(t *testing.T) {
	const queue = "live-dlq"
	m := &Machine{}
	info := apply(t, m, QueueCommand{Kind: DeclareQueue, Queue: queue, QueueSpec: QueueSpec{Durable: true}}).Queue
	send := func(batch bool) QueueResponse {
		t.Helper()
		record := PublishRecord{Body: []byte("dead letter")}
		var wire []byte
		var err error
		if batch {
			wire, err = EncodeDeadLetterPublishBatch(queue, info.Incarnation, []DeadLetterPublishRecord{{Record: record}, {Record: record}})
		} else {
			wire, err = EncodeDeadLetterPublish(queue, info.Incarnation, 0, record)
		}
		require.NoError(t, err)
		reply, err := DecodeResponse(m.Apply(wire))
		require.NoError(t, err)
		require.NoError(t, reply.Err())
		return reply
	}
	require.Equal(t, QueueInfo{}, send(false).Queue, "a queue without consumers reports nothing")
	require.Equal(t, QueueInfo{}, send(true).Queue)

	session := QueueCommand{Kind: OpenQueueSession, Queue: queue, Incarnation: info.Incarnation, Session: 1,
		Owner: "dlq-consumer", Prefetch: 1, Consumer: true, Deadline: 10}
	require.NoError(t, apply(t, m, session).Err())
	session.Kind, session.Sequence = ClaimMessage, 1
	require.NoError(t, apply(t, m, session).Err())

	require.Equal(t, QueueInfo{Ready: 3, Unacknowledged: 1, Consumers: 1}, send(false).Queue)
	require.Equal(t, QueueInfo{Ready: 5, Unacknowledged: 1, Consumers: 1}, send(true).Queue)

	release := QueueCommand{Kind: ReleaseQueueSession, Queue: queue, Incarnation: info.Incarnation, Session: 1, Owner: "dlq-consumer"}
	require.NoError(t, apply(t, m, release).Err())
	require.Equal(t, QueueInfo{}, send(false).Queue, "the last consumer left")
}
