package clusterqueue

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestPublishRepliesCarryQueueDepth(t *testing.T) {
	m := &Machine{}
	declared := apply(t, m, QueueCommand{Kind: DeclareQueue, Queue: queueName})
	require.NoError(t, declared.Err())

	lone := apply(t, m, QueueCommand{Kind: PublishMessage, Queue: queueName, Body: []byte("0")})
	require.NoError(t, lone.Err())
	require.Equal(t, QueueInfo{}, lone.Queue, "a queue with no backlog adds nothing to the reply")
	require.NoError(t, apply(t, m, QueueCommand{Kind: PurgeQueue, Queue: queueName, Incarnation: declared.Queue.Incarnation}).Err())

	batch := applyPublishBatchWire(t, m, QueueCommand{Kind: publishBatchWireKind, Queue: queueName},
		publishBatchWireBody([]byte("a"), []byte("b"), []byte("c")))
	require.NoError(t, batch.Err())
	require.EqualValues(t, 3, batch.Count)
	require.EqualValues(t, 3, batch.Queue.Ready)
	require.Zero(t, batch.Queue.Consumers)

	session := QueueCommand{Kind: OpenQueueSession, Queue: queueName, Incarnation: declared.Queue.Incarnation,
		Session: 1, Owner: "reader", Prefetch: 1, Consumer: true, Deadline: 10}
	require.NoError(t, apply(t, m, session).Err())

	single := apply(t, m, QueueCommand{Kind: PublishMessage, Queue: queueName, Body: []byte("d")})
	require.NoError(t, single.Err())
	require.EqualValues(t, 4, single.Queue.Ready)
	require.EqualValues(t, 1, single.Queue.Consumers)

	batch = applyPublishBatchWire(t, m, QueueCommand{Kind: publishBatchWireKind, Queue: queueName},
		publishBatchWireBody([]byte("e"), []byte("f")))
	require.NoError(t, batch.Err())
	require.EqualValues(t, 2, batch.Count)
	require.EqualValues(t, 6, batch.Queue.Ready)
	require.EqualValues(t, 1, batch.Queue.Consumers)
}
