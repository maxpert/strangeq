package mqtt

import (
	"testing"

	"github.com/maxpert/amqp-go/broker"
	"github.com/stretchr/testify/require"
)

func TestClusterQueueStoreEnqueueFailsAfterQueueDeletion(t *testing.T) {
	const queue = "\x00mqtt.deleted-queue"
	store, _, _ := newClusterQueueStoreTestRig(t)
	require.NoError(t, store.EnsureQueue(t.Context(), queue, nil))
	require.NoError(t, store.DeleteQueue(t.Context(), queue))
	err := store.Enqueue(t.Context(), queue, OfflineMessage{Topic: "jobs", QoS: 1}, 0)
	require.ErrorIs(t, err, broker.ErrNoRoute)
}
