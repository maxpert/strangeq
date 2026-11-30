package mqtt

import (
	"context"
	"testing"
	"time"

	"github.com/maxpert/amqp-go/internal/cluster"
	"github.com/maxpert/amqp-go/internal/clusterraft"
	"github.com/maxpert/amqp-go/server"
	"github.com/stretchr/testify/require"
)

func TestClusterQueueStoreWaitReadyObservesAppliedQueueState(t *testing.T) {
	node, err := cluster.OpenLocal(cluster.Config{
		Directory: t.TempDir(), Shards: 1, ProcessDurability: true,
		NewMachine: func(uint64) clusterraft.Machine { return server.NewClusterHotPayloadMachine(nil) },
	})
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, node.Close()) })
	store := NewClusterQueueStore(server.NewClusterBroker(node))
	const queue = "\x00mqtt.ready-test"
	require.NoError(t, store.EnsureQueue(t.Context(), queue, nil))

	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- store.WaitReady(ctx, queue) }()
	require.NoError(t, store.Enqueue(t.Context(), queue, OfflineMessage{Topic: "jobs", Payload: []byte("ready"), QoS: 1}, 0))
	require.NoError(t, <-done)
}
