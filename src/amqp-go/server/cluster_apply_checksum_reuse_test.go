package server

import (
	"context"
	"testing"
	"time"

	"github.com/maxpert/amqp-go/internal/cluster"
	"github.com/maxpert/amqp-go/internal/clusterqueue"
	"github.com/maxpert/amqp-go/internal/clusterraft"
	amqp "github.com/rabbitmq/amqp091-go"
	"github.com/stretchr/testify/require"
)

// checksumReuseNode is the production single-node shape, with its machine.
func checksumReuseNode(t *testing.T) (*amqp.Channel, *ClusterMachine) {
	t.Helper()
	var machine *ClusterMachine
	hotPayloads := clusterqueue.NewShardedHotPayloadCache(clusterqueue.NodeHotPayloadBytes)
	node, err := cluster.OpenLocal(cluster.Config{
		Directory: t.TempDir(), Shards: 1, ProcessDurability: true, HotPayloads: hotPayloads,
		NewMachine: func(shard uint64) clusterraft.Machine {
			machine = NewClusterHotPayloadMachine(hotPayloads.ForShard(shard))
			return machine
		},
	})
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, node.Close()) })
	connection, err := amqp.Dial(serveClusterNode(t, node))
	require.NoError(t, err)
	t.Cleanup(func() { _ = connection.Close() })
	ch, err := connection.Channel()
	require.NoError(t, err)
	_, err = ch.QueueDeclare("reuse", true, false, false, false, nil)
	require.NoError(t, err)
	require.NoError(t, ch.Confirm(false))
	return ch, machine
}

// publishConfirmed publishes bodies first..first+count-1 in one window and
// waits for every confirm.
func publishConfirmed(t *testing.T, ch *amqp.Channel, confirms <-chan amqp.Confirmation, first, count, size int) {
	t.Helper()
	for i := range count {
		require.NoError(t, ch.PublishWithContext(context.Background(), "", "reuse", false, false,
			amqp.Publishing{DeliveryMode: amqp.Persistent, Body: distinctBody(size, first+i)}))
	}
	for range count {
		select {
		case confirm := <-confirms:
			require.True(t, confirm.Ack)
		case <-time.After(10 * time.Second):
			t.Fatal("publish was not confirmed")
		}
	}
}

// getBody takes the queue head and requires it to be body index.
func getBody(t *testing.T, ch *amqp.Channel, index, size int) {
	t.Helper()
	delivery, ok, err := ch.Get("reuse", true)
	require.NoError(t, err, "message %d", index)
	require.True(t, ok, "message %d missing", index)
	require.Equal(t, distinctBody(size, index), delivery.Body, "message %d differs from what was published", index)
}

// On a lone process-durability node, apply stores each large body with the
// CRC32C the journal append computed over the bytes it wrote, and never
// checksums the body a second time. This holds on every platform: process
// recovery roots exist only on Linux, and without them the append takes the
// staging encoder, which must hand apply the same per-body checksums as the
// prepared encoder does.
func TestProcessNodeApplyReusesTheAppendBodyChecksum(t *testing.T) {
	const size = 64 << 10

	// One message per Raft entry.
	t.Run("window1", func(t *testing.T) {
		const messages = 64
		ch, machine := checksumReuseNode(t)
		confirms := ch.NotifyPublish(make(chan amqp.Confirmation, 1))
		for i := range messages {
			publishConfirmed(t, ch, confirms, i, 1, size)
		}
		stats := machine.QueueStats()
		require.EqualValues(t, messages, stats.BodyChecksumsReused, "every confirmed body reuses the append's checksum")
		require.Zero(t, stats.BodyChecksumsComputed, "apply never checksums a body again")
	})

	// Many messages per publish batch entry, published past the hot payload
	// cache so the oldest bodies are read back from the journal and verified
	// against the reused checksum. The cache budget is not assumed: rounds go
	// on until a head read comes from the journal. A checksum of any bytes but
	// the ones written fails that read.
	t.Run("batched_read_back", func(t *testing.T) {
		const round = 64
		ch, machine := checksumReuseNode(t)
		confirms := ch.NotifyPublish(make(chan amqp.Confirmation, round))
		// A full node refuses its newest bodies and keeps the queue head hot,
		// so publish twice the node budget before consuming: the bodies past
		// the budget are read back from the journal and checked against the
		// reused CRC32C, and getBody compares every byte.
		published := 0
		for published*size < 2*clusterqueue.NodeHotPayloadBytes {
			publishConfirmed(t, ch, confirms, published, round, size)
			published += round
		}
		for consumed := range published {
			getBody(t, ch, consumed, size)
		}
		stats := machine.QueueStats()
		require.Positive(t, stats.DeliveryCold.Bodies, "a body past the budget was read back from the journal")
		require.EqualValues(t, published, stats.BodyChecksumsReused, "every confirmed body reuses the append's checksum")
		require.Zero(t, stats.BodyChecksumsComputed, "apply never checksums a body again")
	})
}
