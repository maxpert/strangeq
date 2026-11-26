package main

import (
	"context"
	"encoding/binary"
	"os"
	"testing"
	"time"

	"github.com/maxpert/amqp-go/config"
	amqp "github.com/rabbitmq/amqp091-go"
	"github.com/stretchr/testify/require"
)

// Backlogs beyond 131072 messages or 48 MiB of bodies per shard
// must be accepted without nacks and survive a restart. STRANGEQ_LONG_PROOFS=1 runs the large sizes.
func backlogCount(short, full int) int {
	if os.Getenv("STRANGEQ_LONG_PROOFS") == "1" {
		return full
	}
	return short
}

func TestLocalClusterBacklog64KiBNoNack(t *testing.T) {
	testClusterBacklogNoNack(t, 1, 65536, backlogCount(2000, 8000))
}

func TestLocalClusterBacklog1KiBNoNack(t *testing.T) {
	testClusterBacklogNoNack(t, 1, 1024, backlogCount(200_000, 1_400_000))
}

func TestThreeNodeBacklog64KiBNoNack(t *testing.T) {
	testClusterBacklogNoNack(t, 3, 65536, backlogCount(2000, 4000))
}

func testClusterBacklogNoNack(t *testing.T, brokers, size, count int) {
	if testing.Short() {
		t.Skip("backlog test publishes hundreds of MiB")
	}
	const queue = "backlog"
	nodes := newTestCluster(t, brokers, brokers, 1)
	if brokers == 1 {
		nodes[0].config.Cluster = config.ClusterConfig{Local: true, Shards: 1}
	} else {
		for i := range nodes {
			_, err := openCluster(nodes[i].config, true)
			require.NoError(t, err)
		}
	}
	for i := range nodes {
		nodes[i].start(t, false)
	}
	publisher := openClusterChannel(t, waitQueue(t, &nodes[0], queue, false))
	acked, nacked := publishBacklog(t, publisher, queue, size, count)
	require.Zero(t, nacked, "publishes nacked beyond the old shard caps")
	require.Equal(t, count, acked)

	for i := range nodes {
		nodes[i].close(t)
	}
	for i := range nodes {
		nodes[i].start(t, false)
	}
	reader := openClusterChannel(t, waitQueue(t, &nodes[brokers-1], queue, true))
	drainBacklog(t, &nodes[brokers-1], reader, queue, size, count)
}

func publishBacklog(t *testing.T, ch *amqp.Channel, queue string, size, count int) (acked, nacked int) {
	t.Helper()
	require.NoError(t, ch.Confirm(false))
	confirms := ch.NotifyPublish(make(chan amqp.Confirmation, 1024))
	const window = 512
	body := make([]byte, size)
	ctx := context.Background()
	idle := time.NewTimer(time.Minute)
	defer idle.Stop()
	settle := func() {
		select {
		case c, ok := <-confirms:
			require.True(t, ok, "confirm channel closed after %d acks, %d nacks", acked, nacked)
			idle.Reset(time.Minute)
			if c.Ack {
				acked++
			} else {
				nacked++
			}
		case <-idle.C:
			t.Fatalf("no confirm for 1m after %d acks, %d nacks", acked, nacked)
		}
	}
	for seq := range count {
		for seq-(acked+nacked) >= window {
			settle()
		}
		backlogBody(body, uint64(seq))
		require.NoError(t, ch.PublishWithContext(ctx, "", queue, false, false, amqp.Publishing{
			DeliveryMode: amqp.Persistent, Body: body,
		}))
	}
	for acked+nacked < count {
		settle()
	}
	return acked, nacked
}

func drainBacklog(t *testing.T, broker *testClusterBroker, ch *amqp.Channel, queue string, size, count int) {
	t.Helper()
	require.NoError(t, ch.Qos(256, 0, false))
	deliveries, err := ch.Consume(queue, "", false, false, false, false, nil)
	require.NoError(t, err)
	seen := make([]bool, count)
	timeout := time.NewTimer(time.Minute)
	defer timeout.Stop()
	for got := 0; got < count; {
		select {
		case d, ok := <-deliveries:
			require.True(t, ok, "consumer closed after %d of %d", got, count)
			require.Len(t, d.Body, size)
			seq := binary.BigEndian.Uint64(d.Body)
			require.Less(t, seq, uint64(count))
			require.Equal(t, backlogBody(make([]byte, size), seq), d.Body, "body %d corrupted", seq)
			require.False(t, seen[seq], "duplicate message %d", seq)
			seen[seq] = true
			got++
			timeout.Reset(time.Minute)
			if got%128 == 0 || got == count {
				require.NoError(t, d.Ack(true))
			}
		case <-timeout.C:
			t.Fatalf("no delivery for 1m after %d of %d messages", got, count)
		}
	}
	waitClusterQueueDepth(t, broker, queue, 0, 0)
}

func backlogBody(dst []byte, seq uint64) []byte {
	for i := 0; i+8 <= len(dst); i += 8 {
		binary.BigEndian.PutUint64(dst[i:], seq^uint64(i)*0x9e3779b97f4a7c15)
	}
	return dst
}
