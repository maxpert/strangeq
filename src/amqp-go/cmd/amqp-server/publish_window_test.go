package main

import (
	"context"
	"crypto/rand"
	"encoding/binary"
	"testing"
	"time"

	"github.com/maxpert/amqp-go/config"
	"github.com/maxpert/amqp-go/interfaces"
	"github.com/maxpert/amqp-go/internal/cluster"
	"github.com/maxpert/amqp-go/internal/clusterqueue"
	amqp "github.com/rabbitmq/amqp091-go"
	"github.com/stretchr/testify/require"
)

// The server's publish window finds these on the real node.
var (
	_ interface {
		SubmitOrdered(ctx context.Context, queue string, data []byte) (wait func(context.Context) ([]byte, error), err error)
	} = (*cluster.Node)(nil)
	_ interface{ MachineVersion() uint32 } = (*cluster.Node)(nil)
)

// A publish-only run of 20,000 confirmed 1 KiB messages through one connection
// opens the window (machine version 5) and batches the leader's journal: at most
// one sync per 32 messages (fence, relaxed from 1/64). Every message is
// confirmed, none is lost, and one consumer then sees them in publish order.
func TestPublishWindowOneNodeProcess(t *testing.T) {
	runPublishWindow(t, 1, interfaces.DurabilityProcess, false)
}

func TestPublishWindowThreeNodeStrictViaLeader(t *testing.T) {
	runPublishWindow(t, 3, interfaces.DurabilityBarrier, true)
}

func TestPublishWindowThreeNodeStrictViaFollower(t *testing.T) {
	runPublishWindow(t, 3, interfaces.DurabilityBarrier, false)
}

func runPublishWindow(t *testing.T, brokers int, durability string, viaLeader bool) {
	if testing.Short() {
		t.Skip("publishes 20,000 confirmed messages")
	}
	const queue = "publish-window"
	var nodes []testClusterBroker
	if brokers == 1 {
		nodes = newTestCluster(t, 1, 1, 1)
		nodes[0].config.Cluster = config.ClusterConfig{Local: true, Shards: 1}
		nodes[0].config.Storage.Durability = durability
		nodes[0].start(t, false)
	} else {
		nodes = newTestCluster(t, brokers, brokers, 1)
		for i := range nodes {
			nodes[i].config.Storage.Durability = durability
			_, err := openCluster(nodes[i].config, true)
			require.NoError(t, err)
		}
		for i := range nodes {
			nodes[i].start(t, false)
		}
	}
	producerConn := waitQueue(t, &nodes[0], queue, false)
	for i := range nodes {
		waitClusterBroker(t, &nodes[i])
	}
	leader := -1
	require.Eventually(t, func() bool {
		for i := range nodes {
			if st, _, ok := nodes[i].node.LocalQueueShardStatus(queue); ok && st.Leader != 0 && st.Leader == st.ID {
				leader = i
				return true
			}
		}
		return false
	}, 30*time.Second, 50*time.Millisecond)
	for i := range nodes {
		require.Eventually(t, func() bool { return nodes[i].node.MachineVersion() >= clusterqueue.MachineVersionPipelines },
			30*time.Second, 50*time.Millisecond, "node %d never reached machine version 5", i+1)
	}
	publisher := leader
	if !viaLeader {
		publisher = (leader + 1) % brokers
	}
	if publisher != 0 {
		producerConn = nodes[publisher].dial(t)
	}
	before := journalStats(t, &nodes[leader])

	ctx, cancel := context.WithTimeout(context.Background(), 120*time.Second)
	defer cancel()
	ch := openClusterChannel(t, producerConn)
	require.NoError(t, ch.Confirm(false))
	confirms := ch.NotifyPublish(make(chan amqp.Confirmation, budgetOutstanding))
	body := make([]byte, budgetBodyBytes)
	_, err := rand.Read(body)
	require.NoError(t, err)
	acked := make(chan int, 1)
	go func() {
		bad := 0
		for n := 0; n < budgetMessages; n++ {
			select {
			case c, ok := <-confirms:
				if !ok || !c.Ack {
					bad++
				}
			case <-ctx.Done():
				bad++
			}
		}
		acked <- bad
	}()
	for n := range budgetMessages {
		binary.BigEndian.PutUint64(body, uint64(n))
		require.NoError(t, ch.PublishWithContext(ctx, "", queue, false, false, amqp.Publishing{DeliveryMode: amqp.Persistent, Body: append([]byte(nil), body...)}))
	}
	require.Zero(t, <-acked, "every publish must be confirmed")
	after := journalStats(t, &nodes[leader])
	syncs := float64(after.Syncs-before.Syncs) / budgetMessages
	t.Logf("%d node(s), publisher on node %d, leader node %d: leader syncs/msg=%.5f (1/%.0f), frames %d, entries %d, records %d",
		brokers, publisher+1, leader+1, syncs, 1/max(syncs, 1e-9), after.Frames-before.Frames, after.Entries-before.Entries, after.Records-before.Records)
	require.LessOrEqual(t, syncs, 1.0/32, "leader syncs per message")
	if brokers > 1 {
		// Without the window every batch is its own entry in its own frame
		// (entries/frames = 0.99 at the parent commit); with it the leader's log
		// holds several in flight.
		require.Greater(t, float64(after.Entries-before.Entries), 1.1*float64(after.Frames-before.Frames), "the window keeps batches in flight")
	}

	consumer := openClusterChannel(t, nodes[publisher].dial(t))
	require.NoError(t, consumer.Qos(budgetPrefetch, 0, false))
	deliveries, err := consumer.Consume(queue, "", false, false, false, false, nil)
	require.NoError(t, err)
	for n := range budgetMessages {
		select {
		case d, ok := <-deliveries:
			require.True(t, ok, "delivery channel closed after %d messages", n)
			require.Len(t, d.Body, budgetBodyBytes)
			require.EqualValues(t, n, binary.BigEndian.Uint64(d.Body), "message %d arrived out of order or was lost", n)
			require.NoError(t, d.Ack(false))
		case <-ctx.Done():
			t.Fatalf("only %d of %d messages delivered", n, budgetMessages)
		}
	}
	waitClusterQueueDepth(t, &nodes[publisher], queue, 0, 0)
}
