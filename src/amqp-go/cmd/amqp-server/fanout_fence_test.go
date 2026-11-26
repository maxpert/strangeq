package main

import (
	"context"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/maxpert/amqp-go/config"
	"github.com/maxpert/amqp-go/interfaces"
	"github.com/maxpert/amqp-go/internal/cluster"
	"github.com/maxpert/amqp-go/internal/clusterproposal"
	"github.com/maxpert/amqp-go/internal/clusterqueue"
	"github.com/maxpert/amqp-go/server"
	amqp "github.com/rabbitmq/amqp091-go"
	"github.com/stretchr/testify/require"
)

// Fence: a 1-node process-durability fanout to four queues must
// publish each burst as one batch per target and read the route once per
// burst, however many messages the burst holds.
type fanoutCountingNode struct {
	*cluster.Node
	publishes, routeReads atomic.Int64
}

func (n *fanoutCountingNode) Submit(ctx context.Context, queue string, data []byte) ([]byte, error) {
	if command, err := clusterqueue.DecodeCommand(data); err == nil &&
		(command.Kind == clusterqueue.PublishBatch || command.Kind == clusterqueue.PublishMessage) {
		n.publishes.Add(1)
	}
	return n.Node.Submit(ctx, queue, data)
}

func (n *fanoutCountingNode) SubmitOwned(ctx context.Context, queue string, command *clusterproposal.Owned) ([]byte, error) {
	n.publishes.Add(1)
	return n.Node.SubmitOwned(ctx, queue, command)
}

func (n *fanoutCountingNode) Query(ctx context.Context, key string, data []byte) ([]byte, error) {
	if strings.HasPrefix(key, "\x00exchange:") {
		n.routeReads.Add(1)
	}
	return n.Node.Query(ctx, key, data)
}

func TestFanoutFenceFourQueues(t *testing.T) {
	if testing.Short() {
		t.Skip("publishes 10,000 confirmed messages through a 1-node cluster")
	}
	const (
		total  = 10000
		window = 1000
		bursts = (total + clusterqueue.MaxPublishBatchMessages - 1) / clusterqueue.MaxPublishBatchMessages
	)
	queues := []string{"fence-a", "fence-b", "fence-c", "fence-d"}
	nodes := newTestCluster(t, 1, 1, 1)
	cfg := nodes[0].config
	cfg.Cluster = config.ClusterConfig{Local: true, Shards: 1}
	cfg.Storage.Durability = interfaces.DurabilityProcess
	require.NoError(t, cfg.Validate())
	raft, err := openCluster(cfg, false)
	require.NoError(t, err)
	counting := &fanoutCountingNode{Node: raft}
	srv, err := server.NewServerBuilder().WithConfig(cfg).WithUnifiedBroker(server.NewClusterBroker(counting)).Build()
	require.NoError(t, err)
	exited := make(chan error, 1)
	go func() { exited <- srv.Start() }()
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 6*time.Second)
		defer cancel()
		_ = srv.Shutdown(ctx)
		_ = raft.Close()
	})
	require.Eventually(t, func() bool {
		select {
		case err := <-exited:
			t.Errorf("AMQP listener stopped early: %v", err)
		default:
		}
		return srv.IsListening()
	}, 4*time.Second, 10*time.Millisecond)

	broker := &testClusterBroker{config: cfg}
	conn := waitQueue(t, broker, queues[0], false)
	t.Cleanup(func() { _ = conn.Close() })
	ch := openClusterChannel(t, conn)
	require.NoError(t, ch.ExchangeDeclare("fence-fan", "fanout", true, false, false, false, nil))
	require.NoError(t, ch.QueueBind(queues[0], "", "fence-fan", false, nil))
	for _, queue := range queues[1:] {
		_, err := ch.QueueDeclare(queue, true, false, false, false, nil)
		require.NoError(t, err)
		require.NoError(t, ch.QueueBind(queue, "", "fence-fan", false, nil))
	}
	require.NoError(t, ch.Confirm(false))
	confirms := ch.NotifyPublish(make(chan amqp.Confirmation, 2*window))
	counting.publishes.Store(0)
	counting.routeReads.Store(0)

	body := make([]byte, 1<<10)
	var confirmed int
	for sent := 0; sent < total; sent++ {
		for sent-confirmed >= window {
			c := <-confirms
			require.True(t, c.Ack)
			confirmed++
		}
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		require.NoError(t, ch.PublishWithContext(ctx, "fence-fan", "", false, false, amqp.Publishing{DeliveryMode: amqp.Persistent, Body: body}))
		cancel()
	}
	for confirmed < total {
		select {
		case c := <-confirms:
			require.True(t, c.Ack)
			confirmed++
		case <-time.After(10 * time.Second):
			t.Fatalf("only %d of %d messages confirmed", confirmed, total)
		}
	}

	t.Logf("%d messages x %d queues: %d publish proposals, %d route reads", total, len(queues), counting.publishes.Load(), counting.routeReads.Load())
	for _, queue := range queues {
		inspected, err := ch.QueueDeclarePassive(queue, true, false, false, false, nil)
		require.NoError(t, err)
		require.Equal(t, total, inspected.Messages, queue)
	}
	require.LessOrEqual(t, counting.publishes.Load(), int64(bursts*len(queues)*5/4), "publish proposals")
	require.LessOrEqual(t, counting.routeReads.Load(), int64(bursts*5/4), "route reads")
}
