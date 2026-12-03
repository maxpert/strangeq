package main

import (
	"context"
	"encoding/binary"
	"sync/atomic"
	"testing"
	"time"

	"github.com/maxpert/amqp-go/config"
	"github.com/maxpert/amqp-go/interfaces"
	"github.com/maxpert/amqp-go/internal/clusterqueue"
	"github.com/maxpert/amqp-go/server"
	amqp "github.com/rabbitmq/amqp091-go"
	"github.com/stretchr/testify/require"
)

// Fence: a confirmed producer against a consumer that drains slower than it
// publishes, on a 1-node process-durability broker, must be paced by the
// cluster depth gate to the drain, and the consumer must receive every message
// exactly once. Every bound is a count fixed by the test; progress is driven by
// events, never by elapsed time:
//
//   - the consumer acks one message per depthFenceRatio confirms, so a producer
//     the gate does not hold outruns it by a fixed fraction of every confirm;
//   - while the gate holds the producer's reader parked at the mark, no confirm
//     arrives, so the consumer is granted a batch of acks to drain the queue.
//
// The gate's stall window, after which a consumer that has not drained counts as
// stalled and its publishers run ungated, is set past the test: whether the
// consumer is live is fixed by the test, not by how the scheduler spaces acks.
const (
	depthFencePrefetch = 100
	depthFenceRatio    = 10
)

func TestDepthGateFence64KiBBodies(t *testing.T) {
	const size, window = 64 << 10, 128
	// The byte mark: 8 MiB of 64 KiB bodies, plus two confirm windows of slack.
	const mark, bound = (8 << 20) / size, (8<<20 + 2*window*size) / size
	// A 64 KiB confirm bound also carries the consumer's prefetch of unacked messages.
	runDepthGateFence(t, size, window, mark, bound, bound+depthFencePrefetch)
}

// runDepthGateFence publishes confirmed messages of size bytes with at most
// window unconfirmed, enough that an ungated producer ends confirmBound past
// the consumer. Every confirm checks confirmed-consumed <= confirmBound; each
// time the producer is found parked at the mark the queue holds at most
// readyBound.
func runDepthGateFence(t *testing.T, size, window, mark, readyBound, confirmBound int) {
	t.Helper()
	total := (confirmBound+window)*depthFenceRatio/(depthFenceRatio-1) + window
	const queue = "depth-fence"
	nodes := newTestCluster(t, 1, 1, 1)
	nodes[0].config.Cluster = config.ClusterConfig{Local: true, Shards: 1}
	nodes[0].config.Storage.Durability = interfaces.DurabilityProcess
	nodes[0].start(t, false)
	nodes[0].broker.Broker.(*server.ClusterBroker).SetDepthStallWindow(time.Hour)
	producerConn := waitQueue(t, &nodes[0], queue, false)
	consumerConn := nodes[0].dial(t)

	producer := openClusterChannel(t, producerConn)
	require.NoError(t, producer.Confirm(false))
	confirms := producer.NotifyPublish(make(chan amqp.Confirmation, total))

	describe, err := clusterqueue.EncodeCommand(clusterqueue.QueueCommand{Kind: clusterqueue.DescribeQueue, Queue: queue})
	require.NoError(t, err)
	ready := func() uint64 {
		ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
		defer cancel()
		raw, err := nodes[0].node.Submit(ctx, queue, describe)
		require.NoError(t, err)
		response, err := clusterqueue.DecodeResponse(raw)
		require.NoError(t, err)
		return response.Queue.Ready
	}

	// The consumer acks only against credit the producer loop grants, records
	// each message's sequence, and stops once it has every message.
	var consumed atomic.Int64
	seen := make([]bool, total)
	credit := make(chan int, total)
	drained := make(chan error, 1)
	consumer := openClusterChannel(t, consumerConn)
	require.NoError(t, consumer.Qos(depthFencePrefetch, 0, false))
	deliveries, err := consumer.Consume(queue, "", false, false, false, false, nil)
	require.NoError(t, err)
	go func() {
		var err error
		for err == nil && consumed.Load() < int64(total) {
			for n := <-credit; n > 0 && err == nil; n-- {
				d, ok := <-deliveries
				if !ok {
					err = amqp.ErrClosed
					break
				}
				seq := binary.BigEndian.Uint64(d.Body)
				if seen[seq] {
					t.Errorf("message %d delivered twice", seq)
				}
				seen[seq] = true
				err = d.Ack(false)
				consumed.Add(1)
			}
		}
		drained <- err
	}()

	body := make([]byte, size)
	published, confirmed, granted, parks := 0, 0, 0, 0
	for confirmed < total {
		for published < total && published-confirmed < window {
			binary.BigEndian.PutUint64(body, uint64(published))
			ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
			err := producer.PublishWithContext(ctx, "", queue, false, false, amqp.Publishing{DeliveryMode: amqp.Persistent, Body: body})
			cancel()
			require.NoError(t, err)
			published++
		}
		select {
		case c := <-confirms:
			require.True(t, c.Ack, "publish %d nacked", c.DeliveryTag)
			confirmed++
			require.LessOrEqual(t, confirmed-int(consumed.Load()), confirmBound,
				"the producer ran past the depth gate: %d confirmed, %d consumed", confirmed, consumed.Load())
			if confirmed%depthFenceRatio == 0 {
				granted++
				credit <- 1
			}
		case <-time.After(time.Millisecond):
			// No confirm: if the gate holds the producer parked at the mark,
			// drain what the consumer has been granted nothing for.
			if _, _, current := nodes[0].broker.PublisherParkStats(); current == 0 {
				break
			}
			if depth := ready(); depth >= uint64(mark) {
				require.LessOrEqual(t, depth, uint64(readyBound), "queue depth past the gate mark")
				parks++
				n := confirmed - granted
				granted += n
				credit <- n
			}
		}
	}
	credit <- total - granted
	require.NoError(t, <-drained)
	require.Positive(t, parks, "the gate never parked the producer at the mark")
	require.Equal(t, int64(total), consumed.Load())
	require.Zero(t, ready(), "every confirmed message was consumed")
	t.Logf("size %d: %d confirmed, %d consumed exactly once, %d parks at the mark", size, confirmed, consumed.Load(), parks)
}
