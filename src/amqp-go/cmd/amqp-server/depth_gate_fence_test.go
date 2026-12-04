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
//     arrives, so the consumer is granted a batch of acks to drain the queue,
//     which reopens the gate.
//
// The gate's stall window, after which a consumer that has not drained counts as
// stalled and its publishers run ungated, is set past the test: whether the
// consumer is live is fixed by the test, not by how the scheduler spaces acks.
// That a parked reader takes no liveness breakout, however long it is held, is
// server.TestClusterDepthGateParkTakesNoLivenessBreakout, on a fake clock.
const (
	depthFenceOverhead = 4096 // messages in flight past the mark: confirm window plus frame queue
	depthFencePrefetch = 100
	depthFenceRatio    = 10
)

func TestDepthGateFenceSmallBodies(t *testing.T) {
	const size, window = 1 << 10, 1000
	// The byte mark binds before the message mark: 8 MiB of records, each the
	// body and an envelope of under 64 bytes.
	const mark, bound = (8 << 20) / (size + 64), (8<<20)/size + depthFenceOverhead
	runDepthGateFence(t, size, window, mark, bound, bound+depthFencePrefetch)
}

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
	nodes[0].start(t)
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
	consumer := openClusterChannel(t, consumerConn)
	require.NoError(t, consumer.Qos(depthFencePrefetch, 0, false))
	deliveries, err := consumer.Consume(queue, "", false, false, false, false, nil)
	require.NoError(t, err)
	credit, drained := depthFenceConsume(t, deliveries, total, &consumed)

	// The producer publishes on its own goroutine, taking a slot of its window
	// per message, so a parked reader blocks its socket write and not the loop
	// below, which returns a slot per confirm.
	slots := make(chan struct{}, window)
	stop := make(chan struct{})
	defer close(stop)
	published := depthFenceProduce(producer, queue, size, total, slots, stop)

	confirmed, granted, parks := 0, 0, 0
	for confirmed < total {
		select {
		case err := <-published:
			require.NoError(t, err)
		case c := <-confirms:
			require.True(t, c.Ack, "publish %d nacked", c.DeliveryTag)
			<-slots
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

// depthFenceConsume acks only against the credit sent to it, records each
// message's sequence, and stops once it has every message. drained reports
// how it ended.
func depthFenceConsume(t *testing.T, deliveries <-chan amqp.Delivery, total int, consumed *atomic.Int64) (credit chan<- int, drained <-chan error) {
	grants := make(chan int, total)
	done := make(chan error, 1)
	seen := make([]bool, total)
	go func() {
		var err error
		for err == nil && consumed.Load() < int64(total) {
			for n := <-grants; n > 0 && err == nil; n-- {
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
		done <- err
	}()
	return grants, done
}

// depthFenceProduce publishes total messages of size bytes, each taking a
// slot first, until stop. It reports the first publish error, or nil.
func depthFenceProduce(producer *amqp.Channel, queue string, size, total int, slots chan<- struct{}, stop <-chan struct{}) <-chan error {
	published := make(chan error, 1)
	go func() {
		body := make([]byte, size)
		for seq := 0; seq < total; seq++ {
			select {
			case slots <- struct{}{}:
			case <-stop:
				published <- nil
				return
			}
			binary.BigEndian.PutUint64(body, uint64(seq))
			if err := producer.Publish("", queue, false, false, amqp.Publishing{DeliveryMode: amqp.Persistent, Body: body}); err != nil {
				published <- err
				return
			}
		}
		published <- nil
	}()
	return published
}
