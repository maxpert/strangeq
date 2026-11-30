package main

import (
	"context"
	"os"
	"os/exec"
	"runtime"
	"sync/atomic"
	"testing"
	"time"

	"github.com/maxpert/amqp-go/config"
	"github.com/maxpert/amqp-go/interfaces"
	"github.com/maxpert/amqp-go/internal/clusterqueue"
	amqp "github.com/rabbitmq/amqp091-go"
	"github.com/stretchr/testify/require"
)

// Fence: an unthrottled confirmed producer against a rate-limited
// consumer on a 1-node process-durability broker must be paced to the
// consumer. Without the cluster depth gate the backlog and the Go heap grow for
// as long as the producer runs.
const (
	depthFenceDuration  = 5 * time.Second
	depthFenceOverhead  = 4096     // messages in flight past the mark: confirm window plus frame queue
	depthFenceHeapBound = 64 << 20 // in-use heap growth
)

func TestDepthGateFenceSmallBodies(t *testing.T) {
	if testing.Short() {
		t.Skip("measures heap growth under a sustained publish workload")
	}
	// HeapInuse is process-wide. Other integration tests grow the heap and
	// influence GC pacing, so measure the original bound in a fresh process.
	const isolated = "STRANGEQ_DEPTH_GATE_HEAP_TEST"
	if os.Getenv(isolated) != "1" {
		cmd := exec.CommandContext(t.Context(), os.Args[0], "-test.run=^TestDepthGateFenceSmallBodies$", "-test.v", "-test.timeout=2m")
		cmd.Env = append(os.Environ(), isolated+"=1")
		output, err := cmd.CombinedOutput()
		if err != nil {
			t.Fatalf("isolated heap measurement: %v\n%s", err, output)
		}
		t.Logf("%s", output)
		return
	}

	const rate = 5000
	stats := runDepthGateFence(t, 1<<10, rate, 1000)
	require.LessOrEqual(t, stats.maxReady, uint64(16384+depthFenceOverhead), "queue depth past the gate mark")
	require.LessOrEqual(t, stats.heapGrowth, uint64(depthFenceHeapBound), "Go heap in use growth")
	require.GreaterOrEqual(t, stats.consumed, int64(rate*depthFenceDuration/time.Second)*8/10, "the gate must not starve the consumer")
	require.LessOrEqual(t, stats.confirmed, stats.consumed+16384+depthFenceOverhead, "the producer is paced to the drain")
}

func TestDepthGateFence64KiBBodies(t *testing.T) {
	const rate, size, window = 1000, 64 << 10, 128
	stats := runDepthGateFence(t, size, rate, window)
	require.LessOrEqual(t, stats.maxReady*size, uint64(8<<20+2*window*size), "queued bytes past the byte mark")
	require.GreaterOrEqual(t, stats.consumed, int64(rate*depthFenceDuration/time.Second)*8/10, "the gate must not starve the consumer")
}

type depthFenceStats struct {
	maxReady   uint64
	heapGrowth uint64
	confirmed  int64
	consumed   int64
}

func runDepthGateFence(t *testing.T, size, rate, window int) depthFenceStats {
	t.Helper()
	if testing.Short() {
		t.Skip("runs a producer against a throttled consumer for 5 s")
	}
	const queue = "depth-fence"
	nodes := newTestCluster(t, 1, 1, 1)
	nodes[0].config.Cluster = config.ClusterConfig{Local: true, Shards: 1}
	nodes[0].config.Storage.Durability = interfaces.DurabilityProcess
	nodes[0].start(t, false)
	producerConn := waitQueue(t, &nodes[0], queue, false)
	consumerConn := nodes[0].dial(t)

	consumer := openClusterChannel(t, consumerConn)
	require.NoError(t, consumer.Qos(100, 0, false))
	deliveries, err := consumer.Consume(queue, "", false, false, false, false, nil)
	require.NoError(t, err)

	producer := openClusterChannel(t, producerConn)
	require.NoError(t, producer.Confirm(false))
	confirms := producer.NotifyPublish(make(chan amqp.Confirmation, 2*window))

	runtime.GC()
	var before runtime.MemStats
	runtime.ReadMemStats(&before)

	stop := make(chan struct{})
	var consumed, confirmed, published atomic.Int64
	done := make(chan struct{}, 3)
	go func() {
		defer func() { done <- struct{}{} }()
		// Pace in 10 ms slices: sleeping per message cannot hold 5k/s on a coarse timer.
		slice := rate / 100
		next := time.Now()
		for {
			for range slice {
				select {
				case d, ok := <-deliveries:
					if !ok {
						return
					}
					_ = d.Ack(false)
					consumed.Add(1)
				case <-stop:
					return
				}
			}
			next = next.Add(10 * time.Millisecond)
			select {
			case <-time.After(time.Until(next)):
			case <-stop:
				return
			}
		}
	}()
	go func() {
		defer func() { done <- struct{}{} }()
		for {
			select {
			case c := <-confirms:
				if c.Ack {
					confirmed.Add(1)
				}
			case <-stop:
				return
			}
		}
	}()
	go func() {
		defer func() { done <- struct{}{} }()
		body := make([]byte, size)
		for {
			select {
			case <-stop:
				return
			default:
			}
			if published.Load()-confirmed.Load() >= int64(window) {
				time.Sleep(50 * time.Microsecond)
				continue
			}
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			err := producer.PublishWithContext(ctx, "", queue, false, false, amqp.Publishing{DeliveryMode: amqp.Persistent, Body: body})
			cancel()
			if err != nil {
				return
			}
			published.Add(1)
		}
	}()

	describe, err := clusterqueue.EncodeCommand(clusterqueue.QueueCommand{Kind: clusterqueue.DescribeQueue, Queue: queue})
	require.NoError(t, err)
	var stats depthFenceStats
	var memory runtime.MemStats
	deadline := time.After(depthFenceDuration)
sampling:
	for {
		select {
		case <-deadline:
			break sampling
		case <-time.After(25 * time.Millisecond):
		}
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		raw, err := nodes[0].node.Submit(ctx, queue, describe)
		cancel()
		require.NoError(t, err)
		response, err := clusterqueue.DecodeResponse(raw)
		require.NoError(t, err)
		stats.maxReady = max(stats.maxReady, response.Queue.Ready)
		runtime.ReadMemStats(&memory)
		if memory.HeapInuse > before.HeapInuse {
			stats.heapGrowth = max(stats.heapGrowth, memory.HeapInuse-before.HeapInuse)
		}
	}
	close(stop)
	for range 3 {
		<-done
	}
	stats.confirmed, stats.consumed = confirmed.Load(), consumed.Load()
	t.Logf("size %d rate %d: max ready %d, heap growth %d MiB, confirmed %d, consumed %d",
		size, rate, stats.maxReady, stats.heapGrowth>>20, stats.confirmed, stats.consumed)
	return stats
}
