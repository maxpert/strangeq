package server

import (
	"fmt"
	"runtime"
	"testing"

	"github.com/maxpert/amqp-go/internal/cluster"
	"github.com/maxpert/amqp-go/internal/clusterqueue"
	"github.com/maxpert/amqp-go/internal/clusterraft"
	"github.com/maxpert/amqp-go/protocol"
)

// BenchmarkClusterProcessPublishClaim measures the heap one message costs on
// the production single-node shape (process durability, hot payload cache,
// owned publish commands): publish a batch, claim it, ack it. It reports bytes
// and allocations per message and GC cycles per second of this fixed load, the
// allocation budget the 64 KiB cells are scored on.
func BenchmarkClusterProcessPublishClaim(b *testing.B) {
	for _, shape := range []struct {
		bodyBytes, batch int
	}{{1 << 10, 16}, {64 << 10, 15}} {
		b.Run(fmt.Sprintf("%dKiB", shape.bodyBytes>>10), func(b *testing.B) {
			benchmarkClusterProcessPublishClaim(b, shape.bodyBytes, shape.batch)
		})
	}
}

func benchmarkClusterProcessPublishClaim(b *testing.B, bodyBytes, batch int) {
	const queue = "alloc.queue"
	hotPayloads := clusterqueue.NewShardedHotPayloadCache(clusterqueue.NodeHotPayloadBytes)
	node, err := cluster.OpenLocal(cluster.Config{
		Directory: b.TempDir(), Shards: 1, ProcessDurability: true,
		NewMachine: func(shard uint64) clusterraft.Machine {
			return NewClusterHotPayloadMachine(hotPayloads.ForShard(shard))
		},
	})
	if err != nil {
		b.Fatal(err)
	}
	b.Cleanup(func() {
		if err := node.Close(); err != nil {
			b.Error(err)
		}
	})
	if !node.SupportsOwnedPublishes() {
		b.Fatal("process node does not take owned publishes")
	}
	broker := NewClusterBroker(node)
	if _, err := broker.DeclareQueue(queue, true, false, false, nil); err != nil {
		b.Fatal(err)
	}
	ctx := b.Context()
	if _, _, err := broker.GetMessagesForGetWithIdentity(ctx, queue, batch, clusterqueue.MaxClaimBatchBytes); err != nil {
		b.Fatal(err)
	}
	messages := make([]*protocol.Message, batch)
	tags := make([]uint64, batch)
	var before, after runtime.MemStats

	b.SetBytes(int64(batch * bodyBytes))
	b.ReportAllocs()
	runtime.GC()
	runtime.ReadMemStats(&before)
	for b.Loop() {
		// A fresh body per message, as the frame reader hands one to every publish.
		for i := range messages {
			messages[i] = &protocol.Message{Body: make([]byte, bodyBytes), DeliveryMode: 2}
		}
		runLifecycleBenchmarkIteration(b, broker, ctx, queue, messages, tags)
	}
	runtime.ReadMemStats(&after)
	count := float64(b.N) * float64(batch)
	b.ReportMetric(float64(after.TotalAlloc-before.TotalAlloc)/count, "B/msg")
	b.ReportMetric(float64(after.Mallocs-before.Mallocs)/count, "allocs/msg")
	b.ReportMetric(float64(after.NumGC-before.NumGC)/b.Elapsed().Seconds(), "gc/s")
	b.ReportMetric(1000*float64(after.NumGC-before.NumGC)/count, "gc/kmsg")
	b.ReportMetric(count/b.Elapsed().Seconds(), "msg/s")
}
