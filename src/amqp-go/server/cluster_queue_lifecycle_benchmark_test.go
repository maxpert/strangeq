package server

import (
	"context"
	"fmt"
	"testing"

	"github.com/maxpert/amqp-go/internal/cluster"
	"github.com/maxpert/amqp-go/internal/clusterqueue"
	"github.com/maxpert/amqp-go/internal/clusterraft"
	"github.com/maxpert/amqp-go/protocol"
)

// BenchmarkClusterQueueBatchLifecycle measures the broker's queue command
// encoding, apply, and delivery bookkeeping. The memory case runs the real
// queue state machine directly. Both barrier cases use Raft and disk sync.
// The assignment case reads flights created by publish and settlement.
func BenchmarkClusterQueueBatchLifecycle(b *testing.B) {
	for _, mode := range []string{"memory", "barrier", "assignment-barrier"} {
		for _, size := range []int{1, 4, 16} {
			b.Run(fmt.Sprintf("%s/%dmsg", mode, size), func(b *testing.B) {
				benchmarkClusterQueueBatchLifecycle(b, mode, size)
			})
		}
	}
}

func benchmarkClusterQueueBatchLifecycle(b *testing.B, mode string, size int) {
	const queue = "benchmark.queue"
	const payloadBytes = 1024
	broker, node := newLifecycleBenchmarkBroker(b, mode)
	if _, err := broker.DeclareQueue(queue, true, false, false, nil); err != nil {
		b.Fatal(err)
	}
	ctx := b.Context()
	assignment := openLifecycleBenchmarkAssignment(b, broker, ctx, mode, queue, size)
	messages := make([]*protocol.Message, size)
	for i := range messages {
		messages[i] = &protocol.Message{Body: make([]byte, payloadBytes), DeliveryMode: 2, Mandatory: true}
	}
	tags := make([]uint64, size)
	var start clusterraft.JournalWriteStats
	if node != nil {
		var ok bool
		start, ok = node.JournalWriteStats()
		if !ok {
			b.Fatal("barrier benchmark requires a journal")
		}
	}

	b.SetBytes(int64(size * payloadBytes))
	b.ReportAllocs()
	for b.Loop() {
		runLifecycleBenchmarkIteration(b, broker, assignment, ctx, queue, messages, tags)
	}
	count := float64(b.N) * float64(size)
	b.ReportMetric(count/b.Elapsed().Seconds(), "msg/s")
	if node != nil {
		end, _ := node.JournalWriteStats()
		if end.Syncs == start.Syncs {
			b.Fatal("barrier benchmark did not observe any journal syncs")
		}
		b.ReportMetric(float64(end.Syncs-start.Syncs)/count, "syncs/msg")
		b.ReportMetric(float64(end.SyncNanos-start.SyncNanos)/count, "sync-ns/msg")
	}
}

func newLifecycleBenchmarkBroker(b *testing.B, mode string) (*ClusterBroker, *cluster.Node) {
	var node *cluster.Node
	broker := NewClusterBroker(&localClusterMachine{machine: *NewClusterMachine()})
	if mode != "memory" {
		var err error
		node, err = cluster.OpenLocal(cluster.Config{
			Directory: b.TempDir(), Shards: 1, ProcessDurability: false,
			ExperimentalAssignments: mode == "assignment-barrier",
			NewMachine: func(uint64) clusterraft.Machine {
				return NewClusterHotPayloadMachine(nil)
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
		broker = NewClusterBroker(node)
	}
	return broker, node
}

func openLifecycleBenchmarkAssignment(
	b *testing.B,
	broker *ClusterBroker,
	ctx context.Context,
	mode, queue string,
	size int,
) *ClusterQueueAssignment {
	// Establish the delivery lease outside the timer.
	if mode == "assignment-barrier" {
		assignment, err := broker.OpenQueueAssignment(ctx, queue, uint32(size))
		if err != nil {
			b.Fatal(err)
		}
		b.Cleanup(func() {
			cleanup, cancel := clusterContext()
			defer cancel()
			if err := assignment.Close(cleanup); err != nil {
				b.Error(err)
			}
		})
		return assignment
	}
	if _, _, err := broker.GetMessagesForGetWithIdentity(ctx, queue, size, clusterqueue.MaxClaimBatchBytes); err != nil {
		b.Fatal(err)
	}
	return nil
}

func runLifecycleBenchmarkIteration(
	b *testing.B,
	broker *ClusterBroker,
	assignment *ClusterQueueAssignment,
	ctx context.Context,
	queue string,
	messages []*protocol.Message,
	tags []uint64,
) {
	for _, err := range broker.PublishMessageBatch(queue, messages) {
		if err != nil {
			b.Fatal(err)
		}
	}
	var claimed []ClaimedGetMessage
	var ready uint32
	var err error
	if assignment != nil {
		claimed, err = assignment.Read(ctx, len(messages), clusterqueue.MaxClaimBatchBytes)
	} else {
		claimed, ready, err = broker.GetMessagesForGetWithIdentity(ctx, queue, len(messages), clusterqueue.MaxClaimBatchBytes)
	}
	if err != nil {
		b.Fatal(err)
	}
	if len(claimed) != len(messages) || ready != 0 {
		b.Fatalf("claimed %d messages with %d ready, want %d and 0", len(claimed), ready, len(messages))
	}
	for i, delivery := range claimed {
		tags[i] = delivery.Message.DeliveryTag
		delivery.Message.ReleaseBody()
	}
	if err := broker.AcknowledgeGetDeliveries(ctx, tags); err != nil {
		b.Fatal(err)
	}
}
