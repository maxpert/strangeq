package clusterqueue

import (
	"fmt"
	"testing"
)

const deadLetterBenchQueue = "/dead-letter-apply-bench"

// deadLetterBenchChunk is how many commands one timed round applies before the
// queue is purged outside the timer.
const deadLetterBenchChunk = 256

// BenchmarkDeadLetterCopyApply times applying an unkeyed cross-shard
// dead-letter copy (kind 21, and kind 22 at 32 records of 1 KiB). It only uses
// API that exists before copy keys, so the same file runs on the commit before.
func BenchmarkDeadLetterCopyApply(b *testing.B) {
	for _, messages := range []int{32, 1} {
		b.Run(fmt.Sprintf("%dx1KiB", messages), func(b *testing.B) {
			m := &Machine{}
			declare, err := EncodeCommand(QueueCommand{Kind: DeclareQueue, Queue: deadLetterBenchQueue, QueueSpec: QueueSpec{Durable: true}})
			if err != nil {
				b.Fatal(err)
			}
			reply, err := DecodeResponse(m.Apply(declare))
			if err != nil || reply.Err() != nil {
				b.Fatalf("declare: %v %v", err, reply.Err())
			}
			for version := uint8(1); version < 16; version++ {
				if upgrade, err := EncodeUpgradeMachine(version); err == nil {
					m.Apply(upgrade)
				}
			}
			incarnation := reply.Queue.Incarnation
			body := make([]byte, 1<<10)
			var command []byte
			if messages == 1 {
				command, err = EncodeDeadLetterPublish(deadLetterBenchQueue, incarnation, 0, PublishRecord{Body: body})
			} else {
				records := make([]DeadLetterPublishRecord, messages)
				for i := range records {
					records[i].Record.Body = body
				}
				command, err = EncodeDeadLetterPublishBatch(deadLetterBenchQueue, incarnation, records)
			}
			if err != nil {
				b.Fatal(err)
			}
			purge, err := EncodeCommand(QueueCommand{Kind: PurgeQueue, Queue: deadLetterBenchQueue, Incarnation: incarnation})
			if err != nil {
				b.Fatal(err)
			}
			b.SetBytes(int64(messages << 10))
			b.ReportAllocs()
			b.ResetTimer()
			for done := 0; done < b.N; {
				n := min(deadLetterBenchChunk, b.N-done)
				for range n {
					if _, err := m.ApplyCommitted(command, true); err != nil {
						b.Fatal(err)
					}
				}
				done += n
				b.StopTimer()
				if purged, err := DecodeResponse(m.Apply(purge)); err != nil || purged.Err() != nil || purged.Count != uint64(n*messages) {
					b.Fatalf("purge: %v %v, %d messages, want %d", err, purged.Err(), purged.Count, n*messages)
				}
				b.StartTimer()
			}
		})
	}
}
