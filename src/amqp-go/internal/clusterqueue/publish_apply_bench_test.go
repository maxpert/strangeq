package clusterqueue

import (
	"fmt"
	"testing"
)

const publishBenchQueue = "/publish-apply-bench"

// publishBenchChunk is how many commands one timed round applies before the
// queue is purged outside the timer.
const publishBenchChunk = 256

// publishBenchShapes are the command shapes the publish gate cares about: one
// full batch and one single record, 1 KiB each message.
var publishBenchShapes = []struct{ messages, size int }{{64, 1 << 10}, {1, 1 << 10}}

// publishBenchMachine is a machine at the newest version this tree accepts. It
// only uses API that exists on the commit before publish dedup, so the same
// file runs there.
func publishBenchMachine(b *testing.B) (*Machine, QueueID) {
	b.Helper()
	m := &Machine{}
	declare, err := EncodeCommand(QueueCommand{Kind: DeclareQueue, Queue: publishBenchQueue})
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
	return m, reply.Queue.Incarnation
}

// publishBenchPurge empties the queue and fails if it did not hold what the
// last round published, which would mean commands were refused.
func publishBenchPurge(b *testing.B, m *Machine, incarnation QueueID, want uint64) {
	b.Helper()
	purge, err := EncodeCommand(QueueCommand{Kind: PurgeQueue, Queue: publishBenchQueue, Incarnation: incarnation})
	if err != nil {
		b.Fatal(err)
	}
	reply, err := DecodeResponse(m.Apply(purge))
	if err != nil || reply.Err() != nil || reply.Count != want {
		b.Fatalf("purge: %v %v, %d messages, want %d", err, reply.Err(), reply.Count, want)
	}
}

func publishBenchRecords(messages, size int) []PublishRecord {
	body := make([]byte, size)
	for i := range body {
		body[i] = byte(i)
	}
	records := make([]PublishRecord, messages)
	for i := range records {
		records[i].Body = body
	}
	return records
}

// runPublishBench applies b.N publish commands. encode builds command i. With
// path set, encode and the journal's CRC range resolver run inside the timer,
// as they do on the publish path. Otherwise only ApplyCommitted is timed.
func runPublishBench(b *testing.B, messages, size int, path bool, encode func(m *Machine, incarnation QueueID, records []PublishRecord, i int) []byte) {
	m, incarnation := publishBenchMachine(b)
	records := publishBenchRecords(messages, size)
	commands := make([][]byte, publishBenchChunk)
	b.SetBytes(int64(messages * size))
	b.ReportAllocs()
	b.ResetTimer()
	for done := 0; done < b.N; {
		n := min(publishBenchChunk, b.N-done)
		if !path {
			b.StopTimer()
			for j := range n {
				commands[j] = encode(m, incarnation, records, done+j)
			}
			b.StartTimer()
		}
		for j := range n {
			data := commands[j]
			if path {
				data = encode(m, incarnation, records, done+j)
				m.JournalBodyCRCRanges(data)
			}
			reply, err := m.ApplyCommitted(data, true)
			if err != nil {
				b.Fatal(err)
			}
			if done == 0 && j == 0 {
				if response, err := DecodeResponse(reply); err != nil || response.Err() != nil {
					b.Fatalf("publish: %v %v", err, response.Err())
				}
			}
		}
		done += n
		b.StopTimer()
		publishBenchPurge(b, m, incarnation, uint64(n*messages))
		b.StartTimer()
	}
}

func encodeUntaggedPublish(b *testing.B) func(*Machine, QueueID, []PublishRecord, int) []byte {
	return func(_ *Machine, incarnation QueueID, records []PublishRecord, _ int) []byte {
		var data []byte
		var err error
		if len(records) == 1 {
			data, err = EncodePublishCommand(publishBenchQueue, incarnation, records[0])
		} else {
			data, err = EncodePublishBatchRecords(publishBenchQueue, incarnation, records)
		}
		if err != nil {
			b.Fatal(err)
		}
		return data
	}
}

// BenchmarkPublishBatchApply times applying an untagged publish command.
func BenchmarkPublishBatchApply(b *testing.B) {
	for _, shape := range publishBenchShapes {
		b.Run(fmt.Sprintf("%dx%dKiB", shape.messages, shape.size>>10), func(b *testing.B) {
			runPublishBench(b, shape.messages, shape.size, false, encodeUntaggedPublish(b))
		})
	}
}

// BenchmarkPublishCommandPath times an untagged command from the gateway's
// encode through the journal's CRC ranges to apply.
func BenchmarkPublishCommandPath(b *testing.B) {
	for _, shape := range publishBenchShapes {
		b.Run(fmt.Sprintf("%dx%dKiB", shape.messages, shape.size>>10), func(b *testing.B) {
			runPublishBench(b, shape.messages, shape.size, true, encodeUntaggedPublish(b))
		})
	}
}
