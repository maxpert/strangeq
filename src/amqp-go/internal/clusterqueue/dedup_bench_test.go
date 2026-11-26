package clusterqueue

import (
	"fmt"
	"testing"
)

// encodeTaggedPublish tags command i with fresh sequences, as a channel does.
func encodeTaggedPublish(b *testing.B) func(*Machine, QueueID, []PublishRecord, int) []byte {
	return func(_ *Machine, incarnation QueueID, records []PublishRecord, i int) []byte {
		tag := PublishTag{ID: EnqueuerID{1, 2}, Seq: 1 + uint64(i)*uint64(len(records)), T: 1_700_000_000_000}
		var data []byte
		var err error
		if len(records) == 1 {
			data, err = EncodeTaggedPublishCommand(publishBenchQueue, incarnation, records[0], tag)
		} else {
			data, err = EncodeTaggedPublishBatchRecords(publishBenchQueue, incarnation, records, tag)
		}
		if err != nil {
			b.Fatal(err)
		}
		return data
	}
}

// BenchmarkPublishBatchApplyTagged is BenchmarkPublishBatchApply for a tagged command.
func BenchmarkPublishBatchApplyTagged(b *testing.B) {
	for _, shape := range publishBenchShapes {
		b.Run(fmt.Sprintf("%dx%dKiB", shape.messages, shape.size>>10), func(b *testing.B) {
			runPublishBench(b, shape.messages, shape.size, false, encodeTaggedPublish(b))
		})
	}
}

// BenchmarkTaggedPublishCommandPath compares tagged and untagged commands from
// encode through CRC ranges to apply in one binary. The gate is a difference of
// at most 400 ns per single-record command, at most 2% per message at 64, and
// equal allocations.
func BenchmarkTaggedPublishCommandPath(b *testing.B) {
	for _, shape := range publishBenchShapes {
		for _, variant := range []struct {
			name   string
			encode func(*testing.B) func(*Machine, QueueID, []PublishRecord, int) []byte
		}{{"untagged", encodeUntaggedPublish}, {"tagged", encodeTaggedPublish}} {
			b.Run(fmt.Sprintf("%dx%dKiB/%s", shape.messages, shape.size>>10, variant.name), func(b *testing.B) {
				runPublishBench(b, shape.messages, shape.size, true, variant.encode(b))
			})
		}
	}
}
