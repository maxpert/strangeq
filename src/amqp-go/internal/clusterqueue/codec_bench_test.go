package clusterqueue_test

import (
	"bytes"
	"testing"

	"github.com/maxpert/amqp-go/internal/clusterqueue"
)

// These benchmarks use only exported API, so the base and every later head
// build this file unchanged. They measure the command codec: the encoder that
// builds a frame and DecodeCommand, which validates it.

const benchQueue = "io8-bench-queue"

var benchSink []byte

type codecRow struct {
	name   string
	encode func() ([]byte, error)
}

func attempts(n int) []clusterqueue.AttemptID {
	out := make([]clusterqueue.AttemptID, n)
	for i := range out {
		out[i] = clusterqueue.AttemptID(100 + i)
	}
	return out
}

func settle6() codecRow {
	command := clusterqueue.QueueCommand{
		Kind: clusterqueue.SettleBatch, Queue: benchQueue, Incarnation: 3, Session: 7,
		Owner: "consumer-17", Sequence: 4242, Settlement: clusterqueue.AckMessage, Attempts: attempts(6),
	}
	return codecRow{"Settle6", func() ([]byte, error) { return clusterqueue.EncodeCommand(command) }}
}

func ackClaim32() codecRow {
	command := clusterqueue.QueueCommand{
		Kind: clusterqueue.AckAndClaim, Queue: benchQueue, Incarnation: 3, Session: 7,
		Owner: "consumer-17", Sequence: 4243, Attempts: attempts(32),
		ClaimLimit: clusterqueue.MaxClaimBatchMessages, ClaimBytes: clusterqueue.MaxClaimBatchBytes,
	}
	return codecRow{"AckClaim32", func() ([]byte, error) { return clusterqueue.EncodeCommand(command) }}
}

func taggedPublishBatch() codecRow {
	records := []clusterqueue.PublishRecord{{Body: bytes.Repeat([]byte{0x5a}, 1<<10)}, {Body: bytes.Repeat([]byte{0xa5}, 1<<10)}}
	tag := clusterqueue.PublishTag{ID: clusterqueue.EnqueuerID{0x1122334455667788, 0x99aabbccddeeff00}, Seq: 5000, T: 1_764_000_000_000, P: 4998}
	return codecRow{"TaggedPublishBatch2x1KiB", func() ([]byte, error) {
		return clusterqueue.EncodeTaggedPublishBatchRecords(benchQueue, 3, records, tag)
	}}
}

func deadLetterUpdates32() codecRow {
	names := []string{"dlx-destination-a", "dlx-destination-b", "dlx-destination-c"}
	updates := make([]clusterqueue.DeadLetterUpdate, 32)
	for i := range updates {
		u := clusterqueue.DeadLetterUpdate{ID: uint64(9000 + i)}
		switch i % 4 {
		case 0:
			u.Plan = names
		case 1:
			u.Completed = names[0]
		case 2:
			u.Lend = names[1]
		default:
			u.Release = names[2]
		}
		updates[i] = u
	}
	return codecRow{"DLUpdates32", func() ([]byte, error) { return clusterqueue.EncodeDeadLetterUpdates(updates) }}
}

func benchEncode(b *testing.B, row codecRow) {
	b.Helper()
	if _, err := row.encode(); err != nil {
		b.Fatal(err)
	}
	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		wire, err := row.encode()
		if err != nil {
			b.Fatal(err)
		}
		benchSink = wire
	}
}

func benchDecode(b *testing.B, row codecRow) {
	b.Helper()
	wire, err := row.encode()
	if err != nil {
		b.Fatal(err)
	}
	if _, err := clusterqueue.DecodeCommand(wire); err != nil {
		b.Fatal(err)
	}
	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		command, err := clusterqueue.DecodeCommand(wire)
		if err != nil {
			b.Fatal(err)
		}
		benchSink = command.Body
	}
}

func BenchmarkIO8CodecEncodeTaggedPublishBatch2x1KiB(b *testing.B) {
	benchEncode(b, taggedPublishBatch())
}
func BenchmarkIO8CodecEncodeSettle6(b *testing.B)     { benchEncode(b, settle6()) }
func BenchmarkIO8CodecEncodeAckClaim32(b *testing.B)  { benchEncode(b, ackClaim32()) }
func BenchmarkIO8CodecEncodeDLUpdates32(b *testing.B) { benchEncode(b, deadLetterUpdates32()) }

func BenchmarkIO8CodecDecodeTaggedPublishBatch2x1KiB(b *testing.B) {
	benchDecode(b, taggedPublishBatch())
}
func BenchmarkIO8CodecDecodeSettle6(b *testing.B)     { benchDecode(b, settle6()) }
func BenchmarkIO8CodecDecodeAckClaim32(b *testing.B)  { benchDecode(b, ackClaim32()) }
func BenchmarkIO8CodecDecodeDLUpdates32(b *testing.B) { benchDecode(b, deadLetterUpdates32()) }

// The Meta rows are the bodyless commands alone, so the frame cost is almost
// all metadata codec. They are the rows where a metadata-only format change shows.
func BenchmarkIO8MetaEncodeSettle6(b *testing.B)    { benchEncode(b, settle6()) }
func BenchmarkIO8MetaEncodeAckClaim32(b *testing.B) { benchEncode(b, ackClaim32()) }
func BenchmarkIO8MetaDecodeSettle6(b *testing.B)    { benchDecode(b, settle6()) }
func BenchmarkIO8MetaDecodeAckClaim32(b *testing.B) { benchDecode(b, ackClaim32()) }
