package clusterqueue

import (
	"bytes"
	"hash/crc32"
	"math/rand/v2"
	"testing"
)

// BenchmarkColdAppendBody is the plain cold read of a 64 KiB body: one ReadAt
// and one CRC. It uses only APIs that exist without move-by-reference.
func BenchmarkColdAppendBody(b *testing.B) {
	rng := rand.New(rand.NewPCG(1, 2))
	body := make([]byte, 64<<10)
	for i := range body {
		body[i] = byte(rng.Uint32())
	}
	message, err := (journalBodyOrigin{source: &hotPayloadSource{Reader: bytes.NewReader(body)}}).message(1, body)
	if err != nil {
		b.Fatal(err)
	}
	delivery := message.delivery(1)
	dst := make([]byte, 0, len(body))
	b.SetBytes(int64(len(body)))
	b.ReportAllocs()
	for b.Loop() {
		if _, err := delivery.appendBody(dst[:0], nil); err != nil {
			b.Fatal(err)
		}
	}
}

// BenchmarkApplyColdBody64KiB is apply's cold-body build for one 64 KiB body:
// with the checksum the journal append computed (reused) and without one
// (computed), which checksums the body again.
func BenchmarkApplyColdBody64KiB(b *testing.B) {
	rng := rand.New(rand.NewPCG(3, 4))
	body := make([]byte, 64<<10)
	for i := range body {
		body[i] = byte(rng.Uint32())
	}
	reader := bytes.NewReader(body)
	for _, reused := range []bool{true, false} {
		name := map[bool]string{true: "reused", false: "computed"}[reused]
		b.Run(name, func(b *testing.B) {
			source := &bodyCRCQueueSource{Reader: reader, body: body, cold: reader, sum: crc32.Checksum(body, journalBodyChecksum)}
			if !reused {
				source.body = bytes.Clone(body)
			}
			origin := journalBodyOrigin{source: source}
			b.SetBytes(int64(len(body)))
			b.ReportAllocs()
			for b.Loop() {
				if _, err := origin.message(1, body); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}
