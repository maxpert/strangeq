package clusterqueue

import (
	"bytes"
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
