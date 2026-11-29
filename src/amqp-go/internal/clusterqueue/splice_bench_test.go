package clusterqueue

import (
	"bytes"
	"testing"
)

// BenchmarkSplicedAppendBody reads the same 64 KiB cold body after a
// by-reference move that swapped its first 64 bytes for a 512 byte prefix.
func BenchmarkSplicedAppendBody(b *testing.B) {
	body := pattern(64<<10, 1)
	message, err := (journalBodyOrigin{source: &hotPayloadSource{Reader: bytes.NewReader(body)}}).message(1, body)
	if err != nil {
		b.Fatal(err)
	}
	moved := message.spliced(2, 64, pattern(512, 2), &machineState{})
	delivery := moved.delivery(2)
	dst := make([]byte, 0, moved.bodySize())
	b.SetBytes(int64(moved.bodySize()))
	b.ReportAllocs()
	for b.Loop() {
		if _, err := delivery.appendBody(dst[:0], nil); err != nil {
			b.Fatal(err)
		}
	}
}
