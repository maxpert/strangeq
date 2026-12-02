package protocol

import (
	"bufio"
	"bytes"
	"testing"
)

func readOne(t *testing.T, frameType byte, size int) *Frame {
	t.Helper()
	wire := AppendFrame(nil, frameType, 1, bytes.Repeat([]byte{0x5c}, size))
	f, err := ReadFrameOptimizedWithLimit(bufio.NewReader(bytes.NewReader(wire)), 0)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(f.Payload, bytes.Repeat([]byte{0x5c}, size)) {
		t.Fatalf("type %d size %d: payload differs from the wire", frameType, size)
	}
	return f
}

// Only large body frames take pooled payloads; every other frame keeps an
// exact allocation. A released body comes back from the next large body read.
func TestReadFrameOptimized_LargeBodyPayloadsComeFromThePool(t *testing.T) {
	const size = 44 << 10 // the 48 KiB class, unused by other tests in this package
	if f := readOne(t, FrameHeader, size); cap(f.Payload) != size {
		t.Fatalf("header frame: cap(payload) = %d, want %d: only body frames are pooled", cap(f.Payload), size)
	}
	if f := readOne(t, FrameBody, (32<<10)-1); cap(f.Payload) != (32<<10)-1 {
		t.Fatalf("small body frame: cap(payload) = %d, want an exact allocation", cap(f.Payload))
	}
	first := readOne(t, FrameBody, size)
	if cap(first.Payload) != 48<<10 {
		t.Fatalf("large body frame: cap(payload) = %d, want the 48 KiB granule class", cap(first.Payload))
	}
	ReleaseBody(first.Payload)
	second := readOne(t, FrameBody, size)
	if &second.Payload[0] != &first.Payload[0] {
		t.Fatal("a released body was not reused by the next body frame of its class")
	}
}
