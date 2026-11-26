package protocol

import (
	"bufio"
	"testing"
)

func readerSize(c *Connection) int { return c.Reader.(*bufio.Reader).Size() }

// connectionBufferBytes is the fixed memory one connection reserves up front:
// the frame queue and ack queue are channels of pointers, the reader is a byte buffer.
func connectionBufferBytes(c *Connection) int {
	const ptr = 8
	return (cap(c.FrameQueue)+cap(c.AckQueue))*ptr + readerSize(c)
}

func TestConnectionBuffersFullSizeUpToThreshold(t *testing.T) {
	for _, live := range []int{0, 1, FullBufferConnections - 1} {
		c := NewConnectionScaled(nil, 0, live)
		if got := cap(c.FrameQueue); got != DefaultFrameQueueSlots {
			t.Errorf("live=%d frame queue cap = %d, want %d", live, got, DefaultFrameQueueSlots)
		}
		if got := cap(c.AckQueue); got != DefaultAckQueueSlots {
			t.Errorf("live=%d ack queue cap = %d, want %d", live, got, DefaultAckQueueSlots)
		}
		if got := readerSize(c); got != DefaultReadBufferSize {
			t.Errorf("live=%d read buffer = %d, want %d", live, got, DefaultReadBufferSize)
		}
	}
}

func TestConnectionBuffersCompactPastThreshold(t *testing.T) {
	for _, live := range []int{FullBufferConnections, FullBufferConnections + 1, 1000} {
		c := NewConnectionScaled(nil, 0, live)
		if got := cap(c.FrameQueue); got != CompactFrameQueueSlots {
			t.Errorf("live=%d frame queue cap = %d, want %d", live, got, CompactFrameQueueSlots)
		}
		if got := cap(c.AckQueue); got != CompactAckQueueSlots {
			t.Errorf("live=%d ack queue cap = %d, want %d", live, got, CompactAckQueueSlots)
		}
		if got := readerSize(c); got != CompactReadBufferSize {
			t.Errorf("live=%d read buffer = %d, want %d", live, got, CompactReadBufferSize)
		}
	}
}

// 1000 connections (the default MaxConnections) must reserve under a quarter of what
// 1000 full-size connections would.
func TestConnectionBuffersTotalIsBounded(t *testing.T) {
	total := 0
	for live := 0; live < 1000; live++ {
		total += connectionBufferBytes(NewConnectionScaled(nil, 0, live))
	}
	full := connectionBufferBytes(NewConnectionScaled(nil, 0, 0))
	if limit := 250 * full; total > limit {
		t.Fatalf("1000 connections reserve %d bytes, want at most %d (250 x one full-size)", total, limit)
	}
}

// A configured read buffer smaller than the compact one is honored, never enlarged.
func TestConnectionBuffersHonorSmallConfiguredReadBuffer(t *testing.T) {
	if got := readerSize(NewConnectionScaled(nil, 4096, 0)); got != 4096 {
		t.Fatalf("configured 4096 read buffer became %d", got)
	}
	if got := readerSize(NewConnectionScaled(nil, 4096, 5000)); got != 4096 {
		t.Fatalf("configured 4096 read buffer became %d under load", got)
	}
}

func TestNewConnectionWithReadBufferKeepsFullSize(t *testing.T) {
	c := NewConnectionWithReadBuffer(nil, 32*1024)
	if cap(c.FrameQueue) != DefaultFrameQueueSlots || cap(c.AckQueue) != DefaultAckQueueSlots || readerSize(c) != 32*1024 {
		t.Fatalf("frame %d ack %d read %d", cap(c.FrameQueue), cap(c.AckQueue), readerSize(c))
	}
}
