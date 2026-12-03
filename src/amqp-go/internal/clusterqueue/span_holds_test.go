package clusterqueue

import (
	"fmt"
	"io"
	"slices"
	"sync"

	"github.com/maxpert/amqp-go/internal/clusterproposal"
)

// retainHolds adapts a test journal's retain, which pins one span and returns a reader whose offset 0
// is the span start, to clusterproposal.SpanHolds. Every hold keeps its own release, and SpanReader
// reads at absolute offsets through the reader of a held span.
type retainHolds struct {
	retain func(start, end int64) (io.ReaderAt, func(), error)
	mu     sync.Mutex
	held   map[[2]int64][]retainedSpan
}

type retainedSpan struct {
	reader  io.ReaderAt
	release func()
}

func holdsFrom(retain func(start, end int64) (io.ReaderAt, func(), error)) *retainHolds {
	return &retainHolds{retain: retain}
}

func (h *retainHolds) RetainSpan(start, end int64, n uint32) error {
	taken := make([]retainedSpan, 0, n)
	for range n {
		reader, release, err := h.retain(start, end)
		if err != nil {
			for _, held := range taken {
				held.release()
			}
			return err
		}
		taken = append(taken, retainedSpan{reader: reader, release: release})
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.held == nil {
		h.held = make(map[[2]int64][]retainedSpan)
	}
	span := [2]int64{start, end}
	h.held[span] = append(h.held[span], taken...)
	return nil
}

// ReleaseSpans panics on a release of holds never taken, as the journal does.
func (h *retainHolds) ReleaseSpans(holds []clusterproposal.SpanHold) {
	for _, hold := range holds {
		span := [2]int64{hold.Start, hold.End}
		h.mu.Lock()
		held := h.held[span]
		if uint32(len(held)) < hold.N {
			h.mu.Unlock()
			panic(fmt.Sprintf("release of %d holds on span %v, which has %d", hold.N, span, len(held)))
		}
		keep := len(held) - int(hold.N)
		gone := slices.Clone(held[keep:])
		if keep == 0 {
			delete(h.held, span)
		} else {
			h.held[span] = held[:keep]
		}
		h.mu.Unlock()
		for _, released := range gone {
			released.release()
		}
	}
}

func (h *retainHolds) SpanReader() io.ReaderAt { return h }

// ReadAt reads at an absolute offset through a held span that starts at or before off.
func (h *retainHolds) ReadAt(p []byte, off int64) (int, error) {
	h.mu.Lock()
	var reader io.ReaderAt
	var start int64
	for span, held := range h.held {
		if len(held) != 0 && span[0] <= off && off < span[1] && held[0].reader != nil {
			reader, start = held[0].reader, span[0]
			break
		}
	}
	h.mu.Unlock()
	if reader == nil {
		return 0, fmt.Errorf("read at %d outside every held span", off)
	}
	return reader.ReadAt(p, off-start)
}

// nopSpanHolds holds every span without keeping anything.
type nopSpanHolds struct{}

func (nopSpanHolds) RetainSpan(int64, int64, uint32) error   { return nil }
func (nopSpanHolds) ReleaseSpans([]clusterproposal.SpanHold) {}
func (nopSpanHolds) SpanReader() io.ReaderAt                 { return nil }

// failHolds runs its func for every hold it is asked for and refuses the hold when it fails.
type failHolds func() error

func (f failHolds) RetainSpan(int64, int64, uint32) error { return f() }
func (failHolds) ReleaseSpans([]clusterproposal.SpanHold) {}
func (failHolds) SpanReader() io.ReaderAt                 { return nil }

// counterHolds counts the holds taken and given back.
type counterHolds struct{ retained, released *int }

func (c counterHolds) RetainSpan(_, _ int64, n uint32) error { *c.retained += int(n); return nil }
func (c counterHolds) ReleaseSpans(holds []clusterproposal.SpanHold) {
	for _, hold := range holds {
		*c.released += int(hold.N)
	}
}
func (counterHolds) SpanReader() io.ReaderAt { return nil }
