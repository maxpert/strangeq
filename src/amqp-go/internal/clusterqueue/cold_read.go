package clusterqueue

import (
	"errors"
	"hash/crc32"
	"io"
	"sync"
)

const (
	maxColdRunBytes   = 256 << 10
	maxColdRunGap     = 16 << 10
	maxColdRunSlack   = 64 << 10
	maxColdRunBuffers = 16
)

// journalRangeSource is implemented by command sources whose node has one
// reader for the whole journal. JournalRangeReader must return a pointer: the
// planner compares readers with ==. ReadAt(p, base+x) on it equals the
// source's own ReadAt(p, x).
type journalRangeSource interface{ JournalRangeReader() io.ReaderAt }

type coldRead struct {
	at   int
	body *journalBody
}

// coldReadPlan collects the cold bodies of one claim reply, in claim order,
// until the whole frame is laid out.
type coldReadPlan struct {
	n     int
	reads [MaxClaimBatchMessages]coldRead
}

func (p *coldReadPlan) add(at int, body *journalBody) {
	p.reads[p.n] = coldRead{at: at, body: body}
	p.n++
}

func (r coldRead) read(frame []byte) error {
	return r.body.read(frame[r.at : r.at+r.body.size])
}

// journalRange reports where the body's bytes sit in its node's journal. A
// body without a span, without a range reader or with a spliced header is read
// through its own source.
func (b *journalBody) journalRange() (io.ReaderAt, int64, bool) {
	if b.splice != nil {
		return nil, 0, false
	}
	span, ok := b.source.(journalSpanSource)
	if !ok {
		return nil, 0, false
	}
	ranged, ok := b.source.(journalRangeSource)
	if !ok {
		return nil, 0, false
	}
	start, end, base := span.JournalSpan()
	reader := ranged.JournalRangeReader()
	if start >= end || reader == nil {
		return nil, 0, false
	}
	return reader, base + b.offset, true
}

// fill reads every planned body into its slot of frame. Neighbours in the
// journal share one read, and each body keeps its own checksum check.
func (p *coldReadPlan) fill(frame []byte) error {
	for i := 0; i < p.n; {
		reader, abs, ok := p.reads[i].body.journalRange()
		if !ok {
			if err := p.reads[i].read(frame); err != nil {
				return err
			}
			i++
			continue
		}
		end, slack, j := abs+int64(p.reads[i].body.size), int64(0), i+1
		for ; j < p.n; j++ {
			next := p.reads[j].body
			nextReader, nextAbs, ok := next.journalRange()
			if !ok || nextReader != reader || nextAbs < end {
				break
			}
			gap, nextEnd := nextAbs-end, nextAbs+int64(next.size)
			if gap > maxColdRunGap || slack+gap > maxColdRunSlack || nextEnd-abs > maxColdRunBytes {
				break
			}
			slack, end = slack+gap, nextEnd
		}
		if err := p.readRun(frame, p.reads[i:j], reader, abs, end); err != nil {
			return err
		}
		i = j
	}
	return nil
}

// readRun reads run, whose bodies all lie in [abs, end) of reader. Any
// failure of the shared read or of a body's checksum falls back to reading
// that body alone, so only a body's own error is returned.
func (p *coldReadPlan) readRun(frame []byte, run []coldRead, reader io.ReaderAt, abs, end int64) error {
	if len(run) > 1 {
		if scratch, ok := takeColdRunBuffer(); ok {
			defer putColdRunBuffer(scratch)
			scratch = scratch[:end-abs]
			if n, err := reader.ReadAt(scratch, abs); n == len(scratch) && (err == nil || errors.Is(err, io.EOF)) {
				return copyColdRun(frame, run, scratch, abs)
			}
		}
	}
	for _, r := range run {
		if err := r.read(frame); err != nil {
			return err
		}
	}
	return nil
}

func copyColdRun(frame []byte, run []coldRead, scratch []byte, abs int64) error {
	for _, r := range run {
		_, at, _ := r.body.journalRange()
		slot := frame[r.at : r.at+r.body.size]
		copy(slot, scratch[at-abs:])
		if crc32.Checksum(slot, journalBodyChecksum) != r.body.checksum {
			if err := r.body.read(slot); err != nil {
				return err
			}
		}
	}
	return nil
}

var coldRunBuffers struct {
	sync.Mutex
	free      [][]byte
	allocated int
}

// takeColdRunBuffer lends one of at most maxColdRunBuffers scratch buffers,
// allocated on first use. It reports false while all of them are lent.
func takeColdRunBuffer() ([]byte, bool) {
	pool := &coldRunBuffers
	pool.Lock()
	defer pool.Unlock()
	if n := len(pool.free); n > 0 {
		buffer := pool.free[n-1]
		pool.free = pool.free[:n-1]
		return buffer, true
	}
	if pool.allocated == maxColdRunBuffers {
		return nil, false
	}
	pool.allocated++
	return make([]byte, maxColdRunBytes), true
}

func putColdRunBuffer(buffer []byte) {
	pool := &coldRunBuffers
	pool.Lock()
	pool.free = append(pool.free, buffer[:cap(buffer)])
	pool.Unlock()
}

// readsJournal reports whether encoding the reply may read a journal body.
func (r QueueResponse) readsJournal() bool {
	if r.Result.Delivery.readsJournal() {
		return true
	}
	for _, delivery := range r.Deliveries {
		if delivery.readsJournal() {
			return true
		}
	}
	return false
}

func (d Delivery) readsJournal() bool { return d.cold != nil && d.Body == nil }
