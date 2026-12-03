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

// coldRead is one range of a claim reply: a body's own journal range, or the dictionary header
// that precedes it. at is where the range lands in the frame.
type coldRead struct {
	at   int
	body *journalBody
	head bool
}

// coldHead is a dictionary header already planned: later slots that use it copy from at.
type coldHead struct {
	head *journalHead
	at   int
}

type coldHeadCopy struct{ from, to, n int }

// coldReadPlan collects the cold bodies of one claim reply, in claim order,
// until the whole frame is laid out. A headed body takes two reads, its header
// and its stored bytes, and a header shared by several bodies is read once.
type coldReadPlan struct {
	n     int
	reads [2 * MaxClaimBatchMessages]coldRead
	heads [MaxClaimBatchMessages]coldHead
	nh    int
	// copies are the later slots of a shared header, filled after the reads.
	copies [MaxClaimBatchMessages]coldHeadCopy
	nc     int
	err    error
	// st counts the plan's bodies as they are laid out and read. It may be nil.
	st *readStats
}

var errColdPlanFull = errors.New("cold read plan is full")

// add plans body, whose whole envelope lands at frame[at:at+body.size].
func (p *coldReadPlan) add(at int, body *journalBody) {
	if head := body.head; head != nil {
		p.addHead(at, body, head)
		at += int(head.size)
	}
	p.addRead(coldRead{at: at, body: body})
}

func (p *coldReadPlan) addHead(at int, body *journalBody, head *journalHead) {
	for _, planned := range p.heads[:p.nh] {
		if planned.head == head {
			if p.nc == len(p.copies) {
				p.err = errColdPlanFull
				return
			}
			p.copies[p.nc] = coldHeadCopy{from: planned.at, to: at, n: int(head.size)}
			p.nc++
			return
		}
	}
	if p.nh == len(p.heads) {
		p.err = errColdPlanFull
		return
	}
	p.heads[p.nh] = coldHead{head: head, at: at}
	p.nh++
	p.addRead(coldRead{at: at, body: body, head: true})
}

func (p *coldReadPlan) addRead(r coldRead) {
	if p.n == len(p.reads) {
		p.err = errColdPlanFull
		return
	}
	p.reads[p.n] = r
	p.n++
}

// countCold counts the bodies of reads. A header read is part of its body's size.
func (p *coldReadPlan) countCold(reads []coldRead) {
	for _, r := range reads {
		if !r.head {
			p.st.coldRead(r.body.size)
		}
	}
}

func (r coldRead) length() int {
	if r.head {
		return int(r.body.head.size)
	}
	return r.body.stored()
}

func (r coldRead) crc() uint32 {
	if r.head {
		return r.body.head.crc
	}
	return r.body.checksum
}

// read reads only this range into its slot of frame.
func (r coldRead) read(frame []byte) error {
	slot := frame[r.at : r.at+r.length()]
	switch {
	case r.head:
		return r.body.head.read(slot)
	case r.body.head != nil:
		return r.body.readStored(slot)
	}
	return r.body.read(slot)
}

func (r coldRead) journalRange() (io.ReaderAt, int64, bool) {
	if r.head {
		return journalRangeOf(r.body.head.reader, r.body.head.offset)
	}
	return r.body.journalRange()
}

// journalRange reports where the body's bytes sit in its node's journal. A
// body without a span, without a range reader or with a spliced header is read
// through its own source.
func (b *journalBody) journalRange() (io.ReaderAt, int64, bool) {
	if b.splice != nil {
		return nil, 0, false
	}
	return journalRangeOf(b.source, b.offset)
}

// journalRangeOf is journalRange for a range that starts at offset of source.
func journalRangeOf(source io.ReaderAt, offset int64) (io.ReaderAt, int64, bool) {
	if ranged, ok := source.(*journalRangeReader); ok {
		return ranged.ReaderAt, offset, true
	}
	span, ok := source.(journalSpanSource)
	if !ok {
		return nil, 0, false
	}
	ranged, ok := source.(journalRangeSource)
	if !ok {
		return nil, 0, false
	}
	start, end, base := span.JournalSpan()
	reader := ranged.JournalRangeReader()
	if start >= end || reader == nil {
		return nil, 0, false
	}
	return reader, base + offset, true
}

// fill reads every planned range into its slot of frame. Neighbours in the
// journal share one read, and each range keeps its own checksum check.
func (p *coldReadPlan) fill(frame []byte) error {
	if p.err != nil {
		return p.err
	}
	for i := 0; i < p.n; {
		reader, abs, ok := p.reads[i].journalRange()
		if !ok {
			if err := p.reads[i].read(frame); err != nil {
				return err
			}
			p.countCold(p.reads[i : i+1])
			i++
			continue
		}
		end, slack, j := abs+int64(p.reads[i].length()), int64(0), i+1
		for ; j < p.n; j++ {
			next := p.reads[j]
			nextReader, nextAbs, ok := next.journalRange()
			if !ok || nextReader != reader || nextAbs < end {
				break
			}
			gap, nextEnd := nextAbs-end, nextAbs+int64(next.length())
			if gap > maxColdRunGap || slack+gap > maxColdRunSlack || nextEnd-abs > maxColdRunBytes {
				break
			}
			slack, end = slack+gap, nextEnd
		}
		if err := p.readRun(frame, p.reads[i:j], reader, abs, end); err != nil {
			return err
		}
		p.countCold(p.reads[i:j])
		i = j
	}
	for _, c := range p.copies[:p.nc] {
		copy(frame[c.to:c.to+c.n], frame[c.from:c.from+c.n])
	}
	return nil
}

// readRun reads run, whose ranges all lie in [abs, end) of reader. Any
// failure of the shared read or of a range's checksum falls back to reading
// that range alone, so only a range's own error is returned.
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
		_, at, _ := r.journalRange()
		slot := frame[r.at : r.at+r.length()]
		copy(slot, scratch[at-abs:])
		if crc32.Checksum(slot, journalBodyChecksum) != r.crc() {
			if err := r.read(frame); err != nil {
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
