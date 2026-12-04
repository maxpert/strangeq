package clusterqueue

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"maps"
	"math"
	"slices"

	"github.com/maxpert/amqp-go/internal/clusterproposal"
)

// Ref snapshot state is `0x05 | uvarint(hdrLen) | msgp header | pages`. The header
// is the machine state with every message list left out plus a count per list.
// Each page is `u32 len | u32 crc32c | records` (little endian). A record never
// straddles pages. Bodies that live in the journal travel as BodyRefs, in the
// order their records appear. A headed record with a ref is followed in that
// order by the ref of its dictionary header, unless it repeats the previous
// record's header (recHeadRepeat, never first on a page).
const (
	refSnapshotFormat byte = 5
	refPageBytes           = 8 << 20
	refPageHeader          = 8
	// A single record may exceed refPageBytes: it then gets a page of its own.
	maxRefPageBytes = maxMessageBytes + 64
)

const (
	recRedelivered = 1 << iota
	recCopyUsed
	recLogical
	recInline
	recSpliced
	recBorrowed
	recHeaded
	recHeadRepeat
)

var errInvalidRefSnapshot = errors.New("invalid queue ref snapshot")

type refQueueCounts struct {
	Ready   uint64
	Flights map[SessionID]uint64
}

type refSnapshotHeader struct {
	// Format must equal machineFormat.
	Format      uint8
	State       machineState
	Queues      map[string]refQueueCounts
	DeadLetters uint64
}

// CaptureRefSnapshot freezes the state under the caller's lock. The encoder it
// returns runs off-lock and reads no cold body.
func (m *Machine) CaptureRefSnapshot() func() ([]byte, []clusterproposal.BodyRef, error) {
	encode := m.CaptureRefSnapshotWithPrefix()
	return func() ([]byte, []clusterproposal.BodyRef, error) { return encode() }
}

// CaptureRefSnapshotWithPrefix is CaptureRefSnapshot where the encoder takes
// fragments that precede the queue state, as AppendSnapshot does. Each encoder
// consumes its capture and must run once.
func (m *Machine) CaptureRefSnapshotWithPrefix() func(prefixes ...[]byte) ([]byte, []clusterproposal.BodyRef, error) {
	captured := m.CloneForSnapshot()
	return func(prefixes ...[]byte) ([]byte, []clusterproposal.BodyRef, error) {
		return captured.encodeRefSnapshot(prefixes)
	}
}

type refEncoder struct {
	pages          []byte
	page           []byte
	scratch        []byte
	refs           []clusterproposal.BodyRef
	prevID         uint64
	hasExpirations bool
	// prevHead is the dictionary header of the record before, or nil.
	prevHead *journalHead
}

func (e *refEncoder) flush() {
	if len(e.page) == 0 {
		return
	}
	var head [refPageHeader]byte
	binary.LittleEndian.PutUint32(head[:4], uint32(len(e.page)))
	binary.LittleEndian.PutUint32(head[4:], crc32.Checksum(e.page, journalBodyChecksum))
	e.pages = append(append(e.pages, head[:]...), e.page...)
	e.page = e.page[:0]
}

// record appends one message. attempt is nonzero only for flights.
func (e *refEncoder) record(m messageState, attempt uint64) error {
	return e.recordWithExpiry(m, attempt, 0)
}

func (e *refEncoder) recordWithExpiry(m messageState, attempt uint64, expiresAtMS int64) error {
	var head *journalHead
	if m.cold != nil {
		head = m.cold.head
	}
	if (head != nil) != (m.Head != 0) && m.cold != nil {
		return errors.New("headed message has no head")
	}
	refs := len(e.refs)
	repeat := head != nil && head == e.prevHead && len(e.page) > 0
	rec, err := e.compose(m, attempt, expiresAtMS, repeat)
	if err != nil {
		return err
	}
	if repeat && len(e.page)+len(rec) > refPageBytes {
		// The record opens the next page, and a page never starts with a repeat.
		e.refs = e.refs[:refs]
		if rec, err = e.compose(m, attempt, expiresAtMS, false); err != nil {
			return err
		}
	}
	e.prevID, e.prevHead = uint64(m.ID), head
	if len(e.page) > 0 && len(e.page)+len(rec) > refPageBytes {
		e.flush()
	}
	e.page = append(e.page, rec...)
	return nil
}

// compose encodes the record of m. It appends m's refs to e.refs, but leaves the delta base to record.
func (e *refEncoder) compose(m messageState, attempt uint64, expiresAtMS int64, repeat bool) ([]byte, error) {
	rec := e.scratch[:0]
	if attempt != 0 {
		rec = binary.AppendUvarint(rec, attempt)
	}
	rec = binary.AppendVarint(rec, int64(uint64(m.ID)-e.prevID))
	var flags byte
	if m.Redelivered {
		flags |= recRedelivered
	}
	if m.DeadLetterCopyUsed {
		flags |= recCopyUsed
	}
	if m.LogicalSize != 0 {
		flags |= recLogical
	}
	if m.Spliced != 0 {
		flags |= recSpliced
	}
	if m.Borrowed {
		flags |= recBorrowed
	}
	ref := m.cold != nil
	if !ref {
		flags |= recInline
	}
	if m.Head != 0 {
		flags |= recHeaded
		if repeat {
			flags |= recHeadRepeat
		}
	}
	rec = append(rec, flags)
	if e.hasExpirations {
		rec = binary.AppendUvarint(rec, uint64(expiresAtMS))
	}
	if m.LogicalSize != 0 {
		rec = binary.AppendUvarint(rec, uint64(m.LogicalSize))
	}
	if m.Spliced != 0 {
		rec = binary.AppendUvarint(rec, uint64(m.Spliced))
	}
	if ref {
		e.refs = append(e.refs, m.cold.ref)
		if m.Spliced != 0 {
			sp := m.cold.splice
			if sp == nil || len(sp.prefix) != int(m.Spliced) {
				return nil, errors.New("spliced message has no splice")
			}
			rec = binary.AppendUvarint(rec, uint64(sp.rawSkip))
			rec = append(rec, sp.prefix...)
		}
		if m.Head != 0 && !repeat {
			e.refs = append(e.refs, m.cold.head.ref())
			rec = binary.AppendUvarint(rec, uint64(m.Head))
		}
	} else {
		if m.Head != 0 {
			rec = binary.AppendUvarint(rec, uint64(m.Head))
		}
		rec = binary.AppendUvarint(rec, uint64(len(m.Body)))
		rec = append(rec, m.Body...)
	}
	e.scratch = rec
	return rec, nil
}

func (m *Machine) hasMessageExpirations() bool {
	for _, q := range m.state.Queues {
		if len(q.expirations) != 0 || q.tail.expiring() {
			return true
		}
	}
	return false
}

func (m *Machine) encodeRefSnapshot(prefixes [][]byte) ([]byte, []clusterproposal.BodyRef, error) {
	s := &m.state
	// Every message has at most one body ref and one head ref; sizing refs once spares the
	// copies of a growing slice, which at the message cap are several times the state.
	e := refEncoder{hasExpirations: m.hasMessageExpirations(), refs: make([]clusterproposal.BodyRef, 0, s.messages+s.headed)}
	header := refSnapshotHeader{Format: machineFormat, Queues: make(map[string]refQueueCounts, len(s.Queues))}
	for _, name := range m.queueNames() {
		q := s.Queues[name]
		counts := refQueueCounts{Ready: uint64(q.readyLen())}
		ready := func(message messageState, base int64) error {
			exp := q.expiration(message.ID)
			if exp == 0 {
				exp = base
			}
			return e.recordWithExpiry(message, 0, exp)
		}
		for _, message := range q.Ready {
			if err := ready(message, 0); err != nil {
				return nil, nil, err
			}
		}
		if err := q.tail.eachBase(ready); err != nil {
			return nil, nil, err
		}
		for _, id := range slices.Sorted(maps.Keys(q.Sessions)) {
			sess := q.Sessions[id]
			if len(sess.Flights) == 0 {
				continue
			}
			if counts.Flights == nil {
				counts.Flights = make(map[SessionID]uint64)
			}
			counts.Flights[id] = uint64(len(sess.Flights))
			e.prevID = 0
			var prev AttemptID
			for _, attempt := range slices.Sorted(maps.Keys(sess.Flights)) {
				msg := sess.Flights[attempt]
				if err := e.recordWithExpiry(msg, uint64(attempt-prev), q.expiration(msg.ID)); err != nil {
					return nil, nil, err
				}
				prev = attempt
			}
			sess.Flights = nil
		}
		q.Ready = nil
		q.tail = readyTail{}
		q.expirations = nil
		header.Queues[name] = counts
	}
	header.DeadLetters = uint64(len(s.DeadLetters))
	for _, id := range slices.Sorted(maps.Keys(s.DeadLetters)) {
		entry := s.DeadLetters[id]
		if err := e.record(entry.Message, 0); err != nil {
			return nil, nil, err
		}
		entry.Message = messageState{}
		s.putDeadLetter(id, entry)
	}
	e.flush()
	s.Enqueuers = s.sortedEnqueuers()
	header.State = *s
	wire := header.wire()
	wire.Expirations = e.hasExpirations
	hdr, err := wire.MarshalMsg(make([]byte, 0, wire.Msgsize()))
	if err != nil {
		return nil, nil, err
	}
	size := 1 + binary.MaxVarintLen64 + len(hdr) + len(e.pages)
	if size > maxSnapshotBytes {
		return nil, nil, errors.New("queue snapshot exceeds peer size limit")
	}
	total := 0
	for _, prefix := range prefixes {
		total += len(prefix)
	}
	out := make([]byte, 0, total+size)
	for _, prefix := range prefixes {
		out = append(out, prefix...)
	}
	out = append(out, refSnapshotFormat)
	out = binary.AppendUvarint(out, uint64(len(hdr)))
	out = append(out, hdr...)
	return append(out, e.pages...), e.refs, nil
}

// RestoreRefs rebuilds the machine from state and its refs. Every restored body
// and head takes one hold on its span through holds and reads through
// holds.SpanReader. Every hold is taken before the machine is touched, so a
// failure leaves it unchanged and releases what it took.
func (m *Machine) RestoreRefs(state []byte, refs []clusterproposal.BodyRef, holds clusterproposal.SpanHolds) error {
	if len(state) == 0 || state[0] != refSnapshotFormat {
		return errors.New("unsupported queue snapshot")
	}
	if len(state) > maxSnapshotBytes {
		return errors.New("queue snapshot exceeds peer size limit")
	}
	next := &machineState{holds: holds}
	if err := m.buildRefState(next, state, refs); err != nil {
		if len(next.pending) != 0 {
			holds.ReleaseSpans(next.pending)
		}
		return err
	}
	next.pending = nil
	m.swapState(next)
	return nil
}

type refDecoder struct {
	pages          []byte
	page           []byte
	refs           []clusterproposal.BodyRef
	used           int
	state          *machineState
	prevID         uint64
	hasExpirations bool
	lastExpiresAt  int64
	// prevHead is the dictionary header of the record before on this page, or nil.
	prevHead *journalHead
	// into, when set, receives the next cold body instead of a new allocation.
	into *journalBody
}

func (d *refDecoder) nextPage() error {
	if len(d.pages) < refPageHeader {
		return fmt.Errorf("%w: truncated page", errInvalidRefSnapshot)
	}
	length := uint64(binary.LittleEndian.Uint32(d.pages[:4]))
	if length == 0 || length > maxRefPageBytes || length > uint64(len(d.pages)-refPageHeader) {
		return fmt.Errorf("%w: bad page length", errInvalidRefSnapshot)
	}
	page := d.pages[refPageHeader : refPageHeader+length]
	if crc32.Checksum(page, journalBodyChecksum) != binary.LittleEndian.Uint32(d.pages[4:8]) {
		return fmt.Errorf("%w: page checksum mismatch", errInvalidRefSnapshot)
	}
	d.page, d.pages, d.prevHead = page, d.pages[refPageHeader+length:], nil
	return nil
}

func (d *refDecoder) uvarint() (uint64, error) {
	v, n := binary.Uvarint(d.page)
	if n <= 0 {
		return 0, fmt.Errorf("%w: truncated record", errInvalidRefSnapshot)
	}
	d.page = d.page[n:]
	return v, nil
}

// message reads one record. The caller derives the dead-letter reserve.
func (d *refDecoder) message(reserve uint16, flight bool, prevAttempt AttemptID) (messageState, AttemptID, error) {
	var m messageState
	if len(d.page) == 0 {
		if err := d.nextPage(); err != nil {
			return m, 0, err
		}
	}
	prevHead := d.prevHead
	d.prevHead = nil
	attempt := prevAttempt
	if flight {
		delta, err := d.uvarint()
		if err != nil {
			return m, 0, err
		}
		if delta == 0 || delta > uint64(^AttemptID(0)-prevAttempt) {
			return m, 0, fmt.Errorf("%w: bad attempt", errInvalidRefSnapshot)
		}
		attempt = prevAttempt + AttemptID(delta)
	}
	delta, n := binary.Varint(d.page)
	if n <= 0 || len(d.page) <= n {
		return m, 0, fmt.Errorf("%w: truncated record", errInvalidRefSnapshot)
	}
	d.page = d.page[n:]
	d.prevID += uint64(delta)
	flags := d.page[0]
	d.page = d.page[1:]
	headed := flags&recHeaded != 0
	if flags&recHeadRepeat != 0 && (!headed || flags&recInline != 0) || headed && flags&(recLogical|recSpliced|recBorrowed) != 0 {
		return m, 0, fmt.Errorf("%w: unexpected headed record", errInvalidRefSnapshot)
	}
	m = messageState{ID: MessageID(d.prevID), Redelivered: flags&recRedelivered != 0,
		DeadLetterCopyUsed: flags&recCopyUsed != 0, DeadLetterReserve: reserve, Borrowed: flags&recBorrowed != 0}
	d.lastExpiresAt = 0
	if d.hasExpirations {
		exp, err := d.uvarint()
		if err != nil {
			return m, 0, err
		}
		if exp > math.MaxInt64 {
			return m, 0, fmt.Errorf("%w: bad expiration", errInvalidRefSnapshot)
		}
		d.lastExpiresAt = int64(exp)
	}
	if m.Borrowed && flags&(recInline|recLogical|recSpliced) != recInline {
		return m, 0, fmt.Errorf("%w: unexpected borrowed record", errInvalidRefSnapshot)
	}
	if flags&recLogical != 0 {
		logical, err := d.uvarint()
		if err != nil {
			return m, 0, err
		}
		if logical > maxMessageBytes {
			return m, 0, fmt.Errorf("%w: bad logical size", errInvalidRefSnapshot)
		}
		m.LogicalSize = int(logical)
	}
	var spliced uint64
	if flags&recSpliced != 0 {
		var err error
		if spliced, err = d.uvarint(); err != nil {
			return m, 0, err
		}
		if spliced == 0 || spliced > maxMessageBytes {
			return m, 0, fmt.Errorf("%w: bad spliced size", errInvalidRefSnapshot)
		}
		m.Spliced = uint32(spliced)
	}
	if flags&recInline != 0 {
		var head uint64
		if headed {
			var err error
			if head, err = d.uvarint(); err != nil {
				return m, 0, err
			}
		}
		size, err := d.uvarint()
		if err != nil {
			return m, 0, err
		}
		if size > uint64(len(d.page)) || size > maxMessageBytes || spliced > size {
			return m, 0, fmt.Errorf("%w: truncated body", errInvalidRefSnapshot)
		}
		if headed {
			if head < minDictHeader || head > maxDictHeader || head >= size || size >= minJournalBodyBytes {
				return m, 0, fmt.Errorf("%w: bad head size", errInvalidRefSnapshot)
			}
			m.Head = uint16(head)
		}
		m.Body = bytes.Clone(d.page[:size])
		d.page = d.page[size:]
		return m, attempt, nil
	}
	if d.used >= len(d.refs) {
		return m, 0, fmt.Errorf("%w: fewer refs than records", errInvalidRefSnapshot)
	}
	ref := d.refs[d.used]
	d.used++
	if ref.SpanStart < 0 || ref.SpanEnd <= ref.SpanStart || ref.Size == 0 ||
		int64(ref.Offset)+int64(ref.Size) > ref.SpanEnd-ref.SpanStart {
		return m, 0, fmt.Errorf("%w: bad body ref", errInvalidRefSnapshot)
	}
	var splice *journalSplice
	size := int(ref.Size)
	if spliced != 0 {
		rawSkip, err := d.uvarint()
		if err != nil {
			return m, 0, err
		}
		if rawSkip > uint64(ref.Size) || uint64(ref.Size)-rawSkip+spliced > maxMessageBytes || spliced > uint64(len(d.page)) {
			return m, 0, fmt.Errorf("%w: bad splice", errInvalidRefSnapshot)
		}
		splice = &journalSplice{prefix: bytes.Clone(d.page[:spliced]), rawSkip: int(rawSkip), rawSize: size}
		d.page = d.page[spliced:]
		size = int(spliced) + size - int(rawSkip)
	}
	reader, err := d.hold(ref)
	if err != nil {
		return m, 0, err
	}
	m.cold = d.into
	if m.cold == nil {
		m.cold = new(journalBody)
	}
	*m.cold = journalBody{
		journalBodyOrigin: journalBodyOrigin{source: reader, offset: ref.SpanStart + int64(ref.Offset)},
		size:              size, checksum: ref.CRC, ref: ref, held: true, splice: splice,
	}
	if headed {
		head, err := d.head(flags&recHeadRepeat != 0, prevHead, size)
		if err != nil {
			return m, 0, err
		}
		m.cold.head, m.cold.size, m.Head = head, size+int(head.size), head.size
		d.prevHead = head
	}
	return m, attempt, nil
}

// head reads the dictionary header of a headed record whose stored bytes are size long. A repeat
// shares prev, the header of the record before, and takes one more reference on it.
func (d *refDecoder) head(repeat bool, prev *journalHead, size int) (*journalHead, error) {
	if repeat {
		if prev == nil || size+int(prev.size) >= minJournalBodyBytes || prev.refs >= MaxPublishBatchMessages {
			return nil, fmt.Errorf("%w: bad head repeat", errInvalidRefSnapshot)
		}
		prev.refs++
		return prev, nil
	}
	length, err := d.uvarint()
	if err != nil {
		return nil, err
	}
	if length < minDictHeader || length > maxDictHeader || size+int(length) >= minJournalBodyBytes || d.used >= len(d.refs) {
		return nil, fmt.Errorf("%w: bad head", errInvalidRefSnapshot)
	}
	ref := d.refs[d.used]
	d.used++
	if ref.SpanStart < 0 || ref.SpanEnd <= ref.SpanStart || ref.SpanEnd-ref.SpanStart > math.MaxUint32 ||
		uint64(ref.Size) != length || int64(ref.Offset)+int64(ref.Size) > ref.SpanEnd-ref.SpanStart {
		return nil, fmt.Errorf("%w: bad head ref", errInvalidRefSnapshot)
	}
	reader, err := d.hold(ref)
	if err != nil {
		return nil, err
	}
	return newJournalHead(reader, ref.SpanStart+int64(ref.Offset), ref, uint16(length), true)
}

// hold takes the journal hold of one restored ref and returns the reader its bytes are read through,
// at absolute offsets. The hold is queued in the next state's pending list, which a failed restore
// gives back whole.
func (d *refDecoder) hold(ref clusterproposal.BodyRef) (io.ReaderAt, error) {
	s := d.state
	if s.holds == nil {
		return nil, fmt.Errorf("%w: span %d-%d without span holds", errInvalidRefSnapshot, ref.SpanStart, ref.SpanEnd)
	}
	if err := s.holds.RetainSpan(ref.SpanStart, ref.SpanEnd, 1); err != nil {
		return nil, err
	}
	s.releaseSpan(ref.SpanStart, ref.SpanEnd)
	return s.holds.SpanReader(), nil
}

//nolint:gocyclo // Snapshot restore decodes each section in wire order with the span holds it must roll back.
func (m *Machine) buildRefState(next *machineState, data []byte, refs []clusterproposal.BodyRef) error {
	hdrLen, n := binary.Uvarint(data[1:])
	if n <= 0 || hdrLen > uint64(len(data)-1-n) {
		return fmt.Errorf("%w: bad header length", errInvalidRefSnapshot)
	}
	var wire snapshotHeaderWire
	if rest, err := wire.UnmarshalMsg(data[1+n : 1+n+int(hdrLen)]); err != nil || len(rest) != 0 {
		return fmt.Errorf("%w: bad header", errInvalidRefSnapshot)
	}
	header, err := wire.header()
	if err != nil {
		return err
	}
	header.State.holds = next.holds // The decoded state takes its holds from the restore.
	*next = header.State
	if header.Format != machineFormat {
		return fmt.Errorf("%w: format %d", errInvalidRefSnapshot, header.Format)
	}
	pages := data[1+n+int(hdrLen):]
	if len(header.Queues) != len(next.Queues) {
		return fmt.Errorf("%w: queue counts", errInvalidRefSnapshot)
	}
	// Every record needs at least two bytes, which bounds each allocation below.
	budget := min(uint64(len(pages)/2), next.messageCap())
	take := func(count uint64) error {
		if count > budget {
			return fmt.Errorf("%w: list count exceeds the pages", errInvalidRefSnapshot)
		}
		budget -= count
		return nil
	}
	d := &refDecoder{pages: pages, refs: refs, state: next, hasExpirations: wire.Expirations}
	for _, name := range slices.Sorted(maps.Keys(next.Queues)) {
		q, counts := next.Queues[name], header.Queues[name]
		if _, counted := header.Queues[name]; q == nil || !counted {
			return errors.New("invalid queue in snapshot")
		}
		if err := take(counts.Ready); err != nil {
			return err
		}
		reserve := q.Spec.DeadLetter.reserve(name)
		q.Ready = make([]messageState, 0, min(counts.Ready, tailRouteDepth))
		// A packed record copies what it keeps from its cold body, so the body is decoded into
		// scratch and moved to the heap only for a message that stays one.
		var scratch journalBody
		d.into = &scratch
		for range counts.Ready {
			message, _, err := d.message(reserve, false, 0)
			if err != nil {
				return err
			}
			// Restore splits by count; a log replica's split follows its history. Nothing reads
			// the split: insertReady keeps ID order for any split.
			exp := d.lastExpiresAt
			switch {
			case q.tail.n == 0 && len(q.Ready) < tailRouteDepth:
				q.Ready = append(q.Ready, message.ownCold())
			case message.packable():
				if q.tail.pushCold(message.ID, message.cold, message.DeadLetterReserve, message.LogicalSize, exp, true) == exp {
					exp = 0 // the record's run holds it
				}
			default:
				q.tail.pushGeneral(message.ownCold())
			}
			q.setExpiration(message.ID, exp)
		}
		d.into = nil
		if len(q.Ready) == 0 {
			q.Ready = nil
		}
		for id, count := range counts.Flights {
			if q.Sessions[id] == nil || count == 0 {
				return fmt.Errorf("%w: flights of an unknown session", errInvalidRefSnapshot)
			}
			if err := take(count); err != nil {
				return err
			}
		}
		for _, id := range slices.Sorted(maps.Keys(counts.Flights)) {
			sess := q.Sessions[id]
			sess.Flights = make(map[AttemptID]messageState, counts.Flights[id])
			d.prevID = 0
			var attempt AttemptID
			for range counts.Flights[id] {
				var message messageState
				var err error
				if message, attempt, err = d.message(reserve, true, attempt); err != nil {
					return err
				}
				sess.Flights[attempt] = message
				if d.lastExpiresAt > 0 {
					q.setExpiration(message.ID, d.lastExpiresAt)
				}
			}
		}
	}
	if header.DeadLetters != uint64(len(next.DeadLetters)) {
		return fmt.Errorf("%w: dead letter count", errInvalidRefSnapshot)
	}
	if err := take(header.DeadLetters); err != nil {
		return err
	}
	for _, id := range slices.Sorted(maps.Keys(next.DeadLetters)) {
		entry := next.DeadLetters[id]
		message, _, err := d.message(entry.Policy.reserve(entry.Source), false, 0)
		if err != nil {
			return err
		}
		entry.Message = message
		next.putDeadLetter(id, entry)
	}
	if len(d.page) != 0 || len(d.pages) != 0 || d.used != len(refs) {
		return fmt.Errorf("%w: trailing pages or unused refs", errInvalidRefSnapshot)
	}
	return next.validate()
}
