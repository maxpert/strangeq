package clusterqueue

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"maps"
	"slices"

	"github.com/fxamacker/cbor/v2"
	"github.com/maxpert/amqp-go/internal/clusterproposal"
)

// Version 3 state is `0x03 | uvarint(hdrLen) | CBOR header | pages`. The header
// is the machine state with every message list emptied plus a count per list.
// Each page is `u32 len | u32 crc32c | records` (little endian). A record never
// straddles pages. Bodies that live in the journal travel as BodyRefs, in the
// order their records appear.
const (
	refSnapshotVersion byte = 3
	refPageBytes            = 8 << 20
	refPageHeader           = 8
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
)

var errInvalidRefSnapshot = errors.New("invalid queue ref snapshot")

var refSnapshotDecoding = func() cbor.DecMode {
	mode, err := (cbor.DecOptions{
		DupMapKey:        cbor.DupMapKeyEnforcedAPF,
		IndefLength:      cbor.IndefLengthForbidden,
		TagsMd:           cbor.TagsForbidden,
		MaxArrayElements: maxIndexedMessages,
		MaxMapPairs:      maxIndexedMessages,
	}).DecMode()
	if err != nil {
		panic(err)
	}
	return mode
}()

type refQueueCounts struct {
	Ready   uint64
	Flights map[SessionID]uint64 `cbor:",omitempty"`
}

type refSnapshotHeader struct {
	State       machineState
	Queues      map[string]refQueueCounts `cbor:",omitempty"`
	DeadLetters uint64
}

// CaptureRefSnapshot freezes the state under the caller's lock. The encoder it
// returns runs off-lock. At Version 0 it returns today's v2 bytes and
// legacy=true, which may read cold bodies. Otherwise it writes v3 and reads none.
func (m *Machine) CaptureRefSnapshot() func() ([]byte, []clusterproposal.BodyRef, bool, error) {
	encode := m.CaptureRefSnapshotWithPrefix()
	return func() ([]byte, []clusterproposal.BodyRef, bool, error) { return encode() }
}

// CaptureRefSnapshotWithPrefix is CaptureRefSnapshot where the encoder takes
// fragments that precede the queue state, as AppendSnapshot does. Each encoder
// consumes its capture and must run once.
func (m *Machine) CaptureRefSnapshotWithPrefix() func(prefixes ...[]byte) ([]byte, []clusterproposal.BodyRef, bool, error) {
	captured := m.CloneForSnapshot()
	if captured.state.Version < MachineVersionIndexed {
		return func(prefixes ...[]byte) ([]byte, []clusterproposal.BodyRef, bool, error) {
			data, err := captured.AppendSnapshot(nil, prefixes...)
			return data, nil, true, err
		}
	}
	return func(prefixes ...[]byte) ([]byte, []clusterproposal.BodyRef, bool, error) {
		data, refs, err := captured.encodeRefSnapshot(prefixes)
		return data, refs, false, err
	}
}

// headerHoldsNoMessages reports whether the decoded header carries no message
// lists. The encoder empties them all, so bodies only ever come through the
// pages and a blob has exactly one encoding.
func (s *machineState) headerHoldsNoMessages() bool {
	for _, q := range s.Queues {
		if q == nil {
			continue
		}
		if len(q.Ready) != 0 {
			return false
		}
		for _, sess := range q.Sessions {
			if sess != nil && len(sess.Flights) != 0 {
				return false
			}
		}
	}
	for _, entry := range s.DeadLetters {
		m := entry.Message
		if m.ID != 0 || len(m.Body) != 0 || m.Redelivered || m.DeadLetterCopyUsed || m.DeadLetterReserve != 0 || m.LogicalSize != 0 || m.Spliced != 0 || m.Borrowed {
			return false
		}
	}
	return true
}

type refEncoder struct {
	pages   []byte
	page    []byte
	scratch []byte
	refs    []clusterproposal.BodyRef
	prevID  uint64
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

func hasRef(m messageState) bool {
	return m.cold != nil && m.cold.ref.SpanEnd > m.cold.ref.SpanStart
}

// record appends one message. attempt is nonzero only for flights.
func (e *refEncoder) record(m messageState, attempt uint64) error {
	rec := e.scratch[:0]
	if attempt != 0 {
		rec = binary.AppendUvarint(rec, attempt)
	}
	rec = binary.AppendVarint(rec, int64(uint64(m.ID)-e.prevID))
	e.prevID = uint64(m.ID)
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
	ref := hasRef(m)
	if !ref {
		flags |= recInline
	}
	rec = append(rec, flags)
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
				return errors.New("spliced message has no splice")
			}
			rec = binary.AppendUvarint(rec, uint64(sp.rawSkip))
			rec = append(rec, sp.prefix...)
		}
	} else {
		body := m.Body
		if m.cold != nil && len(body) == 0 {
			// A body that predates the upgrade and has no span is read once, here.
			body = make([]byte, m.cold.size)
			if err := m.cold.read(body); err != nil {
				return err
			}
		}
		rec = binary.AppendUvarint(rec, uint64(len(body)))
		rec = append(rec, body...)
	}
	e.scratch = rec
	if len(e.page) > 0 && len(e.page)+len(rec) > refPageBytes {
		e.flush()
	}
	e.page = append(e.page, rec...)
	return nil
}

func (m *Machine) encodeRefSnapshot(prefixes [][]byte) ([]byte, []clusterproposal.BodyRef, error) {
	s := &m.state
	var e refEncoder
	header := refSnapshotHeader{Queues: make(map[string]refQueueCounts, len(s.Queues))}
	for _, name := range m.queueNames() {
		q := s.Queues[name]
		counts := refQueueCounts{Ready: uint64(len(q.Ready))}
		for _, message := range q.Ready {
			if err := e.record(message, 0); err != nil {
				return nil, nil, err
			}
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
				if err := e.record(sess.Flights[attempt], uint64(attempt-prev)); err != nil {
					return nil, nil, err
				}
				prev = attempt
			}
			sess.Flights = nil
		}
		q.Ready = nil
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
	var hdr bytes.Buffer
	if err := snapshotEncoding.MarshalToBuffer(&header, &hdr); err != nil {
		return nil, nil, err
	}
	size := 1 + binary.MaxVarintLen64 + hdr.Len() + len(e.pages)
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
	out = append(out, refSnapshotVersion)
	out = binary.AppendUvarint(out, uint64(hdr.Len()))
	out = append(out, hdr.Bytes()...)
	return append(out, e.pages...), e.refs, nil
}

// isRefSnapshot reports whether data is v3 queue state.
func isRefSnapshot(data []byte) bool { return len(data) > 0 && data[0] == refSnapshotVersion }

// RestoreRefs rebuilds the machine from state and its refs. retain re-pins one
// span and its reader has offset 0 at the span start. v1 and v2 state restores
// as before and carries no refs. Every lease is acquired before the machine is
// touched, so a failure leaves it unchanged and releases what it took.
func (m *Machine) RestoreRefs(state []byte, refs []clusterproposal.BodyRef,
	retain func(start, end int64) (io.ReaderAt, func(), error)) error {
	if !isRefSnapshot(state) {
		if len(refs) != 0 {
			return fmt.Errorf("%w: refs without ref state", errInvalidRefSnapshot)
		}
		return m.Restore(state)
	}
	if len(state) > maxSnapshotBytes {
		return errors.New("queue snapshot exceeds peer size limit")
	}
	next := &machineState{}
	if err := m.buildRefState(next, state, refs, retain); err != nil {
		for _, lease := range next.spanLeases {
			lease.release()
		}
		return err
	}
	m.swapState(next)
	return nil
}

type refDecoder struct {
	pages  []byte
	page   []byte
	refs   []clusterproposal.BodyRef
	used   int
	retain func(start, end int64) (io.ReaderAt, func(), error)
	state  *machineState
	prevID uint64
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
	d.page, d.pages = page, d.pages[refPageHeader+length:]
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
	if flags >= recBorrowed<<1 {
		return m, 0, fmt.Errorf("%w: unknown record flags", errInvalidRefSnapshot)
	}
	m = messageState{ID: MessageID(d.prevID), Redelivered: flags&recRedelivered != 0,
		DeadLetterCopyUsed: flags&recCopyUsed != 0, DeadLetterReserve: reserve, Borrowed: flags&recBorrowed != 0}
	if m.Borrowed && (d.state.Version < MachineVersionCrossLend || flags&(recInline|recLogical|recSpliced) != recInline) {
		return m, 0, fmt.Errorf("%w: unexpected borrowed record in version %d", errInvalidRefSnapshot, d.state.Version)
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
		if d.state.Version < MachineVersionRefMove {
			return m, 0, fmt.Errorf("%w: spliced record in version %d", errInvalidRefSnapshot, d.state.Version)
		}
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
		size, err := d.uvarint()
		if err != nil {
			return m, 0, err
		}
		if size > uint64(len(d.page)) || size > maxMessageBytes || spliced > size {
			return m, 0, fmt.Errorf("%w: truncated body", errInvalidRefSnapshot)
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
	lease, err := d.state.retainSpan(ref.SpanStart, ref.SpanEnd, d.retain)
	if err != nil {
		return m, 0, err
	}
	m.cold = &journalBody{
		journalBodyOrigin: journalBodyOrigin{source: lease.reader, offset: int64(ref.Offset)},
		size:              size, checksum: ref.CRC, ref: ref, lease: lease, splice: splice,
	}
	return m, attempt, nil
}

func (m *Machine) buildRefState(next *machineState, data []byte, refs []clusterproposal.BodyRef,
	retain func(start, end int64) (io.ReaderAt, func(), error)) error {
	hdrLen, n := binary.Uvarint(data[1:])
	if n <= 0 || hdrLen > uint64(len(data)-1-n) {
		return fmt.Errorf("%w: bad header length", errInvalidRefSnapshot)
	}
	var header refSnapshotHeader
	if err := refSnapshotDecoding.Unmarshal(data[1+n:1+n+int(hdrLen)], &header); err != nil {
		return fmt.Errorf("invalid queue snapshot: %w", err)
	}
	*next = header.State
	if next.Version < MachineVersionIndexed || next.Version > MachineVersionPushAssignments {
		return fmt.Errorf("%w: version %d", errInvalidRefSnapshot, next.Version)
	}
	if !next.headerHoldsNoMessages() {
		return fmt.Errorf("%w: header holds messages", errInvalidRefSnapshot)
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
	d := &refDecoder{pages: pages, refs: refs, retain: retain, state: next}
	for _, name := range slices.Sorted(maps.Keys(next.Queues)) {
		q, counts := next.Queues[name], header.Queues[name]
		if _, counted := header.Queues[name]; q == nil || !counted {
			return errors.New("invalid queue in snapshot")
		}
		if err := take(counts.Ready); err != nil {
			return err
		}
		reserve := q.Spec.DeadLetter.reserve(name)
		q.Ready = make([]messageState, 0, counts.Ready)
		for range counts.Ready {
			message, _, err := d.message(reserve, false, 0)
			if err != nil {
				return err
			}
			q.Ready = append(q.Ready, message)
		}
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
	return next.validate(m.assignments || next.Version >= MachineVersionPushAssignments)
}
