package clusterqueue

import (
	"bytes"
	"crypto/sha256"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"math"

	"github.com/maxpert/amqp-go/internal/clusterproposal"
)

const minJournalBodyBytes = clusterproposal.MinBodyChecksumBytes

var errIndexedSourceNeedsSpan = errors.New("indexed queue machine needs a journal source with a span")

// journalSpanSource is implemented by command sources that know the retirement
// span owning their bytes. ReadAt(p, x) reads journal[base+x].
type journalSpanSource interface {
	JournalSpan() (spanStart, spanEnd, base int64)
}

var journalBodyChecksum = crc32.MakeTable(crc32.Castagnoli)

type journalBodyOrigin struct {
	source      io.ReaderAt
	offset      int64
	hotPayloads *HotPayloadCache
	hotCommand  *hotCommand
	state       *machineState
}

type journalBody struct {
	journalBodyOrigin
	size             int
	checksum         uint32
	ref              clusterproposal.BodyRef
	held             bool // the body owns one journal hold on its ref's span
	assignmentDigest *[sha256.Size]byte
	// splice is nil unless a dead-letter move replaced this body's envelope header.
	splice *journalSplice
	// head is nil unless the envelope starts with a dictionary header that is stored apart from
	// the body. size is then head.size + stored(), and ref, checksum and offset cover stored().
	head *journalHead
	// Only hotPayloads.mu may access these fields. Payload slices may escape
	// through an explicit charged lease that pins their cache ownership.
	hotPayload *hotPayloadEntry
	hotStart   int
}

// hasJournalSpan reports whether source knows the span that owns its bytes. A
// wrapper around a source with no span answers (0, 0, 0), which is no span.
func hasJournalSpan(source io.ReaderAt) (journalSpanSource, bool) {
	span, ok := source.(journalSpanSource)
	if !ok {
		return nil, false
	}
	start, end, base := span.JournalSpan()
	return span, start != 0 || end != 0 || base != 0
}

// message builds the message for one record body.
func (origin journalBodyOrigin) message(id MessageID, body []byte) (messageState, error) {
	return origin.build(id, body, nil, 0)
}

// build makes the message for one record. With a dictionary, body is what follows dictionary entry
// entry, and the message's envelope is that header followed by body. The header stays in the
// journal: a cold message holds a journalHead for it, shared by every record of the batch that uses it.
func (origin journalBodyOrigin) build(id MessageID, body []byte, dict *batchDict, entry int) (messageState, error) {
	var header []byte
	if dict != nil {
		header = dict.header(entry)
	}
	if origin.source == nil || len(body) == 0 {
		return messageState{ID: id, Body: joinEnvelope(header, body), Head: uint16(len(header))}, nil
	}
	cold := new(journalBody)
	if err := origin.coldBody(cold, body, header, dict, entry); err != nil {
		return messageState{}, err
	}
	message := messageState{ID: id, cold: cold, Head: uint16(len(header))}
	if len(body) >= minJournalBodyBytes {
		// Retain only after checksum provenance and source ownership exist.
		// Certified commands share one charged backing; other callers get a copy.
		origin.hotPayloads.admit(cold, origin.offset, body, origin.hotCommand)
	} else if origin.state != nil && origin.state.inlineBytes+uint64(cold.size) <= maxInlineBodyBytes {
		// A cache only. The cold body stays authoritative and nothing replicated reads this copy.
		message.Body, message.inline = joinEnvelope(header, body), true
		origin.state.inlineBytes += uint64(cold.size)
	}
	return message, nil
}

// compactable reports whether a record of body can live in a ready tail as a packed record: its
// source owns a span and can be retained, and it needs no assignment digest.
func (origin journalBodyOrigin) compactable(body []byte) bool {
	if origin.source == nil || len(body) == 0 {
		return false
	}
	if _, ok := origin.source.(spanHoldsSource); !ok {
		return false
	}
	_, assignment := origin.source.(assignmentJournalEntry)
	return !assignment || len(body) < minJournalBodyBytes || len(body) > maxAssignmentReferenceBody
}

// coldBody fills cold with the journal body of one record whose source is not nil and whose body
// is not empty: its span ref, checksum, span lease, dictionary head and assignment digest. It
// caches nothing. It fills in place so the 144-byte body is never copied.
func (origin journalBodyOrigin) coldBody(cold *journalBody, body, header []byte, dict *batchDict, entry int) error {
	// applyCommand refuses a source without a span before any record is built.
	span, _ := hasJournalSpan(origin.source)
	ref, err := origin.bodyRef(span, len(body))
	if err != nil {
		return err
	}
	large := len(body) >= minJournalBodyBytes
	// Apply's candidate command may borrow its whole input allocation. Never
	// embed that candidate in retained cold state or a captured delivery.
	coldOrigin := origin
	coldOrigin.hotCommand = nil
	coldOrigin.state = nil
	if source, ok := origin.source.(interface{ ColdJournalSource() io.ReaderAt }); ok {
		coldOrigin.source = source.ColdJournalSource()
	}
	// shift moves a command offset to where the cold body reads it.
	var shift int64
	if origin.state != nil {
		coldOrigin.source, shift = origin.state.coldReader(coldOrigin.source)
		coldOrigin.offset += shift
	}
	var checksum uint32
	var reused bool
	if source, ok := origin.source.(interface {
		JournalBodyCRC32C(int64, []byte) (uint32, bool)
	}); ok && large {
		checksum, reused = source.JournalBodyCRC32C(origin.offset, body)
	}
	if !reused {
		checksum = crc32.Checksum(body, journalBodyChecksum)
	}
	if large && origin.state != nil {
		origin.state.stats.noteBodyChecksum(reused)
	}
	ref.CRC = checksum
	*cold = journalBody{
		journalBodyOrigin: coldOrigin,
		size:              len(header) + len(body),
		checksum:          checksum,
		ref:               ref,
	}
	if cold.held, err = origin.state.retainSpan(origin.source, ref.SpanStart, ref.SpanEnd); err != nil {
		return err
	}
	if header != nil {
		if cold.head, err = dict.acquireHead(origin, coldOrigin.source, shift, span, entry); err != nil {
			return err
		}
	}
	if _, ok := origin.source.(assignmentJournalEntry); ok && large && len(body) <= maxAssignmentReferenceBody {
		digest := sha256.Sum256(body)
		cold.assignmentDigest = &digest
	}
	return nil
}

// journalRangeReader is a node's range reader, through which cold bodies read the journal at
// absolute offsets. A machine wraps each reader once, so its bodies hold no per-command source and
// keep one reader to compare for coalescing.
type journalRangeReader struct{ io.ReaderAt }

// coldReader returns the reader a cold body of source reads through and the shift from a command
// offset to its offset there: the node's range reader at the command's journal base when source has
// one, else source itself. An assignment body keeps its command source, whose offsets its reference
// names.
func (s *machineState) coldReader(source io.ReaderAt) (cold io.ReaderAt, shift int64) {
	if _, assignment := source.(assignmentJournalEntry); assignment {
		return source, 0
	}
	reader, base, ok := journalRangeOf(source, 0)
	if !ok {
		return source, 0
	}
	if s.rangeReader == nil || s.rangeReader.ReaderAt != reader {
		s.rangeReader = &journalRangeReader{reader}
	}
	return s.rangeReader, base
}

// joinEnvelope returns header followed by body in one new allocation. A nil header is a plain copy of body.
func joinEnvelope(header, body []byte) []byte {
	if header == nil {
		return bytes.Clone(body)
	}
	whole := make([]byte, 0, len(header)+len(body))
	return append(append(whole, header...), body...)
}

// journalHead is a dictionary header that lives in the journal. reader and offset say where its bytes
// are read from; [start, start+spanLen) is its span, which a held head keeps readable with one journal
// hold of its own. refs counts the messages that hold the head. rel is the header's offset inside its
// span, for snapshots.
//
// The head is 48 bytes, one per dictionary entry of a retained batch, so its counters are narrow and
// each is bounded where the head is built: spanLen by newJournalHead, which refuses a span longer than
// a uint32 (a live span is one journal entry or body record, both far below that), and refs by
// MaxPublishBatchMessages, since only the records of one batch share its head (DecodeCommand refuses a
// longer batch, and refDecoder.head a longer run of repeats).
type journalHead struct {
	reader  io.ReaderAt
	offset  int64
	start   int64
	spanLen uint32
	rel     uint32
	crc     uint32
	size    uint16
	refs    uint8
	held    bool
}

// A head's refs never exceed one batch's records: this fails to compile if they would not fit.
const _ = uint8(MaxPublishBatchMessages)

// newJournalHead builds a head read from reader at offset, whose journal location is ref.
func newJournalHead(reader io.ReaderAt, offset int64, ref clusterproposal.BodyRef, size uint16, held bool) (*journalHead, error) {
	spanLen := ref.SpanEnd - ref.SpanStart
	if spanLen <= 0 || spanLen > math.MaxUint32 {
		return nil, fmt.Errorf("journal header span [%d,%d) does not fit a head", ref.SpanStart, ref.SpanEnd)
	}
	return &journalHead{reader: reader, offset: offset, start: ref.SpanStart, spanLen: uint32(spanLen),
		rel: ref.Offset, crc: ref.CRC, size: size, refs: 1, held: held}, nil
}

// end is the end of the head's span.
func (h *journalHead) end() int64 {
	return h.start + int64(h.spanLen)
}

// acquireHead gives one more message a reference on entry's head, creating the head on its first use.
// The head reads from reader at its command offset plus shift.
func (d *batchDict) acquireHead(
	origin journalBodyOrigin, reader io.ReaderAt, shift int64, span journalSpanSource, entry int,
) (*journalHead, error) {
	// A head whose last message already left in this apply (an overflow or expiry evicted it) gave
	// its hold back: a later record of the batch builds a new head with a hold of its own.
	if head := d.shared[entry]; head != nil && head.refs != 0 {
		head.refs++
		return head, nil
	}
	header := d.header(entry)
	origin.offset = d.at + int64(d.start[entry])
	ref, err := origin.bodyRef(span, len(header))
	if err != nil {
		return nil, err
	}
	ref.CRC = crc32.Checksum(header, journalBodyChecksum)
	headSize := uint16(len(header)) //nolint:gosec // a dictionary header spans a uint16 size
	head, err := newJournalHead(reader, origin.offset+shift, ref, headSize, false)
	if err != nil {
		return nil, err
	}
	if head.held, err = origin.state.retainSpan(origin.source, ref.SpanStart, ref.SpanEnd); err != nil {
		return nil, err
	}
	d.shared[entry] = head
	return head, nil
}

// ref is the head's journal location, the BodyRef a snapshot carries for it.
func (h *journalHead) ref() clusterproposal.BodyRef {
	return clusterproposal.BodyRef{SpanStart: h.start, SpanEnd: h.end(), Offset: h.rel, Size: uint32(h.size), CRC: h.crc}
}

func (h *journalHead) read(dst []byte) error {
	n, err := h.reader.ReadAt(dst, h.offset)
	if err != nil && !(n == len(dst) && errors.Is(err, io.EOF)) {
		return fmt.Errorf("read journal queue header: %w", err)
	}
	if n != len(dst) {
		return fmt.Errorf("read journal queue header: %w", io.ErrUnexpectedEOF)
	}
	if crc32.Checksum(dst, journalBodyChecksum) != h.crc {
		return errors.New("journal queue header checksum mismatch")
	}
	return nil
}

// stored is the length of the body's own journal range: the envelope without its dictionary header.
func (b *journalBody) stored() int {
	if b.head == nil {
		return b.size
	}
	return b.size - int(b.head.size)
}

func (origin journalBodyOrigin) bodyRef(source journalSpanSource, size int) (clusterproposal.BodyRef, error) {
	start, end, base := source.JournalSpan()
	offset := base - start + origin.offset
	if start < 0 || end <= start || origin.offset < 0 || offset < 0 || offset > math.MaxUint32 ||
		int64(size) > math.MaxUint32 || offset+int64(size) > end-start {
		return clusterproposal.BodyRef{}, fmt.Errorf("journal span [%d,%d) base %d cannot hold a %d byte body at %d",
			start, end, base, size, origin.offset)
	}
	return clusterproposal.BodyRef{SpanStart: start, SpanEnd: end, Offset: uint32(offset), Size: uint32(size)}, nil
}

// spanHoldsSource is a command source whose bodies can outlive its borrow by holding their span.
type spanHoldsSource interface {
	SpanHolds() clusterproposal.SpanHolds
}

// retainSpan takes one journal hold on [start, end) when source has span holds, and reports whether
// it did. The hold is the caller's to give back with releaseSpan.
func (s *machineState) retainSpan(source io.ReaderAt, start, end int64) (bool, error) {
	withHolds, ok := source.(spanHoldsSource)
	if !ok {
		return false, nil
	}
	holds := withHolds.SpanHolds()
	if holds == nil {
		return false, nil
	}
	if err := holds.RetainSpan(start, end, 1); err != nil {
		return false, err
	}
	s.holds = holds
	return true, nil
}

// shareHold takes one more hold on a span the machine already holds, for a body that shares
// another's bytes. Nothing about the span can refuse it, so a failure is the journal's own: it is
// kept in holdErr, and the command fails as a storage error, which ends the group.
func (s *machineState) shareHold(start, end int64) bool {
	if err := s.holds.RetainSpan(start, end, 1); err != nil {
		if s.holdErr == nil {
			s.holdErr = err
		}
		return false
	}
	return true
}

// releaseSpan queues one hold on [start, end) for flushHolds to give back.
func (s *machineState) releaseSpan(start, end int64) {
	if n := len(s.pending); n != 0 && s.pending[n-1].Start == start && s.pending[n-1].End == end {
		s.pending[n-1].N++
		return
	}
	s.pending = append(s.pending, clusterproposal.SpanHold{Start: start, End: end, N: 1})
}

// flushHolds gives back every queued hold in one call and returns the journal failure, if any,
// that a shared hold met since the last flush.
func (s *machineState) flushHolds() error {
	if len(s.pending) != 0 {
		s.holds.ReleaseSpans(s.pending)
		s.pending = s.pending[:0]
	}
	err := s.holdErr
	s.holdErr = nil
	return err
}

// releaseJournalSource gives back the journal holds of m's cold body and of its head, if m was
// the head's last message.
func (s *machineState) releaseJournalSource(m messageState) {
	cold := m.cold
	if cold == nil {
		return
	}
	cold.hotPayloads.remove(cold)
	if cold.held {
		s.releaseSpan(cold.ref.SpanStart, cold.ref.SpanEnd)
	}
	if head := cold.head; head != nil {
		head.refs--
		if head.refs == 0 && head.held {
			s.releaseSpan(head.start, head.end())
		}
	}
}

// ReleaseJournalSources runs after captured readers have been joined.
func (m *Machine) ReleaseJournalSources() {
	s := &m.state
	for i := range s.DeadLetters {
		s.releaseJournalSource(s.DeadLetters[i].Message)
	}
	for _, queue := range s.Queues {
		for _, message := range queue.Ready {
			s.releaseJournalSource(message)
		}
		_ = queue.tail.each(func(message messageState) error {
			s.releaseJournalSource(message)
			return nil
		})
		for _, session := range queue.Sessions {
			for _, message := range session.Flights {
				s.releaseJournalSource(message)
			}
		}
	}
	_ = s.flushHolds() // No shared hold is taken outside an apply, which flushes its own.
}

func (b *journalBody) read(dst []byte) error {
	if b.splice != nil {
		return b.readSpliced(dst)
	}
	if b.head != nil {
		if err := b.head.read(dst[:b.head.size]); err != nil {
			return err
		}
		dst = dst[b.head.size:]
	}
	return b.readStored(dst)
}

// readStored fills dst, which is stored() bytes, from the body's own journal range.
func (b *journalBody) readStored(dst []byte) error {
	if err := b.readAt(dst, b.offset); err != nil {
		return err
	}
	if crc32.Checksum(dst, journalBodyChecksum) != b.checksum {
		return errors.New("journal queue body checksum mismatch")
	}
	return nil
}

func (b *journalBody) readAt(dst []byte, offset int64) error {
	n, err := b.source.ReadAt(dst, offset)
	if err != nil && !(n == len(dst) && errors.Is(err, io.EOF)) {
		return fmt.Errorf("read journal queue body: %w", err)
	}
	if n != len(dst) {
		return fmt.Errorf("read journal queue body: %w", io.ErrUnexpectedEOF)
	}
	return nil
}

func (m messageState) bodySize() int {
	if m.cold != nil {
		return m.cold.size
	}
	return len(m.Body)
}

func (m messageState) logicalBodySize() int {
	return max(m.LogicalSize, m.bodySize())
}

func (m messageState) delivery(attempt AttemptID) Delivery {
	return Delivery{
		MessageID: m.ID, Attempt: attempt, Body: m.Body, Redelivered: m.Redelivered,
		Packed: m.LogicalSize != 0, cold: m.coldBody(),
	}
}

// coldBody hides the cold body behind an inline cache, so a delivery looks
// exactly like one from a machine that has no refs.
func (m messageState) coldBody() *journalBody {
	if m.inline {
		return nil
	}
	return m.cold
}

func (d Delivery) bodySize() int {
	if d.cold != nil {
		return d.cold.size
	}
	return len(d.Body)
}

// appendBody counts the body in st, which is nil to skip counting.
func (d Delivery) appendBody(frame []byte, st *readStats) ([]byte, error) {
	if d.cold == nil || d.Body != nil {
		st.inlineRead(len(d.Body))
		return append(frame, d.Body...), nil
	}
	start := len(frame)
	frame = frame[:start+d.cold.size]
	if d.cold.hotPayloads.copyBody(d.cold, frame[start:]) {
		st.hotRead(d.cold.size)
		return frame, nil
	}
	if err := d.cold.read(frame[start:]); err != nil {
		return nil, err
	}
	st.coldRead(d.cold.size)
	return frame, nil
}
