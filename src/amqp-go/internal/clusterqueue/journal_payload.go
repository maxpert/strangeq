package clusterqueue

import (
	"bytes"
	"crypto/sha256"
	"errors"
	"fmt"
	"github.com/maxpert/amqp-go/internal/clusterproposal"
	"hash/crc32"
	"io"
	"math"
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
	lease            *spanLease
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
		origin.hotPayloads.admit(cold, body, origin.hotCommand)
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
	if _, ok := origin.source.(interface {
		Retain() (io.ReaderAt, func(), error)
	}); !ok {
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
	ref.CRC = checksum
	*cold = journalBody{
		journalBodyOrigin: coldOrigin,
		size:              len(header) + len(body),
		checksum:          checksum,
		ref:               ref,
	}
	if source, ok := origin.source.(interface {
		Retain() (io.ReaderAt, func(), error)
	}); ok {
		if origin.state != nil {
			lease, err := acquireSpanLease(origin.state, source, ref.SpanStart, ref.SpanEnd)
			if err != nil {
				return err
			}
			cold.lease = lease
		} else {
			_, release, err := source.Retain()
			if err != nil {
				return err
			}
			// Encoders use the immutable reader. Their separate Group pin
			// lasts through encoding even if an ACK releases this owner. The
			// lease is unmapped: no other body finds it by span.
			cold.lease = &spanLease{release: release, refs: 1}
		}
	}
	if header != nil {
		if cold.head, err = dict.acquireHead(origin, coldOrigin.source, span, entry); err != nil {
			return err
		}
	}
	if _, ok := origin.source.(assignmentJournalEntry); ok && large && len(body) <= maxAssignmentReferenceBody {
		digest := sha256.Sum256(body)
		cold.assignmentDigest = &digest
	}
	return nil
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
// are read from; lease only keeps the span readable, and every message that holds the head owns one
// reference on it. rel is the header's offset inside its span, for snapshots.
type journalHead struct {
	reader io.ReaderAt
	offset int64
	lease  *spanLease
	rel    uint32
	crc    uint32
	size   uint16
}

// acquireHead gives one more message a reference on entry's head, creating the head on its first use.
func (d *batchDict) acquireHead(origin journalBodyOrigin, reader io.ReaderAt, span journalSpanSource, entry int) (*journalHead, error) {
	if head := d.shared[entry]; head != nil {
		head.lease.refs++
		return head, nil
	}
	header := d.header(entry)
	origin.offset = d.at + int64(d.start[entry])
	ref, err := origin.bodyRef(span, len(header))
	if err != nil {
		return nil, err
	}
	head := &journalHead{reader: reader, offset: origin.offset, rel: ref.Offset, size: uint16(len(header)),
		crc: crc32.Checksum(header, journalBodyChecksum)}
	if source, ok := origin.source.(interface {
		Retain() (io.ReaderAt, func(), error)
	}); !ok {
		head.lease = &spanLease{release: func() {}, refs: 1, key: [2]int64{ref.SpanStart, ref.SpanEnd}}
	} else if origin.state != nil {
		if head.lease, err = acquireSpanLease(origin.state, source, ref.SpanStart, ref.SpanEnd); err != nil {
			return nil, err
		}
	} else {
		_, release, err := source.Retain()
		if err != nil {
			return nil, err
		}
		head.lease = &spanLease{release: release, refs: 1, key: [2]int64{ref.SpanStart, ref.SpanEnd}}
	}
	d.shared[entry] = head
	return head, nil
}

// ref is the head's journal location, the BodyRef a snapshot carries for it.
func (h *journalHead) ref() clusterproposal.BodyRef {
	return clusterproposal.BodyRef{SpanStart: h.lease.key[0], SpanEnd: h.lease.key[1], Offset: h.rel, Size: uint32(h.size), CRC: h.crc}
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

func (m messageState) releaseJournalSource() {
	if m.cold != nil {
		m.cold.hotPayloads.remove(m.cold)
		if m.cold.lease != nil {
			m.cold.lease.unref()
		}
		if m.cold.head != nil {
			m.cold.head.lease.unref()
		}
	}
}

// ReleaseJournalSources runs after captured readers have been joined.
func (m *Machine) ReleaseJournalSources() {
	for _, entry := range m.state.DeadLetters {
		entry.Message.releaseJournalSource()
	}
	for _, queue := range m.state.Queues {
		for _, message := range queue.Ready {
			message.releaseJournalSource()
		}
		_ = queue.tail.each(func(message messageState) error {
			message.releaseJournalSource()
			return nil
		})
		for _, session := range queue.Sessions {
			for _, message := range session.Flights {
				message.releaseJournalSource()
			}
		}
	}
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
