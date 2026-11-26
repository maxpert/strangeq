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

func (origin journalBodyOrigin) message(id MessageID, body []byte) (messageState, error) {
	span, spanned := hasJournalSpan(origin.source)
	if origin.source == nil || len(body) == 0 || !spanned && len(body) < minJournalBodyBytes {
		return messageState{ID: id, Body: bytes.Clone(body)}, nil
	}
	var ref clusterproposal.BodyRef
	if spanned {
		var err error
		if ref, err = origin.bodyRef(span, len(body)); err != nil {
			return messageState{}, err
		}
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
	cold := &journalBody{
		journalBodyOrigin: coldOrigin,
		size:              len(body),
		checksum:          checksum,
		ref:               ref,
	}
	if source, ok := origin.source.(interface {
		Retain() (io.ReaderAt, func(), error)
	}); ok {
		if spanned && origin.state != nil {
			lease, err := acquireSpanLease(origin.state, source, ref.SpanStart, ref.SpanEnd)
			if err != nil {
				return messageState{}, err
			}
			cold.lease = lease
		} else {
			_, release, err := source.Retain()
			if err != nil {
				return messageState{}, err
			}
			// Encoders use the immutable reader. Their separate Group pin
			// lasts through encoding even if an ACK releases this owner. The
			// lease is unmapped: no other body finds it by span.
			cold.lease = &spanLease{release: release, refs: 1}
		}
	}
	if _, ok := origin.source.(assignmentJournalEntry); ok && large && len(body) <= maxAssignmentReferenceBody {
		digest := sha256.Sum256(body)
		cold.assignmentDigest = &digest
	}
	message := messageState{ID: id, cold: cold}
	if large {
		// Retain only after checksum provenance and source ownership exist.
		// Certified commands share one charged backing; other callers get a copy.
		origin.hotPayloads.admit(cold, body, origin.hotCommand)
	} else if origin.state != nil && origin.state.inlineBytes+uint64(len(body)) <= maxInlineBodyBytes {
		// A cache only. The cold body stays authoritative and nothing replicated reads this copy.
		message.Body, message.inline = bytes.Clone(body), true
		origin.state.inlineBytes += uint64(len(body))
	}
	return message, nil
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

func (d Delivery) appendBody(frame []byte) ([]byte, error) {
	if d.cold == nil || d.Body != nil {
		return append(frame, d.Body...), nil
	}
	start := len(frame)
	frame = frame[:start+d.cold.size]
	if !d.cold.hotPayloads.copyBody(d.cold, frame[start:]) {
		if err := d.cold.read(frame[start:]); err != nil {
			return nil, err
		}
	}
	return frame, nil
}

// Snapshot encoding continues to see the original message representation.
// The caller serializes machine operations and clears the borrowed slices on exit.
func (s *machineState) loadJournalBodies() error {
	scratch := make([]byte, int(s.coldBytes))
	load := func(message *messageState) error {
		if message.cold == nil || message.inline {
			return nil
		}
		size := message.cold.size
		if size > len(scratch) {
			return errors.New("journal queue body accounting mismatch")
		}
		body := scratch[:size:size]
		if err := message.cold.read(body); err != nil {
			return err
		}
		message.Body = body
		scratch = scratch[size:]
		return nil
	}
	for _, queue := range s.Queues {
		for i := range queue.Ready {
			if err := load(&queue.Ready[i]); err != nil {
				return err
			}
		}
		for _, session := range queue.Sessions {
			for attempt, message := range session.Flights {
				if message.cold == nil || message.inline {
					continue
				}
				if err := load(&message); err != nil {
					return err
				}
				session.Flights[attempt] = message
			}
		}
	}
	for id, entry := range s.DeadLetters {
		if err := load(&entry.Message); err != nil {
			return err
		}
		s.putDeadLetter(id, entry)
	}
	if len(scratch) != 0 {
		return errors.New("journal queue body accounting mismatch")
	}
	return nil
}

func (s *machineState) clearJournalBodies() {
	for id, entry := range s.DeadLetters {
		if entry.Message.cold != nil && !entry.Message.inline {
			entry.Message.Body = nil
			s.putDeadLetter(id, entry)
		}
	}
	for _, queue := range s.Queues {
		for i := range queue.Ready {
			if queue.Ready[i].cold != nil && !queue.Ready[i].inline {
				queue.Ready[i].Body = nil
			}
		}
		for _, session := range queue.Sessions {
			for attempt, message := range session.Flights {
				if message.cold != nil && !message.inline {
					message.Body = nil
					session.Flights[attempt] = message
				}
			}
		}
	}
}
