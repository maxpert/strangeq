package clusterqueue

import (
	"encoding/binary"
	"slices"

	"github.com/maxpert/amqp-go/internal/clusterpayload"
)

const (
	// MaxDeadLetterRefBatchBytes bounds the records of one command. Under
	// journal pressure every node admits these commands against a shared
	// ceiling, so the bound keeps the uncharged in-flight entries small.
	MaxDeadLetterRefBatchBytes    = 64 << 10
	MaxDeadLetterRefBatchMessages = MaxDeadLetterPublishBatchMessages
	deadLetterRefRecordHeader     = 16
	// minPackedPayload is where a packed payload stops being "small packed".
	minPackedPayload = 32 << 10
)

// DeadLetterRefRecord moves one pending dead letter into the batch's queue by
// reference. Skip is the header length of the envelope the message stores now.
// Prefix replaces it. The rest of the stored envelope is shared, not copied.
type DeadLetterRefRecord struct {
	Move   uint64
	Skip   uint32
	Prefix []byte
}

func (r DeadLetterRefRecord) WireBytes() int { return deadLetterRefRecordHeader + len(r.Prefix) }

// EncodeDeadLetterRefMoves writes ordered by-reference moves for one durable
// target. Its reply has the same bitmap, count and first failure code as a
// copy batch. A move that needs a larger journal share than the shard allows
// fails alone with ErrCapacity and stays pending.
func EncodeDeadLetterRefMoves(queue string, incarnation QueueID, records []DeadLetterRefRecord) ([]byte, error) {
	if !validQueueName(queue) || len(records) == 0 || len(records) > MaxDeadLetterRefBatchMessages {
		return nil, ErrInvalidCommand
	}
	size := 0
	for _, record := range records {
		if !validDeadLetterRef(record.Move, record.Skip, record.Prefix) {
			return nil, ErrInvalidCommand
		}
		size += record.WireBytes()
	}
	if size > MaxDeadLetterRefBatchBytes {
		return nil, ErrCapacity
	}
	command := QueueCommand{Kind: MoveDeadLetterRefs, Queue: queue, Incarnation: incarnation}
	frame, err := commandFrame(&command, 0, size, nil)
	if err != nil {
		return nil, err
	}
	for _, record := range records {
		frame = binary.BigEndian.AppendUint64(frame, record.Move)
		frame = binary.BigEndian.AppendUint32(frame, record.Skip)
		frame = binary.BigEndian.AppendUint32(frame, uint32(len(record.Prefix)))
		frame = append(frame, record.Prefix...)
	}
	return frame, nil
}

// validDeadLetterRef checks what the command alone can show: the prefix must
// be a well formed envelope header of a known kind with a full content header.
func validDeadLetterRef(move uint64, skip uint32, prefix []byte) bool {
	if move == 0 || skip < 7 || len(prefix) < 7 || len(prefix) > maxMessageBytes {
		return false
	}
	switch prefix[0] {
	case clusterpayload.RawEnvelope, clusterpayload.PackedEnvelope, clusterpayload.SmallPackedEnvelope:
	default:
		return false
	}
	header := uint64(binary.BigEndian.Uint32(prefix[3:7]))
	return header >= 14 && 7+uint64(prefix[1])+uint64(prefix[2])+header == uint64(len(prefix))
}

// nextDeadLetterRef splits the first record off body. ok is false if it is malformed.
func nextDeadLetterRef(body []byte) (move uint64, skip uint32, prefix, rest []byte, ok bool) {
	if len(body) < deadLetterRefRecordHeader {
		return 0, 0, nil, nil, false
	}
	size := binary.BigEndian.Uint32(body[12:16])
	if size > uint32(len(body)-deadLetterRefRecordHeader) {
		return 0, 0, nil, nil, false
	}
	end := deadLetterRefRecordHeader + int(size)
	move, skip, prefix = binary.BigEndian.Uint64(body), binary.BigEndian.Uint32(body[8:12]), body[deadLetterRefRecordHeader:end]
	return move, skip, prefix, body[end:], validDeadLetterRef(move, skip, prefix)
}

func validDeadLetterRefMoves(c QueueCommand) bool {
	if !validQueueName(c.Queue) || c.DeadLetterMove != 0 || c.DeadLetterUpdates != nil ||
		!onlyDeadLetterMetadata(c) || len(c.Body) == 0 || len(c.Body) > MaxDeadLetterRefBatchBytes {
		return false
	}
	body := c.Body
	for count := 0; len(body) != 0; count++ {
		var ok bool
		if _, _, _, body, ok = nextDeadLetterRef(body); !ok || count == MaxDeadLetterRefBatchMessages {
			return false
		}
	}
	return true
}

// applyDeadLetterRefMoves applies each record in order. The batch reply is
// that of a copy batch: a record that cannot apply stays pending and later
// records still run. Every input is replicated state or the command, so all
// replicas build the same envelope whatever their local body representation.
func (m *Machine) applyDeadLetterRefMoves(q *queueState, c QueueCommand) QueueResponse {
	if !q.Spec.Durable {
		return failure(ErrInvalidCommand)
	}
	var result QueueResponse
	stateless := c.stateless()
	pastLimit := statelessPastLimit(q, stateless)
	body := c.Body
	for i := 0; len(body) != 0; i++ {
		var move uint64
		var skip uint32
		var prefix []byte
		move, skip, prefix, body, _ = nextDeadLetterRef(body)
		if code, dropped := m.moveDeadLetterByReference(q, move, int(skip), prefix, stateless, pastLimit); code == "" {
			result.Count++
			result.DeadLetterApplied |= uint64(1) << i
			if dropped {
				result.DeadLetterDropped |= uint64(1) << i
			}
		} else if result.Code == "" {
			result.Code = code
		}
	}
	return result
}

// moveDeadLetterByReference moves dead letter id into q, or reports why not.
// dropped reports a stateless record that a full classic q dropped: the entry
// completes for q and nothing is stored.
func (m *Machine) moveDeadLetterByReference(
	q *queueState, id uint64, skip int, prefix []byte, stateless, pastLimit bool,
) (code string, dropped bool) {
	s := &m.state
	entry, ok := s.DeadLetters[id]
	if !ok {
		return "", false
	}
	if _, pending := slices.BinarySearch(entry.Remaining, q.name); !pending {
		return "", false
	}
	if _, lent := slices.BinarySearch(entry.Lent, q.name); lent || entry.Message.Borrowed {
		// A lent destination takes no copy (its borrowed message would never
		// exist), and a borrowed message has no body to share.
		return errorsToCode[ErrInvalidCommand], false
	}
	src := entry.Message
	if !refMoveMatches(&src, skip, prefix) {
		return errorsToCode[ErrInvalidCommand], false
	}
	full := q.atRejectLimit(pastLimit)
	if full && stateless {
		// A drop takes no room, so it comes before the splice cap.
		m.updateDeadLetter(DeadLetterUpdate{ID: id, Completed: q.name})
		return "", true
	}
	movedStored, movedLogical, fits := s.refMoveFits(&entry, skip, prefix)
	if !fits {
		return errorsToCode[ErrCapacity], false
	}

	if full {
		return errorsToCode[ErrMaxLength], false
	}
	copyBytes, copySlots := src.deadLetterCopyCredit()
	credit := deadLetterPublishCredit{copyBytes: copyBytes, copySlots: copySlots}
	if len(entry.Remaining) == 1 && len(entry.Lent) == 0 {
		credit.bodyBytes = uint64(src.logicalBodySize()) + uint64(src.DeadLetterReserve)
		credit.bodySlots = 1
	}
	admission, err := m.publishAdmission(q, max(movedLogical, movedStored), credit)
	if err != nil {
		return errorsToCode[err], false
	}
	m.appendReady(q, src.spliced(q.LastMessage+1, skip, prefix, s), admission, movedLogical, movedStored)
	if len(entry.Remaining) > 1 && copySlots != 0 {
		m.releaseDeadLetterCopyCredit(src)
		entry.Message.DeadLetterCopyUsed = true
		s.putDeadLetter(id, entry)
	}
	m.updateDeadLetter(DeadLetterUpdate{ID: id, Completed: q.name})
	return "", false
}

// refMoveMatches checks the header a by-reference move puts on src. A headed
// source has no header in its journal record, so the move must replace
// exactly the head.
func refMoveMatches(src *messageState, skip int, prefix []byte) bool {
	stored := src.bodySize()
	return skip <= stored && (src.Head == 0 || skip == int(src.Head)) && refPrefixMatches(prefix, stored, src.LogicalSize, skip)
}

// refMoveFits sizes the message a by-reference move of entry makes, and
// reports whether it fits a message and the shard's splice cap.
func (s *machineState) refMoveFits(entry *pendingDeadLetter, skip int, prefix []byte) (movedStored, movedLogical int, fits bool) {
	src := &entry.Message
	movedStored = src.bodySize() - skip + len(prefix)
	if src.LogicalSize != 0 {
		movedLogical = src.LogicalSize - skip + len(prefix)
	}
	splicedSize := uint64(len(prefix)) + uint64(max(0, int(src.Spliced)+int(src.Head)-skip))
	// The last destination's completion removes the source and gives back its
	// own prefix, so only the net growth counts against the cap. A lender keeps
	// the source, so then nothing is given back.
	released := uint64(0)
	if len(entry.Remaining) == 1 && len(entry.Lent) == 0 {
		released = uint64(src.Spliced)
	}
	fits = movedStored <= maxMessageBytes && movedLogical <= maxMessageBytes &&
		s.splicedBytes+s.borrowedBytes+splicedSize <= maxSplicedBytes+released
	return movedStored, movedLogical, fits
}

// refPrefixMatches checks the new header against the source's class. The
// machine cannot see the stored kind byte, so it derives the class from the
// replicated sizes: an unpacked source is raw, a packed one is small packed
// below 32 KiB of payload. The header's body-size field must equal the payload
// that the shared bytes will deliver.
func refPrefixMatches(prefix []byte, stored, logical, skip int) bool {
	payload := stored - skip
	want := byte(clusterpayload.RawEnvelope)
	if logical != 0 {
		payload = logical - skip
		want = clusterpayload.PackedEnvelope
		if payload < minPackedPayload {
			want = clusterpayload.SmallPackedEnvelope
		}
	}
	props := 7 + int(prefix[1]) + int(prefix[2])
	return prefix[0] == want && payload >= 0 && binary.BigEndian.Uint64(prefix[props+4:props+12]) == uint64(payload)
}
