package clusterqueue

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"slices"

	"github.com/maxpert/amqp-go/internal/clusterpayload"
)

// A dead letter's destination on another shard does not copy the body. It
// stores a borrowed envelope (kind 4) that names the custodian's dead letter,
// and the body stays where it is. When the borrowed message goes away, its key
// moves to an outbox until the custodian has been told to release the body.

const (
	// MaxBorrowedBatchBytes bounds the body of one PublishBorrowedDeadLetters command.
	MaxBorrowedBatchBytes = 32 << 10
	// MaxClearBorrowReleases bounds the records of one ClearBorrowReleases command
	// and the entries of one outbox page.
	MaxClearBorrowReleases = 64

	borrowedRecordHeader  = 4
	borrowReleaseFixed    = 8 + 8 + 1
	releaseCompactMinimum = 64
)

type borrowKey struct {
	custodian, deadLetter uint64
	queue                 string
}

func (r BorrowRelease) key() borrowKey { return borrowKey{r.Custodian, r.DeadLetter, r.Queue} }

func borrowKeyOf(ref clusterpayload.BorrowRef) borrowKey {
	return borrowKey{ref.Custodian, ref.DeadLetter, ref.Queue}
}

// nextBorrowedRecord splits the first `u32 len | envelope` off body.
func nextBorrowedRecord(body []byte) (env, rest []byte, ok bool) {
	if len(body) < borrowedRecordHeader {
		return nil, nil, false
	}
	size := binary.BigEndian.Uint32(body)
	if uint64(size) > uint64(len(body)-borrowedRecordHeader) {
		return nil, nil, false
	}
	end := borrowedRecordHeader + int(size)
	return body[borrowedRecordHeader:end], body[end:], true
}

// validBorrowedDeadLetters checks what a kind 26 command alone can show: every
// record is a well formed borrowed envelope for the command's own queue.
func validBorrowedDeadLetters(c QueueCommand) bool {
	if !validQueueName(c.Queue) || c.DeadLetterMove != 0 || c.DeadLetterUpdates != nil ||
		!onlyDeadLetterMetadata(c) || len(c.Body) == 0 || len(c.Body) > MaxBorrowedBatchBytes {
		return false
	}
	body := c.Body
	for count := 0; len(body) != 0; count++ {
		var env []byte
		var ok bool
		if env, body, ok = nextBorrowedRecord(body); !ok || count == MaxDeadLetterPublishBatchMessages {
			return false
		}
		if _, ref, err := clusterpayload.ParseBorrowedEnvelope(env, maxMessageBytes); err != nil || ref.Queue != c.Queue {
			return false
		}
	}
	return true
}

// EncodeBorrowedDeadLetters writes one to 32 borrowed envelopes for a durable
// destination queue. The reply bitmap, count and first failure code are those
// of a copy batch. A record whose key is already live or waiting in the outbox
// is accepted without a second message, so a retry is safe.
func EncodeBorrowedDeadLetters(queue string, incarnation QueueID, envelopes [][]byte) ([]byte, error) {
	if !validQueueName(queue) || len(envelopes) == 0 || len(envelopes) > MaxDeadLetterPublishBatchMessages {
		return nil, ErrInvalidCommand
	}
	size := 0
	for _, env := range envelopes {
		if _, ref, err := clusterpayload.ParseBorrowedEnvelope(env, maxMessageBytes); err != nil || ref.Queue != queue {
			return nil, ErrInvalidCommand
		}
		size += borrowedRecordHeader + len(env)
	}
	if size > MaxBorrowedBatchBytes {
		return nil, ErrCapacity
	}
	command := QueueCommand{Kind: PublishBorrowedDeadLetters, Queue: queue, Incarnation: incarnation}
	frame, err := commandFrame(&command, 0, size, nil)
	if err != nil {
		return nil, err
	}
	for _, env := range envelopes {
		frame = binary.BigEndian.AppendUint32(frame, uint32(len(env)))
		frame = append(frame, env...)
	}
	return frame, nil
}

// nextBorrowKey splits the first `u64 custodian | u64 deadLetter | u8 len |
// queue` off body.
func nextBorrowKey(body []byte) (key borrowKey, rest []byte, ok bool) {
	if len(body) < borrowReleaseFixed {
		return borrowKey{}, nil, false
	}
	size := int(body[16])
	if size == 0 || size > len(body)-borrowReleaseFixed {
		return borrowKey{}, nil, false
	}
	key = borrowKey{binary.BigEndian.Uint64(body), binary.BigEndian.Uint64(body[8:]), string(body[borrowReleaseFixed : borrowReleaseFixed+size])}
	return key, body[borrowReleaseFixed+size:], key.custodian != 0 && key.deadLetter != 0 && validQueueName(key.queue)
}

func validClearBorrowReleases(c QueueCommand) bool {
	if c.Queue != "" || c.Incarnation != 0 || c.DeadLetterMove != 0 || c.DeadLetterUpdates != nil ||
		!onlyDeadLetterMetadata(c) || len(c.Body) == 0 {
		return false
	}
	body := c.Body
	for count := 0; len(body) != 0; count++ {
		var ok bool
		if _, body, ok = nextBorrowKey(body); !ok || count == MaxClearBorrowReleases {
			return false
		}
	}
	return true
}

// EncodeClearBorrowReleases names up to 64 outbox entries to drop. A key that
// is not in the outbox is skipped, and the outbox's own byte count is the one
// given back, so the command carries only keys.
func EncodeClearBorrowReleases(releases []BorrowRelease) ([]byte, error) {
	if len(releases) == 0 || len(releases) > MaxClearBorrowReleases {
		return nil, ErrInvalidCommand
	}
	var body []byte
	for _, r := range releases {
		if r.Custodian == 0 || r.DeadLetter == 0 || !validQueueName(r.Queue) || len(r.Queue) > 255 {
			return nil, ErrInvalidCommand
		}
		body = binary.BigEndian.AppendUint64(body, r.Custodian)
		body = binary.BigEndian.AppendUint64(body, r.DeadLetter)
		body = append(append(body, byte(len(r.Queue))), r.Queue...)
	}
	command := QueueCommand{Kind: ClearBorrowReleases}
	frame, err := commandFrame(&command, 0, len(body), nil)
	if err != nil {
		return nil, err
	}
	return append(frame, body...), nil
}

// applyBorrowedPublish stores each record as a borrowed message. The caller
// has checked the version and found the queue.
func (m *Machine) applyBorrowedPublish(q *queueState, c QueueCommand) QueueResponse {
	if !q.Spec.Durable {
		return failure(ErrInvalidCommand)
	}
	var result QueueResponse
	stateless := c.stateless()
	pastLimit := statelessPastLimit(q, stateless)
	body := c.Body
	for i := 0; len(body) != 0; i++ {
		var env []byte
		env, body, _ = nextBorrowedRecord(body)
		if code, dropped := m.borrowDeadLetter(q, env, stateless, pastLimit); code == "" {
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

// borrowDeadLetter stores the loan env in q, or reports why not. dropped
// reports a stateless record that a full classic q dropped: no loan is stored,
// and the outbox releases the custodian's body as for a copy q already held.
func (m *Machine) borrowDeadLetter(q *queueState, env []byte, stateless, pastLimit bool) (code string, dropped bool) {
	s := &m.state
	_, ref, _ := clusterpayload.ParseBorrowedEnvelope(env, maxMessageBytes)
	key := borrowKeyOf(ref)
	if _, live := s.borrows[key]; live {
		return "", false
	}
	if _, waiting := s.releaseIndex[key]; waiting {
		return "", false
	}
	if _, copied := s.copyIndex[copyKey{ref.Custodian, ref.DeadLetter, q.ID}]; copied {
		// The queue already holds this dead letter. Store no loan: release
		// the custodian's body at once. This needs no room, so it also runs
		// at the cap.
		s.appendBorrowRelease(key, 0)
		return "", false
	}
	if q.atRejectLimit(pastLimit) {
		if stateless {
			s.appendBorrowRelease(key, 0)
			return "", true
		}
		return errorsToCode[ErrMaxLength], false
	}
	if s.splicedBytes+s.borrowedBytes+uint64(len(env)) > maxSplicedBytes {
		return errorsToCode[ErrCapacity], false
	}
	admission, err := m.publishAdmission(q, len(env), deadLetterPublishCredit{})
	if err != nil {
		return errorsToCode[err], false
	}
	if s.borrows == nil {
		s.borrows = make(map[borrowKey]struct{})
	}
	s.borrows[key] = struct{}{}
	s.borrowedBytes += uint64(len(env))
	s.addCopyKey(ref.Custodian, ref.DeadLetter, q.ID)
	m.appendReady(q, messageState{ID: q.LastMessage + 1, Body: bytes.Clone(env), Borrowed: true}, admission, 0, len(env))
	return "", false
}

// queueBorrowRelease moves a removed borrowed message's key and charge to the
// outbox. Apply and restore have already parsed the envelope, so it cannot fail.
func (m *Machine) queueBorrowRelease(env []byte) {
	s := &m.state
	_, ref, err := clusterpayload.ParseBorrowedEnvelope(env, maxMessageBytes)
	if err != nil {
		return
	}
	key := borrowKeyOf(ref)
	delete(s.borrows, key)
	s.appendBorrowRelease(key, uint32(len(env)))
}

// appendBorrowRelease queues key in the outbox. Bytes is zero for a loan that
// was never stored because the queue already held a copy or dropped it.
func (s *machineState) appendBorrowRelease(key borrowKey, bytes uint32) {
	if s.releaseIndex == nil {
		s.releaseIndex = make(map[borrowKey]int)
	}
	s.releaseIndex[key] = len(s.BorrowReleases)
	s.BorrowReleases = append(s.BorrowReleases, BorrowRelease{Custodian: key.custodian, DeadLetter: key.deadLetter, Queue: key.queue, Bytes: bytes})
}

func (m *Machine) clearBorrowReleases(body []byte) QueueResponse {
	s := &m.state
	for len(body) != 0 {
		var key borrowKey
		key, body, _ = nextBorrowKey(body)
		at, waiting := s.releaseIndex[key]
		if !waiting {
			continue
		}
		s.borrowedBytes -= uint64(s.BorrowReleases[at].Bytes)
		s.BorrowReleases[at] = BorrowRelease{}
		delete(s.releaseIndex, key)
		s.releaseRemoved++
	}
	if s.releaseRemoved >= releaseCompactMinimum && s.releaseRemoved*2 >= len(s.BorrowReleases) {
		s.compactBorrowReleases()
	}
	return QueueResponse{}
}

// compactBorrowReleases drops the cleared slots into a new slice. Captured
// pages never see the old one change.
func (s *machineState) compactBorrowReleases() {
	live := liveBorrowReleases(s.BorrowReleases)
	s.releaseIndex = make(map[borrowKey]int, len(live))
	for i, r := range live {
		s.releaseIndex[r.key()] = i
	}
	s.BorrowReleases, s.releaseRemoved = live, 0
}

// liveBorrowReleases returns a fresh slice of the entries that are not cleared.
func liveBorrowReleases(all []BorrowRelease) []BorrowRelease {
	var live []BorrowRelease
	for _, r := range all {
		if r.Custodian != 0 {
			live = append(live, r)
		}
	}
	return live
}

// HasBorrowReleases is an advisory check for the release worker.
func (m *Machine) HasBorrowReleases() bool {
	return len(m.state.BorrowReleases) > m.state.releaseRemoved
}

// CaptureBorrowReleasePage copies up to 64 outbox entries in order, starting at
// slot after. The returned cursor is the slot to continue from, or 0 once the
// scan has reached the end. A cursor past the end, such as one that a
// compaction invalidated, starts over, so a compaction can cause a re-scan
// but never a permanently skipped entry. It copies under the caller's lock
// and the encoder touches no machine state.
func (m *Machine) CaptureBorrowReleasePage(after int) (func() ([]byte, error), int) {
	all := m.state.BorrowReleases
	if after < 0 || after > len(all) {
		after = 0
	}
	var page []BorrowRelease
	next := after
	for ; next < len(all) && len(page) < MaxClearBorrowReleases; next++ {
		if all[next].Custodian != 0 {
			page = append(page, all[next])
		}
	}
	if next >= len(all) {
		next = 0
	}
	return func() ([]byte, error) {
		release := borrowReleasePage{Releases: page}
		var scratch [metaScratchBytes]byte
		meta, err := release.MarshalMsg(scratch[:0])
		if err != nil {
			return nil, err
		}
		return appendFrame(frameTag, kindBorrowReleasePage, 0, meta, 0, nil)
	}, next
}

// DecodeBorrowReleasePage reads a page from CaptureBorrowReleasePage.
func DecodeBorrowReleasePage(frame []byte) ([]BorrowRelease, error) {
	kind, flags, meta, body, err := parseFrame(frame, frameTag)
	if err != nil || kind != kindBorrowReleasePage || flags != 0 || len(body) != 0 {
		return nil, ErrInvalidCommand
	}
	var release borrowReleasePage
	if rest, err := release.UnmarshalMsg(meta); err != nil || len(rest) != 0 {
		return nil, ErrInvalidCommand
	}
	page := release.Releases
	for _, r := range page {
		if r.Custodian == 0 || r.DeadLetter == 0 || !validQueueName(r.Queue) {
			return nil, ErrInvalidCommand
		}
	}
	return page, nil
}

var errInvalidBorrowSnapshot = errors.New("invalid borrowed state in snapshot")

// validateBorrowReleases checks the outbox of a restored state and rebuilds its
// index and its share of borrowedBytes. It runs before any message is checked,
// so a key that is both waiting here and live is found when the message is.
func (s *machineState) validateBorrowReleases() error {
	if len(s.BorrowReleases) == 0 {
		return nil
	}
	s.releaseIndex = make(map[borrowKey]int, len(s.BorrowReleases))
	for i, r := range s.BorrowReleases {
		if r.Custodian == 0 || r.DeadLetter == 0 || !validQueueName(r.Queue) || len(r.Queue) > 255 ||
			r.Bytes > maxMessageBytes {
			return fmt.Errorf("%w: bad outbox entry", errInvalidBorrowSnapshot)
		}
		if _, dup := s.releaseIndex[r.key()]; dup {
			return fmt.Errorf("%w: duplicate outbox key", errInvalidBorrowSnapshot)
		}
		s.releaseIndex[r.key()] = i
		s.borrowedBytes += uint64(r.Bytes)
	}
	s.BorrowReleases = slices.Clip(s.BorrowReleases)
	return nil
}

// registerBorrow checks a restored borrowed message with the parser that apply
// uses, and rebuilds the live set. container is the queue that holds it, or the
// source of a pending dead letter.
func (s *machineState) registerBorrow(container string, message messageState) error {
	if message.cold != nil || message.LogicalSize != 0 || message.Spliced != 0 {
		return fmt.Errorf("%w: unexpected borrowed message", errInvalidBorrowSnapshot)
	}
	_, ref, err := clusterpayload.ParseBorrowedEnvelope(message.Body, maxMessageBytes)
	if err != nil || ref.Queue != container {
		return fmt.Errorf("%w: bad envelope", errInvalidBorrowSnapshot)
	}
	key := borrowKeyOf(ref)
	if _, dup := s.borrows[key]; dup {
		return fmt.Errorf("%w: duplicate key", errInvalidBorrowSnapshot)
	}
	if _, waiting := s.releaseIndex[key]; waiting {
		return fmt.Errorf("%w: key is live and in the outbox", errInvalidBorrowSnapshot)
	}
	if s.borrows == nil {
		s.borrows = make(map[borrowKey]struct{})
	}
	s.borrows[key] = struct{}{}
	s.borrowedBytes += uint64(len(message.Body))
	return nil
}
