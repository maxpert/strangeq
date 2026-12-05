package clusterqueue

import (
	"errors"
	"fmt"
	"maps"
	"slices"

	"github.com/maxpert/amqp-go/internal/clusterpayload"
)

// Reserve wire space for the Raft envelope and protocol-specific shard state.
const maxSnapshotBytes = 112 << 20

var errIndexedStateNeedsRefSnapshot = errors.New("indexed queue state needs a ref snapshot")

const (
	snapshotSessionFraming = 512
	snapshotQueueFraming   = 256
	// refSnapshotMessageBytes is the v3 cost of one message: a BodyRef plus its index entry.
	refSnapshotMessageBytes = 16
	// snapshotHeadedBytes is what a headed record adds: its uvarint head length, and the ref of its
	// head. Messages that share a head share that ref, so this is an upper bound.
	snapshotHeadedBytes = 2 + refSnapshotMessageBytes
	// sessionRingBytes bounds what a session's outcome ring adds to its record.
	sessionRingBytes = sessionRingSize * 96
)

// CloneForSnapshot copies the mutable containers used by the snapshot encoder.
// The caller serializes capture with apply and restore. Payloads, arguments and
// journal references are shared because their contents remain immutable.
func (m *Machine) CloneForSnapshot() Machine {
	captured := *m
	// A capture is encoded, never applied: it has no head expiries to tell.
	captured.headExpiry = nil
	captured.state.Queues = maps.Clone(m.state.Queues)
	captured.state.DeadLetters = maps.Clone(m.state.DeadLetters)
	captured.state.deadLetterPending = maps.Clone(m.state.deadLetterPending)
	// Enqueuer values hold no pointers, so a shallow clone is a full copy.
	captured.state.enqueuers = maps.Clone(m.state.enqueuers)
	// CopyKeys is only resliced at the head and appended to, never written in
	// place, so the capture shares its array.
	// Apply clears outbox slots in place, so the capture gets its own copy of
	// the live entries only.
	captured.state.BorrowReleases = liveBorrowReleases(m.state.BorrowReleases)
	for name, original := range captured.state.Queues {
		queue := *original
		queue.Ready = slices.Clone(original.Ready)
		queue.tail = original.tail.capture()
		queue.readyBuf, queue.readyFront = nil, 0
		queue.expirations = maps.Clone(original.expirations)
		queue.Sessions = maps.Clone(original.Sessions)
		for id, originalSession := range queue.Sessions {
			session := *originalSession
			session.Flights = maps.Clone(originalSession.Flights)
			// Apply overwrites ring slots in place.
			session.Ring = slices.Clone(originalSession.Ring)
			queue.Sessions[id] = &session
		}
		captured.state.Queues[name] = &queue
	}
	return captured
}

// Snapshot and AppendSnapshot always refuse: the machine's state is indexed, so only
// CaptureRefSnapshot writes it.
func (m *Machine) Snapshot() ([]byte, error) { return nil, errIndexedStateNeedsRefSnapshot }

func (m *Machine) AppendSnapshot(dst []byte, prefixes ...[]byte) ([]byte, error) {
	return nil, errIndexedStateNeedsRefSnapshot
}

// EstimatedSnapshotBytes estimates the encoded live queue image: refs plus the bodies that have
// no ref, which are written inline.
func (m *Machine) EstimatedSnapshotBytes() uint64 {
	s := &m.state
	return 64 + s.messages*refSnapshotMessageBytes + s.sessions*(snapshotSessionFraming+sessionRingBytes) +
		uint64(len(s.Queues))*snapshotQueueFraming + s.deadLetterPlanBytes + s.unrefBytes + s.splicedBytes + s.borrowedBytes +
		s.headed*snapshotHeadedBytes +
		uint64(len(s.enqueuers))*enqueuerRecordBytes + uint64(len(s.CopyKeys))*copyKeyRecordBytes
}

// Restore is RestoreRefs for a state with no refs.
func (m *Machine) Restore(data []byte) error { return m.RestoreRefs(data, nil, nil) }

// swapState installs a fully built state, then releases the old state's leases.
func (m *Machine) swapState(state *machineState) {
	old := Machine{state: m.state}
	stats := m.state.stats
	m.state = *state
	m.state.stats = stats
	if m.headExpiry != nil {
		for name, q := range old.state.Queues {
			m.forgetHead(name, q)
		}
		for name, q := range m.state.Queues {
			m.noteHead(name, q)
		}
	}
	old.ReleaseJournalSources()
}

func (s *machineState) validate() error {
	if len(s.Queues) > maxQueues {
		return ErrCapacity
	}
	if err := s.validateBorrowReleases(); err != nil {
		return err
	}
	if err := s.validateDedup(); err != nil {
		return err
	}
	ids := make(map[QueueID]bool, len(s.Queues))
	for name, q := range s.Queues {
		if !validQueueName(name) || q == nil || q.ID == 0 || q.ID > s.LastQueue ||
			ids[q.ID] || len(q.Spec.Arguments) > maxArgumentsBytes {
			return errors.New("invalid queue in snapshot")
		}
		ids[q.ID] = true
		q.name = name
		if !q.Spec.valid() {
			return errors.New("invalid queue policy in snapshot")
		}
		if err := s.validateQueue(q); err != nil {
			return fmt.Errorf("snapshot queue %q: %w", name, err)
		}
	}
	if err := s.validateDeadLetters(); err != nil {
		return err
	}
	if s.splicedBytes+s.borrowedBytes > maxSplicedBytes {
		return ErrCapacity
	}
	return nil
}

func (s *machineState) validateQueue(q *queueState) error {
	s.sessions += uint64(len(q.Sessions))
	if s.sessions > maxSessions {
		return ErrCapacity
	}
	if q.LastAssignedSession > q.LastSession {
		return errors.New("invalid consumer assignment cursor in snapshot")
	}
	if q.LastActiveUnixNS < 0 {
		return errors.New("invalid queue activity timestamp in snapshot")
	}
	if len(q.exclusiveOwner) > 128 || (q.exclusiveOwner != "" && !q.Spec.Exclusive) {
		return errors.New("invalid exclusive owner in snapshot")
	}
	// Ready is in strictly increasing ID order, so only flights need a set to find a repeated ID.
	var prev MessageID
	ready := func(message messageState) error {
		if message.ID <= prev {
			return errors.New("invalid message in snapshot")
		}
		prev = message.ID
		if err := s.validateMessage(q, nil, message); err != nil {
			return err
		}
		q.readyBytes += uint64(message.logicalBodySize())
		return nil
	}
	for _, message := range q.Ready {
		if err := ready(message); err != nil {
			return err
		}
	}
	if err := q.tail.each(ready); err != nil {
		return err
	}
	messages := make(map[MessageID]bool)
	attempts := make(map[AttemptID]bool)
	for id, sess := range q.Sessions {
		if id == 0 || id > q.LastSession || sess == nil || sess.Owner == "" || len(sess.Owner) > 128 ||
			sess.Deadline <= 0 || (sess.Gateway.Node == 0) != (sess.Gateway.Boot == 0) {
			return errors.New("invalid session in snapshot")
		}
		s.noteGateway(sess.Gateway)
		if sess.Consumer {
			if sess.Prefetch == 0 {
				return errors.New("snapshot consumer has no delivery credit")
			}
			q.consumers++
			q.hadConsumer = true
			if sess.Exclusive {
				if q.exclusiveConsumer {
					return errors.New("snapshot queue has multiple exclusive consumers")
				}
				q.exclusiveConsumer = true
			}
		} else if sess.Exclusive {
			return errors.New("snapshot non-consumer session is exclusive")
		}
		if sess.AutoAssign {
			if !sess.Consumer || sess.Prefetch > MaxConsumerCredit ||
				sess.RegisteredCredit == 0 || sess.RegisteredCredit > MaxConsumerCredit ||
				len(sess.Flights) > MaxConsumerCredit ||
				sess.AssignedThrough > q.LastAttempt || isPullCommand(sess.LastKey.Kind) {
				return errors.New("invalid registered consumer in snapshot")
			}
			if len(sess.Flights) < int(sess.RegisteredCredit) {
				q.pushEligible = append(q.pushEligible, id)
			}
		} else if sess.AssignedThrough != 0 || sess.RegisteredCredit != 0 ||
			uint64(len(sess.Flights)) > uint64(sess.Prefetch) {
			return errors.New("invalid pull consumer in snapshot")
		}
		if err := validateOutcome(q, sess, s.messageCap()); err != nil {
			return err
		}
		if err := s.validateRing(q, sess); err != nil {
			return err
		}
		for id, message := range sess.Flights {
			if id == 0 || id > q.LastAttempt || attempts[id] || sess.AutoAssign && id > sess.AssignedThrough {
				return errors.New("invalid delivery attempt in snapshot")
			}
			attempts[id] = true
			if err := s.validateMessage(q, messages, message); err != nil {
				return err
			}
			q.unacked++
		}
	}
	if q.exclusiveConsumer && q.consumers > 1 {
		return errors.New("snapshot queue has exclusive consumer alongside other consumers")
	}
	slices.Sort(q.pushEligible)
	for id, exp := range q.expirations {
		if exp <= 0 || !messages[id] && !q.readyHas(id) {
			return errors.New("invalid message expiration in snapshot")
		}
	}
	return nil
}

func (s *machineState) validateMessage(q *queueState, seen map[MessageID]bool, message messageState) error {
	if message.ID == 0 || message.ID > q.LastMessage || seen[message.ID] || seen != nil && q.readyHas(message.ID) || message.DeadLetterReserve != q.Spec.DeadLetter.reserve(q.name) || message.DeadLetterCopyUsed {
		return errors.New("invalid message in snapshot")
	}
	if seen != nil {
		seen[message.ID] = true
	}
	return s.accountSnapshotMessage(message, q.name)
}

// accountSnapshotMessage counts a restored message. container is the queue
// that holds it, or the source of a pending dead letter.
func (s *machineState) accountSnapshotMessage(message messageState, container string) error {
	if message.bodySize() > maxMessageBytes {
		return errors.New("invalid message size in snapshot")
	}
	if message.Borrowed {
		if err := s.registerBorrow(container, message); err != nil {
			return err
		}
	}
	if message.LogicalSize != 0 {
		logical := message.LogicalSize
		// A body that lives in the journal is not read here. Its CRC is checked on every read.
		// A spliced body's header boundary is only known to the worker that
		// moved it, so apply cannot promise the whole envelope validates.
		if message.cold == nil && message.Spliced == 0 {
			var err error
			if logical, err = clusterpayload.ValidateEnvelope(message.Body); err != nil || logical != message.LogicalSize {
				return errors.New("invalid compressed message in snapshot")
			}
		}
		if logical <= message.bodySize() || logical > maxMessageBytes {
			return errors.New("invalid compressed message in snapshot")
		}
		s.packingSavings += uint64(logical - message.bodySize())
	}
	if message.Head != 0 && (message.Spliced != 0 || message.LogicalSize != 0 || message.Borrowed ||
		int(message.Head) >= message.bodySize()) {
		return errors.New("invalid headed message in snapshot")
	}
	if message.Spliced != 0 {
		if int(message.Spliced) > message.bodySize() {
			return errors.New("invalid spliced message in snapshot")
		}
		s.splicedBytes += uint64(message.Spliced)
		if s.splicedBytes+s.borrowedBytes > maxSplicedBytes {
			return ErrCapacity
		}
	}
	if message.cold != nil {
		s.coldBytes += uint64(message.cold.size)
	} else {
		s.unrefBytes += uint64(message.bodySize())
	}
	if message.Head != 0 {
		s.headed++
	}
	s.messages++
	s.bodies += uint64(message.logicalBodySize()) + uint64(message.DeadLetterReserve)
	copyBytes, copySlots := message.deadLetterCopyCredit()
	s.deadLetterCopyBytes += copyBytes
	s.deadLetterCopySlots += copySlots
	if s.messages > s.messageCap() || s.bodies > s.bodyCap()+maxDeadLetterReserve {
		return ErrCapacity
	}
	return nil
}

func validateOutcome(q *queueState, sess *sessionState, messageCap uint64) error {
	last := sess.Last
	if last.Ready > messageCap || (last.Ready != 0 && sess.LastKey.Kind != ClaimMessage && sess.LastKey.Kind != ClaimBatch && sess.LastKey.Kind != AckAndClaim) {
		return errors.New("invalid latest ready count in snapshot")
	}
	if sess.LastKey.Kind != ClaimBatch && sess.LastKey.Kind != AckAndClaim && (last.BatchFirst != 0 || last.BatchCount != 0) {
		return errors.New("unexpected latest claim batch in snapshot")
	}
	if sess.LastKey.Kind != AckAndClaim && last.ClaimCode != "" {
		return errors.New("unexpected latest refill result in snapshot")
	}
	if sess.Sequence == 0 {
		if last != (outcome{}) || sess.LastKey != (commandKey{}) {
			return errors.New("invalid empty session history in snapshot")
		}
		return nil
	}
	switch sess.LastKey.Kind {
	case StopConsuming:
		if last != (outcome{}) && (errorCodes[last.Code] == nil || last.Attempt != 0 || last.Message != 0 || last.Settled != 0) ||
			sess.LastKey.Attempt != 0 || last.Code == "" && (sess.Consumer || sess.AutoAssign) {
			return errors.New("invalid consumer stop result in snapshot")
		}
		return nil
	case PublishMessage, ClaimMessage, AckMessage, RequeueMessage, DropMessage, ReturnMessage:
		if last.Settled != 0 {
			return errors.New("unexpected batch settlement result in snapshot")
		}
	case ClaimBatch:
		return validateClaimBatchOutcome(q, sess)
	case AckAndClaim:
		return validateAckAndClaimOutcome(q, sess)
	case SettleBatch:
		if sess.LastKey.Attempt != 0 || last.Attempt != 0 || last.Message != 0 || last.Settled > MaxSettlementBatch {
			return errors.New("invalid batch settlement result in snapshot")
		}
		if last.Code == "" && last.Settled >= 2 || validBatchSettlementError(last.Code) && last.Settled < MaxSettlementBatch {
			return nil
		}
		return errors.New("invalid batch settlement result in snapshot")
	default:
		return errors.New("invalid latest command in snapshot")
	}
	if last.Code != "" {
		if errorCodes[last.Code] == nil || last.Attempt != 0 || last.Message != 0 {
			return errors.New("invalid error outcome in snapshot")
		}
		return nil
	}
	if last.Attempt != 0 {
		if _, exists := sess.Flights[last.Attempt]; !exists || last.Message != 0 || sess.LastKey.Kind != ClaimMessage {
			return errors.New("latest claim is not outstanding in snapshot")
		}
		return nil
	}
	if sess.LastKey.Kind == PublishMessage && last.Message > 0 && last.Message <= q.LastMessage {
		return nil
	}
	if last.Message != 0 || sess.LastKey.Kind == PublishMessage || sess.LastKey.Kind == ClaimMessage {
		return errors.New("invalid latest result in snapshot")
	}
	return nil
}

func validateClaimBatchOutcome(q *queueState, sess *sessionState) error {
	last := sess.Last
	invalid := errors.New("invalid latest claim batch in snapshot")
	if sess.LastKey.Attempt != 0 || last.Attempt != 0 || last.Message != 0 || last.Settled != 0 ||
		last.BatchCount > MaxClaimBatchMessages || last.BatchCount > sess.Prefetch {
		return invalid
	}
	if last.BatchCount == 0 {
		if last.BatchFirst == 0 && (last.Code == errorsToCode[ErrNoCredit] || last.Code == errorsToCode[ErrEmpty] ||
			last.Code == errorsToCode[ErrIDsExhausted]) {
			return nil
		}
		return invalid
	}
	if last.Code != "" || last.BatchFirst == 0 || last.BatchFirst > q.LastAttempt ||
		AttemptID(last.BatchCount-1) > q.LastAttempt-last.BatchFirst {
		return invalid
	}
	size := 0
	for i := range last.BatchCount {
		message, ok := sess.Flights[last.BatchFirst+AttemptID(i)]
		if !ok {
			return invalid
		}
		size += message.logicalBodySize()
		if last.BatchCount > 1 && size > MaxClaimBatchBytes {
			return invalid
		}
	}
	return nil
}
