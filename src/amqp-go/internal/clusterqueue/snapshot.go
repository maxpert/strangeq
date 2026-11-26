package clusterqueue

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"math"
	"slices"

	"github.com/fxamacker/cbor/v2"
	"github.com/maxpert/amqp-go/internal/clusterpayload"
)

// Reserve wire space for the Raft envelope and protocol-specific shard state.
const maxSnapshotBytes = 112 << 20
const snapshotVersion byte = 2
const legacySnapshotVersion = 1

var errIndexedStateNeedsRefSnapshot = errors.New("indexed queue state needs a ref snapshot")

const (
	snapshotMessageFraming = 64
	snapshotSessionFraming = 512
	snapshotQueueFraming   = 256
	// refSnapshotMessageBytes is the v3 cost of one message: a BodyRef plus its index entry.
	refSnapshotMessageBytes = 16
)

var snapshotEncoding = func() cbor.UserBufferEncMode {
	mode, err := cbor.CoreDetEncOptions().UserBufferEncMode()
	if err != nil {
		panic(err)
	}
	return mode
}()

var snapshotDecoding = func() cbor.DecMode {
	mode, err := (cbor.DecOptions{
		DupMapKey:        cbor.DupMapKeyEnforcedAPF,
		IndefLength:      cbor.IndefLengthForbidden,
		TagsMd:           cbor.TagsForbidden,
		MaxArrayElements: maxMessages,
		MaxMapPairs:      maxMessages,
	}).DecMode()
	if err != nil {
		panic(err)
	}
	return mode
}()

type legacySnapshot struct {
	Version uint16
	State   *machineState
}

// CloneForSnapshot copies the mutable containers used by the snapshot encoder.
// The caller serializes capture with apply and restore. Payloads, arguments and
// journal references are shared because their contents remain immutable.
func (m *Machine) CloneForSnapshot() Machine {
	captured := *m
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

func (m *Machine) Snapshot() ([]byte, error) {
	return m.AppendSnapshot(nil)
}

// AppendSnapshot appends the prefix fragments and versioned queue state to dst.
// Only the encoded queue state counts toward the queue snapshot size limit.
func (m *Machine) AppendSnapshot(dst []byte, prefixes ...[]byte) ([]byte, error) {
	if m.state.Version >= MachineVersionIndexed {
		return nil, errIndexedStateNeedsRefSnapshot
	}
	queueStart := len(dst)
	for _, prefix := range prefixes {
		if len(prefix) > math.MaxInt-queueStart {
			return nil, errors.New("queue snapshot prefix exceeds size limit")
		}
		queueStart += len(prefix)
	}
	if m.state.coldBytes != 0 {
		defer m.state.clearJournalBodies()
		if err := m.state.loadJournalBodies(); err != nil {
			return nil, err
		}
	}
	hint := m.state.snapshotCapacity()
	if hint > math.MaxInt-queueStart {
		return nil, errors.New("queue snapshot prefix exceeds size limit")
	}
	if capacity := queueStart + hint; capacity > cap(dst) {
		grown := make([]byte, len(dst), capacity)
		copy(grown, dst)
		dst = grown
	}
	out := bytes.NewBuffer(dst)
	for _, prefix := range prefixes {
		_, _ = out.Write(prefix)
	}
	_ = out.WriteByte(snapshotVersion)
	if err := snapshotEncoding.MarshalToBuffer(&m.state, out); err != nil {
		return nil, err
	}
	if out.Len()-queueStart > maxSnapshotBytes {
		return nil, errors.New("queue snapshot exceeds peer size limit")
	}
	return out.Bytes(), nil
}

// EstimatedSnapshotBytes estimates the encoded live queue image. At version 3 that is refs plus
// the bodies that have no ref, which are written inline.
func (m *Machine) EstimatedSnapshotBytes() uint64 {
	if s := &m.state; s.Version >= MachineVersionIndexed {
		return 64 + s.messages*refSnapshotMessageBytes + s.sessions*(snapshotSessionFraming+s.sessionRingBytes()) +
			uint64(len(s.Queues))*snapshotQueueFraming + s.deadLetterPlanBytes + s.unrefBytes + s.splicedBytes + s.borrowedBytes +
			uint64(len(s.enqueuers))*s.enqueuerBytes() + uint64(len(s.CopyKeys))*copyKeyRecordBytes
	}
	return m.state.snapshotBaseBytes()
}

// sessionRingBytes bounds what a session's outcome ring adds to its record.
func (s *machineState) sessionRingBytes() uint64 {
	if s.Version >= MachineVersionPipelines {
		return sessionRingSize * 96
	}
	return 0
}

func (s *machineState) enqueuerBytes() uint64 {
	if s.Version >= MachineVersionPipelines {
		return enqueuerWideRecordBytes
	}
	return enqueuerRecordBytes
}

func (s *machineState) snapshotBaseBytes() uint64 {
	return 64 + s.bodies - s.packingSavings + s.messages*snapshotMessageFraming + s.sessions*snapshotSessionFraming +
		uint64(len(s.Queues))*snapshotQueueFraming + s.deadLetterPlanBytes
}

// snapshotCapacity estimates encoded bytes and the encoder's temporary space
// for rearranging map entries into deterministic order.
func (s *machineState) snapshotCapacity() int {
	size := int(s.snapshotBaseBytes())
	for name, queue := range s.Queues {
		size += len(name) + len(queue.Spec.Arguments)
	}
	size = min(size, maxSnapshotBytes)
	if len(s.Queues) > 1 {
		// Sorting the outer queue map can temporarily duplicate its content.
		return 2 * size
	}
	for _, queue := range s.Queues {
		if len(queue.Sessions) > 1 || queue.unacked > 1 {
			// A single queue need only sort its sessions and flight maps.
			scratch := int(s.sessions) * snapshotSessionFraming
			for _, session := range queue.Sessions {
				for _, message := range session.Flights {
					scratch += snapshotMessageFraming + message.bodySize()
				}
			}
			return size + min(scratch, maxSnapshotBytes)
		}
	}
	return size
}

// Restore validates the snapshot and reconstructs the resource counters before
// replacing the state. An invalid snapshot leaves the current machine intact.
func (m *Machine) Restore(data []byte) error {
	if len(data) > maxSnapshotBytes {
		return errors.New("queue snapshot exceeds peer size limit")
	}
	var state *machineState
	switch {
	case len(data) > 0 && data[0] == snapshotVersion:
		if err := snapshotDecoding.Unmarshal(data[1:], &state); err != nil {
			return fmt.Errorf("invalid queue snapshot: %w", err)
		}
	case len(data) > 0 && data[0] == '{':
		var legacy legacySnapshot
		if err := json.Unmarshal(data, &legacy); err != nil {
			return fmt.Errorf("invalid queue snapshot: %w", err)
		}
		if legacy.Version == legacySnapshotVersion {
			state = legacy.State
		}
	}
	if state == nil {
		return errors.New("unsupported queue snapshot")
	}
	if state.Version != 0 {
		return errors.New("unsupported queue snapshot version")
	}
	if err := state.validate(m.assignments); err != nil {
		return err
	}
	m.swapState(state)
	return nil
}

// swapState installs a fully built state, then releases the old state's leases.
func (m *Machine) swapState(state *machineState) {
	old := Machine{state: m.state}
	m.state = *state
	old.ReleaseJournalSources()
}

func (s *machineState) validate(assignments bool) error {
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
		if q.Spec.DeadLetter != nil && (!q.Spec.Durable || !q.Spec.DeadLetter.valid()) {
			return errors.New("invalid dead-letter policy in snapshot")
		}
		if err := s.validateQueue(q, assignments); err != nil {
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

func (s *machineState) validateQueue(q *queueState, assignments bool) error {
	s.sessions += uint64(len(q.Sessions))
	if s.sessions > maxSessions {
		return ErrCapacity
	}
	if q.LastAssignedSession > q.LastSession || !assignments && q.LastAssignedSession != 0 {
		return errors.New("invalid consumer assignment cursor in snapshot")
	}
	messages := make(map[MessageID]bool, min(len(q.Ready), maxMessages))
	attempts := make(map[AttemptID]bool)
	for _, message := range q.Ready {
		if err := s.validateMessage(q, messages, message); err != nil {
			return err
		}
	}
	for id, sess := range q.Sessions {
		if id == 0 || id > q.LastSession || sess == nil || sess.Owner == "" || len(sess.Owner) > 128 ||
			sess.Deadline <= 0 {
			return errors.New("invalid session in snapshot")
		}
		if sess.Consumer {
			if sess.Prefetch == 0 {
				return errors.New("snapshot consumer has no delivery credit")
			}
			q.consumers++
		}
		if sess.AutoAssign {
			if !assignments || !sess.Consumer || sess.Prefetch > maxRegisteredConsumerCredit ||
				sess.RegisteredCredit == 0 || sess.RegisteredCredit > maxRegisteredConsumerCredit ||
				len(sess.Flights) > maxRegisteredConsumerCredit ||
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
	slices.Sort(q.pushEligible)
	return nil
}

func (s *machineState) validateMessage(q *queueState, seen map[MessageID]bool, message messageState) error {
	if message.ID == 0 || message.ID > q.LastMessage || seen[message.ID] || message.DeadLetterReserve != q.Spec.DeadLetter.reserve(q.name) || message.DeadLetterCopyUsed {
		return errors.New("invalid message in snapshot")
	}
	seen[message.ID] = true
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
	if message.Spliced != 0 {
		if s.Version < MachineVersionRefMove || int(message.Spliced) > message.bodySize() {
			return errors.New("invalid spliced message in snapshot")
		}
		s.splicedBytes += uint64(message.Spliced)
		if s.splicedBytes+s.borrowedBytes > maxSplicedBytes {
			return ErrCapacity
		}
	}
	if message.cold != nil {
		s.coldBytes += uint64(message.cold.size)
	}
	if !hasRef(message) {
		s.unrefBytes += uint64(message.bodySize())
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
	case SetAssignmentCredit:
		if !sess.AutoAssign || last != (outcome{}) || sess.LastKey.Attempt != 0 ||
			sess.LastKey.Hash != assignmentCreditKey(sess.RegisteredCredit) {
			return errors.New("invalid registered consumer credit result in snapshot")
		}
		return nil
	case PublishMessage, ClaimMessage, AckMessage, RequeueMessage, DropMessage:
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
