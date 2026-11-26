package clusterqueue

import "errors"

// A session keeps the outcomes of its last sessionRingSize commands from
// machine version 5, so a command that was issued before its predecessors'
// replies arrived can be repeated. Last and LastKey stay the newest entry,
// which is all a version 4 session holds. Ring holds the ringSlots before it,
// and the outcome of sequence s sits in slot s%ringSlots.
const (
	sessionRingSize = 8
	ringSlots       = sessionRingSize - 1
)

type ringEntry struct {
	Seq  uint64 `json:",omitempty" cbor:",omitempty"`
	Key  commandKey
	Last outcome
}

// remember moves the newest outcome into the ring before the next command
// replaces it.
func (sess *sessionState) remember() {
	if sess.Sequence == 0 {
		return
	}
	if sess.Ring == nil {
		sess.Ring = make([]ringEntry, ringSlots)
	}
	sess.Ring[sess.Sequence%ringSlots] = ringEntry{Seq: sess.Sequence, Key: sess.LastKey, Last: sess.Last}
}

// replay answers a command whose sequence is below the newest one. It changes
// nothing. A sequence the ring no longer holds, or never held (a session that
// ran at version 4), is stale. A delivery the session has since settled can't
// be repeated, so that outcome is stale too.
func (sess *sessionState) replay(seq uint64, key commandKey, wantReply bool) QueueResponse {
	if sess.Sequence-seq >= sessionRingSize || len(sess.Ring) == 0 {
		return failure(ErrStaleSequence)
	}
	entry := &sess.Ring[seq%ringSlots]
	switch {
	case entry.Seq != seq:
		return failure(ErrStaleSequence)
	case entry.Key != key:
		return failure(ErrSequenceConflict)
	case !wantReply:
		return QueueResponse{}
	case !sess.holdsDeliveries(entry.Last):
		return failure(ErrStaleSequence)
	}
	return sess.outcomeOf(entry.Key, entry.Last)
}

func (sess *sessionState) holdsDeliveries(last outcome) bool {
	if last.Attempt != 0 {
		_, held := sess.Flights[last.Attempt]
		return held
	}
	for i := range AttemptID(last.BatchCount) {
		if _, held := sess.Flights[last.BatchFirst+i]; !held {
			return false
		}
	}
	return true
}

var errInvalidRing = errors.New("invalid session outcome ring in snapshot")

// validateRing checks the older outcomes of a restored session. They name
// deliveries that the session may have settled since, so only their shape is
// checked here and replay checks the flights.
func (s *machineState) validateRing(q *queueState, sess *sessionState) error {
	if len(sess.Ring) == 0 {
		return nil
	}
	if s.Version < MachineVersionPipelines || len(sess.Ring) != ringSlots {
		return errInvalidRing
	}
	for slot, e := range sess.Ring {
		if e == (ringEntry{}) {
			continue
		}
		if e.Seq == 0 || e.Seq >= sess.Sequence || sess.Sequence-e.Seq >= sessionRingSize || e.Seq%ringSlots != uint64(slot) ||
			!validRingOutcome(q, sess, e, s.messageCap()) {
			return errInvalidRing
		}
	}
	return nil
}

func validRingOutcome(q *queueState, sess *sessionState, e ringEntry, messageCap uint64) bool {
	kind, last := e.Key.Kind, e.Last
	switch kind {
	case PublishMessage, ClaimMessage, AckMessage, RequeueMessage, DropMessage, SettleBatch, ClaimBatch, AckAndClaim, SetAssignmentCredit:
	default:
		return false
	}
	claims := kind == ClaimMessage || kind == ClaimBatch || kind == AckAndClaim
	switch {
	case sess.AutoAssign && isPullCommand(kind), kind == SetAssignmentCredit && (!sess.AutoAssign || last != (outcome{})),
		e.Key.Attempt != 0 && kind != AckMessage && kind != RequeueMessage && kind != DropMessage,
		last.Ready > messageCap || last.Ready != 0 && !claims,
		last.Settled > MaxSettlementBatch || last.Settled != 0 && kind != SettleBatch && kind != AckAndClaim,
		last.Message != 0 && (kind != PublishMessage || last.Message > q.LastMessage),
		last.Attempt != 0 && (kind != ClaimMessage || last.Attempt > q.LastAttempt),
		last.BatchCount > MaxClaimBatchMessages || last.BatchCount == 0 && last.BatchFirst != 0,
		last.BatchCount != 0 && (kind != ClaimBatch && kind != AckAndClaim || last.BatchFirst == 0 || last.BatchFirst > q.LastAttempt ||
			AttemptID(last.BatchCount-1) > q.LastAttempt-last.BatchFirst),
		last.Code != "" && errorCodes[last.Code] == nil,
		last.ClaimCode != "" && (kind != AckAndClaim || errorCodes[last.ClaimCode] == nil):
		return false
	}
	return true
}
