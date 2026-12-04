package clusterqueue

import (
	"errors"
	"maps"
	"slices"
	"unicode/utf8"
)

func (p DeadLetterPolicy) IsZero() bool { return p == DeadLetterPolicy{} }

func (p *DeadLetterPolicy) valid() bool {
	return len(p.Exchange) <= 255 && utf8.ValidString(p.Exchange) &&
		len(p.RoutingKey) <= 255 && utf8.ValidString(p.RoutingKey) && (p.HasRoutingKey || p.RoutingKey == "")
}

func (p *DeadLetterPolicy) reserve(queue string) uint16 {
	if p == nil {
		return 0
	}
	// Reserve snapshot space at admission so rejection can always move the
	// body to the outbox. The destination plan has a separate byte budget.
	// The annotation adds routing fields, up to three copies of the source
	// name (x-death, x-first-death and x-last-death), and scalar properties.
	return uint16(2048 + 3*len(queue) + len(p.Exchange) + len(p.RoutingKey))
}

func sameDeadLetterPolicy(a, b *DeadLetterPolicy) bool {
	if a == nil || b == nil {
		return a == b
	}
	return *a == *b
}

const (
	maxDeadLetterPlanBytes = 4 << 20
	maxDeadLetterReserve   = 2048 + 3*1024 + 2*255
)

type pendingDeadLetter struct {
	DeadLetterTransfer
	Message messageState
}

func validDeadLetterNames(names []string) bool {
	if len(names) > maxQueues {
		return false
	}
	for i, name := range names {
		if !validQueueName(name) || i > 0 && names[i-1] >= name {
			return false
		}
	}
	return true
}

func deadLetterNamesBytes(names []string) uint64 {
	var size uint64
	for _, name := range names {
		size += uint64(8 + len(name))
	}
	return size
}

func (m *Machine) stageDeadLetterWithReason(q *queueState, message messageState, rejectedAt int64, reason string) {
	s := &m.state
	s.LastDeadLetter++
	id := s.LastDeadLetter
	s.putDeadLetter(id, pendingDeadLetter{
		DeadLetterTransfer: DeadLetterTransfer{ID: id, Source: q.name, Policy: *q.Spec.DeadLetter, Rejected: rejectedAt, Reason: reason},
		// Its own cold body: one from a refill slab would keep the whole slab while it waits.
		Message: message.ownCold(),
	})
	s.deadLetterIDs = append(s.deadLetterIDs, id)
}

// pending reports whether the entry still waits for work: a destination to
// plan or complete. A parked entry only waits for its lenders' releases.
func (e pendingDeadLetter) pending() bool { return len(e.Remaining) != 0 || len(e.Lent) == 0 }

// putDeadLetter and deleteDeadLetter are the only writers of DeadLetters. They
// keep deadLetterPending, the per-source count of entries that are not parked,
// equal to a recount of the map. The count is derived from replicated state
// alone, never encoded, and rebuilt by validateDeadLetters on restore.
func (s *machineState) putDeadLetter(id uint64, entry pendingDeadLetter) {
	old, exists := s.DeadLetters[id]
	if s.DeadLetters == nil {
		s.DeadLetters = make(map[uint64]pendingDeadLetter)
	}
	switch was, is := exists && old.pending(), entry.pending(); {
	case is && !was:
		if s.deadLetterPending == nil {
			s.deadLetterPending = make(map[string]uint64)
		}
		s.deadLetterPending[entry.Source]++
	case was && !is:
		s.uncountDeadLetter(old.Source)
	}
	s.DeadLetters[id] = entry
}

func (s *machineState) deleteDeadLetter(id uint64) {
	old, exists := s.DeadLetters[id]
	if !exists {
		return
	}
	if old.pending() {
		s.uncountDeadLetter(old.Source)
	}
	delete(s.DeadLetters, id)
}

func (s *machineState) uncountDeadLetter(source string) {
	if s.deadLetterPending[source]--; s.deadLetterPending[source] == 0 {
		delete(s.deadLetterPending, source)
	}
	if len(s.deadLetterPending) == 0 {
		s.deadLetterPending = nil
	}
}

func validBatchSettlementError(code string) bool {
	switch errorCodes[code] {
	case ErrUnknownAttempt, ErrInvalidCommand, ErrIDsExhausted:
		return true
	}
	return false
}

// A reliably routed source reserves one extra local copy at admission. With
// a full shard the first same-shard fanout copy can still reach a consumer.
func deadLetterCopyCredit(size uint64, unused bool) (uint64, uint64) {
	if unused {
		return size, 1
	}
	return 0, 0
}

func (m messageState) deadLetterCopyCredit() (uint64, uint64) {
	size := uint64(m.logicalBodySize()) + uint64(m.DeadLetterReserve)
	return deadLetterCopyCredit(size, m.DeadLetterReserve != 0 && !m.DeadLetterCopyUsed)
}

func (m *Machine) releaseDeadLetterCopyCredit(message messageState) {
	bytes, slots := message.deadLetterCopyCredit()
	m.state.deadLetterCopyBytes -= bytes
	m.state.deadLetterCopySlots -= slots
}

type deadLetterPublishCredit struct {
	copyBytes, copySlots uint64
	bodyBytes, bodySlots uint64
	// pastRejectLimit admits the record past a reject-publish limit: a
	// stateless dead letter into a quorum queue (statelessPastLimit).
	pastRejectLimit bool
}

// statelessPastLimit reports whether a stateless dead letter enters q past its
// reject-publish limit. A quorum queue enqueues it untracked, and the limit
// only blocks tracked enqueuers (rabbit_quorum_queue.erl deliver/3 for
// stateless, rabbit_fifo.erl maybe_enqueue/8 and evaluate_limit/6). A classic
// queue drops it instead (dropStateless).
func statelessPastLimit(q *queueState, stateless bool) bool {
	return stateless && q.Spec.isRejectPublish() && q.Spec.isQuorum()
}

// dropStateless turns the max-length refusal of a stateless dead letter into
// the drop of a full classic queue: rabbit_amqqueue_process.erl
// send_reject_publish/2 discards a delivery that has no confirm. The record
// counts as applied and stores nothing. It reports whether *reply became that
// drop.
func dropStateless(reply *QueueResponse, stateless bool) bool {
	if !stateless || reply.Code != errorsToCode[ErrMaxLength] {
		return false
	}
	*reply = QueueResponse{DeadLetterDropped: 1}
	return true
}

func (s *machineState) canMoveWithCredit(usedBytes, usedSlots, size uint64, credit deadLetterPublishCredit) bool {
	if credit.copySlots == 0 && credit.bodySlots == 0 {
		return false
	}

	// A funded local move may reach a consumer while postponing the new
	// target's future copy reservation. Ordinary admission waits for that
	// debt to drain. Actual bodies and slots remain bounded, with at most
	// one message's policy metadata above the normal byte budget.
	return s.bodies+size <= s.bodyCap()+maxDeadLetterReserve+credit.bodyBytes &&
		s.messages+1 <= s.messageCap()+credit.bodySlots &&
		usedBytes+size <= max(usedBytes, s.bodyCap())+credit.bodyBytes+credit.copyBytes+maxDeadLetterReserve &&
		usedSlots+1 <= max(usedSlots, s.messageCap())+credit.bodySlots+credit.copySlots
}

// publishDeadLetter stores one dead letter in q. pastLimit is
// statelessPastLimit for the command, worked out once per command.
func (m *Machine) publishDeadLetter(c *QueueCommand, q *queueState, origin journalBodyOrigin, pastLimit bool) QueueResponse {
	if !q.Spec.Durable {
		return failure(ErrInvalidCommand)
	}
	if source := c.copySource(); source != 0 {
		return m.publishDeadLetterCopy(q, source, c.DeadLetterMove, c.Body, origin, int(c.logicalSize), c.stateless(), pastLimit)
	}
	if c.DeadLetterMove == 0 {
		reply := m.publishWithCredit(q, c.Body, origin, int(c.logicalSize), deadLetterPublishCredit{pastRejectLimit: pastLimit})
		dropStateless(&reply, c.stateless())
		return reply
	}
	entry, ok := m.state.DeadLetters[c.DeadLetterMove]
	if !ok {
		return QueueResponse{}
	}
	if _, pending := slices.BinarySearch(entry.Remaining, q.name); !pending {
		return QueueResponse{}
	}
	if _, lent := slices.BinarySearch(entry.Lent, q.name); lent {
		// The destination borrows this body. A copy would complete it with no
		// borrowed message, and no release would ever follow.
		return failure(ErrInvalidCommand)
	}
	copyBytes, copySlots := entry.Message.deadLetterCopyCredit()
	credit := deadLetterPublishCredit{copyBytes: copyBytes, copySlots: copySlots}
	if len(entry.Remaining) == 1 && len(entry.Lent) == 0 {
		// This commit can replace the final pending copy even at the shard's
		// capacity limit. Once the target is present, release the source. A
		// lender keeps the body, so a lent entry has no final copy to replace.
		credit.bodyBytes = uint64(entry.Message.logicalBodySize()) + uint64(entry.Message.DeadLetterReserve)
		credit.bodySlots = 1
	}
	credit.pastRejectLimit = pastLimit
	reply := m.publishWithCredit(q, c.Body, origin, int(c.logicalSize), credit)
	if dropStateless(&reply, c.stateless()) {
		m.updateDeadLetter(DeadLetterUpdate{ID: c.DeadLetterMove, Completed: q.name})
		return reply
	}
	if reply.Code == "" && reply.storageErr == nil {
		if len(entry.Remaining) > 1 && copySlots != 0 {
			m.releaseDeadLetterCopyCredit(entry.Message)
			entry.Message.DeadLetterCopyUsed = true
			m.state.putDeadLetter(c.DeadLetterMove, entry)
		}
		m.updateDeadLetter(DeadLetterUpdate{ID: c.DeadLetterMove, Completed: q.name})
	}
	return reply
}

func (m *Machine) updateDeadLetter(update DeadLetterUpdate) QueueResponse {
	s := &m.state
	entry, exists := s.DeadLetters[update.ID]
	if !exists {
		return QueueResponse{}
	}
	if len(update.Plan) != 0 {
		if len(entry.Remaining) != 0 || len(entry.Lent) != 0 {
			return QueueResponse{}
		}
		size := deadLetterNamesBytes(update.Plan)
		if s.deadLetterPlanBytes+size > maxDeadLetterPlanBytes {
			return failure(ErrCapacity)
		}
		entry.Remaining = update.Plan
		s.deadLetterPlanBytes += size
	} else {
		index, pending := slices.BinarySearch(entry.Remaining, update.Completed)
		if !pending {
			return QueueResponse{}
		}
		s.deadLetterPlanBytes -= uint64(8 + len(update.Completed))
		if len(entry.Remaining) == 1 {
			if len(entry.Lent) != 0 {
				// A lender still holds the body, so the entry parks until its
				// last Release.
				entry.Remaining = nil
				s.putDeadLetter(update.ID, entry)
				s.parkDeadLetter(update.ID)
				return QueueResponse{}
			}
			m.removeBody(entry.Message)
			s.deleteDeadLetter(update.ID)
			s.compactDeadLetterIDs()
			return QueueResponse{}
		}
		// The captured snapshots and worker reads share immutable slices.
		remaining := make([]string, 0, len(entry.Remaining)-1)
		remaining = append(remaining, entry.Remaining[:index]...)
		entry.Remaining = append(remaining, entry.Remaining[index+1:]...)
	}
	s.putDeadLetter(update.ID, entry)
	return QueueResponse{}
}

// dropDeadLetters abandons the pending dead letters of a deleted source so
// their bodies stop pinning journal space. An entry that lent its body keeps
// the lent destinations, because a borrower still reads it from here.
func (m *Machine) dropDeadLetters(source string) {
	s := &m.state
	changed := false
	parked := map[uint64]struct{}{}
	for _, id := range s.deadLetterIDs {
		entry, exists := s.DeadLetters[id]
		if !exists || entry.Source != source {
			continue
		}
		changed = true
		if len(entry.Lent) == 0 {
			s.deadLetterPlanBytes -= deadLetterNamesBytes(entry.Remaining)
			m.removeBody(entry.Message)
			s.deleteDeadLetter(id)
			continue
		}
		kept := intersectSorted(entry.Remaining, entry.Lent)
		s.deadLetterPlanBytes -= deadLetterNamesBytes(entry.Remaining) - deadLetterNamesBytes(kept)
		entry.Remaining = kept
		s.putDeadLetter(id, entry)
		if len(kept) == 0 {
			parked[id] = struct{}{}
		}
	}
	if !changed {
		return
	}
	index := make([]uint64, 0, len(s.deadLetterIDs))
	for _, id := range s.deadLetterIDs {
		if _, exists := s.DeadLetters[id]; !exists {
			continue
		}
		if _, park := parked[id]; !park {
			index = append(index, id)
		}
	}
	s.deadLetterIDs = index
	if len(parked) != 0 {
		s.parkedIDs = slices.AppendSeq(s.parkedIDs, maps.Keys(parked))
		slices.Sort(s.parkedIDs)
	}
	s.compactDeadLetterIDs()
}

func intersectSorted(a, b []string) []string {
	var out []string
	for _, name := range a {
		if _, ok := slices.BinarySearch(b, name); ok {
			out = append(out, name)
		}
	}
	return out
}

func (s *machineState) compactDeadLetterIDs() {
	if len(s.DeadLetters) == 0 {
		s.deadLetterIDs, s.parkedIDs = nil, nil
		s.DeadLetters = nil
		return
	}
	if live := len(s.DeadLetters) - len(s.parkedIDs); len(s.deadLetterIDs) > 1024 && len(s.deadLetterIDs) > 2*live {
		index := make([]uint64, 0, live)
		for _, id := range s.deadLetterIDs {
			if _, exists := s.DeadLetters[id]; exists {
				index = append(index, id)
			}
		}
		s.deadLetterIDs = index
	}
}

// parkDeadLetter moves an entry whose destinations are all confirmed but whose
// body is still lent out from the sweep list to the parked list. Parked
// entries need no work, so workers never walk them.
func (s *machineState) parkDeadLetter(id uint64) {
	if i, ok := slices.BinarySearch(s.deadLetterIDs, id); ok {
		s.deadLetterIDs = slices.Delete(s.deadLetterIDs, i, i+1)
	}
	i, _ := slices.BinarySearch(s.parkedIDs, id)
	s.parkedIDs = slices.Insert(s.parkedIDs, i, id)
}

// HasDeadLetters is an advisory check. A worker must confirm each destination
// against the replicated pending plan before sending a copy.
func (m *Machine) HasDeadLetters() bool { return len(m.state.DeadLetters) > len(m.state.parkedIDs) }

func (s *machineState) validateDeadLetters() error {
	s.deadLetterPending = nil
	if len(s.DeadLetters) == 0 {
		return nil
	}
	s.deadLetterIDs = make([]uint64, 0, len(s.DeadLetters))
	s.parkedIDs = nil
	for id, entry := range s.DeadLetters {
		if id == 0 || id > s.LastDeadLetter || entry.ID != id || !validQueueName(entry.Source) ||
			!entry.Policy.valid() || entry.Rejected <= 0 || entry.Message.ID == 0 ||
			!validDeadLetterReason(entry.Reason) ||
			entry.Message.DeadLetterReserve != entry.Policy.reserve(entry.Source) ||
			(entry.Message.DeadLetterCopyUsed && len(entry.Remaining) == 0 && len(entry.Lent) == 0) ||
			!validDeadLetterNames(entry.Remaining) || !validDeadLetterNames(entry.Lent) ||
			len(entry.Lent) != 0 && entry.Message.Borrowed {
			return errors.New("invalid dead letter in snapshot")
		}
		if err := s.accountSnapshotMessage(entry.Message, entry.Source); err != nil {
			return err
		}
		s.deadLetterPlanBytes += deadLetterNamesBytes(entry.Remaining) + deadLetterNamesBytes(entry.Lent)
		if s.deadLetterPlanBytes > maxDeadLetterPlanBytes {
			return ErrCapacity
		}
		if len(entry.Remaining) == 0 && len(entry.Lent) != 0 {
			s.parkedIDs = append(s.parkedIDs, id)
		} else {
			s.deadLetterIDs = append(s.deadLetterIDs, id)
			if s.deadLetterPending == nil {
				s.deadLetterPending = make(map[string]uint64)
			}
			s.deadLetterPending[entry.Source]++
		}
	}
	slices.Sort(s.deadLetterIDs)
	slices.Sort(s.parkedIDs)
	return nil
}

func validDeadLetterReason(reason string) bool {
	switch reason {
	case "", "rejected", "expired", "maxlen":
		return true
	default:
		return false
	}
}
