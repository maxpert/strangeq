package clusterqueue

// copyKeyTTLTicks is how many applied ExpireSessions commands a copy key lives.
// Ticks, never wall-clock time, so a stepped clock cannot expire a key inside
// the window in which a late copy can still arrive.
const copyKeyTTLTicks = 120

// copyKeyRecordBytes bounds one CopyKey in the CBOR snapshot header.
const copyKeyRecordBytes = 80

// A cross-shard dead-letter copy names its source dead letter. The destination
// remembers the keys (source shard, dead letter, queue incarnation) of what it
// stored, so a copy that the source resent after an uncertain outcome, or that
// arrives after a lend of the same dead letter, is dropped and not stored twice.
// The keys are a list in apply order with an index. Entries leave from the head
// by eviction at maxCopyKeys or by age, and the list is only resliced and
// appended to, never edited in place, so a capture can share it.

// hasCopy reports whether the copy of deadLetter from source is already held by
// q: a stored copy key, a live loan, or a release waiting in the outbox. A loan
// can only exist if its copy was sent before it, because the source refuses to
// copy to a lent destination.
func (s *machineState) hasCopy(q *queueState, source, deadLetter uint64) bool {
	if _, kept := s.copyIndex[copyKey{source, deadLetter, q.ID}]; kept {
		return true
	}
	key := borrowKey{source, deadLetter, q.name}
	if _, live := s.borrows[key]; live {
		return true
	}
	_, waiting := s.releaseIndex[key]
	return waiting
}

// addCopyKey records a stored copy or loan. The caller found no key for it.
func (s *machineState) addCopyKey(source, deadLetter uint64, queue QueueID) {
	if len(s.CopyKeys) >= maxCopyKeys {
		s.popCopyKey()
	}
	if s.copyIndex == nil {
		s.copyIndex = make(map[copyKey]struct{})
	}
	s.copyIndex[copyKey{source, deadLetter, queue}] = struct{}{}
	s.CopyKeys = append(s.CopyKeys, CopyKey{Source: source, DeadLetter: deadLetter, Queue: queue, Touched: s.DedupTick})
}

// popCopyKey drops the oldest key. It reslices, so a capture that shares the
// array still sees it.
func (s *machineState) popCopyKey() {
	k := s.CopyKeys[0]
	delete(s.copyIndex, copyKey{k.Source, k.DeadLetter, k.Queue})
	if len(s.CopyKeys) == 1 {
		s.CopyKeys = nil
		return
	}
	s.CopyKeys = s.CopyKeys[1:]
}

// sweepCopyKeys drops the keys unused for the TTL. Keys are appended with the
// current DedupTick, so the old ones are at the head.
func (s *machineState) sweepCopyKeys() {
	for len(s.CopyKeys) != 0 && s.DedupTick-s.CopyKeys[0].Touched >= copyKeyTTLTicks {
		s.popCopyKey()
	}
}

// publishDeadLetterCopy stores a keyed cross-shard copy unless it is held. It
// publishes like an unkeyed cross-shard copy: no credit, no local completion.
// The move slot is the source's dead-letter ID and is never a local move.
func (m *Machine) publishDeadLetterCopy(
	q *queueState, source, deadLetter uint64, body []byte, origin journalBodyOrigin, logical int, stateless, pastLimit bool,
) QueueResponse {
	s := &m.state
	if s.hasCopy(q, source, deadLetter) {
		return QueueResponse{}
	}
	// A dropped copy keeps its key too, so a resend is not stored later.
	reply := m.publishWithCredit(q, body, origin, logical, deadLetterPublishCredit{pastRejectLimit: pastLimit})
	dropStateless(&reply, stateless)
	if reply.Code == "" && reply.storageErr == nil {
		s.addCopyKey(source, deadLetter, q.ID)
	}
	return reply
}

// EncodeDeadLetterCopy builds a cross-shard dead-letter copy for one target.
// The move slot holds the dead letter's ID at the source shard, and source
// names that shard, so a resent copy can be recognized and dropped. Both must
// be nonzero.
func EncodeDeadLetterCopy(queue string, incarnation QueueID, source, deadLetter uint64, record PublishRecord) ([]byte, error) {
	if source == 0 || deadLetter == 0 {
		return nil, ErrInvalidCommand
	}
	command := QueueCommand{
		Kind: PublishDeadLetter, Queue: queue, Incarnation: incarnation, DeadLetterMove: deadLetter,
		Body: record.Body, wireFlags: record.packedVersion(), CommandDedup: &CommandDedup{CopySource: source},
	}
	return encodeCommand(command, record.Prefix)
}

// EncodeDeadLetterCopyBatch is EncodeDeadLetterCopy for up to 32 records:
// record i carries the source dead letter ids[i]. Any Move already set on a
// record is ignored.
func EncodeDeadLetterCopyBatch(queue string, incarnation QueueID, source uint64, ids []uint64, records []DeadLetterPublishRecord) ([]byte, error) {
	if source == 0 || len(ids) != len(records) {
		return nil, ErrInvalidCommand
	}
	for _, id := range ids {
		if id == 0 {
			return nil, ErrInvalidCommand
		}
	}
	return encodeDeadLetterPublishBatch(queue, incarnation, records, ids, &CommandDedup{CopySource: source})
}
