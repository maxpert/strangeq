package clusterqueue

import "slices"

// A pending dead letter can lend its body to a destination on another shard.
// The destination holds a replicated claim check (shard, dead letter ID)
// instead of a copy, and the entry keeps the body until every lender has sent
// Release. Lent lists the lending destinations. A destination in
// Remaining and Lent is lent but unconfirmed, and one in Lent alone is
// confirmed and waits for its release. An entry with nothing left in
// Remaining and something in Lent is parked: it needs no work.

const (
	borrowedBodyRequestTag      = 0xa9
	MaxBorrowedBodyItems        = 32
	maxBorrowedBodyRequestBytes = 64 << 10
)

// lendDeadLetter fences a kind 26 record for dest. It is applied when dest is
// still owed a copy, and it records the lend so that the entry keeps its body.
func (m *Machine) lendDeadLetter(id uint64, dest string) bool {
	s := &m.state
	entry, ok := s.DeadLetters[id]
	if !ok || entry.Message.Borrowed {
		// A borrowed message holds no body to lend.
		return false
	}
	if _, pending := slices.BinarySearch(entry.Remaining, dest); !pending {
		return false
	}
	index, lent := slices.BinarySearch(entry.Lent, dest)
	if lent {
		return true
	}
	size := uint64(8 + len(dest))
	if s.deadLetterPlanBytes+size > maxDeadLetterPlanBytes {
		return false
	}
	// Captured pages share the slice, so it is never edited in place.
	entry.Lent = slices.Insert(slices.Clone(entry.Lent), index, dest)
	s.deadLetterPlanBytes += size
	s.putDeadLetter(id, entry)
	return true
}

// releaseDeadLetter ends dest's loan. It never touches a destination that did
// not lend, so a forged release cannot complete an unlent destination. A
// release also proves that dest holds the message, so it settles dest's pending
// copy. The body goes when nothing is pending and nothing is lent.
func (m *Machine) releaseDeadLetter(id uint64, dest string) {
	s := &m.state
	entry, ok := s.DeadLetters[id]
	if !ok {
		return
	}
	lentAt, lent := slices.BinarySearch(entry.Lent, dest)
	if !lent {
		return
	}
	size := uint64(8 + len(dest))
	wasParked := len(entry.Remaining) == 0
	s.deadLetterPlanBytes -= size
	entry.Lent = slices.Delete(slices.Clone(entry.Lent), lentAt, lentAt+1)
	if pendingAt, pending := slices.BinarySearch(entry.Remaining, dest); pending {
		s.deadLetterPlanBytes -= size
		entry.Remaining = slices.Delete(slices.Clone(entry.Remaining), pendingAt, pendingAt+1)
	}
	if len(entry.Remaining) == 0 && len(entry.Lent) == 0 {
		m.removeBody(entry.Message)
		s.deleteDeadLetter(id)
		if wasParked {
			if i, found := slices.BinarySearch(s.parkedIDs, id); found {
				s.parkedIDs = slices.Delete(s.parkedIDs, i, i+1)
			}
		}
		s.compactDeadLetterIDs()
		return
	}
	s.putDeadLetter(id, entry)
	if !wasParked && len(entry.Remaining) == 0 {
		s.parkDeadLetter(id)
	}
}

// BorrowedBody is one answer. Found is false when the entry is gone or the
// queue does not hold a loan on it.
type BorrowedBody struct {
	Found bool
	Body  []byte
}

func validBorrowedBodyItems(items []BorrowedBodyItem) bool {
	if len(items) == 0 || len(items) > MaxBorrowedBodyItems {
		return false
	}
	for _, item := range items {
		if item.DeadLetter == 0 || !validQueueName(item.Queue) {
			return false
		}
	}
	return true
}

// EncodeBorrowedBodyRequest builds a read for at most 32 lent bodies.
func EncodeBorrowedBodyRequest(items []BorrowedBodyItem) ([]byte, error) {
	if !validBorrowedBodyItems(items) {
		return nil, ErrInvalidCommand
	}
	request := borrowedBodyRequest{Items: items}
	var scratch [metaScratchBytes]byte
	meta, err := request.MarshalMsg(scratch[:0])
	if err != nil {
		return nil, err
	}
	return appendFrame(borrowedBodyRequestTag, kindBorrowedBodyRequest, 0, meta, 0, nil)
}

// IsBorrowedBodyRequest is the cheap tag check that routes a read.
func IsBorrowedBodyRequest(data []byte) bool {
	return len(data) != 0 && data[0] == borrowedBodyRequestTag
}

func decodeBorrowedBodyRequest(data []byte) ([]BorrowedBodyItem, error) {
	if !IsBorrowedBodyRequest(data) || len(data) > maxBorrowedBodyRequestBytes {
		return nil, ErrInvalidCommand
	}
	kind, flags, meta, body, err := parseFrame(data, borrowedBodyRequestTag)
	if err != nil || kind != kindBorrowedBodyRequest || flags != 0 || len(body) != 0 {
		return nil, ErrInvalidCommand
	}
	var request borrowedBodyRequest
	if rest, err := request.UnmarshalMsg(meta); err != nil || len(rest) != 0 || !validBorrowedBodyItems(request.Items) {
		return nil, ErrInvalidCommand
	}
	return request.Items, nil
}

// CaptureBorrowedBodies answers a lent-body read with a served prefix of the
// request: item 0 always, then each next item while the served bytes stay
// within DeadLetterPageBytes. An item is found when the entry exists and the
// queue is in its Lent. The body is the exact stored envelope that the
// dead-letter page carries. The encoder reads cold bodies, so it runs off-lock
// under the caller's journal pin. The size is the reply payload in bytes.
func (m *Machine) CaptureBorrowedBodies(data []byte) (func() ([]byte, error), int, error) {
	items, err := decodeBorrowedBodyRequest(data)
	if err != nil {
		return nil, 0, err
	}
	records := make([]borrowedBodyRecord, 0, len(items))
	var bodies []Delivery
	wire, logical := 0, 0
	for i, item := range items {
		entry, exists := m.state.DeadLetters[item.DeadLetter]
		_, lent := slices.BinarySearch(entry.Lent, item.Queue)
		found := exists && lent
		size := 0
		if found {
			size = entry.Message.logicalBodySize()
		}
		if i != 0 && logical+size > DeadLetterPageBytes {
			break
		}
		if !found {
			records = append(records, borrowedBodyRecord{})
			continue
		}
		delivery := entry.Message.delivery(0)
		bodies = append(bodies, delivery)
		records = append(records, borrowedBodyRecord{Found: true, Size: delivery.bodySize()})
		wire += delivery.bodySize()
		logical += size
	}
	st := m.state.stats.borrowedReads()
	return func() ([]byte, error) {
		reply := borrowedBodyReply{Records: records}
		var scratch [metaScratchBytes]byte
		meta, err := reply.MarshalMsg(scratch[:0])
		if err != nil {
			return nil, err
		}
		frame, err := appendFrame(frameTag, kindBorrowedBodyReply, 0, meta, wire, nil)
		if err != nil {
			return nil, err
		}
		for _, body := range bodies {
			if frame, err = body.appendBody(frame, st); err != nil {
				return nil, err
			}
		}
		return frame, nil
	}, wire, nil
}

// DecodeBorrowedBodies reads a reply to a request of items. The result is the
// served prefix, so it can be shorter than the request. An item beyond it was
// not served and must be asked again, never treated as missing.
func DecodeBorrowedBodies(frame []byte, items int) ([]BorrowedBody, error) {
	kind, flags, meta, body, err := parseFrame(frame, frameTag)
	if err != nil || kind != kindBorrowedBodyReply || flags != 0 {
		return nil, ErrInvalidCommand
	}
	var reply borrowedBodyReply
	if rest, err := reply.UnmarshalMsg(meta); err != nil || len(rest) != 0 ||
		items < 1 || len(reply.Records) == 0 || len(reply.Records) > items {
		return nil, ErrInvalidCommand
	}
	out := make([]BorrowedBody, len(reply.Records))
	for i, record := range reply.Records {
		if !record.Found {
			if record.Size != 0 {
				return nil, ErrInvalidCommand
			}
			continue
		}
		if record.Size < 0 || record.Size > maxMessageBytes || record.Size > len(body) {
			return nil, ErrInvalidCommand
		}
		out[i] = BorrowedBody{Found: true, Body: body[:record.Size:record.Size]}
		body = body[record.Size:]
	}
	if len(body) != 0 {
		return nil, ErrInvalidCommand
	}
	return out, nil
}
