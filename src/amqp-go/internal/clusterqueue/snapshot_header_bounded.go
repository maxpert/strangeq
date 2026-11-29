package clusterqueue

import (
	"fmt"

	"github.com/maxpert/amqp-go/internal/wirebound"
	"github.com/tinylib/msgp/msgp"
)

// The repeated fields of the snapshot header. Each type refuses a count above its bound, or above
// what the remaining input could hold, before it allocates. They are declared here, not in
// snapshot_header_wire.go, so msgp calls their methods instead of inlining a decoder.
//
// A list whose elements must be keyed in increasing order decodes through ReadSliceChecked, which
// allocates as elements arrive and stops at the first one out of order. A claim of 8192 empty
// sessions costs one chunk, not 8192 elements. The legal totals are smaller than count times the
// per-list bound: the state holds maxSessions sessions across all queues, and at most one flight
// count per session. queueHeaderList enforces that total, so the sessions of a queue past it are
// the most a hostile header makes the decoder allocate.

// queueHeaderList is the queues, by name.
type queueHeaderList []queueHeader

func (l *queueHeaderList) UnmarshalMsg(b []byte) ([]byte, error) {
	var sessions, flights int
	s, rest, err := wirebound.ReadSliceChecked[queueHeader](b, maxQueues, func(prev, cur *queueHeader) error {
		if cur.Name == "" || prev != nil && prev.Name >= cur.Name {
			return errHeaderOrder("queues")
		}
		sessions, flights = sessions+len(cur.Sessions), flights+len(cur.Flights)
		if sessions > maxSessions || flights > maxSessions {
			return msgp.ErrLimitExceeded
		}
		return nil
	})
	*l = s
	return rest, err
}

func (l queueHeaderList) MarshalMsg(b []byte) ([]byte, error) {
	return wirebound.AppendSlice[queueHeader](b, l)
}

func (l queueHeaderList) Msgsize() int { return wirebound.SliceSize[queueHeader](l) }

func (l queueHeaderList) IsZero() bool { return len(l) == 0 }

// sessionHeaderList is a queue's sessions, by ID.
type sessionHeaderList []sessionHeader

func (l *sessionHeaderList) UnmarshalMsg(b []byte) ([]byte, error) {
	s, rest, err := wirebound.ReadSliceChecked[sessionHeader](b, maxSessions, func(prev, cur *sessionHeader) error {
		if cur.ID == 0 || prev != nil && prev.ID >= cur.ID {
			return errHeaderOrder("sessions")
		}
		return nil
	})
	*l = s
	return rest, err
}

func (l sessionHeaderList) MarshalMsg(b []byte) ([]byte, error) {
	return wirebound.AppendSlice[sessionHeader](b, l)
}

func (l sessionHeaderList) Msgsize() int { return wirebound.SliceSize[sessionHeader](l) }

func (l sessionHeaderList) IsZero() bool { return len(l) == 0 }

// flightCountList is a queue's delivery counts, by session.
type flightCountList []flightCount

func (l *flightCountList) UnmarshalMsg(b []byte) ([]byte, error) {
	s, rest, err := wirebound.ReadSliceChecked[flightCount](b, maxSessions, func(prev, cur *flightCount) error {
		if cur.Session == 0 || prev != nil && prev.Session >= cur.Session {
			return errHeaderOrder("flight counts")
		}
		return nil
	})
	*l = s
	return rest, err
}

func (l flightCountList) MarshalMsg(b []byte) ([]byte, error) {
	return wirebound.AppendSlice[flightCount](b, l)
}

func (l flightCountList) Msgsize() int { return wirebound.SliceSize[flightCount](l) }

func (l flightCountList) IsZero() bool { return len(l) == 0 }

// deadLetterList is the pending dead letters, by ID.
type deadLetterList []DeadLetterTransfer

func (l *deadLetterList) UnmarshalMsg(b []byte) ([]byte, error) {
	s, rest, err := wirebound.ReadSliceChecked[DeadLetterTransfer](b, maxIndexedMessages, func(prev, cur *DeadLetterTransfer) error {
		if cur.ID == 0 || prev != nil && prev.ID >= cur.ID {
			return errHeaderOrder("dead letters")
		}
		return nil
	})
	*l = s
	return rest, err
}

func (l deadLetterList) MarshalMsg(b []byte) ([]byte, error) {
	return wirebound.AppendSlice[DeadLetterTransfer](b, l)
}

func (l deadLetterList) Msgsize() int { return wirebound.SliceSize[DeadLetterTransfer](l) }

func (l deadLetterList) IsZero() bool { return len(l) == 0 }

// borrowReleaseList is the borrow outbox, in order.
type borrowReleaseList []BorrowRelease

func (l *borrowReleaseList) UnmarshalMsg(b []byte) ([]byte, error) {
	s, rest, err := wirebound.ReadSliceChecked[BorrowRelease](b, maxIndexedMessages, func(_, cur *BorrowRelease) error {
		if cur.Custodian == 0 || cur.DeadLetter == 0 || cur.Queue == "" {
			return fmt.Errorf("%w: bad outbox entry", errInvalidBorrowSnapshot)
		}
		return nil
	})
	*l = s
	return rest, err
}

func (l borrowReleaseList) MarshalMsg(b []byte) ([]byte, error) {
	return wirebound.AppendSlice[BorrowRelease](b, l)
}

func (l borrowReleaseList) Msgsize() int { return wirebound.SliceSize[BorrowRelease](l) }

func (l borrowReleaseList) IsZero() bool { return len(l) == 0 }

// enqueuerList is the dedup records, by enqueuer.
type enqueuerList []wireEnqueuer

func (l *enqueuerList) UnmarshalMsg(b []byte) ([]byte, error) {
	s, rest, err := wirebound.ReadSlice[wireEnqueuer](b, maxEnqueuers+fenceSlack)
	*l = s
	return rest, err
}

func (l enqueuerList) MarshalMsg(b []byte) ([]byte, error) {
	return wirebound.AppendSlice[wireEnqueuer](b, l)
}

func (l enqueuerList) Msgsize() int { return wirebound.SliceSize[wireEnqueuer](l) }

func (l enqueuerList) IsZero() bool { return len(l) == 0 }

// copyKeyList is the cross-shard copy keys, oldest first.
type copyKeyList []wireCopyKey

func (l *copyKeyList) UnmarshalMsg(b []byte) ([]byte, error) {
	s, rest, err := wirebound.ReadSlice[wireCopyKey](b, maxCopyKeys)
	*l = s
	return rest, err
}

func (l copyKeyList) MarshalMsg(b []byte) ([]byte, error) {
	return wirebound.AppendSlice[wireCopyKey](b, l)
}

func (l copyKeyList) Msgsize() int { return wirebound.SliceSize[wireCopyKey](l) }

func (l copyKeyList) IsZero() bool { return len(l) == 0 }

func (k wireKey) IsZero() bool { return k == wireKey{} }

func (o wireOutcome) IsZero() bool { return o == wireOutcome{} }
