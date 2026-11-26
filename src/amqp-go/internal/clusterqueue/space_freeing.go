package clusterqueue

import (
	"bytes"
	"fmt"
)

// IsSpaceFreeingCommand reports whether a replicated command can be admitted
// while the journal quota is nearly full. It is a deny-list: only commands
// that add message bodies, and input that does not decode, are refused. A
// command kind added later is admitted until it is listed here, so a new
// body-adding kind must be added to the switch. A fence adds no body but frees
// nothing, so it is listed too and IsBoundedUnderPressure admits it.
func IsSpaceFreeingCommand(data []byte) bool {
	c, err := DecodeCommand(data)
	if err != nil {
		return false
	}
	switch c.Kind {
	case PublishMessage, PublishBatch, PublishDeadLetter, PublishDeadLetterBatch, MoveDeadLetterRefs, PublishBorrowedDeadLetters,
		FencePublishes:
		return false
	}
	if c.Kind == UpdateDeadLetterBatch {
		return !fenceOnly(c)
	}
	return true
}

// fenceOnly reports whether every update in a kind-23 command only fences a
// destination, by Authorize or Lend. Such a round frees nothing, so under
// pressure it is bounded like a move instead of admitted for free.
func fenceOnly(c QueueCommand) bool {
	if c.DeadLetterUpdates == nil || len(*c.DeadLetterUpdates) == 0 {
		return false
	}
	for _, u := range *c.DeadLetterUpdates {
		if u.Authorize == "" && u.Lend == "" || u.Completed != "" || u.Release != "" || len(u.Plan) != 0 {
			return false
		}
	}
	return true
}

var (
	refMoveCommandPrefix    = fmt.Appendf(nil, `{"Kind":%d,`, MoveDeadLetterRefs)
	borrowedPublishPrefix   = fmt.Appendf(nil, `{"Kind":%d,`, PublishBorrowedDeadLetters)
	deadLetterUpdatesPrefix = fmt.Appendf(nil, `{"Kind":%d,`, UpdateDeadLetterBatch)
	fencePublishesPrefix    = fmt.Appendf(nil, `{"Kind":%d,`, FencePublishes)
)

// IsBoundedUnderPressure reports whether data is a valid by-reference
// dead-letter move, a borrowed-envelope publish, a fence-only dead-letter
// update round or a publish fence. All add journal bytes without freeing any,
// so under pressure the journal admits them only against a ceiling below the
// follower refusal line. The prefix test comes first because every refused
// publish passes through here and most are none of them.
func IsBoundedUnderPressure(data []byte) bool {
	if len(data) < framePrefix || data[0] != frameVersion {
		return false
	}
	body := data[framePrefix:]
	move := bytes.HasPrefix(body, refMoveCommandPrefix)
	borrowed := !move && bytes.HasPrefix(body, borrowedPublishPrefix)
	fence := !move && !borrowed && bytes.HasPrefix(body, fencePublishesPrefix)
	if !move && !borrowed && !fence && !bytes.HasPrefix(body, deadLetterUpdatesPrefix) {
		return false
	}
	c, err := DecodeCommand(data)
	if err != nil {
		return false
	}
	if move {
		return c.Kind == MoveDeadLetterRefs
	}
	if borrowed {
		return c.Kind == PublishBorrowedDeadLetters
	}
	if fence {
		return c.Kind == FencePublishes
	}
	return c.Kind == UpdateDeadLetterBatch && fenceOnly(c)
}
