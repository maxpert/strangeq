package clusterqueue

// IsSpaceFreeingCommand reports whether a replicated command can be admitted
// while the journal quota is nearly full. It is a deny-list: only commands
// that add message bodies, and input that does not decode, are refused. A
// command kind added later is admitted until it is listed here, so a new
// body-adding kind must be added to the switch. A fence adds no body but frees
// nothing, so it is listed too and IsBoundedUnderPressure admits it.
func IsSpaceFreeingCommand(data []byte) bool {
	if !isCommandFrame(data) {
		return false
	}
	switch QueueCommandKind(data[1]) {
	case PublishMessage, PublishBatch, PublishDeadLetter, PublishDeadLetterBatch, MoveDeadLetterRefs, PublishBorrowedDeadLetters,
		FencePublishes:
		return false
	}
	c, err := DecodeCommand(data)
	if err != nil {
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

// IsBoundedUnderPressure reports whether data is a valid by-reference
// dead-letter move, a borrowed-envelope publish, a fence-only dead-letter
// update round or a publish fence. All add journal bytes without freeing any,
// so under pressure the journal admits them only against a ceiling below the
// follower refusal line. The kind byte test comes first because every refused
// publish passes through here and most are none of them.
func IsBoundedUnderPressure(data []byte) bool {
	if !isCommandFrame(data) {
		return false
	}
	kind := QueueCommandKind(data[1])
	if kind != MoveDeadLetterRefs && kind != PublishBorrowedDeadLetters && kind != FencePublishes && kind != UpdateDeadLetterBatch {
		return false
	}
	c, err := DecodeCommand(data)
	if err != nil {
		return false
	}
	if kind == UpdateDeadLetterBatch {
		return c.Kind == UpdateDeadLetterBatch && fenceOnly(c)
	}
	return c.Kind == kind
}
