package clusterqueue

import "github.com/maxpert/amqp-go/internal/clusterproposal"

// JournalClass says what a replicated command does to journal space, which
// decides how far the journal quota admits it under pressure. Every kind has
// a row. A kind without one, a retired kind and input that does not decode
// are AddsBody, the class refused first, so a new kind is refused under
// pressure until it is classified here.
func JournalClass(data []byte) clusterproposal.Class {
	if !isCommandFrame(data) {
		return clusterproposal.AddsBody
	}
	kind := QueueCommandKind(data[1])
	switch kind {
	case PublishMessage, PublishBatch, PublishDeadLetter, PublishDeadLetterBatch:
		// Tested on the kind byte alone: every publish refused under
		// pressure passes through here.
		return clusterproposal.AddsBody
	case MoveDeadLetterRefs, PublishBorrowedDeadLetters, FencePublishes, UpdateDeadLetterBatch,
		DeclareQueue, DescribeQueue, DeleteQueue, PurgeQueue, OpenQueueSession, RenewQueueSession,
		ReleaseQueueSession, ExpireSessions, ClaimMessage, AckMessage, RequeueMessage, DropMessage,
		ListQueues, SettleBatch, ClaimBatch, AckAndClaim, UpdateDeadLetter, ClearBorrowReleases,
		DiscardTransientMessages, StopConsuming, ReturnMessage, ExpireMessages:
	default:
		return clusterproposal.AddsBody
	}
	c, err := DecodeCommand(data)
	if err != nil || c.Kind != kind {
		return clusterproposal.AddsBody
	}
	switch kind {
	case MoveDeadLetterRefs, PublishBorrowedDeadLetters, FencePublishes:
		return clusterproposal.Bounded
	case UpdateDeadLetterBatch:
		if fenceOnly(c) {
			return clusterproposal.Bounded
		}
	}
	return clusterproposal.Free
}

// fenceOnly reports whether every update in a kind-23 command only fences a
// destination, by Authorize or Lend. Such a round frees nothing, so under
// pressure it is bounded like a move instead of admitted as free.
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
