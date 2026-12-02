package server

import (
	"context"
	"errors"
	"fmt"
	"slices"

	"github.com/maxpert/amqp-go/internal/clusterqueue"
)

// Support is opt-in: the runtime must fence incompatible replicated state
// machines before advertising the combined command.
type clusterAckClaimSupport interface {
	SupportsAckAndClaim() bool
}

func (s *clusterSession) hasRefill() bool {
	s.broker.mu.Lock()
	defer s.broker.mu.Unlock()
	return len(s.refill) != 0
}

// The caller holds the session sequence lock followed by the broker lock.
func (b *ClusterBroker) ackClaimLimitLocked(delivery clusterDelivery, settled int) uint32 {
	support, ok := b.cluster.(clusterAckClaimSupport)
	if !ok || !support.SupportsAckAndClaim() {
		return 0
	}
	if delivery.Session.autoAssign || len(delivery.Session.refill) != 0 {
		return 0
	}
	entry := b.consumers[delivery.Consumer]
	if entry == nil || entry.session != delivery.Session || entry.protocol.NoAck || entry.session.ctx.Err() != nil {
		return 0
	}
	select {
	case <-entry.protocol.Cancel:
		return 0
	default:
	}
	// Holds never exceed credit, so available >= settled here. The guard keeps
	// the uint32 conversion from wrapping if that ever stops holding.
	available := int32(entry.credit.Load()) - entry.session.holds.Load() + int32(settled)
	if available <= 0 {
		return 0
	}
	return uint32(min(available, clusterqueue.MaxClaimBatchMessages))
}

func validAckClaimResult(command clusterqueue.QueueCommand, result clusterqueue.QueueResponse, err error) bool {
	if result.Count > uint64(command.ClaimLimit) || result.Count != uint64(len(result.Deliveries)) {
		return false
	}
	requested := uint64(len(command.Attempts))
	switch {
	case err == nil:
		return result.AckClaim && result.Settled == requested
	case errors.Is(err, clusterqueue.ErrUnknownAttempt):
		return result.AckClaim && result.Settled < requested && result.Count == 0
	default:
		return result.Settled == 0 && result.Count == 0
	}
}

// appliesAckAndClaim reports whether the runtime applies the AckAndClaim
// command in every storage mode, so a dispatcher may piggyback on it.
func (b *ClusterBroker) appliesAckAndClaim() bool {
	support, ok := b.cluster.(clusterAckClaimCommand)
	return ok && support.AppliesAckAndClaim()
}

// takeDispatchRefillLocked moves the refill mailbox out for the dispatcher.
// The caller holds s.mu.
func (s *clusterSession) takeDispatchRefillLocked() []clusterqueue.Delivery {
	s.broker.mu.Lock()
	defer s.broker.mu.Unlock()
	refill := s.refill
	s.refill = nil
	return refill
}

// ackClaimRunLimit is the claim limit for piggybacking a run of n queued acks
// on a claim, or 0 when the dispatcher must settle without claiming. The caller
// holds s.mu.
func (entry *clusterConsumer) ackClaimRunLimit(n int) uint32 {
	s := entry.session
	if !s.broker.appliesAckAndClaim() {
		return 0
	}
	s.broker.mu.Lock()
	defer s.broker.mu.Unlock()
	if s.autoAssign || len(s.refill) != 0 || s.broker.consumers[entry.id] != entry || entry.protocol.NoAck || s.ctx.Err() != nil {
		return 0
	}
	select {
	case <-entry.protocol.Cancel:
		return 0
	default:
	}
	// Commands already in flight are assumed to settle and claim in full, so
	// the claims of a window never add up to more than the credit.
	available := int32(entry.credit.Load()) - s.holds.Load() - s.projected + int32(n)
	if available <= 0 {
		return 0
	}
	return uint32(min(available, clusterqueue.MaxClaimBatchMessages))
}

// failUnsettledLocked ends the session after a queued run settled fewer than
// it held. Those messages stay in flight, so the release requeues them. The
// caller holds s.mu.
func (s *clusterSession) failUnsettledLocked(unsettled int, cause error) {
	if unsettled <= 0 {
		return
	}
	s.broker.queuedSettlesDropped.Add(uint64(unsettled))
	if s.failed == nil {
		if cause == nil {
			cause = clusterqueue.ErrUnknownAttempt
		}
		s.failed = fmt.Errorf("queued settlement not committed: %w", cause)
	}
	s.cancel()
}

// settleCommand is the command that settles run: one settlement or a batch.
func (s *clusterSession) settleCommand(kind clusterqueue.QueueCommandKind, run []clusterqueue.AttemptID) clusterqueue.QueueCommand {
	command := s.command(kind)
	if len(run) == 1 {
		command.Attempt = run[0]
	} else {
		command.Kind = clusterqueue.SettleBatch
		command.Settlement = kind
		command.Attempts = run
	}
	return command
}

// issueRunLocked takes the next queued run and issues it, as a claim too when
// it is acks and the credit allows one. It reports false when nothing is
// queued. A run that cannot be issued goes back to the head of the queue
// while the session lives (unissuedLocked). The caller holds s.mu.
func (entry *clusterConsumer) issueRunLocked(ctx context.Context, attempts []clusterqueue.AttemptID, window bool) (bool, error) {
	s := entry.session
	kind, n := s.settles.takeRun(attempts)
	if n == 0 {
		return false, nil
	}
	run := attempts[:n]
	if window {
		// The command outlives the caller's buffer.
		run = slices.Clone(run)
	}
	command := s.settleCommand(kind, run)
	if kind == clusterqueue.AckMessage {
		if limit := entry.ackClaimRunLimit(n); limit != 0 {
			command = s.command(clusterqueue.AckAndClaim)
			command.Attempts = run
			command.ClaimLimit = limit
			command.ClaimBytes = clusterqueue.MaxClaimBatchBytes
		}
	}
	if _, err := s.issueLocked(ctx, command, n, window); err != nil {
		s.unissuedLocked(kind, run, err)
		return true, err
	}
	return true, nil
}

// unissuedLocked handles a run issueLocked refused, which consumed no sequence.
// While the session lives only the caller's context stopped it, so it goes back
// to the head of the queue; otherwise it is dropped with the session. The
// caller holds s.mu.
func (s *clusterSession) unissuedLocked(kind clusterqueue.QueueCommandKind, run []clusterqueue.AttemptID, err error) {
	if s.failed == nil && s.ctx.Err() == nil {
		s.settles.putBack(kind, run)
		return
	}
	s.failUnsettledLocked(len(run), err)
}

// flushQueuedLocked commits every queued settlement without a claim, keeping
// up to the window's size in flight, and returns how many committed, including
// those of commands already in flight. It stops at the first command that
// doesn't settle completely. The caller holds s.mu.
func (s *clusterSession) flushQueuedLocked(ctx context.Context) (int, error) {
	s.flushes.Add(1)
	var attempts [clusterqueue.MaxSettlementBatch]clusterqueue.AttemptID
	committed := 0
	limit := s.windowLimit()
	for {
		for len(s.window) < limit {
			kind, n := s.settles.takeRun(attempts[:])
			if n == 0 {
				break
			}
			run := attempts[:n]
			if limit > 1 {
				run = slices.Clone(run)
			}
			if _, err := s.issueLocked(ctx, s.settleCommand(kind, run), n, limit > 1); err != nil {
				s.unissuedLocked(kind, run, err)
				return committed, err
			}
		}
		if len(s.window) == 0 {
			return committed, nil
		}
		f, _, settled, err := s.completeHeadLocked(ctx)
		if f == nil {
			return committed, err
		}
		committed += settled
		if settled < f.queued {
			if err == nil {
				err = clusterqueue.ErrUnknownAttempt
			}
			return committed, err
		}
	}
}

// flushQueuedSettles commits the session's queued settlements without a claim
// and returns how many committed.
func (entry *clusterConsumer) flushQueuedSettles(ctx context.Context) (int, error) {
	s := entry.session
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.flushQueuedLocked(ctx)
}

// drainSettles commits what is queued before the session is released. On the
// first failure the rest is dropped and counted. It ends the session when ctx
// does, so whoever holds s.mu waiting on a pursued command lets go by then.
func (s *clusterSession) drainSettles(ctx context.Context) {
	if s.settles == nil {
		return
	}
	defer context.AfterFunc(ctx, s.cancel)()
	s.mu.Lock()
	_, err := s.flushQueuedLocked(ctx)
	s.mu.Unlock()
	if err != nil {
		s.broker.queuedSettlesDropped.Add(uint64(s.settles.discard()))
	}
}

// wakeSettles wakes the dispatcher for settlements just queued; wake is what
// the queue's push returned.
func (s *clusterSession) wakeSettles(wake func()) {
	s.wakeCredit()
	if wake != nil {
		wake()
	}
	s.kickSettlePump()
}

// runAfterQueued runs one synchronous settlement after the session's queued
// ones, so the machine sees the client's frame order.
func (s *clusterSession) runAfterQueued(ctx context.Context, kind clusterqueue.QueueCommandKind, attempt clusterqueue.AttemptID) (clusterqueue.QueueResponse, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, err := s.flushQueuedLocked(ctx); err != nil {
		return clusterqueue.QueueResponse{}, err
	}
	command := s.command(kind)
	command.Attempt = attempt
	return s.runCommandLocked(ctx, command)
}

// clusterRefillClaims is how many claims may ride behind a session's drops at
// once. One claim carries at most MaxClaimBatchBytes, so with large bodies a
// single claim in flight held a rejecting consumer to that many bytes per
// commit, far below its credit.
const clusterRefillClaims = 2

// claimRidesDropsLocked reports whether a claim may join the window behind the
// drops in flight. Drops free credit as they commit, as acks riding a claim do,
// and a rejecting consumer would otherwise wait for every drop to commit before
// it asks for more. Up to clusterRefillClaims such claims may be in flight. The
// caller holds s.mu.
func (s *clusterSession) claimRidesDropsLocked() bool {
	if len(s.window) == 0 || len(s.window) >= s.windowLimit() {
		return false
	}
	drops := false
	claims := 0
	for _, f := range s.window {
		switch f.command.Kind {
		case clusterqueue.ClaimBatch:
			if !f.refill {
				return false
			}
			if claims++; claims >= clusterRefillClaims {
				return false
			}
		case clusterqueue.ClaimMessage, clusterqueue.AckAndClaim:
			return false
		case clusterqueue.DropMessage:
			drops = true
		case clusterqueue.SettleBatch:
			drops = drops || f.command.Settlement == clusterqueue.DropMessage
		}
	}
	return drops
}

// issueRefillClaimLocked issues a claim into the window, sized as if every
// command in flight settles in full. Whoever completes it moves its deliveries
// to the refill mailbox. The caller holds s.mu.
func (entry *clusterConsumer) issueRefillClaimLocked(ctx context.Context, opportunistic bool) error {
	s := entry.session
	available := int32(entry.credit.Load()) - s.holds.Load() - s.projected
	if available <= 0 {
		return nil
	}
	command := s.command(clusterqueue.ClaimBatch)
	command.ClaimLimit = uint32(min(available, clusterqueue.MaxClaimBatchMessages))
	command.ClaimBytes = clusterqueue.MaxClaimBatchBytes
	var f *sessionFlight
	var err error
	if opportunistic {
		if ctx.Err() != nil || s.ctx.Err() != nil {
			return nil
		}
		ordered, ok := s.broker.cluster.(clusterLocalOrderedSubmitter)
		if !ok {
			return nil
		}
		f, err = s.tryIssueOrderedLocked(ctx, ordered.TrySubmitOrderedLocal, &command, 0)
		if f != nil {
			s.broker.consumerClaims.Add(1)
		}
	} else {
		f, err = s.issueLocked(ctx, command, 0, true)
	}
	if f != nil {
		f.refill = true
	}
	return err
}

func (entry *clusterConsumer) nextManualClaims(ctx context.Context) (clusterqueue.QueueResponse, error) {
	s := entry.session
	s.mu.Lock()
	defer s.mu.Unlock()
	var attempts [clusterqueue.MaxSettlementBatch]clusterqueue.AttemptID
	var claimErr error
	claimed := false
	for {
		if err := s.ctx.Err(); err != nil {
			return clusterqueue.QueueResponse{}, err
		}
		// Refill was installed under this same sequence lock, by a command of
		// the window or of the frame path. Consume it before considering a
		// later claim, so the sole dispatcher preserves claim order.
		if refill := s.takeDispatchRefillLocked(); len(refill) != 0 {
			return clusterqueue.QueueResponse{Deliveries: refill}, claimErr
		}
		// Send what is queued, oldest first, while the window has room. A run
		// of acks rides on a claim whenever credit allows one.
		for len(s.window) < s.windowLimit() {
			issued, err := entry.issueRunLocked(ctx, attempts[:], s.windowLimit() > 1)
			if err != nil {
				return clusterqueue.QueueResponse{}, err
			}
			if !issued {
				break
			}
		}
		if len(s.window) == 0 {
			if claimed {
				return clusterqueue.QueueResponse{}, claimErr
			}
			break
		}
		for !claimed && s.claimRidesDropsLocked() {
			before := len(s.window)
			if err := entry.issueRefillClaimLocked(ctx, false); err != nil {
				return clusterqueue.QueueResponse{}, err
			}
			if len(s.window) == before {
				break
			}
		}
		f, result, settled, completed, err := s.awaitHeadLocked(ctx)
		if !completed {
			if err != nil {
				return clusterqueue.QueueResponse{}, err
			}
			continue
		}
		if settled < f.queued {
			if err == nil {
				err = clusterqueue.ErrUnknownAttempt
			}
			return clusterqueue.QueueResponse{}, err
		}
		switch {
		case f.command.Kind == clusterqueue.AckAndClaim:
			claimed, claimErr = true, result.ClaimErr()
		case f.refill:
			claimed, claimErr = true, err
		}
	}
	s.broker.mu.Lock()
	available := int32(entry.credit.Load()) - s.holds.Load()
	s.broker.mu.Unlock()
	if available <= 0 {
		return clusterqueue.QueueResponse{}, clusterqueue.ErrNoCredit
	}
	command := s.command(clusterqueue.ClaimBatch)
	command.ClaimLimit = uint32(min(available, clusterqueue.MaxClaimBatchMessages))
	command.ClaimBytes = clusterqueue.MaxClaimBatchBytes
	result, err := s.runCommandLocked(ctx, command)
	if err != nil || s.windowLimit() <= 1 || result.Queue.Ready == 0 ||
		int64(entry.credit.Load())-int64(s.holds.Load()) <= 0 {
		return result, err
	}
	// The first page is durable and leaves credit for another page. Start
	// that claim while the dispatcher is handing off the first page. Its
	// result stays in the ordered window until the dispatcher asks again.
	if err := entry.issueRefillClaimLocked(ctx, true); err != nil {
		clusterqueue.ReleaseDeliveryBodies(result.Deliveries)
		return clusterqueue.QueueResponse{}, err
	}
	return result, nil
}
