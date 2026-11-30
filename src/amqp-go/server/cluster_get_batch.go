package server

import (
	"context"
	"errors"
	"fmt"

	"github.com/maxpert/amqp-go/internal/clusterqueue"
	"github.com/maxpert/amqp-go/protocol"
)

// GetMessagesForGet claims a bounded FIFO page for a manual-get caller. The
// returned messages remain owned by the replicated queue session until their
// DeliveryTag values are acknowledged or requeued through the ordinary get
// settlement methods.
func (b *ClusterBroker) GetMessagesForGet(ctx context.Context, queue string, maxCount, maxBytes int) ([]*protocol.Message, uint32, error) {
	claimed, ready, err := b.GetMessagesForGetWithIdentity(ctx, queue, maxCount, maxBytes)
	var messages []*protocol.Message
	if claimed != nil {
		messages = make([]*protocol.Message, len(claimed))
	}
	for i := range claimed {
		messages[i] = claimed[i].Message
	}
	return messages, ready, err
}

// ClaimedGetMessage includes the queue-stable message identity that backs a
// manual-get delivery. DeliveryTag identifies this particular reservation;
// MessageID remains the same after requeue and is useful to protocols that
// need a durable client-visible delivery identity without rewriting the body.
type ClaimedGetMessage struct {
	Message   *protocol.Message
	MessageID uint64
}

// GetMessagesForGetWithIdentity is GetMessagesForGet with the stable queue
// identity retained alongside each decoded message.
func (b *ClusterBroker) GetMessagesForGetWithIdentity(ctx context.Context, queue string, maxCount, maxBytes int) ([]ClaimedGetMessage, uint32, error) {
	for skipped := 0; ; skipped++ {
		messages, ready, orphanProgress, err := b.getMessagesForGetPageWithIdentity(ctx, queue, maxCount, maxBytes)
		if err != nil || len(messages) != 0 || ready == 0 || !orphanProgress || skipped+1 == clusterBorrowedOrphanClaims {
			return messages, ready, err
		}
	}
}

func (b *ClusterBroker) getMessagesForGetPageWithIdentity(ctx context.Context, queue string, maxCount, maxBytes int) ([]ClaimedGetMessage, uint32, bool, error) {
	if err := ctx.Err(); err != nil {
		return nil, 0, false, err
	}
	if maxCount <= 0 || maxBytes <= 0 {
		return nil, 0, false, nil
	}
	limit := uint32(min(maxCount, clusterqueue.MaxClaimBatchMessages))
	bytes := uint32(min(maxBytes, clusterqueue.MaxClaimBatchBytes))
	key := clusterGetKey{Queue: queue}
	session, err := b.getSession(ctx, key)
	if err != nil {
		return nil, 0, false, clusterQueueError(queue, err)
	}
	result, err := b.claimGetBatch(ctx, session, limit, bytes)
	if errors.Is(err, clusterqueue.ErrQueueIncarnation) {
		// As with basic.get, a delete/redeclare invalidates the cached session.
		// The failed claim changed nothing, so reopen once on the new queue.
		session, err = b.getSession(ctx, key)
		if err == nil {
			result, err = b.claimGetBatch(ctx, session, limit, bytes)
		}
	}
	if errors.Is(err, clusterqueue.ErrEmpty) || errors.Is(err, clusterqueue.ErrNoCredit) {
		return nil, clusterCount(result.Queue.Ready), false, nil
	}
	if err != nil {
		return nil, 0, false, clusterQueueError(queue, err)
	}

	messages, orphanProgress, err := b.materializeClaimedGetBatch(ctx, session, result)
	return messages, clusterCount(result.Queue.Ready), orphanProgress, err
}

// materializeClaimedGetBatch resolves and decodes a committed claim response,
// then publishes broker delivery tags atomically. Both ClaimBatch and
// AckAndClaim use the same response shape and custody rules.
func (b *ClusterBroker) materializeClaimedGetBatch(ctx context.Context, session *clusterSession, result clusterqueue.QueueResponse) ([]ClaimedGetMessage, bool, error) {
	claimed := result.Deliveries
	defer clusterqueue.ReleaseDeliveryBodies(claimed)
	rollbackAttempts := make([]clusterqueue.AttemptID, len(claimed))
	for i := range claimed {
		rollbackAttempts[i] = claimed[i].Attempt
	}
	rollback := func(cause error) ([]ClaimedGetMessage, bool, error) {
		cleanup, cancel := context.WithTimeout(context.WithoutCancel(ctx), clusterRPCDeadline)
		defer cancel()
		if rollbackErr := settleClaimedGetBatch(cleanup, session, clusterqueue.RequeueMessage, rollbackAttempts); rollbackErr != nil {
			cause = errors.Join(cause, fmt.Errorf("requeue claimed get batch: %w", rollbackErr))
		}
		return nil, false, cause
	}

	orphans, err := b.resolveBorrowed(ctx, claimed)
	if err != nil {
		return rollback(err)
	}
	var orphan map[int]struct{}
	if len(orphans) != 0 {
		orphan = make(map[int]struct{}, len(orphans))
		for _, i := range orphans {
			orphan[i] = struct{}{}
		}
	}
	messages := make([]ClaimedGetMessage, 0, len(claimed)-len(orphans))
	for i := range claimed {
		if err := ctx.Err(); err != nil {
			for _, message := range messages {
				message.Message.ReleaseBody()
			}
			return rollback(err)
		}
		if _, missing := orphan[i]; missing {
			continue
		}
		delivery := &claimed[i]
		message, err := decodeStoredClusterMessage(delivery.Body, delivery.Packed)
		if err != nil {
			for _, decoded := range messages {
				decoded.Message.ReleaseBody()
			}
			return rollback(err)
		}
		message.Redelivered = delivery.Redelivered
		if delivery.BodyLease != nil {
			message.SetBodyRelease(delivery.BodyLease.Release)
			delivery.BodyLease = nil
		}
		messages = append(messages, ClaimedGetMessage{Message: message, MessageID: uint64(delivery.MessageID)})
	}

	if len(orphans) != 0 {
		attempts := make([]clusterqueue.AttemptID, len(orphans))
		for i, index := range orphans {
			attempts[i] = claimed[index].Attempt
		}
		if err := settleClaimedGetBatch(ctx, session, clusterqueue.AckMessage, attempts); err != nil {
			for _, message := range messages {
				message.Message.ReleaseBody()
			}
			return rollback(err)
		}
		b.borrowedOrphans.Add(uint64(len(orphans)))
		rollbackAttempts = rollbackAttempts[:0]
		for i := range claimed {
			if _, missing := orphan[i]; !missing {
				rollbackAttempts = append(rollbackAttempts, claimed[i].Attempt)
			}
		}
	}

	if err := ctx.Err(); err != nil {
		for _, message := range messages {
			message.Message.ReleaseBody()
		}
		return rollback(err)
	}
	// Publish all tags atomically. A cancelled session therefore exposes none
	// of a partially decoded page, and every returned tag names durable flight
	// state before the caller can acknowledge it.
	b.mu.Lock()
	if session.ctx.Err() != nil {
		b.mu.Unlock()
		for _, message := range messages {
			message.Message.ReleaseBody()
		}
		return rollback(context.Canceled)
	}
	messageIndex := 0
	for i := range claimed {
		if _, missing := orphan[i]; missing {
			continue
		}
		tag := b.nextTag.Add(1)
		b.deliveries[tag] = clusterDelivery{Session: session, Attempt: claimed[i].Attempt}
		messages[messageIndex].Message.DeliveryTag = tag
		messageIndex++
	}
	b.mu.Unlock()
	return messages, len(messages) == 0 && len(orphans) != 0, nil
}

func (b *ClusterBroker) claimGetBatch(ctx context.Context, session *clusterSession, limit, bytes uint32) (clusterqueue.QueueResponse, error) {
	command := session.command(clusterqueue.ClaimBatch)
	command.ClaimLimit, command.ClaimBytes = limit, bytes
	return session.runCommand(ctx, command)
}

// settleClaimedGetBatch settles attempts that have not yet been published as
// broker delivery tags. It uses the existing settlement batch command and
// reports a partial result as an error so callers never silently lose custody.
func settleClaimedGetBatch(ctx context.Context, session *clusterSession, kind clusterqueue.QueueCommandKind, attempts []clusterqueue.AttemptID) error {
	if len(attempts) == 0 {
		return nil
	}
	command := session.command(kind)
	if len(attempts) == 1 {
		command.Attempt = attempts[0]
	} else {
		command.Kind = clusterqueue.SettleBatch
		command.Settlement = kind
		command.Attempts = attempts
	}
	result, err := session.runCommand(ctx, command)
	settled := 0
	if command.Kind == clusterqueue.SettleBatch {
		settled = int(result.Count)
	} else if err == nil {
		settled = 1
	}
	if settled != len(attempts) {
		if err == nil {
			err = clusterqueue.ErrUnknownAttempt
		}
		return fmt.Errorf("settled %d of %d claimed messages: %w", settled, len(attempts), err)
	}
	return err
}

// AcknowledgeGetDeliveries settles an ordered prefix of outstanding queue
// reservations, using a single queue command per compatible run of tags.
func (b *ClusterBroker) AcknowledgeGetDeliveries(ctx context.Context, tags []uint64) error {
	var refs [clusterqueue.MaxSettlementBatch]protocol.WireDeliveryRef
	for len(tags) > 0 {
		n := min(len(tags), len(refs))
		for i, tag := range tags[:n] {
			refs[i] = protocol.WireDeliveryRef{MsgID: tag, IsGet: true}
		}
		settled, err := b.settleWireRun(ctx, clusterqueue.AckMessage, refs[:n])
		if err != nil {
			return err
		}
		tags = tags[settled:]
	}
	return nil
}
