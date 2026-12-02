package server

import (
	"errors"
	"runtime"
	"time"

	"github.com/maxpert/amqp-go/internal/clusterqueue"
	"github.com/maxpert/amqp-go/protocol"
)

// noAckRoomYields is how many times the dispatcher yields to a reader before
// it polls for channel room.
const noAckRoomYields = 8

// noAckItem is a claimed, decoded message that is not acked yet.
type noAckItem struct {
	attempt clusterqueue.AttemptID
	message *protocol.Message
}

func releaseNoAckPage(page []noAckItem) {
	for i := range page {
		page[i].message.ReleaseBody()
	}
}

// consumeNoAckBatch is the dispatcher of an auto-ack consumer. It claims pages
// of up to 32. Each command acks the page the previous one claimed and claims
// the next, so a page costs one commit instead of two per message. A page is
// acked before it is handed to the consumer's channel, so delivery stays
// at-most-once, and the channel is reserved room for the whole page before the
// ack, so the handoff never blocks.
//
// A page that is claimed but not acked, on any exit, goes back in place by the
// session release, without the redelivered flag: no client saw it.
func (b *ClusterBroker) consumeNoAckBatch(id string, entry *clusterConsumer) {
	s := entry.session
	messages := entry.protocol.Messages
	timer := time.NewTimer(time.Hour)
	timer.Stop()
	defer timer.Stop()

	var page []noAckItem
	defer func() { releaseNoAckPage(page) }()
	for s.ctx.Err() == nil {
		for spins := 0; cap(messages) != 0 && cap(messages)-len(messages) < len(page); spins++ {
			// A reader that is already runnable frees room within a few
			// yields, so a poll only follows if it doesn't.
			if spins < noAckRoomYields {
				runtime.Gosched()
				continue
			}
			if !entry.waitForBatchDispatch(timer, time.Millisecond) {
				return
			}
		}
		select {
		case <-entry.protocol.Cancel:
			return
		default:
		}
		settled, claimed, claimErr, err := entry.noAckCommand(page)
		// An acked message is gone from the queue, so it's sent even when
		// the command failed after it.
		if !entry.handOff(id, page[:settled]) {
			return
		}
		page = page[settled:]
		if err != nil {
			return
		}
		if claimErr != nil && !errors.Is(claimErr, clusterqueue.ErrEmpty) && !errors.Is(claimErr, clusterqueue.ErrNoCredit) {
			return
		}
		var ok bool
		if page, ok = b.prepareNoAckPage(entry, claimed); !ok {
			return
		}
		if len(page) == 0 && claimErr != nil && !entry.waitForQueueReady(timer, claimErr) {
			return
		}
	}
}

// noAckClaimLimit is how many messages the next claim may take. The page has
// to fit the channel, or its room could never be reserved. An unbuffered
// channel gets one message at a time.
func (entry *clusterConsumer) noAckClaimLimit(acked int) uint32 {
	limit := min(clusterqueue.MaxClaimBatchMessages, int(clusterDeliveryCredit)-int(entry.session.holds.Load())+acked)
	if room := cap(entry.protocol.Messages); room != 0 {
		return uint32(min(limit, room))
	}
	return uint32(min(limit, 1))
}

// noAckCommand acks page and claims the next one in a single session command,
// or in two for a runtime that doesn't apply AckAndClaim. It returns how many
// of page committed, the claimed deliveries, and the claim's own error
// (ErrEmpty and ErrNoCredit are not failures). It waits for the outcome as
// long as the session lives, a basic.cancel included: the page is handed off
// only once its ack is known to have committed, and the teardown ends the
// session if that takes longer than its deadline.
func (entry *clusterConsumer) noAckCommand(page []noAckItem) (settled int, claimed []clusterqueue.Delivery, claimErr, err error) {
	s := entry.session
	ctx := s.ctx
	s.mu.Lock()
	defer s.mu.Unlock()
	limit := entry.noAckClaimLimit(len(page))
	if len(page) != 0 {
		attempts := make([]clusterqueue.AttemptID, len(page))
		for i := range page {
			attempts[i] = page[i].attempt
		}
		if s.broker.appliesAckAndClaim() {
			command := s.command(clusterqueue.AckAndClaim)
			command.Attempts, command.ClaimLimit, command.ClaimBytes = attempts, limit, clusterqueue.MaxClaimBatchBytes
			result, err := s.runCommandLocked(ctx, command)
			settled = int(result.Settled)
			if settled < len(page) {
				if err == nil {
					err = clusterqueue.ErrUnknownAttempt
				}
				return settled, nil, nil, err
			}
			return settled, s.takeDispatchRefillLocked(), result.ClaimErr(), nil
		}
		command := s.command(clusterqueue.AckMessage)
		if len(attempts) == 1 {
			command.Attempt = attempts[0]
		} else {
			command.Kind, command.Settlement, command.Attempts = clusterqueue.SettleBatch, clusterqueue.AckMessage, attempts
		}
		result, err := s.runCommandLocked(ctx, command)
		switch {
		case command.Kind == clusterqueue.SettleBatch:
			settled = int(result.Count)
		case err == nil:
			settled = 1
		}
		if settled < len(page) {
			if err == nil {
				err = clusterqueue.ErrUnknownAttempt
			}
			return settled, nil, nil, err
		}
	}
	command := s.command(clusterqueue.ClaimBatch)
	command.ClaimLimit, command.ClaimBytes = limit, clusterqueue.MaxClaimBatchBytes
	result, err := s.runCommandLocked(ctx, command)
	if errors.Is(err, clusterqueue.ErrEmpty) || errors.Is(err, clusterqueue.ErrNoCredit) {
		return settled, nil, err, nil
	}
	return settled, result.Deliveries, nil, err
}

// handOff sends acked messages to the consumer's channel. The room was
// reserved before the ack, so the send waits only for an unbuffered channel.
// A cancel does not stop it: an acked message exists only here, and the
// cancel delivers it before cancel-ok. It reports false when the session ended
// first.
func (entry *clusterConsumer) handOff(id string, items []noAckItem) bool {
	s := entry.session
	for i := range items {
		m := items[i].message
		m.DeliveryTag = 0
		delivery := &protocol.Delivery{Message: m, ConsumerID: id, Exchange: m.Exchange, RoutingKey: m.RoutingKey,
			Redelivered: m.Redelivered, NoAck: true}
		select {
		case entry.protocol.Messages <- delivery:
		default:
			select {
			case entry.protocol.Messages <- delivery:
			case <-s.ctx.Done():
				return false
			}
		}
		items[i].message = nil
	}
	return true
}

// prepareNoAckPage resolves the borrowed bodies of a claimed page and decodes
// every message, all before the page can be acked. An orphan is acked at once
// and left out. It reports false when the consumer must stop; the page is
// then unacked and its bodies are released.
func (b *ClusterBroker) prepareNoAckPage(entry *clusterConsumer, claimed []clusterqueue.Delivery) (page []noAckItem, ok bool) {
	s := entry.session
	defer func() {
		if !ok {
			releaseNoAckPage(page)
			page = nil
			clusterqueue.ReleaseDeliveryBodies(claimed)
		}
	}()
	var orphans []int
	if hasBorrowed(claimed) {
		var err error
		if orphans, err = b.resolveBorrowed(s.ctx, claimed); err != nil {
			return nil, false
		}
	}
	page = make([]noAckItem, 0, len(claimed))
	next := 0
	for i := range claimed {
		d := &claimed[i]
		if next < len(orphans) && orphans[next] == i {
			next++
			_, err := s.run(entry.live, clusterqueue.AckMessage, d.Attempt)
			d.ReleaseBody()
			if err != nil && !errors.Is(err, clusterqueue.ErrUnknownAttempt) {
				return page, false
			}
			if err == nil {
				b.borrowedOrphans.Add(1)
			}
			continue
		}
		message, err := decodeStoredClusterMessage(d.Body, d.Packed)
		if err != nil {
			return page, false
		}
		message.Redelivered = d.Redelivered
		if d.BodyLease != nil {
			// The decoder made an egress-only message, which now owns the lease.
			message.SetBodyRelease(d.BodyLease.Release)
			d.BodyLease = nil
		}
		page = append(page, noAckItem{attempt: d.Attempt, message: message})
	}
	return page, true
}
