package mqtt

import (
	"cmp"
	"context"
	"errors"
	"slices"
	"time"

	"github.com/maxpert/amqp-go/internal/clusterqueue"
)

const (
	offlineWorkerRunning uint32 = 1 << iota
	offlineClaimRequested
	offlineAckRequested
)

// maxOfflineReplayBatches bounds one refill: the full claim pages that fill the
// largest window (mqtt.prefetch is at most MaxConsumerCredit), and as many
// again for pages that hold only expired or forbidden messages.
const maxOfflineReplayBatches = 2 * clusterqueue.MaxConsumerCredit / clusterqueue.MaxClaimBatchMessages

// outboundWindow is the most QoS 1 deliveries a session's queue keeps
// unacknowledged: RabbitMQ's mqtt.prefetch, lowered by the client's Receive
// Maximum ("An MQTT 5.0 client can define a lower number by setting Receive
// Maximum in the CONNECT packet", https://www.rabbitmq.com/docs/mqtt).
func (s *Server) outboundWindow(sess *clientSession) int {
	return min(s.cfg.Prefetch, int(sess.receiveMaximum))
}

// newSessionOutbox holds defaultOutboxSize of live traffic plus the session
// queue's window, so a full window never overflows it. It needs sess's
// Receive Maximum.
func (s *Server) newSessionOutbox(sess *clientSession) *publishOutbox {
	return newPublishOutbox(defaultOutboxSize + s.outboundWindow(sess))
}

// An enqueue or follower requeue requires a claim. A subscriber ACK needs a
// settlement and only triggers a claim if the last page showed more work.
func (s *Server) scheduleOfflineRefill(sess *clientSession) {
	s.scheduleOfflineWork(sess, offlineClaimRequested)
}

func (s *Server) scheduleOfflineWork(sess *clientSession, request uint32) {
	select {
	case <-sess.done:
		return
	default:
	}
	if sess.offlineWork.Or(offlineWorkerRunning|request)&offlineWorkerRunning != 0 {
		return
	}
	go func() {
		for {
			work := sess.offlineWork.Swap(offlineWorkerRunning)
			if !s.advanceOffline(sess, work&offlineClaimRequested != 0) {
				sess.close()
			}
			if sess.offlineWork.CompareAndSwap(offlineWorkerRunning, 0) {
				return
			}
		}
	}()
}

func (s *Server) refillOffline(sess *clientSession) bool {
	sess.deliveryMu.Lock()
	defer sess.deliveryMu.Unlock()
	return s.refillOfflineLocked(sess)
}

// refillOfflineLocked fills available receive credit. deliveryMu prevents a
// fast PUBACK from racing ahead of delivery registration.
//
//nolint:gocyclo // Replay claim, authorization, expiry, and rollback share one FIFO-critical loop.
func (s *Server) refillOfflineLocked(sess *clientSession) bool {
	select {
	case <-sess.done:
		return true
	default:
	}
	window := s.outboundWindow(sess)
	classic := s.creditAtPubAck()
	for batches := 0; batches < maxOfflineReplayBatches; batches++ {
		sess.inflightMu.Lock()
		unacked := len(sess.offlineDeliveries)
		if classic {
			// PUBACKed deliveries wait only for their settlement to commit.
			unacked -= len(sess.offlineAcks)
		}
		room := min(window-unacked, int(sess.receiveMaximum)-len(sess.qos2Sent))
		pendingLive := len(sess.pendingQoS2) != 0
		sess.inflightMu.Unlock()
		if room <= 0 || pendingLive {
			// The ACK path refills after older deliveries release credit.
			// Keep durable payloads in the queue until they can be sent.
			sess.offlineMore = true
			return true
		}

		ctx, cancel := s.storeContext()
		queued, more, err := s.drainOfflineWithReady(ctx, sess, room)
		cancel()
		sess.offlineMore = more
		if err != nil {
			return errors.Is(err, ErrOfflineStoreNil)
		}
		if len(queued) == 0 {
			return true
		}

		sent := false
		for i := range queued {
			msg := &queued[i]
			now := s.cfg.Now().UnixNano()
			expired := msg.ExpiresAtUnixNS > 0 && msg.ExpiresAtUnixNS <= now
			auth := s.cfg.Authenticator
			allowed := auth == nil || auth.AuthorizeMQTT(sess.username, sess.clientID, "subscribe", msg.Topic, msg.QoS, false)
			if expired || !allowed {
				ctx, cancel := s.storeContext()
				err = s.cfg.PersistentStore.AckOffline(ctx, sess.clientID, sess.queueGeneration, msg.DeliveryID)
				cancel()
			} else {
				if msg.ExpiresAtUnixNS > 0 {
					remaining := messageExpirySeconds(msg.ExpiresAtUnixNS, now)
					msg.Properties.MessageExpiryInterval = &remaining
				}
				delivery := offlineDelivery{
					queueGeneration: sess.queueGeneration,
					deliveryID:      msg.DeliveryID,
				}
				if msg.QoS == 1 {
					delivery.packetID = durableQoS1PacketID(msg.QueueMessageID)
					delivery.dup = msg.Redelivered
				}
				_, err = s.deliverWindowedToSession(
					sess, msg.Topic, msg.Payload, msg.QoS, msg.Retain,
					&msg.Properties, msg.ExpiresAtUnixNS, delivery,
				)
				sent = sent || err == nil
			}
			if err != nil {
				s.requeueOfflineClaims(sess, queued[i:])
				// A folded durable ID can collide after the 65,535-ID wrap.
				// Keep the connection alive and retry after the current owner ACKs;
				// substituting an ID would make a later replay ambiguous.
				sess.offlineMore = errors.Is(err, errDurablePacketIDInUse)
				return sess.offlineMore
			}
		}
		// A full registered page can leave room for more bounded reads.
		fullPageWithRoom := sess.offlineAssignment != nil && len(queued) == clusterqueue.MaxClaimBatchMessages && len(queued) < room
		if sent && !fullPageWithRoom {
			return true
		}
		// A batch may consist entirely of expired or forbidden messages.
	}
	// Bound synchronous cleanup of an arbitrarily large stale backlog. The
	// connection closes and a later persistent resume continues from the queue.
	return false
}

func (s *Server) drainOfflineWithReady(ctx context.Context, sess *clientSession, room int) ([]OfflineMessage, bool, error) {
	if queue := s.clusterOfflineQueue(); queue != nil {
		name := OfflineSessionQueueNameForGeneration(sess.clientID, sess.queueGeneration)
		if queue.broker.SupportsQueueAssignments() {
			return queue.drainSessionAssignments(ctx, sess, name, room, s.outboundWindow(sess))
		}
		return queue.drainWithReady(ctx, name, room)
	}
	// Keep the existing acknowledgement-driven refill for stores that
	// do not return the remaining ready depth with their claim.
	messages, err := s.cfg.PersistentStore.DrainOffline(ctx, sess.clientID, sess.queueGeneration, room)
	return messages, len(messages) != 0, err
}

// creditAtPubAck reports whether a PUBACK returns its delivery's credit on
// receipt, as RabbitMQ classic queues do, rather than when the settlement
// commits. A message whose settlement did not commit is redelivered after a
// crash either way.
func (s *Server) creditAtPubAck() bool {
	queue := s.clusterOfflineQueue()
	return queue != nil && queue.broker.SettlesLikeClassicQueue()
}

func (s *Server) clusterOfflineQueue() *ClusterQueueStore {
	if store, ok := s.cfg.PersistentStore.(*ClusterSessionStore); ok {
		queue, _ := store.offline.(*ClusterQueueStore)
		return queue
	}
	return nil
}

func (s *Server) releaseOfflineReservations(sess *clientSession) {
	// Wait for an in-progress refill and settle received PUBACKs before release.
	sess.deliveryMu.Lock()
	for {
		flushed, err := s.flushOfflineAcksLocked(sess)
		if !flushed || err != nil {
			break
		}
	}
	assignment := sess.offlineAssignment
	sess.inflightMu.Lock()
	var pending []offlineDelivery
	if assignment == nil {
		pending = make([]offlineDelivery, 0, len(sess.offlineDeliveries))
		for _, delivery := range sess.offlineDeliveries {
			pending = append(pending, delivery)
		}
	}
	clear(sess.offlineDeliveries)
	sess.inflightMu.Unlock()
	sess.deliveryMu.Unlock()

	if assignment != nil {
		ctx, cancel := s.storeContext()
		err := assignment.Close(ctx)
		cancel()
		if err == nil {
			s.refillReplacementSession(sess)
		} else {
			// Let disconnection and Will processing proceed while the old
			// lease has one more chance to release after a leader change.
			go func() {
				ctx, cancel := s.storeContext()
				defer cancel()
				if assignment.Close(ctx) == nil {
					s.refillReplacementSession(sess)
				}
			}()
		}
		return
	}
	// Preserve FIFO redelivery across a graceful close of a manual-get lease.
	slices.SortFunc(pending, func(a, b offlineDelivery) int {
		return cmp.Compare(a.deliveryID, b.deliveryID)
	})
	for _, delivery := range pending {
		ctx, cancel := s.storeContext()
		_ = s.cfg.PersistentStore.RequeueOffline(ctx, sess.clientID, delivery.queueGeneration, delivery.deliveryID)
		cancel()
	}
	s.refillReplacementSession(sess)
}

func (s *Server) settleOffline(sess *clientSession, packetID uint16) bool {
	sess.deliveryMu.Lock()
	drained, err := s.ackOfflineDelivery(sess, packetID)
	sess.deliveryMu.Unlock()
	if err != nil {
		return false
	}
	return !drained || s.refillOffline(sess)
}

func (s *Server) ackOfflineDelivery(sess *clientSession, packetID uint16) (drained bool, err error) {
	sess.inflightMu.Lock()
	delivery, ok := sess.offlineDeliveries[packetID]
	if ok {
		delete(sess.offlineDeliveries, packetID)
	}
	empty := len(sess.offlineDeliveries) == 0
	sess.inflightMu.Unlock()
	if !ok {
		return false, nil
	}

	ctx, cancel := s.storeContext()
	err = s.cfg.PersistentStore.AckOffline(ctx, sess.clientID, delivery.queueGeneration, delivery.deliveryID)
	cancel()
	if err != nil {
		sess.inflightMu.Lock()
		sess.offlineDeliveries[packetID] = delivery
		sess.inflightMu.Unlock()
		return false, err
	}
	return empty, nil
}

// queueOfflineAck records a PUBACK for the settlement worker. With classic
// credit the Receive Maximum slot is free at once; the packet ID stays
// reserved until the settlement commits.
func queueOfflineAck(sess *clientSession, id uint16, classic bool) bool {
	sess.inflightMu.Lock()
	defer sess.inflightMu.Unlock()
	delivery, offline := sess.offlineDeliveries[id]
	if offline && !delivery.ackQueued {
		delivery.ackQueued = true
		sess.offlineDeliveries[id] = delivery
		sess.offlineAcks = append(sess.offlineAcks, id)
		if classic {
			delete(sess.qos2Sent, id)
		}
	}
	return offline
}

// PUBACK has no reply. Collect adjacent ACKs already in the reader before
// waking the durable settlement worker.
func (s *Server) handlePubAckPacket(sess *clientSession, first *PubAckPacket) bool {
	classic := s.creditAtPubAck()
	if !bufferedPacket(sess.reader, PacketPUBACK<<4, 0) || !queueOfflineAck(sess, first.PacketID, classic) {
		return s.handlePubAck(sess, first.PacketID)
	}
	for n := 1; n < clusterqueue.MaxSettlementBatch && bufferedPacket(sess.reader, PacketPUBACK<<4, 0); n++ {
		packet, err := ReadPacket(sess.reader, sess.protocolLevel, s.cfg.MaxPacketSize)
		if err != nil || s.cfg.PersistentStore != nil && s.fenceSuperseded(sess) {
			s.scheduleOfflineWork(sess, offlineAckRequested)
			return false
		}
		id := packet.(*PubAckPacket).PacketID
		if !queueOfflineAck(sess, id, classic) {
			s.scheduleOfflineWork(sess, offlineAckRequested)
			return s.handlePubAck(sess, id)
		}
	}
	s.scheduleOfflineWork(sess, offlineAckRequested)
	return true
}

func (s *Server) handlePubAck(sess *clientSession, id uint16) bool {
	if queueOfflineAck(sess, id, s.creditAtPubAck()) {
		s.scheduleOfflineWork(sess, offlineAckRequested)
		return true
	}

	sess.deliveryMu.Lock()
	defer sess.deliveryMu.Unlock()
	sess.inflightMu.Lock()
	delete(sess.inflightQoS1, id)
	delete(sess.qos2Sent, id)
	sess.inflightMu.Unlock()
	refilled, offlineDrained := s.refillQoS2Window(sess, false)
	return refilled && ((!offlineDrained && !sess.offlineMore) || s.refillOfflineLocked(sess))
}

func (s *Server) advanceOffline(sess *clientSession, claimRequested bool) bool {
	sess.deliveryMu.Lock()
	defer sess.deliveryMu.Unlock()
	if s.creditAtPubAck() {
		sess.inflightMu.Lock()
		acked := len(sess.offlineAcks) != 0
		sess.inflightMu.Unlock()
		// The PUBACKs already returned their credit: deliver replacements
		// before their settlement commits.
		if acked && (claimRequested || sess.offlineMore) {
			if refilled, _ := s.refillQoS2Window(sess, false); !refilled || !s.refillOfflineLocked(sess) {
				return false
			}
			claimRequested = false
		}
	}
	settled := false
	for {
		flushed, err := s.flushOfflineAcksLocked(sess)
		if err != nil {
			return false
		}
		if !flushed {
			break
		}
		settled = true
		if sess.offlineAssignment != nil {
			// Deliver replacements from this committed settlement before
			// another batch of acknowledgments waits on the journal.
			sess.inflightMu.Lock()
			pending := len(sess.offlineAcks) != 0
			sess.inflightMu.Unlock()
			if pending {
				sess.offlineWork.Or(offlineAckRequested)
			}
			break
		}
	}
	select {
	case <-sess.done:
		return true
	default:
	}
	if settled {
		if refilled, _ := s.refillQoS2Window(sess, false); !refilled {
			return false
		}
	}
	// An ACK can set the work bit after the worker takes it but before the
	// worker includes that ACK in its batch. The extra wake has no credit to
	// release, so only an explicit claim request needs a page read then.
	return (!claimRequested && (!settled || !sess.offlineMore)) || s.refillOfflineLocked(sess)
}

func (s *Server) requeueOfflineClaims(sess *clientSession, claimed []OfflineMessage) {
	for i := range claimed {
		ctx, cancel := s.storeContext()
		_ = s.cfg.PersistentStore.RequeueOffline(ctx, sess.clientID, sess.queueGeneration, claimed[i].DeliveryID)
		cancel()
	}
}

func messageExpirySeconds(expiresAtUnixNS, nowUnixNS int64) uint32 {
	seconds := max(int64(1), (expiresAtUnixNS-nowUnixNS)/int64(time.Second))
	return clampMessageExpirySeconds(seconds)
}

func clampMessageExpirySeconds(seconds int64) uint32 {
	const maxUint32 = int64(^uint32(0))
	if seconds > maxUint32 {
		return ^uint32(0)
	}
	return uint32(seconds) // #nosec G115 -- seconds is clamped to the uint32 wire range above.
}

// Retain packet IDs and reservations until database acknowledgment, so
// graceful shutdown can settle earlier PUBACKs before requeueing the rest.
func (s *Server) flushOfflineAcksLocked(sess *clientSession) (bool, error) {
	var deliveries [clusterqueue.MaxSettlementBatch]uint64
	sess.inflightMu.Lock()
	count := min(len(sess.offlineAcks), len(deliveries))
	for i, id := range sess.offlineAcks[:count] {
		deliveries[i] = sess.offlineDeliveries[id].deliveryID
	}
	sess.inflightMu.Unlock()
	if count == 0 {
		return false, nil
	}

	ctx, cancel := s.storeContext()
	defer cancel()
	var err error
	batch, canBatch := s.cfg.PersistentStore.(interface {
		AckOfflineBatch(context.Context, string, uint64, []uint64) error
	})
	if canBatch && count > 1 {
		err = batch.AckOfflineBatch(ctx, sess.clientID, sess.queueGeneration, deliveries[:count])
	} else {
		for _, id := range deliveries[:count] {
			if err = s.cfg.PersistentStore.AckOffline(ctx, sess.clientID, sess.queueGeneration, id); err != nil {
				break
			}
		}
	}
	if err != nil {
		return false, err
	}
	sess.inflightMu.Lock()
	for _, id := range sess.offlineAcks[:count] {
		delete(sess.offlineDeliveries, id)
		delete(sess.inflightQoS1, id)
		delete(sess.qos2Sent, id)
	}
	sess.offlineAcks = sess.offlineAcks[:copy(sess.offlineAcks, sess.offlineAcks[count:])]
	sess.inflightMu.Unlock()
	return true, nil
}
