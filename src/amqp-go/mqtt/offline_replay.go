package mqtt

import (
	"cmp"
	"context"
	"errors"
	"slices"
	"time"

	"github.com/maxpert/amqp-go/internal/clustermqtt"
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
func (s *Server) refillOfflineLocked(sess *clientSession) bool {
	ok, _ := s.refillOfflineAcking(sess)
	return ok
}

// refillOfflineAcking is refillOfflineLocked. Where PUBACKs return credit on
// receipt and the queue serves claims, its first claim carries the PUBACKs
// received so far, as a consumer's acks ride its next claim: one commit in
// place of a claim and a settlement. folded reports that it did.
//
//nolint:gocyclo // Replay claim, authorization, expiry, and rollback share one FIFO-critical loop.
func (s *Server) refillOfflineAcking(sess *clientSession) (ok, folded bool) {
	select {
	case <-sess.done:
		return true, false
	default:
	}
	window := s.outboundWindow(sess)
	classic := s.creditAtPubAck()
	fold := s.foldsOfflineAcks()
	for batches := 0; batches < maxOfflineReplayBatches; batches++ {
		sess.inflightMu.Lock()
		room, pendingLive := offlineRoomLocked(sess, window, classic)
		sess.inflightMu.Unlock()
		if room <= 0 || pendingLive {
			// The ACK path refills after older deliveries release credit.
			// Keep durable payloads in the queue until they can be sent.
			sess.offlineMore = true
			return true, folded
		}

		var run offlineAckRun
		var acks []uint64
		if fold && !folded {
			acks = run.take(sess, 0)
		}
		ctx, cancel := s.storeContext()
		queued, more, acked, err := s.drainOfflineWithReady(ctx, sess, room, acks)
		cancel()
		if acked != 0 && acked == len(acks) {
			run.finish(sess)
			folded = true
		}
		sess.offlineMore = more
		if err != nil {
			return errors.Is(err, ErrOfflineStoreNil), folded
		}
		if len(queued) == 0 {
			return true, folded
		}

		sent := false
		for i := range queued {
			msg := &queued[i]
			now := s.cfg.Now().UnixNano()
			expired := msg.ExpiresAtUnixNS > 0 && msg.ExpiresAtUnixNS <= now
			auth := s.cfg.Authenticator
			allowed := auth == nil || auth.AuthorizeMQTT(sess.username, sess.clientID, "subscribe", msg.Topic, msg.QoS, false)
			if expired || !allowed {
				err = s.settleOfflineDeliveries(sess, false, []uint64{msg.DeliveryID})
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
					sess, msg.Topic, msg.Payload, msg.QoS, routed{retain: msg.Retain, filters: msg.Filters},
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
				return sess.offlineMore, folded
			}
		}
		if sent {
			return true, folded
		}
		// A batch may consist entirely of expired or forbidden messages.
	}
	// Bound synchronous cleanup of an arbitrarily large stale backlog. The
	// connection closes and a later persistent resume continues from the queue.
	return false, folded
}

// drainOfflineWithReady claims up to room messages of the session's queue.
// acks, which only a cluster queue serving claims takes, ride the first claim;
// acked is how many of them committed.
func (s *Server) drainOfflineWithReady(
	ctx context.Context,
	sess *clientSession,
	room int,
	acks []uint64,
) (queued []OfflineMessage, more bool, acked int, err error) {
	if queue := s.clusterOfflineQueue(); queue != nil {
		name := clustermqtt.SessionQueueName(sess.clientID, sess.queueGeneration)
		if queue.broker.SupportsQueuePush() {
			queued, more, err = s.drainSessionPush(ctx, queue, sess, name, room)
			return queued, more, 0, err
		}
		return queue.drainWithReady(ctx, name, room, acks)
	}
	// Keep the existing acknowledgement-driven refill for stores that
	// do not return the remaining ready depth with their claim.
	queued, err = s.cfg.PersistentStore.DrainOffline(ctx, sess.clientID, sess.queueGeneration, room)
	return queued, len(queued) != 0, 0, err
}

// offlineRoomLocked is how many more queue messages sess has credit for, and
// whether live QoS 2 deliveries wait to be sent ahead of them. The caller holds
// inflightMu.
func offlineRoomLocked(sess *clientSession, window int, classic bool) (room int, pendingLive bool) {
	// Session-queue QoS 0 deliveries hold credit until they are written.
	unacked := len(sess.offlineDeliveries) + len(sess.offlineQoS0)
	if classic {
		// PUBACKed deliveries wait only for their settlement to commit.
		unacked -= len(sess.offlineAcks)
	}
	return min(window-unacked, int(sess.receiveMaximum)-len(sess.qos2Sent)), len(sess.pendingQoS2) != 0
}

// foldsOfflineAcks reports whether a session queue's claims carry its PUBACKs:
// they return credit on receipt and the queue serves claims.
func (s *Server) foldsOfflineAcks() bool {
	return s.creditAtPubAck() && !s.clusterOfflineQueue().broker.SupportsQueuePush()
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
		flushed, err := s.flushOfflineAcksLocked(sess, false)
		if !flushed || err != nil {
			break
		}
	}
	push := sess.offlinePush
	sess.inflightMu.Lock()
	var pending []offlineDelivery
	if push == nil {
		pending = make([]offlineDelivery, 0, len(sess.offlineDeliveries))
		for _, delivery := range sess.offlineDeliveries {
			pending = append(pending, delivery)
		}
	}
	clear(sess.offlineDeliveries)
	sess.inflightMu.Unlock()
	sess.deliveryMu.Unlock()

	if push != nil {
		ctx, cancel := s.storeContext()
		err := push.Close(ctx)
		cancel()
		if err == nil {
			s.refillReplacementSession(sess)
		} else {
			// Let disconnection and Will processing proceed while the old
			// lease has one more chance to release after a leader change.
			go func() {
				ctx, cancel := s.storeContext()
				defer cancel()
				if push.Close(ctx) == nil {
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

	err = s.settleOfflineDeliveries(sess, false, []uint64{delivery.deliveryID})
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
		// The PUBACKs already returned their credit: claim the replacements
		// now, settling the PUBACKs in the same command.
		if acked && (claimRequested || sess.offlineMore) {
			if refilled, _ := s.refillQoS2Window(sess, false); !refilled {
				return false
			}
			ok, folded := s.refillOfflineAcking(sess)
			if !ok {
				return false
			}
			claimRequested = false
			// PUBACKs that arrived during that claim ride the next one, so
			// run this worker again rather than commit them on their own.
			if folded && sess.offlineMore && pendingOfflineAcks(sess) {
				sess.offlineWork.Or(offlineAckRequested)
				return true
			}
		}
	}
	settled := false
	for {
		flushed, err := s.flushOfflineAcksLocked(sess, claimRequested)
		if err != nil {
			return false
		}
		if !flushed {
			break
		}
		settled = true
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
	ids := make([]uint64, len(claimed))
	for i := range claimed {
		ids[i] = claimed[i].DeliveryID
	}
	_ = s.settleOfflineDeliveries(sess, true, ids)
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
// graceful shutdown can settle earlier PUBACKs and written QoS 0 deliveries
// before requeueing the rest.
//
// PUBACKs settle here, on their own commit, only when no claim that can carry
// them is coming. While the session is open and a claim has room, they stay
// for the next one, however late the worker gets here after its last: when
// the caller claims next (claiming), when a claim is requested, and when the
// queue has more ready, since each PUBACK woke the worker, which claims with it.
func (s *Server) flushOfflineAcksLocked(sess *clientSession, claiming bool) (bool, error) {
	carryWindow := 0
	select {
	case <-sess.done:
	default:
		coming := claiming || sess.offlineMore || sess.offlineWork.Load()&offlineClaimRequested != 0
		if coming && s.foldsOfflineAcks() {
			carryWindow = s.outboundWindow(sess)
		}
	}
	var run offlineAckRun
	deliveries := run.take(sess, carryWindow)
	if len(deliveries) == 0 {
		return false, nil
	}
	if err := s.settleOfflineDeliveries(sess, false, deliveries); err != nil {
		return false, err
	}
	run.finish(sess)
	return true, nil
}

func pendingOfflineAcks(sess *clientSession) bool {
	sess.inflightMu.Lock()
	defer sess.inflightMu.Unlock()
	return len(sess.offlineAcks)+len(sess.offlineQoS0Sent) != 0
}

// offlineAckRun is the head of a session's PUBACKed deliveries followed by the
// head of its written QoS 0 deliveries: one acknowledgement command.
type offlineAckRun struct {
	deliveries [clusterqueue.MaxSettlementBatch]uint64
	acks       int
	written    int
}

// take fills the run and returns its delivery IDs. Only the deliveryMu holder
// removes from the session's lists, so the run stays their head until finish.
// A positive carryWindow is the window of a claim that carries PUBACKs: while
// that claim has room, the run leaves them to it. The check and the take are
// one step under inflightMu, so a PUBACK that arrives in between cannot slip
// into a settlement of its own.
func (r *offlineAckRun) take(sess *clientSession, carryWindow int) []uint64 {
	sess.inflightMu.Lock()
	defer sess.inflightMu.Unlock()
	r.acks = min(len(sess.offlineAcks), len(r.deliveries))
	if carryWindow > 0 {
		if room, pendingLive := offlineRoomLocked(sess, carryWindow, true); room > 0 && !pendingLive {
			r.acks = 0
		}
	}
	for i, id := range sess.offlineAcks[:r.acks] {
		r.deliveries[i] = sess.offlineDeliveries[id].deliveryID
	}
	r.written = copy(r.deliveries[r.acks:], sess.offlineQoS0Sent)
	return r.deliveries[:r.acks+r.written]
}

// finish releases the run's packet IDs and reservations once it committed.
func (r *offlineAckRun) finish(sess *clientSession) {
	sess.inflightMu.Lock()
	defer sess.inflightMu.Unlock()
	for _, id := range sess.offlineAcks[:r.acks] {
		delete(sess.offlineDeliveries, id)
		delete(sess.inflightQoS1, id)
		delete(sess.qos2Sent, id)
	}
	sess.offlineAcks = sess.offlineAcks[:copy(sess.offlineAcks, sess.offlineAcks[r.acks:])]
	for _, id := range r.deliveries[r.acks : r.acks+r.written] {
		delete(sess.offlineQoS0, id)
	}
	sess.offlineQoS0Sent = sess.offlineQoS0Sent[:copy(sess.offlineQoS0Sent, sess.offlineQoS0Sent[r.written:])]
}
