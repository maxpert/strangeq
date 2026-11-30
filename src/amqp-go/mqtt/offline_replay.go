package mqtt

import (
	"context"
	"errors"
	"time"
)

const offlineReplayBatch = 16

const maxOfflineReplayBatches = defaultOutboxSize / offlineReplayBatch

const (
	offlineIdle uint32 = iota
	offlineRunning
	offlineDirty
)

// scheduleOfflineRefill wakes a single worker after the publish is durable.
// If an enqueue arrives during a claim, the worker makes another pass.
func (s *Server) scheduleOfflineRefill(sess *clientSession) {
	select {
	case <-sess.done:
		return
	default:
	}
	if sess.offlineWork.Swap(offlineDirty) != offlineIdle {
		return
	}
	go func() {
		for {
			sess.offlineWork.Store(offlineRunning)
			if !s.advanceOffline(sess) {
				sess.close()
			}
			if sess.offlineWork.CompareAndSwap(offlineRunning, offlineIdle) {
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
	select {
	case <-sess.done:
		return true
	default:
	}
	for batches := 0; batches < maxOfflineReplayBatches; batches++ {
		sess.inflightMu.Lock()
		window := min(offlineReplayBatch, int(sess.receiveMaximum))
		room := window - len(sess.offlineDeliveries)
		sess.inflightMu.Unlock()
		if room <= 0 {
			return true
		}
		ctx, cancel := s.storeContext()
		queued, err := s.cfg.PersistentStore.DrainOffline(ctx, sess.clientID, sess.queueGeneration, room)
		cancel()
		if err != nil {
			return errors.Is(err, ErrOfflineStoreNil)
		}
		if len(queued) == 0 {
			return true
		}

		sent := false
		for i, msg := range queued {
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
					remaining := uint32(max(1, time.Duration(msg.ExpiresAtUnixNS-now)/time.Second))
					msg.Properties.MessageExpiryInterval = &remaining
				}
				_, err = s.deliverWindowedToSession(sess, msg.Topic, msg.Payload, msg.QoS, msg.Retain, msg.Properties, msg.ExpiresAtUnixNS,
					offlineDelivery{queueGeneration: sess.queueGeneration, deliveryID: msg.DeliveryID})
				sent = sent || err == nil
			}
			if err != nil {
				for _, remaining := range queued[i:] {
					ctx, cancel := s.storeContext()
					_ = s.cfg.PersistentStore.RequeueOffline(ctx, sess.clientID, sess.queueGeneration, remaining.DeliveryID)
					cancel()
				}
				return false
			}
		}
		if sent {
			return true
		}
		// A batch may consist entirely of expired or forbidden messages.
	}
	// Bound synchronous cleanup of an arbitrarily large stale backlog. The
	// connection closes and a later persistent resume continues from the queue.
	return false
}

func (s *Server) settleOffline(sess *clientSession, packetID uint16) bool {
	sess.deliveryMu.Lock()
	_, drained, err := s.ackOfflineDelivery(sess, packetID)
	sess.deliveryMu.Unlock()
	if err != nil {
		return false
	}
	return !drained || s.refillOffline(sess)
}

func (s *Server) ackOfflineDelivery(sess *clientSession, packetID uint16) (settled, drained bool, err error) {
	sess.inflightMu.Lock()
	delivery, ok := sess.offlineDeliveries[packetID]
	if ok {
		delete(sess.offlineDeliveries, packetID)
	}
	empty := len(sess.offlineDeliveries) == 0
	sess.inflightMu.Unlock()
	if !ok {
		return false, false, nil
	}

	ctx, cancel := s.storeContext()
	err = s.cfg.PersistentStore.AckOffline(ctx, sess.clientID, delivery.queueGeneration, delivery.deliveryID)
	cancel()
	if err != nil {
		sess.inflightMu.Lock()
		sess.offlineDeliveries[packetID] = delivery
		sess.inflightMu.Unlock()
		return false, false, err
	}
	return true, empty, nil
}

// PUBACK has no reply. Record it against the durable reservation so the
// read loop can receive the rest of the window while settlement is in flight.
func (s *Server) handlePubAck(sess *clientSession, id uint16) bool {
	sess.inflightMu.Lock()
	delivery, offline := sess.offlineDeliveries[id]
	if offline && !delivery.ackQueued {
		delivery.ackQueued = true
		sess.offlineDeliveries[id] = delivery
		sess.offlineAcks = append(sess.offlineAcks, id)
	}
	sess.inflightMu.Unlock()
	if offline {
		s.scheduleOfflineRefill(sess)
		return true
	}

	sess.deliveryMu.Lock()
	defer sess.deliveryMu.Unlock()
	sess.inflightMu.Lock()
	delete(sess.inflightQoS1, id)
	delete(sess.qos2Sent, id)
	sess.inflightMu.Unlock()
	refilled, offlineDrained := s.refillQoS2Window(sess, false)
	return refilled && (!offlineDrained || s.refillOfflineLocked(sess))
}

func (s *Server) advanceOffline(sess *clientSession) bool {
	sess.deliveryMu.Lock()
	defer sess.deliveryMu.Unlock()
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
	return s.refillOfflineLocked(sess)
}

// Retain packet IDs and reservations until database acknowledgment, so
// graceful shutdown can settle earlier PUBACKs before requeueing the rest.
func (s *Server) flushOfflineAcksLocked(sess *clientSession) (bool, error) {
	var deliveries [offlineReplayBatch]uint64
	sess.inflightMu.Lock()
	count := len(sess.offlineAcks)
	for i, id := range sess.offlineAcks {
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
