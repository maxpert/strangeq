package mqtt

import (
	"context"
	"time"
)

// offlineQueueReadiness is implemented by replicated queue stores. The wait is
// advisory: the following DrainOffline remains the authoritative claim.
type offlineQueueReadiness interface {
	WaitReady(context.Context, string) error
	RequeueRecoveryWindow() time.Duration
	QueueDepth(context.Context, string) (ready, unacknowledged uint64, err error)
}

// peerRequeueStore is optional so non-clustered persistent stores keep their
// existing behavior.
type peerRequeueStore interface {
	PeerRequeuePolicy(*ClaimSessionResult) (window time.Duration, proactive bool)
	WaitOfflineReady(context.Context, string, uint64) error
	OfflineQueueDepth(context.Context, string, uint64) (ready, unacknowledged uint64, err error)
}

// PeerRequeuePolicy reports persistent resumes whose prior queue reservations
// may still exist. A connected cross-peer takeover watches proactively. Other
// resumes first compare authoritative queue unacked depth with this gateway's
// reservations, which distinguishes healthy graceful resumes from recovery
// metadata that was disconnected before the old queue lease expired.
func (s *ClusterSessionStore) PeerRequeuePolicy(claim *ClaimSessionResult) (time.Duration, bool) {
	if !claim.SessionPresent || claim.PrevEpoch == 0 || claim.PrevOwnerNodeID == 0 {
		return 0, false
	}
	waiter, ok := s.offline.(offlineQueueReadiness)
	if !ok {
		return 0, false
	}
	return waiter.RequeueRecoveryWindow(), claim.PrevConnected && claim.PrevOwnerNodeID != s.nodeID
}

func (s *ClusterSessionStore) WaitOfflineReady(ctx context.Context, clientID string, generation uint64) error {
	waiter, ok := s.offline.(offlineQueueReadiness)
	if !ok {
		return ErrOfflineStoreNil
	}
	return waiter.WaitReady(ctx, OfflineSessionQueueNameForGeneration(clientID, generation))
}

func (s *ClusterSessionStore) OfflineQueueDepth(
	ctx context.Context,
	clientID string,
	generation uint64,
) (ready, unacknowledged uint64, err error) {
	waiter, ok := s.offline.(offlineQueueReadiness)
	if !ok {
		return 0, 0, ErrOfflineStoreNil
	}
	return waiter.QueueDepth(ctx, OfflineSessionQueueNameForGeneration(clientID, generation))
}

// watchPeerRequeues observes one cross-gateway takeover for a bounded time. It
// deliberately rearms after every wake: unrelated new work or the first item
// released by the old gateway must not hide reservations released afterward.
func (s *Server) watchPeerRequeues(sess *clientSession, claim *ClaimSessionResult) {
	store, ok := s.cfg.PersistentStore.(peerRequeueStore)
	if !ok {
		return
	}
	window, proactive := store.PeerRequeuePolicy(claim)
	if window <= 0 {
		return
	}
	go func() {
		ctx, cancel := context.WithTimeout(context.Background(), window)
		defer cancel()
		go func() {
			select {
			case <-sess.done:
				cancel()
			case <-ctx.Done():
			}
		}()
		if !proactive {
			watch, refill := s.hasPriorOfflineReservations(ctx, sess, store)
			if refill {
				s.scheduleOfflineRefill(sess)
			}
			if !watch {
				return
			}
		}

		sess.deliveryMu.Lock()
		assignment := sess.offlineAssignment
		sess.deliveryMu.Unlock()
		waitReady := func(ctx context.Context) error {
			return store.WaitOfflineReady(ctx, sess.clientID, sess.queueGeneration)
		}
		if assignment != nil {
			// Requeued flights can be assigned in the same command that releases
			// the old lease, so the ready queue may never become nonempty.
			waitReady = assignment.WaitReady
		}
		for s.currentPeerRequeueSession(sess) {
			err := waitReady(ctx)
			if ctx.Err() != nil || !s.currentPeerRequeueSession(sess) {
				return
			}
			if err == nil {
				s.scheduleOfflineRefill(sess)
			}
			// A ready queue can remain ready while receive credit is full, and
			// an unavailable peer can fail immediately. Bound both retry loops.
			timer := time.NewTimer(100 * time.Millisecond)
			select {
			case <-timer.C:
			case <-ctx.Done():
				timer.Stop()
				return
			}
		}
	}()
}

// hasPriorOfflineReservations compares queue-wide unacked state with the
// reservations already registered by this replacement. Ready work requests a
// one-shot refill, closing the race where an old lease releases between initial
// replay and this check without imposing a full watch on a healthy backlog.
// Failure is treated as uncertainty rather than risking a stranded delivery.
func (s *Server) hasPriorOfflineReservations(ctx context.Context, sess *clientSession, store peerRequeueStore) (watch, refill bool) {
	sess.deliveryMu.Lock()
	defer sess.deliveryMu.Unlock()
	if !s.currentPeerRequeueSession(sess) {
		return false, false
	}
	sess.inflightMu.Lock()
	current := uint64(len(sess.offlineDeliveries))
	sess.inflightMu.Unlock()
	// Do not hold the delivery lock for the whole observation window if
	// the old shard leader is still being replaced.
	probe, cancel := context.WithTimeout(ctx, time.Second)
	defer cancel()
	ready, unacknowledged, err := store.OfflineQueueDepth(probe, sess.clientID, sess.queueGeneration)
	if err != nil {
		return true, false
	}
	return unacknowledged > current, ready != 0
}

func (s *Server) currentPeerRequeueSession(sess *clientSession) bool {
	select {
	case <-sess.done:
		return false
	default:
	}
	s.clientsMu.RLock()
	current := s.clients[sess.clientID]
	s.clientsMu.RUnlock()
	return current == sess && !s.sessionSuperseded(sess)
}
