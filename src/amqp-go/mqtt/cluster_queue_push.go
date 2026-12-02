package mqtt

import (
	"context"
	"errors"
	"time"

	"github.com/maxpert/amqp-go/interfaces"
	"github.com/maxpert/amqp-go/internal/clusterqueue"
)

// drainSessionPush reads the deliveries the machine pushed to the session's
// queue. The first call opens the push session with the session's window as
// its credit; afterwards the poller schedules a read whenever it buffers a
// page. The caller holds the MQTT session's delivery lock.
func (s *Server) drainSessionPush(
	ctx context.Context,
	queue *ClusterQueueStore,
	sess *clientSession,
	name string,
	room int,
) ([]OfflineMessage, bool, error) {
	if sess.offlinePush == nil {
		if sess.priorRelease {
			awaitPriorRelease(queue, sess, name)
			sess.priorRelease = false
			// The wait can outlast the caller's context.
			var cancel context.CancelFunc
			ctx, cancel = s.storeContext()
			defer cancel()
		}
		ready := func() { s.scheduleOfflineWork(sess, offlineClaimRequested) }
		push, err := queue.broker.OpenQueuePush(ctx, name, uint32(s.outboundWindow(sess)), ready) // #nosec G115 -- the window is at most Receive Maximum, a uint16.
		if errors.Is(err, interfaces.ErrQueueNotFound) {
			return nil, false, nil
		}
		if err != nil {
			return nil, false, err
		}
		sess.offlinePush = push
	}
	page, err := sess.offlinePush.Read(ctx, room, DefaultMaxPacketSize)
	if err != nil {
		return nil, false, err
	}
	if len(page) == 0 {
		return nil, false, nil
	}
	messages := make([]OfflineMessage, len(page))
	for i, claimed := range page {
		message, err := decodeOfflineClaim(claimed)
		claimed.Message.ReleaseBody()
		if err != nil {
			for _, unread := range page[i+1:] {
				unread.Message.ReleaseBody()
			}
			// Connection teardown releases the session and all its deliveries.
			return nil, false, err
		}
		messages[i] = message
	}
	// A page bounded by room or bytes can leave deliveries buffered.
	return messages, true, nil
}

// settleOfflineDeliveries settles deliveries of the session's current queue
// generation: through the push session when one is open, which queues them for
// its settle pump and returns, and through the store otherwise.
func (s *Server) settleOfflineDeliveries(sess *clientSession, requeue bool, deliveryIDs []uint64) error {
	if push := sess.offlinePush; push != nil {
		kind := clusterqueue.AckMessage
		if requeue {
			kind = clusterqueue.RequeueMessage
		}
		return push.Settle(kind, deliveryIDs)
	}
	ctx, cancel := s.storeContext()
	defer cancel()
	if requeue {
		for _, id := range deliveryIDs {
			_ = s.cfg.PersistentStore.RequeueOffline(ctx, sess.clientID, sess.queueGeneration, id)
		}
		return nil
	}
	batch, canBatch := s.cfg.PersistentStore.(interface {
		AckOfflineBatch(context.Context, string, uint64, []uint64) error
	})
	if canBatch && len(deliveryIDs) > 1 {
		return batch.AckOfflineBatch(ctx, sess.clientID, sess.queueGeneration, deliveryIDs)
	}
	for _, id := range deliveryIDs {
		if err := s.cfg.PersistentStore.AckOffline(ctx, sess.clientID, sess.queueGeneration, id); err != nil {
			return err
		}
	}
	return nil
}

// awaitPriorRelease waits until the queue holds no unacknowledged delivery: a
// takeover's prior connection has released its push session, whose flights
// went back to their places. Opened after that, the new session gets them
// first, as a RabbitMQ takeover does: the old connection is closed before the
// new one consumes. A prior gateway proven dead is released by the queue's
// leader (GatewayDown, in under a second); one that went silent releases at
// lease expiry, which bounds the wait.
func awaitPriorRelease(queue *ClusterQueueStore, sess *clientSession, name string) {
	ctx, cancel := context.WithTimeout(context.Background(), queue.RequeueRecoveryWindow())
	defer cancel()
	for {
		_, unacknowledged, err := queue.QueueDepth(ctx, name)
		if err == nil && unacknowledged == 0 || errors.Is(err, interfaces.ErrQueueNotFound) {
			return
		}
		timer := time.NewTimer(2 * time.Millisecond)
		select {
		case <-timer.C:
		case <-sess.done:
			timer.Stop()
			return
		case <-ctx.Done():
			timer.Stop()
			return
		}
	}
}
