package mqtt

import (
	"context"
	"errors"

	"github.com/maxpert/amqp-go/interfaces"
)

// drainSessionAssignments reads flights the shard created in its publish or
// settlement operation. The caller holds the MQTT session's delivery lock.
func (s *ClusterQueueStore) drainSessionAssignments(
	ctx context.Context,
	sess *clientSession,
	queue string,
	room int,
) ([]OfflineMessage, bool, error) {
	if sess.offlineAssignment == nil {
		credit := min(uint32(registeredOfflineWindow), uint32(sess.receiveMaximum))
		assignment, err := s.broker.OpenQueueAssignment(ctx, queue, credit)
		if errors.Is(err, interfaces.ErrQueueNotFound) {
			return nil, false, nil
		}
		if err != nil {
			return nil, false, err
		}
		sess.offlineAssignment = assignment
	}
	page, err := sess.offlineAssignment.Read(ctx, room, DefaultMaxPacketSize)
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
			// Connection teardown releases the lease and all its flights.
			return nil, false, err
		}
		messages[i] = message
	}
	// An ACK can immediately replace a flight with another assignment, and
	// a byte-limited page can leave unread flights even with spare credit.
	return messages, true, nil
}
