package mqtt

import (
	"context"
	"encoding/json"
	"errors"
	"strconv"
	"time"

	"github.com/maxpert/amqp-go/interfaces"
	"github.com/maxpert/amqp-go/protocol"
	"github.com/maxpert/amqp-go/server"
)

// ClusterQueueStore adapts the production replicated AMQP queue backend for
// durable MQTT offline and shared-subscription messages.
type ClusterQueueStore struct {
	broker *server.ClusterBroker
}

var _ OfflineQueueStore = (*ClusterQueueStore)(nil)

func NewClusterQueueStore(b *server.ClusterBroker) *ClusterQueueStore {
	return &ClusterQueueStore{broker: b}
}

func (s *ClusterQueueStore) EnsureQueue(ctx context.Context, queueName string, args map[string]any) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	_, err := s.broker.DeclareQueue(queueName, true, false, false, args)
	return err
}

func (s *ClusterQueueStore) DeleteQueue(ctx context.Context, queueName string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	_, err := s.broker.DeleteQueue(queueName, false, false)
	return err
}

func (s *ClusterQueueStore) Enqueue(ctx context.Context, queueName string, msg OfflineMessage, ttl time.Duration) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	body, err := json.Marshal(msg)
	if err != nil {
		return err
	}
	p := &protocol.Message{Body: body, DeliveryMode: 2, ContentType: "application/vnd.strangeq.mqtt+json"}
	if ttl > 0 {
		millis := ttl.Milliseconds()
		if millis < 1 {
			millis = 1
		}
		p.Expiration = strconv.FormatInt(millis, 10)
	}
	return s.broker.PublishMessage("", queueName, p)
}

func (s *ClusterQueueStore) Drain(ctx context.Context, queueName string, maxCount int) ([]OfflineMessage, error) {
	if maxCount <= 0 {
		maxCount = defaultOutboxSize
	}
	out := make([]OfflineMessage, 0, min(maxCount, defaultOutboxSize))
	claimed := make([]uint64, 0, min(maxCount, defaultOutboxSize))
	claimedBytes := 0
	rollback := func() {
		for _, deliveryID := range claimed {
			_ = s.broker.RejectGetDelivery(deliveryID, true)
		}
	}
	for len(out) < maxCount && claimedBytes < DefaultMaxPacketSize {
		if err := ctx.Err(); err != nil {
			rollback()
			return nil, err
		}
		page, ready, err := s.broker.GetMessagesForGet(ctx, queueName, maxCount-len(out), DefaultMaxPacketSize-claimedBytes)
		if errors.Is(err, interfaces.ErrQueueNotFound) {
			return out, nil
		}
		if err != nil {
			rollback()
			return nil, err
		}
		if len(page) == 0 {
			return out, nil
		}
		for _, p := range page {
			claimed = append(claimed, p.DeliveryTag)
		}
		for _, p := range page {
			if err := ctx.Err(); err != nil {
				for _, pending := range page {
					pending.ReleaseBody()
				}
				rollback()
				return nil, err
			}
			var msg OfflineMessage
			if err := json.Unmarshal(p.Body, &msg); err != nil {
				for _, pending := range page {
					pending.ReleaseBody()
				}
				rollback()
				return nil, err
			}
			msg.DeliveryID = p.DeliveryTag
			out = append(out, msg)
			claimedBytes += len(p.Body)
			p.ReleaseBody()
		}
		if ready == 0 {
			return out, nil
		}
	}
	return out, nil
}

func (s *ClusterQueueStore) Ack(ctx context.Context, _ string, deliveryID uint64) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	return s.broker.AcknowledgeGetDelivery(deliveryID)
}

func (s *ClusterQueueStore) Requeue(ctx context.Context, _ string, deliveryID uint64) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	return s.broker.RejectGetDelivery(deliveryID, true)
}

func (s *ClusterQueueStore) AckBatch(ctx context.Context, _ string, deliveryIDs []uint64) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	return s.broker.AcknowledgeGetDeliveries(ctx, deliveryIDs)
}
