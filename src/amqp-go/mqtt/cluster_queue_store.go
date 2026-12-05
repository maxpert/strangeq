package mqtt

import (
	"context"
	"errors"
	"strconv"
	"sync"
	"time"

	"github.com/maxpert/amqp-go/interfaces"
	"github.com/maxpert/amqp-go/internal/cluster"
	"github.com/maxpert/amqp-go/internal/stagetrace"
	"github.com/maxpert/amqp-go/protocol"
	"github.com/maxpert/amqp-go/server"
)

// ClusterQueueStore adapts the production replicated AMQP queue backend for
// durable MQTT offline and shared-subscription messages.
type ClusterQueueStore struct {
	broker    *server.ClusterBroker
	publishMu sync.Mutex
	publish   map[string]*clusterQueuePublishQueue
}

var _ OfflineQueueStore = (*ClusterQueueStore)(nil)

func NewClusterQueueStore(b *server.ClusterBroker) *ClusterQueueStore {
	return &ClusterQueueStore{broker: b, publish: make(map[string]*clusterQueuePublishQueue)}
}

// declareReplayPause spaces EnsureQueue's replays, as the claim loop spaces
// its retries, so an uncertain answer that comes back at once does not have
// every CONNECT in a leader move resubmit to the new leader back to back.
const declareReplayPause = 10 * time.Millisecond

// EnsureQueue declares a session's durable queue. A declare whose outcome is
// uncertain (its shard's leader stepped down, as a preferred-leader move does)
// is declared again, declareReplayPause apart, until ctx ends: the queue is durable, neither exclusive nor
// auto-delete, has no owner and the same arguments every time, so the replay
// of one that committed answers the queue it created (Machine.declare) and
// never makes a second. RabbitMQ's metadata commands follow the new leader, so
// a leader move does not fail the CONNECT.
func (s *ClusterQueueStore) EnsureQueue(ctx context.Context, queueName string, args map[string]any) error {
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		_, err := s.broker.DeclareQueue(queueName, true, false, false, args)
		if !errors.Is(err, cluster.ErrUncertain) {
			return err
		}
		select {
		case <-ctx.Done():
			return errors.Join(err, ctx.Err())
		case <-time.After(declareReplayPause):
		}
	}
}

func (s *ClusterQueueStore) DeleteQueue(ctx context.Context, queueName string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	_, err := s.broker.DeleteQueue(queueName, false, false)
	return err
}

//nolint:gocritic // OfflineQueueStore owns a value snapshot of each queued message.
func (s *ClusterQueueStore) Enqueue(ctx context.Context, queueName string, msg OfflineMessage, ttl time.Duration) error {
	result, err := s.submitOffline(ctx, queueName, &msg, ttl, nil, nil, nil)
	if err != nil {
		return err
	}
	return <-result
}

func (s *ClusterQueueStore) submitOffline(
	ctx context.Context,
	queueName string,
	msg *OfflineMessage,
	ttl time.Duration,
	trace *stagetrace.Trace,
	onCommit func(),
	pacer *publishPacer,
) (<-chan error, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	body, err := marshalOfflineMessage(msg)
	if err != nil {
		return nil, err
	}
	p := &protocol.Message{Body: body, DeliveryMode: 2, ContentType: offlineMsgpContentType, Mandatory: true}
	if ttl > 0 {
		millis := ttl.Milliseconds()
		if millis < 1 {
			millis = 1
		}
		p.Expiration = strconv.FormatInt(millis, 10)
	}
	return s.submitPublish(ctx, queueName, p, trace, onCommit, pacer)
}

func (s *ClusterQueueStore) Drain(ctx context.Context, queueName string, maxCount int) ([]OfflineMessage, error) {
	messages, _, _, err := s.drainWithReady(ctx, queueName, maxCount, nil)
	return messages, err
}

// drainWithReady claims up to maxCount messages in FIFO order and reports
// whether more are ready. Its first claim carries acks, deliveries of the
// queue it acknowledges in the same command; acked is how many of them
// committed, which an error does not undo.
//
//nolint:gocyclo // Claim rollback and body release must remain adjacent to each ordered drain branch.
func (s *ClusterQueueStore) drainWithReady(
	ctx context.Context,
	queueName string,
	maxCount int,
	acks []uint64,
) (out []OfflineMessage, more bool, acked int, err error) {
	if maxCount <= 0 {
		maxCount = defaultOutboxSize
	}
	out = make([]OfflineMessage, 0, min(maxCount, defaultOutboxSize))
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
			return nil, false, acked, err
		}
		var page []server.ClaimedGetMessage
		var ready uint32
		if len(acks) != 0 {
			acked, page, ready, err = s.broker.AcknowledgeAndClaimGet(ctx, queueName, acks, maxCount-len(out), DefaultMaxPacketSize-claimedBytes)
			acks = nil
		} else {
			page, ready, err = s.broker.GetMessagesForGetWithIdentity(ctx, queueName, maxCount-len(out), DefaultMaxPacketSize-claimedBytes)
		}
		if errors.Is(err, interfaces.ErrQueueNotFound) {
			return out, false, acked, nil
		}
		if err != nil {
			rollback()
			return nil, false, acked, err
		}
		more = ready != 0
		if len(page) == 0 {
			return out, more, acked, nil
		}
		for _, claimedMessage := range page {
			claimed = append(claimed, claimedMessage.Message.DeliveryTag)
		}
		for _, claimedMessage := range page {
			p := claimedMessage.Message
			if err := ctx.Err(); err != nil {
				for _, pending := range page {
					pending.Message.ReleaseBody()
				}
				rollback()
				return nil, false, acked, err
			}
			msg, err := decodeOfflineClaim(claimedMessage)
			if err != nil {
				for _, pending := range page {
					pending.Message.ReleaseBody()
				}
				rollback()
				return nil, false, acked, err
			}
			out = append(out, msg)
			claimedBytes += len(p.Body)
			p.ReleaseBody()
		}
		if !more {
			break
		}
	}
	return out, more, acked, nil
}

func decodeOfflineClaim(claim server.ClaimedGetMessage) (OfflineMessage, error) {
	packet := claim.Message
	msg, err := unmarshalOfflineMessage(packet.ContentType, packet.Body)
	if err != nil {
		return OfflineMessage{}, err
	}
	msg.DeliveryID = packet.DeliveryTag
	msg.QueueMessageID = claim.MessageID
	msg.Redelivered = packet.Redelivered
	return msg, nil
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

func (s *ClusterQueueStore) WaitReady(ctx context.Context, queueName string) error {
	return s.broker.WaitNamedQueueReady(ctx, queueName)
}

func (s *ClusterQueueStore) RequeueRecoveryWindow() time.Duration {
	return 2 * s.broker.QueueSessionLease()
}

func (s *ClusterQueueStore) QueueDepth(ctx context.Context, queueName string) (ready, unacknowledged uint64, err error) {
	return s.broker.NamedQueueDepth(ctx, queueName)
}
