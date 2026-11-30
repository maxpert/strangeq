package mqtt

import (
	"context"
	"time"

	"github.com/maxpert/amqp-go/internal/clusterqueue"
	"github.com/maxpert/amqp-go/protocol"
)

const (
	clusterQueuePublishPendingMessages = 4 * clusterqueue.MaxPublishBatchMessages
	clusterQueuePublishPendingBytes    = 4 * clusterqueue.MaxPublishBatchBytes
	clusterQueuePublishGatherWindow    = 150 * time.Microsecond
	clusterQueuePublishReadyBatch      = 4
	clusterQueuePipelinedGatherWindow  = 250 * time.Microsecond
	clusterQueuePipelinedReadyBatch    = 32
	// Enqueue constructs a fixed, small AMQP envelope (delivery mode, content
	// type, mandatory flag, and at most one decimal expiration). Reserving 512
	// bytes keeps every gathered multi-message run within the cluster batch's
	// uncompressed protocol limit without coupling MQTT to the header codec.
	clusterQueuePublishHeaderReserve = 512
)

type clusterQueuePublishRequest struct {
	message  *protocol.Message
	bytes    int
	wire     int
	result   chan error
	onCommit func()
	pipeline bool
}

type clusterQueuePublishQueue struct {
	requests     chan *clusterQueuePublishRequest
	space        chan struct{}
	pendingCount int
	pendingBytes int
}

// submitPublish admits the request in queue order. Its result becomes
// available only after the worker learns the durable outcome.
func (s *ClusterQueueStore) submitPublish(ctx context.Context, queue string, message *protocol.Message, onCommit func(), pipeline bool) (<-chan error, error) {
	req := &clusterQueuePublishRequest{
		message:  message,
		bytes:    len(message.Body),
		wire:     4 + clusterQueuePublishHeaderReserve + len(message.Body),
		result:   make(chan error, 1),
		onCommit: onCommit,
		pipeline: pipeline,
	}
	for {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		s.publishMu.Lock()
		q := s.publish[queue]
		start := false
		if q == nil {
			q = &clusterQueuePublishQueue{
				requests: make(chan *clusterQueuePublishRequest, clusterQueuePublishPendingMessages),
				space:    make(chan struct{}),
			}
			s.publish[queue] = q
			start = true
		}
		fitsBytes := q.pendingBytes+req.bytes <= clusterQueuePublishPendingBytes || q.pendingCount == 0
		if q.pendingCount < clusterQueuePublishPendingMessages && fitsBytes {
			q.pendingCount++
			q.pendingBytes += req.bytes
			q.requests <- req
			if start {
				go s.runPublishQueue(queue, q)
			}
			s.publishMu.Unlock()
			return req.result, nil
		}
		space := q.space
		s.publishMu.Unlock()
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-space:
		}
	}
}

func (s *ClusterQueueStore) runPublishQueue(queue string, q *clusterQueuePublishQueue) {
	var carry *clusterQueuePublishRequest
	for {
		first := carry
		carry = nil
		if first == nil {
			first = <-q.requests
		}
		batch := []*clusterQueuePublishRequest{first}
		batchBytes := first.wire
		start := time.Now()
		readyBatch := clusterQueuePublishReadyBatch
		timer := time.NewTimer(clusterQueuePublishGatherWindow)
	gather:
		for len(batch) < clusterqueue.MaxPublishBatchMessages {
			// Once a small batch is ready, take already queued work without
			// waiting out the timer. Synchronous publishers cannot send
			// their next messages until this batch reaches the barrier.
			if len(batch) >= readyBatch && len(q.requests) == 0 {
				break
			}
			select {
			case req := <-q.requests:
				if batchBytes+req.wire > clusterqueue.MaxPublishBatchBytes {
					carry = req
					break gather
				}
				batch = append(batch, req)
				batchBytes += req.wire
				// Only a follow-on packet from a publisher that still has
				// unresolved writes warrants waiting for a wider burst.
				if readyBatch == clusterQueuePublishReadyBatch && (first.pipeline || req.pipeline) {
					readyBatch = clusterQueuePipelinedReadyBatch
					timer.Reset(time.Until(start.Add(clusterQueuePipelinedGatherWindow)))
				}
			case <-timer.C:
				break gather
			}
		}
		if !timer.Stop() {
			select {
			case <-timer.C:
			default:
			}
		}

		messages := make([]*protocol.Message, len(batch))
		for i, req := range batch {
			messages[i] = req.message
		}
		s.broker.PublishMessageBatchResults(queue, messages, func(index int, err error) {
			req := batch[index]
			if err == nil && req.onCommit != nil {
				req.onCommit()
			}
			req.result <- err
		})

		s.publishMu.Lock()
		for _, req := range batch {
			q.pendingCount--
			q.pendingBytes -= req.bytes
		}
		close(q.space)
		q.space = make(chan struct{})
		if q.pendingCount == 0 {
			delete(s.publish, queue)
			s.publishMu.Unlock()
			return
		}
		s.publishMu.Unlock()
	}
}
