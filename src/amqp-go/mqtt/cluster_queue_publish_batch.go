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

type clusterQueuePublishBatch struct {
	requests  [clusterqueue.MaxPublishBatchMessages]*clusterQueuePublishRequest
	messages  [clusterqueue.MaxPublishBatchMessages]*protocol.Message
	count     int
	wire      int
	pipelined bool
}

type clusterQueuePublishQueue struct {
	batches      []*clusterQueuePublishBatch
	spare        *clusterQueuePublishBatch
	wake         chan struct{}
	gathering    bool
	space        chan struct{}
	pendingCount int
	pendingBytes int
}

// stage builds the next immutable submission while the worker commits the
// preceding one. The store's publish lock serializes admissions and detaches
// the batch before the worker passes it to the broker.
func (q *clusterQueuePublishQueue) stage(req *clusterQueuePublishRequest) {
	var batch *clusterQueuePublishBatch
	if n := len(q.batches); n > 0 {
		batch = q.batches[n-1]
	}
	if batch == nil || batch.count == len(batch.requests) ||
		batch.wire+req.wire > clusterqueue.MaxPublishBatchBytes {
		batch, q.spare = q.spare, nil
		if batch == nil {
			batch = &clusterQueuePublishBatch{}
		}
		q.batches = append(q.batches, batch)
	}
	batch.requests[batch.count], batch.messages[batch.count] = req, req.message
	batch.count++
	batch.wire += req.wire
	if batch.count > 1 {
		batch.pipelined = batch.pipelined || batch.requests[0].pipeline || req.pipeline
	}
	q.pendingCount++
	q.pendingBytes += req.bytes
	if q.gathering {
		select {
		case q.wake <- struct{}{}:
		default:
		}
	}
}

// submitPublish admits the request in queue order. Its result becomes
// available only after the worker learns the durable outcome.
func (s *ClusterQueueStore) submitPublish(
	ctx context.Context,
	queue string,
	message *protocol.Message,
	onCommit func(),
	pipeline bool,
) (<-chan error, error) {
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
				wake: make(chan struct{}, 1),
			}
			s.publish[queue] = q
			start = true
		}
		fitsBytes := q.pendingBytes+req.bytes <= clusterQueuePublishPendingBytes || q.pendingCount == 0
		if q.pendingCount < clusterQueuePublishPendingMessages && fitsBytes {
			q.stage(req)
			if start {
				go s.runPublishQueue(queue, q)
			}
			s.publishMu.Unlock()
			return req.result, nil
		}
		if q.space == nil {
			q.space = make(chan struct{})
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

// nextPublishBatch takes a ready batch as soon as the preceding commit returns.
// If the worker catches up with an underfilled batch, preserve the bounded
// gather window so single publishers can fill it before the next barrier.
func (s *ClusterQueueStore) nextPublishBatch(q *clusterQueuePublishQueue) *clusterQueuePublishBatch {
	readyAt := time.Now()
	var timer *time.Timer
	for {
		s.publishMu.Lock()
		batch := q.batches[0]
		window, ready := clusterQueuePublishGatherWindow, clusterQueuePublishReadyBatch
		if batch.pipelined {
			window, ready = clusterQueuePipelinedGatherWindow, clusterQueuePipelinedReadyBatch
		}
		wait := time.Until(readyAt.Add(window))
		if len(q.batches) > 1 || batch.count >= ready || wait <= 0 {
			newLen := copy(q.batches, q.batches[1:])
			q.batches[newLen] = nil
			q.batches = q.batches[:newLen]
			q.gathering = false
			s.publishMu.Unlock()
			return batch
		}
		// A prior wake is already represented in the batch inspected above.
		q.gathering = true
		select {
		case <-q.wake:
		default:
		}
		s.publishMu.Unlock()
		if timer == nil {
			timer = time.NewTimer(wait)
		} else {
			timer.Reset(wait)
		}
		select {
		case <-q.wake:
			timer.Stop()
		case <-timer.C:
		}
	}
}

func (s *ClusterQueueStore) runPublishQueue(queue string, q *clusterQueuePublishQueue) {
	for {
		batch := s.nextPublishBatch(q)
		s.broker.PublishMessageBatchResults(queue, batch.messages[:batch.count], func(index int, err error) {
			req := batch.requests[index]
			if err == nil && req.onCommit != nil {
				req.onCommit()
			}
			req.result <- err
		})

		s.publishMu.Lock()
		for _, req := range batch.requests[:batch.count] {
			q.pendingCount--
			q.pendingBytes -= req.bytes
		}
		if q.space != nil {
			close(q.space)
			q.space = nil
		}
		if q.pendingCount == 0 {
			delete(s.publish, queue)
			s.publishMu.Unlock()
			return
		}
		if q.spare == nil {
			clear(batch.requests[:batch.count])
			clear(batch.messages[:batch.count])
			batch.count, batch.wire, batch.pipelined = 0, 0, false
			q.spare = batch
		}
		s.publishMu.Unlock()
	}
}
