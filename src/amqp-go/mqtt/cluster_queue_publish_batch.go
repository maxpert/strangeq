package mqtt

import (
	"context"

	"github.com/maxpert/amqp-go/internal/clusterqueue"
	"github.com/maxpert/amqp-go/internal/stagetrace"
	"github.com/maxpert/amqp-go/protocol"
)

const (
	clusterQueuePublishPendingMessages = 4 * clusterqueue.MaxPublishBatchMessages
	clusterQueuePublishPendingBytes    = 4 * clusterqueue.MaxPublishBatchBytes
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
	pacer    *publishPacer // nil when the publisher is not paced
	// trace is the publish's stage trace, or nil. The queue holds its own
	// reference from staging until it settles the request, so a session that
	// gives the trace up first cannot have it recorded while the cluster
	// still stamps it.
	trace *stagetrace.Trace
}

type clusterQueuePublishBatch struct {
	requests [clusterqueue.MaxPublishBatchMessages]*clusterQueuePublishRequest
	messages [clusterqueue.MaxPublishBatchMessages]*protocol.Message
	count    int
	wire     int
}

type clusterQueuePublishQueue struct {
	batches      []*clusterQueuePublishBatch
	spare        *clusterQueuePublishBatch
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
	q.pendingCount++
	q.pendingBytes += req.bytes
}

// submitPublish admits the request in queue order. Its result becomes
// available only after the worker learns the durable outcome. trace, if not
// nil, is held and stamped from staging until the request settles.
func (s *ClusterQueueStore) submitPublish(
	ctx context.Context,
	queue string,
	message *protocol.Message,
	trace *stagetrace.Trace,
	onCommit func(),
	pacer *publishPacer,
) (<-chan error, error) {
	req := &clusterQueuePublishRequest{
		message:  message,
		bytes:    len(message.Body),
		wire:     4 + clusterQueuePublishHeaderReserve + len(message.Body),
		result:   make(chan error, 1),
		onCommit: onCommit,
		pacer:    pacer,
		trace:    trace,
	}
	for {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		s.publishMu.Lock()
		q := s.publish[queue]
		start := false
		if q == nil {
			q = &clusterQueuePublishQueue{}
			s.publish[queue] = q
			start = true
		}
		fitsBytes := q.pendingBytes+req.bytes <= clusterQueuePublishPendingBytes || q.pendingCount == 0
		if q.pendingCount < clusterQueuePublishPendingMessages && fitsBytes {
			q.stage(req)
			if trace != nil {
				trace.Hold()
				trace.Mark(stagetrace.Batched)
			}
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

// nextPublishBatch issues the oldest staged batch at once. Messages gather
// only while the preceding commit is in flight: everything admitted during it
// is staged into batches split at the protocol's byte and count limits, so a
// busy queue commits full batches and an idle one never waits on a timer.
func (s *ClusterQueueStore) nextPublishBatch(q *clusterQueuePublishQueue) *clusterQueuePublishBatch {
	s.publishMu.Lock()
	defer s.publishMu.Unlock()
	batch := q.batches[0]
	newLen := copy(q.batches, q.batches[1:])
	q.batches[newLen] = nil
	q.batches = q.batches[:newLen]
	return batch
}

func (s *ClusterQueueStore) runPublishQueue(queue string, q *clusterQueuePublishQueue) {
	for {
		batch := s.nextPublishBatch(q)
		// The batch's first traced request carries its trace through the
		// cluster; the batch's other traces miss those stages and are counted
		// incomplete.
		var trace *stagetrace.Trace
		traced := 0
		for i, req := range batch.requests[:batch.count] {
			if req.trace != nil {
				trace, traced = req.trace, i
				break
			}
		}
		s.broker.PublishMessageBatchResults(queue, batch.messages[:batch.count], trace, traced, func(index int, err error) {
			req := batch.requests[index]
			if err == nil && req.onCommit != nil {
				req.onCommit()
			}
			req.trace.Mark(stagetrace.Settled)
			req.trace.Release()
			req.result <- err
		}, func(gate protocol.DepthGate) {
			for _, req := range batch.requests[:batch.count] {
				if req.pacer != nil {
					req.pacer.arm(gate)
				}
			}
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
			batch.count, batch.wire = 0, 0
			q.spare = batch
		}
		s.publishMu.Unlock()
	}
}
