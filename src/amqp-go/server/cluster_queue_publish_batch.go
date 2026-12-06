package server

import (
	"errors"
	"fmt"
	"time"

	"github.com/maxpert/amqp-go/broker"
	"github.com/maxpert/amqp-go/internal/clusterqueue"
	"github.com/maxpert/amqp-go/internal/stagetrace"
	"github.com/maxpert/amqp-go/protocol"
)

type clusterQueuePublishItem struct {
	record  clusterqueue.PublishRecord
	logical int
	wire    int
}

// PublishMessageBatch publishes direct, mandatory messages to one queue in
// order. Each returned error belongs to the message at the same index. A
// successful result is returned only after the batch proposal that contains
// that message has completed.
func (b *ClusterBroker) PublishMessageBatch(queue string, messages []*protocol.Message) []error {
	if len(messages) == 0 {
		return nil
	}
	errs := make([]error, len(messages))
	b.PublishMessageBatchResults(queue, messages, nil, 0, func(index int, err error) {
		errs[index] = err
	}, nil)
	return errs
}

// PublishMessageBatchResults streams outcomes by index. A committed prefix is
// reported before waiting for capacity for the suffix, so the receiver can
// deliver and settle the prefix while the submission is still in progress.
//
// When a commit's reply puts the queue over its depth mark while its consumers
// drain, gate (if not nil) receives the queue's depth gate before that commit's
// outcomes are reported: a producer-only publisher should stop reading until
// the gate opens, as armClusterDepthGate does for AMQP.
//
// trace, if not nil, is the stage trace of messages[traced]: the submission
// that carries that message is stamped through the cluster stages, and the
// trace is stamped Replied as its outcome is reported. The caller keeps the
// trace's ownership.
func (b *ClusterBroker) PublishMessageBatchResults(
	queue string,
	messages []*protocol.Message,
	trace *stagetrace.Trace,
	traced int,
	complete func(int, error),
	gate func(protocol.DepthGate),
) {
	gated := func() {
		if gate != nil {
			gate(b.depth.newGate(queue, b.describe))
		}
	}
	complete, traced = traceCompletion(complete, trace, traced)
	if len(messages) == 1 {
		wait := newCapacityWaiter(nil)
		wait.trace = trace
		over, err := b.publishMessageDepth("", queue, messages[0], nil, wait, nil)
		if over != "" {
			gated()
		}
		complete(0, err)
		return
	}
	items := make([]clusterQueuePublishItem, len(messages))
	errs := make([]error, len(messages))
	b.encodeClusterQueuePublishItems(messages, items, errs)
	b.publishDirectRuns(queue, items, errs, trace, traced, complete, gated)
}

// traceCompletion returns complete wrapped to stamp trace Replied as the
// outcome of the message at index traced is reported. Without a trace it
// returns complete as is and -1 as the traced index.
func traceCompletion(complete func(int, error), trace *stagetrace.Trace, traced int) (wrapped func(int, error), tracedIndex int) {
	if trace == nil {
		return complete, -1
	}
	return func(index int, err error) {
		if index == traced {
			trace.Mark(stagetrace.Replied)
		}
		complete(index, err)
	}, traced
}

// encodeClusterQueuePublishItems encodes each message's cluster header into
// the publish item at the same index, or its error into errs.
func (b *ClusterBroker) encodeClusterQueuePublishItems(messages []*protocol.Message, items []clusterQueuePublishItem, errs []error) {
	now := time.Now()
	for i, message := range messages {
		header, err := encodeClusterMessageHeader(message)
		if err != nil {
			errs[i] = err
			continue
		}
		logical := len(header) + len(message.Body)
		items[i] = clusterQueuePublishItem{
			record:  b.publishRecordWithTTL(header, message.Body, message, now),
			logical: logical,
			wire:    4 + logical,
		}
	}
}

// publishDirectRuns publishes items in order, as runs that fit one batch
// proposal. An item that failed to encode or is over the envelope limit is
// reported alone, and a run of one goes as a single publish.
func (b *ClusterBroker) publishDirectRuns(
	queue string,
	items []clusterQueuePublishItem,
	errs []error,
	trace *stagetrace.Trace,
	traced int,
	complete func(int, error),
	gated func(),
) {
	for start := 0; start < len(items); {
		if err := unpublishableItem(items, errs, start); err != nil {
			complete(start, err)
			start++
			continue
		}
		end := directBatchEnd(items, errs, start)
		if end-start < 2 {
			wait := newCapacityWaiter(nil)
			if start == traced {
				wait.trace = trace
			}
			over, err := b.publishDirectItem(wait, queue, &items[start])
			if over {
				gated()
			}
			complete(start, err)
			start++
			continue
		}

		b.publishDirectBatch(queue, items[start:end], trace, traced-start, func(index int, err error) {
			complete(start+index, err)
		}, gated)
		start = end
	}
}

// unpublishableItem returns why items[index] cannot be published: its encode
// error, or ErrMaxLengthExceeded when it is over the publish envelope limit.
func unpublishableItem(items []clusterQueuePublishItem, errs []error, index int) error {
	if errs[index] != nil {
		return errs[index]
	}
	if items[index].logical > clusterqueue.MaxPublishEnvelopeBytes {
		return broker.ErrMaxLengthExceeded
	}
	return nil
}

// directBatchEnd returns the end of the run that starts at items[start]: it
// stops before an item that failed to encode or is over the envelope limit,
// and at the batch message count and byte limits. The first item always
// fits the byte limit.
func directBatchEnd(items []clusterQueuePublishItem, errs []error, start int) int {
	end, bytes := start, 0
	for end < len(items) && errs[end] == nil && end-start < clusterqueue.MaxPublishBatchMessages {
		if items[end].logical > clusterqueue.MaxPublishEnvelopeBytes ||
			(end > start && bytes+items[end].wire > clusterqueue.MaxPublishBatchBytes) {
			break
		}
		bytes += items[end].wire
		end++
	}
	return end
}

// publishDirectBatch submits a protocol-sized run. A partial response commits
// its Count-prefix; only a capacity-refused suffix is retried. trace, if not
// nil, rides every submission that carries items[traced].
func (b *ClusterBroker) publishDirectBatch(
	queue string,
	items []clusterQueuePublishItem,
	trace *stagetrace.Trace,
	traced int,
	complete func(int, error),
	gated func(),
) {
	wait := newCapacityWaiter(nil)
	target := clusterTarget{Queue: queue}
	key := b.capacityKey(queue)
	offset := 0
	var busy busyBackoff
	failRemaining := func(err error) {
		for index := offset; index < len(items); index++ {
			complete(index, err)
		}
	}

	for offset < len(items) {
		remaining := items[offset:]
		if traced < offset || traced >= len(items) {
			trace = nil
		}
		if len(remaining) == 1 {
			wait.trace = trace
			over, err := b.publishDirectItem(wait, queue, &remaining[0])
			if over {
				gated()
			}
			complete(offset, err)
			break
		}
		result, probe, err := b.submitDirectBatchAttempt(wait, key, target, remaining, trace)
		if err != nil {
			if isBusy(err) {
				b.capacity.refused(key, probe, true)
				if waitErr := busy.wait(wait); waitErr != nil {
					failRemaining(waitErr)
					break
				}
				continue
			}
			b.capacity.released(key, probe)
			failRemaining(err)
			break
		}
		committed, err := b.applyDirectBatchResult(queue, key, remaining, offset, &result, probe, complete, gated)
		offset += committed
		if err != nil {
			failRemaining(err)
			return
		}
	}
}

func (b *ClusterBroker) submitDirectBatchAttempt(
	wait *capacityWaiter,
	key string,
	target clusterTarget,
	items []clusterQueuePublishItem,
	trace *stagetrace.Trace,
) (result clusterqueue.QueueResponse, probe bool, err error) {
	probe, err = b.capacity.admit(wait, key)
	if err != nil {
		return result, probe, err
	}
	records := make([]clusterqueue.PublishRecord, len(items))
	for i := range items {
		records[i] = items[i].record
	}
	ctx, cancel := clusterContext()
	wire, err := b.submitPublishBatch(stagetrace.WithTrace(ctx, trace), target, records, clusterqueue.PublishTag{})
	cancel()
	wait.reachedShard(err)
	if err != nil {
		return result, probe, err
	}
	result, err = clusterqueue.DecodeResponse(wire)
	return result, probe, err
}

func (b *ClusterBroker) applyDirectBatchResult(
	queue, key string,
	items []clusterQueuePublishItem,
	offset int,
	result *clusterqueue.QueueResponse,
	probe bool,
	complete func(int, error),
	gated func(),
) (int, error) {
	outcome := result.Err()
	if !validDirectBatchResult(result.Count, uint64(len(items)), outcome) {
		b.capacity.released(key, probe)
		return 0, fmt.Errorf("invalid cluster queue publish batch outcome (count %d)", result.Count)
	}
	committed := boundedClusterCount(result.Count, len(items))
	if committed > 0 {
		logical := 0
		for i := range items[:committed] {
			logical += items[i].logical
		}
		if b.depth.observePublish(queue, result.Queue, logical, committed) {
			gated()
		}
	}
	capacityRefused := errors.Is(outcome, clusterqueue.ErrCapacity)
	if capacityRefused {
		b.capacity.refused(key, probe, false)
	} else {
		b.capacity.accepted(key)
	}
	for index := offset; index < offset+committed; index++ {
		complete(index, nil)
	}
	switch {
	case outcome == nil, capacityRefused:
		return committed, nil
	case errors.Is(outcome, clusterqueue.ErrQueueNotFound), errors.Is(outcome, clusterqueue.ErrQueueIncarnation):
		return committed, broker.ErrNoRoute
	case errors.Is(outcome, clusterqueue.ErrMaxLength):
		return committed, broker.ErrMaxLengthExceeded
	default:
		return committed, outcome
	}
}

func validDirectBatchResult(count, want uint64, outcome error) bool {
	return outcome == nil && count == want ||
		(errors.Is(outcome, clusterqueue.ErrCapacity) || errors.Is(outcome, clusterqueue.ErrMaxLength) ||
			errors.Is(outcome, clusterqueue.ErrIDsExhausted)) && count < want ||
		outcome != nil && count == 0
}

// publishDirectItem publishes one message. over reports the depth verdict of
// its reply.
func (b *ClusterBroker) publishDirectItem(wait *capacityWaiter, queue string, item *clusterQueuePublishItem) (over bool, err error) {
	result, err := b.publishRecordWaiting(wait, clusterTarget{Queue: queue}, item.record, item.logical, nil)
	if err == nil {
		err = result.Err()
	}
	switch {
	case errors.Is(err, clusterqueue.ErrQueueNotFound), errors.Is(err, clusterqueue.ErrQueueIncarnation):
		return false, broker.ErrNoRoute
	case errors.Is(err, clusterqueue.ErrMaxLength):
		return false, broker.ErrMaxLengthExceeded
	case err != nil:
		return false, err
	default:
		return b.depth.observePublish(queue, result.Queue, item.logical, 1), nil
	}
}
