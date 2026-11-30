package server

import (
	"errors"
	"fmt"
	"time"

	"github.com/maxpert/amqp-go/broker"
	"github.com/maxpert/amqp-go/internal/clusterqueue"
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
	switch len(messages) {
	case 0:
		return nil
	case 1:
		return []error{b.PublishMessage("", queue, messages[0])}
	}

	errs := make([]error, len(messages))
	items := make([]clusterQueuePublishItem, len(messages))
	now := time.Now()
	for i, message := range messages {
		header, err := encodeClusterMessageHeader(message)
		if err != nil {
			errs[i] = err
			continue
		}
		logical := len(header) + len(message.Body)
		items[i] = clusterQueuePublishItem{
			record:  b.publishRecordWithTTL(header, message.Body, message.Expiration, now),
			logical: logical,
			wire:    4 + logical,
		}
	}

	for start := 0; start < len(items); {
		if errs[start] != nil {
			start++
			continue
		}
		if items[start].logical > clusterqueue.MaxPublishEnvelopeBytes {
			errs[start] = broker.ErrMaxLengthExceeded
			start++
			continue
		}

		end, bytes := start, 0
		for end < len(items) && errs[end] == nil && end-start < clusterqueue.MaxPublishBatchMessages {
			if items[end].logical > clusterqueue.MaxPublishEnvelopeBytes ||
				(end > start && bytes+items[end].wire > clusterqueue.MaxPublishBatchBytes) {
				break
			}
			bytes += items[end].wire
			end++
		}
		if end-start < 2 {
			errs[start] = b.publishDirectItem(newCapacityWaiter(nil), queue, items[start])
			start++
			continue
		}

		batch := items[start:end]
		batchErrs := b.publishDirectBatch(queue, batch)
		for i, err := range batchErrs {
			errs[start+i] = err
		}
		start = end
	}
	return errs
}

// publishDirectBatch submits a protocol-sized run. A partial response commits
// its Count-prefix; only a capacity-refused suffix is retried.
func (b *ClusterBroker) publishDirectBatch(queue string, items []clusterQueuePublishItem) []error {
	errs := make([]error, len(items))
	wait := newCapacityWaiter(nil)
	target := clusterTarget{Queue: queue}
	key := b.capacityKey(queue)
	offset := 0
	var busy busyBackoff

	for offset < len(items) {
		remaining := items[offset:]
		if len(remaining) == 1 {
			errs[offset] = b.publishDirectItem(wait, queue, remaining[0])
			break
		}
		probe, err := b.capacity.admit(wait, key)
		if err != nil {
			fillErrors(errs[offset:], err)
			break
		}
		records := make([]clusterqueue.PublishRecord, len(remaining))
		for i := range remaining {
			records[i] = remaining[i].record
		}
		ctx, cancel := clusterContext()
		wire, err := b.submitPublishBatch(ctx, target, records, clusterqueue.PublishTag{})
		cancel()
		wait.reachedShard(err)
		if err != nil {
			if isBusy(err) {
				b.capacity.refused(key, probe)
				if waitErr := busy.wait(wait); waitErr != nil {
					fillErrors(errs[offset:], waitErr)
					break
				}
				continue
			}
			b.capacity.released(key, probe)
			fillErrors(errs[offset:], err)
			break
		}
		result, err := clusterqueue.DecodeResponse(wire)
		if err != nil {
			b.capacity.released(key, probe)
			fillErrors(errs[offset:], err)
			break
		}
		outcome := result.Err()
		want := uint64(len(remaining))
		valid := outcome == nil && result.Count == want ||
			(errors.Is(outcome, clusterqueue.ErrCapacity) || errors.Is(outcome, clusterqueue.ErrMaxLength) ||
				errors.Is(outcome, clusterqueue.ErrIDsExhausted)) && result.Count < want ||
			outcome != nil && result.Count == 0
		if !valid {
			b.capacity.released(key, probe)
			fillErrors(errs[offset:], fmt.Errorf("invalid cluster queue publish batch outcome (count %d)", result.Count))
			break
		}
		committed := int(result.Count)
		if committed > 0 {
			logical := 0
			for _, item := range remaining[:committed] {
				logical += item.logical
			}
			b.depth.observePublish(queue, result.Queue, logical, committed)
			offset += committed
		}
		switch {
		case outcome == nil:
			b.capacity.accepted(key)
		case errors.Is(outcome, clusterqueue.ErrCapacity):
			b.capacity.refused(key, probe)
		case errors.Is(outcome, clusterqueue.ErrQueueNotFound), errors.Is(outcome, clusterqueue.ErrQueueIncarnation):
			b.capacity.accepted(key)
			fillErrors(errs[offset:], broker.ErrNoRoute)
			return errs
		case errors.Is(outcome, clusterqueue.ErrMaxLength):
			b.capacity.accepted(key)
			fillErrors(errs[offset:], broker.ErrMaxLengthExceeded)
			return errs
		default:
			b.capacity.accepted(key)
			fillErrors(errs[offset:], outcome)
			return errs
		}
	}
	return errs
}

func (b *ClusterBroker) publishDirectItem(wait *capacityWaiter, queue string, item clusterQueuePublishItem) error {
	result, err := b.publishRecordWaiting(wait, clusterTarget{Queue: queue}, item.record, item.logical, nil)
	if err == nil {
		err = result.Err()
	}
	switch {
	case errors.Is(err, clusterqueue.ErrQueueNotFound), errors.Is(err, clusterqueue.ErrQueueIncarnation):
		return broker.ErrNoRoute
	case errors.Is(err, clusterqueue.ErrMaxLength):
		return broker.ErrMaxLengthExceeded
	case err != nil:
		return err
	default:
		b.depth.observePublish(queue, result.Queue, item.logical, 1)
		return nil
	}
}

func fillErrors(dst []error, err error) {
	for i := range dst {
		dst[i] = err
	}
}
