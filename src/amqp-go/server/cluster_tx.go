package server

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/maxpert/amqp-go/broker"
	"github.com/maxpert/amqp-go/interfaces"
	"github.com/maxpert/amqp-go/internal/clusterqueue"
	"github.com/maxpert/amqp-go/protocol"
	"github.com/maxpert/amqp-go/transaction"
)

// ClusterTransactionExecutor commits staged AMQP transactions against a
// ClusterBroker. Publishes targeting the same queue/shard are batched via
// PublishBatch, multi-shard publishes run per-shard, and settlements
// (ack/nack/reject) execute in buffered order only after publishes commit.
type ClusterTransactionExecutor struct {
	broker *ClusterBroker
}

// NewClusterTransactionExecutor creates a TransactionExecutor for ClusterBroker.
func NewClusterTransactionExecutor(broker *ClusterBroker) *ClusterTransactionExecutor {
	return &ClusterTransactionExecutor{broker: broker}
}

// NewClusterTransactionManager constructs a DefaultTransactionManager wired
// with a ClusterTransactionExecutor for the given ClusterBroker.
func NewClusterTransactionManager(broker *ClusterBroker) *transaction.DefaultTransactionManager {
	tm := transaction.NewTransactionManager()
	tm.SetExecutor(NewClusterTransactionExecutor(broker))
	return tm
}

// ExecutePublish executes a single publish operation against the cluster broker.
func (e *ClusterTransactionExecutor) ExecutePublish(exchange, routingKey string, message *protocol.Message) error {
	if e == nil || e.broker == nil {
		return errors.New("no cluster broker available for executing publish")
	}
	return e.broker.PublishMessage(exchange, routingKey, message)
}

// ExecuteAck executes a single acknowledgment against the cluster broker.
func (e *ClusterTransactionExecutor) ExecuteAck(consumerTag string, deliveryTag uint64, multiple bool) error {
	if e == nil || e.broker == nil {
		return errors.New("no cluster broker available for executing ack")
	}
	if consumerTag == "" {
		return e.broker.AcknowledgeGetDelivery(deliveryTag)
	}
	return e.broker.AcknowledgeMessage(consumerTag, deliveryTag, multiple)
}

// ExecuteNack executes a single negative acknowledgment against the cluster broker.
func (e *ClusterTransactionExecutor) ExecuteNack(consumerTag string, deliveryTag uint64, multiple, requeue bool) error {
	if e == nil || e.broker == nil {
		return errors.New("no cluster broker available for executing nack")
	}
	if consumerTag == "" {
		return e.broker.NackGetDelivery(deliveryTag, requeue)
	}
	return e.broker.NacknowledgeMessage(consumerTag, deliveryTag, multiple, requeue)
}

// ExecuteReject executes a single rejection against the cluster broker.
func (e *ClusterTransactionExecutor) ExecuteReject(consumerTag string, deliveryTag uint64, requeue bool) error {
	if e == nil || e.broker == nil {
		return errors.New("no cluster broker available for executing reject")
	}
	if consumerTag == "" {
		return e.broker.RejectGetDelivery(deliveryTag, requeue)
	}
	return e.broker.RejectMessage(consumerTag, deliveryTag, requeue)
}

type clusterTxItem struct {
	record   clusterqueue.PublishRecord
	logical  int
	wireSize int
	exchange string
}

type clusterTxTargetBatch struct {
	target clusterTarget
	items  []clusterTxItem
}

// ExecuteBatch commits all staged operations in AMQP transaction order:
// 1. Resolve routes and encode all publish records before writing to any shard.
// 2. Commit publishes per shard, batching multiple publishes to the same queue.
// 3. Apply staged settlements (ack/nack/reject) in buffered order.
func (e *ClusterTransactionExecutor) ExecuteBatch(operations []*interfaces.TransactionOperation) error {
	if e == nil || e.broker == nil {
		return errors.New("no cluster broker available for executing transaction")
	}
	if len(operations) == 0 {
		return nil
	}

	targetIndex := make(map[clusterTarget]int)
	var targetBatches []clusterTxTargetBatch
	var settles []*interfaces.TransactionOperation

	routeCtx, routeCancel := clusterContext()
	defer routeCancel()

	for _, op := range operations {
		if op == nil {
			continue
		}
		switch op.Type {
		case interfaces.OpPublish:
			if op.Message == nil {
				return errors.New("transaction publish missing message")
			}
			targets, err := e.resolvePublishTargets(routeCtx, op.Exchange, op.RoutingKey, op.Message.Headers)
			if err != nil {
				return err
			}
			if len(targets) == 0 {
				continue
			}
			header, err := encodeClusterMessageHeader(op.Message)
			if err != nil {
				return err
			}
			logical := len(header) + len(op.Message.Body)
			if logical > clusterqueue.MaxPublishEnvelopeBytes {
				return broker.ErrMaxLengthExceeded
			}
			record := e.broker.publishRecordWithTTL(header, op.Message.Body, op.Message, time.Now())
			wireSize := len(record.Prefix) + len(record.Body)
			item := clusterTxItem{
				record:   record,
				logical:  logical,
				wireSize: wireSize,
				exchange: op.Exchange,
			}
			for _, target := range targets {
				idx, ok := targetIndex[target]
				if !ok {
					idx = len(targetBatches)
					targetIndex[target] = idx
					targetBatches = append(targetBatches, clusterTxTargetBatch{target: target})
				}
				targetBatches[idx].items = append(targetBatches[idx].items, item)
			}

		case interfaces.OpAck, interfaces.OpNack, interfaces.OpReject:
			settles = append(settles, op)

		default:
			return fmt.Errorf("unknown transaction operation type: %d", op.Type)
		}
	}

	if len(targetBatches) > 0 {
		if err := e.commitPublishes(targetBatches); err != nil {
			return err
		}
	}

	return e.applySettlements(settles)
}

func (e *ClusterTransactionExecutor) resolvePublishTargets(ctx context.Context, exchange, key string, headers map[string]interface{}) ([]clusterTarget, error) {
	if exchange == "" {
		if key == "" {
			return nil, nil
		}
		return []clusterTarget{{Queue: key}}, nil
	}
	return e.broker.route(ctx, exchange, key, headers)
}

func (e *ClusterTransactionExecutor) commitPublishes(targetBatches []clusterTxTargetBatch) error {
	shardIndex := make(map[string]int, len(targetBatches))
	var shardGroups [][]clusterTxTargetBatch
	for _, tb := range targetBatches {
		key := e.broker.capacityKey(tb.target.Queue)
		idx, ok := shardIndex[key]
		if !ok {
			idx = len(shardGroups)
			shardIndex[key] = idx
			shardGroups = append(shardGroups, nil)
		}
		shardGroups[idx] = append(shardGroups[idx], tb)
	}

	if len(shardGroups) == 1 {
		return e.commitShardGroup(shardGroups[0])
	}

	var wg sync.WaitGroup
	slots := make(chan struct{}, clusterFanoutParallel)
	errs := make([]error, len(shardGroups))
	for i, group := range shardGroups {
		wg.Add(1)
		go func(idx int, grp []clusterTxTargetBatch) {
			defer wg.Done()
			slots <- struct{}{}
			defer func() { <-slots }()
			errs[idx] = e.commitShardGroup(grp)
		}(i, group)
	}
	wg.Wait()
	for _, err := range errs {
		if err != nil {
			return err
		}
	}
	return nil
}

func (e *ClusterTransactionExecutor) commitShardGroup(batches []clusterTxTargetBatch) error {
	for _, tb := range batches {
		if err := e.commitTargetItems(tb.target, tb.items); err != nil {
			return err
		}
	}
	return nil
}

func (e *ClusterTransactionExecutor) commitTargetItems(target clusterTarget, items []clusterTxItem) error {
	const batchEntryOverhead = 4
	for i := 0; i < len(items); {
		if batchEntryOverhead+items[i].logical > clusterqueue.MaxPublishBatchBytes ||
			batchEntryOverhead+items[i].wireSize > clusterqueue.MaxPublishBatchBytes {
			if err := e.publishSingle(target, items[i]); err != nil {
				if isStaleTargetError(err) {
					e.pruneStaleTarget(items[i].exchange, target)
					return nil
				}
				return err
			}
			i++
			continue
		}

		end := i
		logicalBytes := 0
		wireBytes := 0
		for end < len(items) && end-i < clusterqueue.MaxPublishBatchMessages {
			nextLogical := batchEntryOverhead + items[end].logical
			nextWire := batchEntryOverhead + items[end].wireSize
			if logicalBytes+nextLogical > clusterqueue.MaxPublishBatchBytes ||
				wireBytes+nextWire > clusterqueue.MaxPublishBatchBytes {
				break
			}
			logicalBytes += nextLogical
			wireBytes += nextWire
			end++
		}

		chunk := items[i:end]
		if len(chunk) == 1 {
			if err := e.publishSingle(target, chunk[0]); err != nil {
				if isStaleTargetError(err) {
					e.pruneStaleTarget(chunk[0].exchange, target)
					return nil
				}
				return err
			}
		} else {
			if err := e.publishBatchChunk(target, chunk); err != nil {
				return err
			}
		}
		i = end
	}
	return nil
}

func (e *ClusterTransactionExecutor) publishSingle(target clusterTarget, item clusterTxItem) error {
	res, err := e.broker.publishRecordWaiting(newCapacityWaiter(nil), target, item.record, item.logical, nil)
	if err == nil {
		err = res.Err()
	}
	if err != nil {
		if errors.Is(err, clusterqueue.ErrMaxLength) {
			return broker.ErrMaxLengthExceeded
		}
		return err
	}
	e.broker.depth.observePublish(target.Queue, res.Queue, item.logical, 1)
	return nil
}

func (e *ClusterTransactionExecutor) publishBatchChunk(target clusterTarget, chunk []clusterTxItem) error {
	wait := newCapacityWaiter(nil)
	key := e.broker.capacityKey(target.Queue)
	var busy busyBackoff
	offset := 0
	for offset < len(chunk) {
		remaining := chunk[offset:]
		if len(remaining) == 1 {
			if err := e.publishSingle(target, remaining[0]); err != nil {
				if isStaleTargetError(err) {
					e.pruneStaleTarget(remaining[0].exchange, target)
					return nil
				}
				return err
			}
			return nil
		}

		probe, err := e.broker.capacity.admit(wait, key)
		if err != nil {
			return err
		}
		records := make([]clusterqueue.PublishRecord, len(remaining))
		for i, item := range remaining {
			records[i] = item.record
		}
		ctx, cancel := clusterContext()
		wire, err := e.broker.submitPublishBatch(ctx, target, records, clusterqueue.PublishTag{})
		cancel()
		wait.reachedShard(err)
		if err != nil {
			if isBusy(err) {
				e.broker.capacity.refused(key, probe, true)
				if werr := busy.wait(wait); werr != nil {
					return werr
				}
				continue
			}
			e.broker.capacity.released(key, probe)
			return err
		}
		result, err := clusterqueue.DecodeResponse(wire)
		if err != nil {
			e.broker.capacity.released(key, probe)
			return err
		}
		outcome := result.Err()
		committed := int(result.Count)
		if committed > len(remaining) {
			e.broker.capacity.released(key, probe)
			return fmt.Errorf("invalid cluster tx publish batch outcome (count %d)", result.Count)
		}
		if committed > 0 {
			logicalSum := 0
			for _, item := range remaining[:committed] {
				logicalSum += item.logical
			}
			e.broker.depth.observePublish(target.Queue, result.Queue, logicalSum, committed)
			offset += committed
		}
		switch {
		case outcome == nil:
			e.broker.capacity.accepted(key)
		case errors.Is(outcome, clusterqueue.ErrCapacity):
			e.broker.capacity.refused(key, probe, false)
		case isStaleTargetError(outcome):
			e.broker.capacity.accepted(key)
			e.pruneStaleTarget(remaining[0].exchange, target)
			return nil
		case errors.Is(outcome, clusterqueue.ErrMaxLength):
			e.broker.capacity.accepted(key)
			return broker.ErrMaxLengthExceeded
		default:
			e.broker.capacity.accepted(key)
			return outcome
		}
	}
	return nil
}

func isStaleTargetError(err error) bool {
	return errors.Is(err, clusterqueue.ErrQueueNotFound) || errors.Is(err, clusterqueue.ErrQueueIncarnation)
}

func (e *ClusterTransactionExecutor) pruneStaleTarget(exchange string, target clusterTarget) {
	if exchange == "" {
		return
	}
	ctx, cancel := clusterContext()
	defer cancel()
	_, _ = e.broker.exchange(ctx, exchange, clusterExchangeCommand{Kind: exchangePrune, Prune: []clusterTarget{target}})
}

func (e *ClusterTransactionExecutor) applySettlements(settles []*interfaces.TransactionOperation) error {
	for _, op := range settles {
		var err error
		switch op.Type {
		case interfaces.OpAck:
			err = e.ExecuteAck(op.ConsumerTag, op.DeliveryTag, op.Multiple)
		case interfaces.OpNack:
			err = e.ExecuteNack(op.ConsumerTag, op.DeliveryTag, op.Multiple, op.Requeue)
		case interfaces.OpReject:
			err = e.ExecuteReject(op.ConsumerTag, op.DeliveryTag, op.Requeue)
		}
		if err != nil {
			return fmt.Errorf("transaction committed but settlement failed: %w", err)
		}
	}
	return nil
}
