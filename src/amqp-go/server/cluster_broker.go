package server

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"maps"
	"math"
	"slices"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/maxpert/amqp-go/broker"
	"github.com/maxpert/amqp-go/internal/cluster"
	"github.com/maxpert/amqp-go/internal/clusterpayload"
	"github.com/maxpert/amqp-go/internal/clusterqueue"
	"github.com/maxpert/amqp-go/internal/clusterraft"
	"github.com/maxpert/amqp-go/protocol"
)

const (
	clusterFieldDurable    = "durable"
	clusterFieldAutoDelete = "auto_delete"
	clusterFieldExclusive  = "exclusive"
)

const (
	clusterRPCDeadline    = 4 * time.Second
	clusterLease          = 30 * time.Second
	clusterDeliveryCredit = 2000
)

type ClusterSubmitter interface {
	Submit(context.Context, string, []byte) ([]byte, error)
}

type clusterShardReader interface {
	SubmitEachShard(context.Context, []byte) ([][]byte, error)
}

// ClusterBroker adapts AMQP to the replicated work-queue state machine.
type ClusterBroker struct {
	cluster             ClusterSubmitter
	compressBodies      bool
	compressSmallBodies bool
	declareMu           sync.Mutex
	maxQueues           int
	mu                  sync.Mutex
	consumers           map[string]*clusterConsumer
	gets                map[clusterGetKey]*clusterSession
	deliveries          map[uint64]clusterDelivery
	exclusiveQueues     map[string]map[string]clusterqueue.QueueID // connID -> exclusive queue name -> incarnation declared on this gateway
	ended               map[uint64]endedDelivery                   // broker tag to its record, for deliveries whose consumer session has ended; mu protects it and endedByChannel
	endedByChannel      map[*protocol.Channel]map[uint64]struct{}  // the same tags by owning channel, so teardown forgets only that channel's
	nextTag             atomic.Uint64
	opens               queueLocks
	cancelConsumers     func([]string)
	capacity            clusterCapacityGate
	depth               clusterDepthTracker
	deadLetterRefMoves  atomic.Uint64
	// windowBytes is the wire bytes of every connection's issued, unsettled
	// publish window batches.
	windowBytes atomic.Int64

	deadLetterLive          deadLetterLiveness
	deadLetterLends         atomic.Uint64
	deadLetterCopyFallbacks atomic.Uint64
	lendCapacityHolds       atomic.Uint64
	lendCapacityRetries     atomic.Uint64
	deadLetterCopyBytes     atomic.Uint64
	borrowedOrphans         atomic.Uint64
	borrowReleases          atomic.Uint64
	borrowIntegrityFailures atomic.Uint64
	borrowLocalHits         atomic.Uint64

	publishResolutions    atomic.Uint64
	publishResolvedStored atomic.Uint64
	publishUnresolved     atomic.Uint64

	queuedSettlesDropped atomic.Uint64
	lateSettlesIgnored   atomic.Uint64

	consumerClaims atomic.Uint64
	pushPages      atomic.Uint64
}

// endedDelivery remembers a delivery of an ended consumer session until the
// client settles it or its channel goes away.
type endedDelivery struct {
	consumer string
	channel  *protocol.Channel
}

// QueuedSettlementsDropped counts acknowledged deliveries whose queued
// settlement never committed because its consumer session failed or ended
// first. Those messages are redelivered.
func (b *ClusterBroker) QueuedSettlementsDropped() uint64 { return b.queuedSettlesDropped.Load() }

// LateSettlesIgnored counts acknowledgements of deliveries whose consumer
// session had already ended. They are ignored, not channel or connection errors.
func (b *ClusterBroker) LateSettlesIgnored() uint64 { return b.lateSettlesIgnored.Load() }

// ConsumerClaimCommands counts the ClaimMessage, ClaimBatch and AckAndClaim
// commands consumer sessions issued. A push session issues none.
func (b *ClusterBroker) ConsumerClaimCommands() uint64 { return b.consumerClaims.Load() }

// PushPages counts the assignment pages the gateway took from the leader.
func (b *ClusterBroker) PushPages() uint64 { return b.pushPages.Load() }

// A runtime that applies the AckAndClaim command in every storage mode lets a
// session's dispatcher piggyback its queued acknowledgements on the next claim.
type clusterAckClaimCommand interface {
	AppliesAckAndClaim() bool
}

func (b *ClusterBroker) DeadLetterLends() uint64 { return b.deadLetterLends.Load() }
func (b *ClusterBroker) BorrowedOrphans() uint64 { return b.borrowedOrphans.Load() }
func (b *ClusterBroker) BorrowReleases() uint64  { return b.borrowReleases.Load() }

// BorrowLocalHits counts the borrowed bodies resolved from the local replica
// instead of a fenced read of the custodian leader.
func (b *ClusterBroker) BorrowLocalHits() uint64 { return b.borrowLocalHits.Load() }

// DeadLetterCopyFallbacks counts the keyed copies a destination refused as a
// whole command, after which the worker sends untagged copies for a while.
func (b *ClusterBroker) DeadLetterCopyFallbacks() uint64 { return b.deadLetterCopyFallbacks.Load() }

// LendCapacityHolds counts the holds set on a destination shard after its
// replicated borrowed cap refused a kind 26 batch whole.
func (b *ClusterBroker) LendCapacityHolds() uint64 { return b.lendCapacityHolds.Load() }

// LendCapacityRetries counts the lend records refused for capacity that stayed
// pending to go again, in place of a hold and a copy.
func (b *ClusterBroker) LendCapacityRetries() uint64 { return b.lendCapacityRetries.Load() }

// DeadLetterCopyBytes counts the wire bytes of the dead letters this node's
// workers copied, body included, into destination queues. A copy the destination
// refused at apply counts too, since its command was journaled with the body.
func (b *ClusterBroker) DeadLetterCopyBytes() uint64 { return b.deadLetterCopyBytes.Load() }

func NewClusterBroker(cluster ClusterSubmitter) *ClusterBroker {
	support, _ := cluster.(interface{ SupportsJournalBodyCompression() bool })
	small, _ := cluster.(interface{ SupportsJournalSmallBodyCompression() bool })
	return &ClusterBroker{
		cluster: cluster, compressBodies: support != nil && support.SupportsJournalBodyCompression(),
		compressSmallBodies: small != nil && small.SupportsJournalSmallBodyCompression(),
		consumers:           make(map[string]*clusterConsumer),
		gets:                make(map[clusterGetKey]*clusterSession), deliveries: make(map[uint64]clusterDelivery),
	}
}

func (b *ClusterBroker) setMaxQueues(maxQueues int) { b.maxQueues = maxQueues }

func (b *ClusterBroker) publishRecord(header, body []byte) clusterqueue.PublishRecord {
	if b.compressBodies {
		var packed []byte
		version := byte(clusterpayload.PackedEnvelope)
		if b.compressSmallBodies {
			packed, version = clusterpayload.PackSmall(body)
		} else {
			packed = clusterpayload.Pack(body)
		}
		if packed != nil {
			header = bytes.Clone(header)
			header[0] = version
			return clusterqueue.PublishRecord{Prefix: header, Body: packed, Packed: true}
		}
	}
	return clusterqueue.PublishRecord{Prefix: header, Body: body}
}

func (b *ClusterBroker) publishRecordWithTTL(header, body []byte, expiration string, now time.Time) clusterqueue.PublishRecord {
	record := b.publishRecord(header, body)
	record.NowUnixNS = now.UnixNano()
	if expiration != "" {
		if expMS, err := strconv.ParseInt(expiration, 10, 64); err == nil && expMS >= 0 {
			nowMS := now.UnixMilli()
			if expMS > math.MaxInt64-nowMS {
				record.ExpiresAtUnixMS = math.MaxInt64
			} else {
				record.ExpiresAtUnixMS = nowMS + expMS
			}
		}
	}
	return record
}

var _ UnifiedBroker = (*ClusterBroker)(nil)
var _ NonBlockingPublisher = (*ClusterBroker)(nil)

func clusterContext() (context.Context, context.CancelFunc) {
	return context.WithTimeout(context.Background(), clusterRPCDeadline)
}

func (b *ClusterBroker) execute(ctx context.Context, command clusterqueue.QueueCommand, repeatable bool) (clusterqueue.QueueResponse, error) {
	encoded, err := clusterqueue.EncodeCommand(command)
	if err != nil {
		return clusterqueue.QueueResponse{}, err
	}
	return b.executeEncoded(ctx, command.Queue, encoded, repeatable)
}

func (b *ClusterBroker) executeEncoded(ctx context.Context, queue string, encoded []byte, repeatable bool) (clusterqueue.QueueResponse, error) {
	var data []byte
	var err error
	uncertain := false
	if repeatable {
		data, uncertain, err = b.submitReplayTracked(ctx, queue, encoded)
	} else {
		data, err = b.cluster.Submit(ctx, queue, encoded)
	}
	if err != nil {
		return clusterqueue.QueueResponse{}, err
	}
	result, err := clusterqueue.DecodeResponse(data)
	if err == nil && uncertain && result.Err() != nil {
		// An earlier attempt may have committed, so this refusal is the answer to
		// a replay, not proof that the command changed nothing.
		err = errors.Join(result.Err(), cluster.ErrUncertain)
	}
	return result, err
}

func (b *ClusterBroker) submitReplay(ctx context.Context, key string, data []byte) ([]byte, error) {
	reply, _, err := b.submitReplayTracked(ctx, key, data)
	return reply, err
}

// submitReplayTracked is submitReplay that also reports whether an attempt
// before the one that answered failed with an uncertain outcome.
func (b *ClusterBroker) submitReplayTracked(ctx context.Context, key string, data []byte) (reply []byte, uncertain bool, err error) {
	for delay := 15 * time.Millisecond; ; delay = min(2*delay, 250*time.Millisecond) {
		if err := ctx.Err(); err != nil {
			return nil, uncertain, err
		}
		reply, err := b.cluster.Submit(ctx, key, data)
		if err == nil {
			return reply, uncertain, nil
		}
		uncertain = uncertain || errors.Is(err, cluster.ErrUncertain)
		timer := time.NewTimer(delay)
		select {
		case <-timer.C:
		case <-ctx.Done():
			timer.Stop()
			return nil, uncertain, errors.Join(err, ctx.Err())
		}
	}
}

// retryMetadataBusy re-runs a metadata proposal the group refused before it entered
// the log (ErrBusy, e.g. dropped during a leadership transfer), paced like
// submitReplay. Uncertain outcomes are never retried. When ctx ends first the
// last busy error comes back unchanged.
func retryMetadataBusy(ctx context.Context, do func() error) error {
	for delay := 15 * time.Millisecond; ; delay = min(2*delay, 250*time.Millisecond) {
		err := do()
		if err == nil || !errors.Is(err, clusterraft.ErrBusy) || errors.Is(err, cluster.ErrUncertain) {
			return err
		}
		timer := time.NewTimer(delay)
		select {
		case <-timer.C:
		case <-ctx.Done():
			timer.Stop()
			return err
		}
	}
}

func (b *ClusterBroker) queue(ctx context.Context, command clusterqueue.QueueCommand) (clusterqueue.QueueResponse, error) {
	var result clusterqueue.QueueResponse
	err := retryMetadataBusy(ctx, func() (err error) {
		result, err = b.execute(ctx, command, false)
		return err
	})
	if err != nil {
		return result, err
	}
	return result, result.Err()
}

func (b *ClusterBroker) repeatableQueue(ctx context.Context, command clusterqueue.QueueCommand) (clusterqueue.QueueResponse, error) {
	result, err := b.execute(ctx, command, true)
	if err != nil {
		return result, err
	}
	return result, result.Err()
}

func clusterQueueError(name string, err error) error {
	switch {
	case errors.Is(err, clusterqueue.ErrQueueNotFound), errors.Is(err, clusterqueue.ErrQueueIncarnation):
		return broker.QueueNotFoundError(name)
	case errors.Is(err, clusterqueue.ErrQueueMismatch):
		return fmt.Errorf("%w: %q", broker.ErrInequivalentArgs, name)
	case errors.Is(err, clusterqueue.ErrQueueInUse):
		return fmt.Errorf("%w: %q", broker.ErrQueueInUse, name)
	case errors.Is(err, clusterqueue.ErrQueueNotEmpty):
		return fmt.Errorf("%w: %q", broker.ErrQueueNotEmpty, name)
	case errors.Is(err, clusterqueue.ErrResourceLocked):
		return clusterQueueLocked(name)
	case errors.Is(err, clusterqueue.ErrInvalidQueueName):
		return fmt.Errorf("%w: %w", broker.ErrInvalidQueueArgument, err)
	default:
		return err
	}
}

func clusterQueueLocked(name string) error {
	return &broker.SemanticError{
		Msg:       fmt.Sprintf("cannot obtain exclusive access to locked queue '%s' in vhost '/'", name),
		Sentinels: []error{broker.ErrQueueLocked},
	}
}

func clusterQueueLimitReached(limit int) error {
	return &broker.SemanticError{
		Msg:       fmt.Sprintf("queue limit in cluster (%d) is reached", limit),
		Sentinels: []error{broker.ErrQueueLimitReached},
	}
}

func (b *ClusterBroker) describe(ctx context.Context, name string) (clusterqueue.QueueInfo, error) {
	return b.describeAs(ctx, name, "")
}

func (b *ClusterBroker) describeAs(ctx context.Context, name, owner string) (clusterqueue.QueueInfo, error) {
	result, err := b.repeatableQueue(ctx, clusterqueue.QueueCommand{
		Kind:      clusterqueue.DescribeQueue,
		Queue:     name,
		Owner:     owner,
		NowUnixNS: time.Now().UnixNano(),
	})
	return result.Queue, err
}

func clusterCount(n uint64) uint32 { return uint32(min(n, math.MaxUint32)) }

func boundedClusterCount(n uint64, limit int) int {
	if limit <= 0 {
		return 0
	}
	maxCount := uint64(limit) //nolint:gosec // limit is positive and cannot exceed uint64.
	if n >= maxCount {
		return limit
	}
	return int(n) //nolint:gosec // n is bounded by the positive int limit above.
}

func queueFromClusterInfo(info clusterqueue.QueueInfo) (*protocol.Queue, error) {
	spec := info.QueueSpec
	args, err := decodeClusterArguments(spec.Arguments)
	if err != nil {
		return nil, err
	}
	q := protocol.NewQueue(info.Name, spec.Durable, spec.AutoDelete, spec.Exclusive, args)
	q.Ordinal = uint64(info.Incarnation)
	q.MessageCount.Store(info.Ready)
	return q, nil
}

func decodeClusterArguments(data []byte) (map[string]interface{}, error) {
	if len(data) == 0 {
		return nil, nil
	}
	return protocol.DecodeFieldTable(data)
}

func clusterQueueDeclarationMismatch(name string, requested, current clusterqueue.QueueSpec, requestedArgs map[string]interface{}) error {
	for _, property := range []struct {
		name               string
		requested, current bool
	}{
		{clusterFieldDurable, requested.Durable, current.Durable},
		{clusterFieldAutoDelete, requested.AutoDelete, current.AutoDelete},
		{clusterFieldExclusive, requested.Exclusive, current.Exclusive},
	} {
		if property.requested != property.current {
			if property.name == clusterFieldExclusive {
				return clusterQueueLocked(name)
			}
			return &broker.SemanticError{
				Msg: fmt.Sprintf("inequivalent arg '%s' for queue '%s' in vhost '/': received '%t' but current is '%t'",
					property.name, name, property.requested, property.current),
				Sentinels: []error{broker.ErrInequivalentArgs},
			}
		}
	}
	currentArgs, err := decodeClusterArguments(current.Arguments)
	if err == nil {
		keys := make([]string, 0, len(requestedArgs)+len(currentArgs))
		seen := make(map[string]struct{}, len(requestedArgs)+len(currentArgs))
		for key := range requestedArgs {
			seen[key] = struct{}{}
			keys = append(keys, key)
		}
		for key := range currentArgs {
			if _, ok := seen[key]; !ok {
				keys = append(keys, key)
			}
		}
		slices.Sort(keys)
		for _, key := range keys {
			received, receivedOK := requestedArgs[key]
			stored, storedOK := currentArgs[key]
			if receivedOK == storedOK && protocol.FieldTablesEqual(
				map[string]interface{}{key: received}, map[string]interface{}{key: stored}) {
				continue
			}
			return &broker.SemanticError{
				Msg: fmt.Sprintf("inequivalent arg '%s' for queue '%s' in vhost '/': received %s but current is %s",
					key, name, clusterArgumentDescription(received, receivedOK), clusterArgumentDescription(stored, storedOK)),
				Sentinels: []error{broker.ErrInequivalentArgs},
			}
		}
	}
	return &broker.SemanticError{
		Msg:       fmt.Sprintf("inequivalent arg 'arguments' for queue '%s' in vhost '/'", name),
		Sentinels: []error{broker.ErrInequivalentArgs},
	}
}

func clusterArgumentDescription(value interface{}, present bool) string {
	if !present {
		return "none"
	}
	return fmt.Sprintf("the value '%v' of type '%s'", value, clusterArgumentType(value))
}

func clusterArgumentType(value interface{}) string {
	switch value.(type) {
	case int8:
		return "signedbyte"
	case uint8:
		return "byte"
	case int16:
		return "signedshort"
	case int, int32:
		return "signedint"
	case int64:
		return "signedlong"
	case float32:
		return "float"
	case float64:
		return "double"
	case bool:
		return "bool"
	case string:
		return "longstr"
	case []byte:
		return "bytearray"
	case nil:
		return "void"
	default:
		return fmt.Sprintf("%T", value)
	}
}

func clusterQueueArgumentsEquivalent(requested map[string]interface{}, current clusterqueue.QueueSpec) bool {
	currentArgs, err := decodeClusterArguments(current.Arguments)
	return err == nil && protocol.FieldTablesEqual(requested, currentArgs)
}

func (b *ClusterBroker) DeclareQueue(name string, durable, autoDelete, exclusive bool, args map[string]interface{}) (*protocol.Queue, error) {
	queue, _, _, err := b.DeclareQueueWithCounts(name, durable, autoDelete, exclusive, args)
	return queue, err
}

func (b *ClusterBroker) DeclareQueueWithCounts(name string, durable, autoDelete, exclusive bool, args map[string]interface{}) (*protocol.Queue, uint32, uint32, error) {
	return b.DeclareQueueWithOwner(name, durable, autoDelete, exclusive, args, "")
}

func (b *ClusterBroker) DeclareQueueWithOwner(name string, durable, autoDelete, exclusive bool, args map[string]interface{}, owner string) (*protocol.Queue, uint32, uint32, error) {
	if b.maxQueues > 0 {
		b.declareMu.Lock()
		defer b.declareMu.Unlock()
	}
	policy, err := broker.ResolveQueuePolicy(args)
	if err != nil {
		return nil, 0, 0, err
	}
	deadLetter, err := b.clusterDeadLetterPolicy(policy, durable)
	if err != nil {
		return nil, 0, 0, err
	}
	encoded, err := protocol.EncodeCanonicalFieldTable(args)
	if err != nil {
		return nil, 0, 0, fmt.Errorf("%w: %w", broker.ErrInvalidQueueArgument, err)
	}
	spec := clusterqueue.QueueSpec{
		Durable:    durable,
		AutoDelete: autoDelete,
		Exclusive:  exclusive,
		Arguments:  encoded,
		DeadLetter: deadLetter,
	}
	if policy != nil {
		ps := &clusterqueue.QueuePolicySpec{}
		if policy.HasMessageTTL {
			ps.HasMessageTTL = true
			ps.MessageTTLMS = policy.MessageTTL.Milliseconds()
		}
		if policy.HasQueueExpires {
			ps.QueueExpiresMS = policy.QueueExpires.Milliseconds()
		}
		if policy.HasMaxLength {
			ps.HasMaxLength = true
			ps.MaxLength = policy.MaxLength
		}
		if policy.HasMaxLengthBytes {
			ps.HasMaxLengthBytes = true
			ps.MaxLengthBytes = policy.MaxLengthBytes
		}
		if _, ok := args["x-overflow"]; ok || policy.Overflow != broker.OverflowDropHead {
			ps.Overflow = policy.Overflow.String()
		}
		if s, ok := args["x-dead-letter-strategy"].(string); ok {
			ps.DeadLetterStrategy = s
		}
		if !ps.IsZero() {
			spec.Policy = ps
		}
	}
	if b.maxQueues > 0 {
		ctx, cancel := clusterContext()
		_, describeErr := b.describeAs(ctx, name, owner)
		cancel()
		switch {
		case describeErr == nil:
			// Existing queues may always be equivalently redeclared at the limit.
		case errors.Is(describeErr, clusterqueue.ErrQueueNotFound):
			count, countErr := b.clusterQueueCount()
			if countErr != nil {
				return nil, 0, 0, countErr
			}
			if count >= b.maxQueues {
				return nil, 0, 0, clusterQueueLimitReached(b.maxQueues)
			}
		default:
			return nil, 0, 0, clusterQueueError(name, describeErr)
		}
	}
	ctx, cancel := clusterContext()
	defer cancel()
	command := clusterqueue.QueueCommand{
		Kind: clusterqueue.DeclareQueue, Queue: name, Owner: owner, QueueSpec: spec, NowUnixNS: time.Now().UnixNano(),
	}
	reply, err := b.queue(ctx, command)
	if err != nil {
		if errors.Is(err, clusterqueue.ErrQueueMismatch) && reply.Queue.Incarnation != 0 {
			// AMQP integer widths form one equivalence class. If only the wire
			// representation differs, retry against the exact committed argument
			// bytes so the state machine still performs the authoritative check.
			if spec.Durable == reply.Queue.QueueSpec.Durable &&
				spec.AutoDelete == reply.Queue.QueueSpec.AutoDelete &&
				spec.Exclusive == reply.Queue.QueueSpec.Exclusive &&
				clusterQueueArgumentsEquivalent(args, reply.Queue.QueueSpec) {
				command.QueueSpec.Arguments = reply.Queue.QueueSpec.Arguments
				command.QueueSpec.DeadLetter = reply.Queue.QueueSpec.DeadLetter
				command.QueueSpec.Policy = reply.Queue.QueueSpec.Policy
				reply, err = b.queue(ctx, command)
				if err == nil {
					goto declared
				}
			}
			if errors.Is(err, clusterqueue.ErrQueueMismatch) && reply.Queue.Incarnation != 0 {
				return nil, 0, 0, clusterQueueDeclarationMismatch(name, spec, reply.Queue.QueueSpec, args)
			}
			return nil, 0, 0, clusterQueueError(name, err)
		}
		return nil, 0, 0, clusterQueueError(name, err)
	}

declared:
	queue, err := queueFromClusterInfo(reply.Queue)
	if err == nil && exclusive && owner != "" {
		queue.OwnerConnID = owner
		b.recordExclusiveQueue(owner, name, reply.Queue.Incarnation)
	}
	return queue, clusterCount(reply.Queue.Ready), clusterCount(reply.Queue.Consumers), err
}

func (b *ClusterBroker) clusterQueueCount() (int, error) {
	query, ok := b.cluster.(clusterShardReader)
	if !ok {
		return 0, errors.New("cluster queue limit requires shard enumeration")
	}
	ctx, cancel := clusterContext()
	defer cancel()
	command, err := clusterqueue.EncodeCommand(clusterqueue.QueueCommand{Kind: clusterqueue.ListQueues})
	if err != nil {
		return 0, err
	}
	replies, err := query.SubmitEachShard(ctx, command)
	if err != nil {
		return 0, err
	}
	count := 0
	for _, data := range replies {
		reply, decodeErr := clusterqueue.DecodeResponse(data)
		if decodeErr != nil {
			return 0, decodeErr
		}
		if replyErr := reply.Err(); replyErr != nil {
			return 0, replyErr
		}
		count += len(reply.Queues)
	}
	return count, nil
}

func (b *ClusterBroker) recordExclusiveQueue(owner, name string, incarnation clusterqueue.QueueID) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.exclusiveQueues == nil {
		b.exclusiveQueues = make(map[string]map[string]clusterqueue.QueueID)
	}
	owned := b.exclusiveQueues[owner]
	if owned == nil {
		owned = make(map[string]clusterqueue.QueueID)
		b.exclusiveQueues[owner] = owned
	}
	owned[name] = incarnation
}

func (b *ClusterBroker) forgetExclusiveQueue(owner, name string) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if owner != "" {
		if owned := b.exclusiveQueues[owner]; owned != nil {
			delete(owned, name)
			if len(owned) == 0 {
				delete(b.exclusiveQueues, owner)
			}
		}
		return
	}
	for id, owned := range b.exclusiveQueues {
		delete(owned, name)
		if len(owned) == 0 {
			delete(b.exclusiveQueues, id)
		}
	}
}

// GetQueuesOwnedByConnection returns the sorted names of exclusive queues
// declared by connID on this gateway.
func (b *ClusterBroker) GetQueuesOwnedByConnection(connID string) []string {
	b.mu.Lock()
	defer b.mu.Unlock()
	owned := b.exclusiveQueues[connID]
	if len(owned) == 0 {
		return nil
	}
	return slices.Sorted(maps.Keys(owned))
}

// TakeExclusiveQueuesOwnedByConnection atomically removes and returns the
// exclusive queues (name -> incarnation) declared by connID on this gateway.
func (b *ClusterBroker) TakeExclusiveQueuesOwnedByConnection(connID string) map[string]clusterqueue.QueueID {
	b.mu.Lock()
	defer b.mu.Unlock()
	owned := b.exclusiveQueues[connID]
	if len(owned) == 0 {
		return nil
	}
	delete(b.exclusiveQueues, connID)
	return owned
}

// DeleteExclusiveQueueByIncarnation deletes a specific queue incarnation owned
// by owner, returning deleted=false, err=nil if that incarnation is already gone.
func (b *ClusterBroker) DeleteExclusiveQueueByIncarnation(name string, incarnation clusterqueue.QueueID, owner string) (bool, error) {
	ctx, cancel := clusterContext()
	defer cancel()
	_, err := b.queue(ctx, clusterqueue.QueueCommand{
		Kind: clusterqueue.DeleteQueue, Queue: name, Incarnation: incarnation, Owner: owner,
	})
	if errors.Is(err, clusterqueue.ErrQueueNotFound) || errors.Is(err, clusterqueue.ErrQueueIncarnation) {
		return false, nil
	}
	if err != nil {
		return false, clusterQueueError(name, err)
	}
	b.depth.forget(name)
	return true, nil
}

func (b *ClusterBroker) QueueDeclarePassiveWithCounts(name string) (*protocol.Queue, uint32, uint32, error) {
	return b.QueueDeclarePassiveWithOwner(name, "")
}

func (b *ClusterBroker) QueueDeclarePassiveWithOwner(name, owner string) (*protocol.Queue, uint32, uint32, error) {
	if name == "" {
		return nil, 0, 0, broker.QueueNotFoundError(name)
	}
	ctx, cancel := clusterContext()
	defer cancel()
	info, err := b.describeAs(ctx, name, owner)
	if err != nil {
		return nil, 0, 0, clusterQueueError(name, err)
	}
	queue, err := queueFromClusterInfo(info)
	return queue, clusterCount(info.Ready), clusterCount(info.Consumers), err
}

func (b *ClusterBroker) DeleteQueue(name string, ifUnused, ifEmpty bool) (int, error) {
	return b.DeleteQueueWithOwner(name, ifUnused, ifEmpty, "")
}

func (b *ClusterBroker) DeleteQueueWithOwner(name string, ifUnused, ifEmpty bool, owner string) (int, error) {
	ctx, cancel := clusterContext()
	defer cancel()
	info, err := b.describeAs(ctx, name, owner)
	if errors.Is(err, clusterqueue.ErrQueueNotFound) {
		b.forgetExclusiveQueue(owner, name)
		return 0, nil
	}
	if err != nil {
		return 0, clusterQueueError(name, err)
	}
	reply, err := b.queue(ctx, clusterqueue.QueueCommand{
		Kind: clusterqueue.DeleteQueue, Queue: name, Incarnation: info.Incarnation, Owner: owner, IfEmpty: ifEmpty, IfUnused: ifUnused,
	})
	if err == nil {
		b.depth.forget(name)
		b.forgetExclusiveQueue(owner, name)
	}
	return int(clusterCount(reply.Count)), clusterQueueError(name, err)
}

func (b *ClusterBroker) PurgeQueue(name string) (int, error) {
	return b.PurgeQueueWithOwner(name, "")
}

func (b *ClusterBroker) PurgeQueueWithOwner(name, owner string) (int, error) {
	ctx, cancel := clusterContext()
	defer cancel()
	info, err := b.describeAs(ctx, name, owner)
	if err != nil {
		return 0, clusterQueueError(name, err)
	}
	result, err := b.queue(ctx, clusterqueue.QueueCommand{
		Kind: clusterqueue.PurgeQueue, Queue: name, Incarnation: info.Incarnation, Owner: owner,
	})
	return int(clusterCount(result.Count)), clusterQueueError(name, err)
}

// PublishMessage has no connection (tx.commit replay is its connection-less
// caller), so a full shard stops it after connectionlessWaitMax.
func (b *ClusterBroker) PublishMessage(exchange, key string, message *protocol.Message) error {
	return b.publishMessage(exchange, key, message, nil, newCapacityWaiter(nil), nil)
}

func (b *ClusterBroker) publishMessage(exchange, key string, message *protocol.Message, header []byte, wait *capacityWaiter, pub *protocol.PublisherIdentity) error {
	_, err := b.publishMessageDepth(exchange, key, message, header, wait, pub)
	return err
}

// A full shard holds the publish until wait ends it. A non-nil pub makes the
// publish its channel's: each attempt is tagged and an uncertain one is resolved.
// The queue it returns is one whose consumers fell behind: a producer-only
// connection should be gated on it.
func (b *ClusterBroker) publishMessageDepth(exchange, key string, message *protocol.Message, header []byte, wait *capacityWaiter, pub *protocol.PublisherIdentity) (string, error) {
	ctx, cancel := clusterContext()
	defer cancel()
	targets := []clusterTarget{{Queue: key}}
	if exchange != "" {
		var err error
		targets, err = b.route(ctx, exchange, key, message.Headers)
		if err != nil {
			return "", err
		}
	}
	if len(targets) == 0 || (exchange == "" && key == "") {
		if message.Mandatory {
			return "", broker.ErrNoRoute
		}
		return "", nil
	}

	if header == nil {
		var err error
		header, err = encodeClusterMessageHeader(message)
		if err != nil {
			return "", err
		}
	}
	record := b.publishRecordWithTTL(header, message.Body, message.Expiration, time.Now())
	var stale []clusterTarget
	var gated string
	published := 0
	maxLenExceeded := false
	for _, target := range targets {
		result, err := b.publishRecordWaiting(wait, target, record, len(header)+len(message.Body), pub)
		if err == nil {
			err = result.Err()
		}
		switch {
		case errors.Is(err, clusterqueue.ErrQueueNotFound), errors.Is(err, clusterqueue.ErrQueueIncarnation):
			stale = append(stale, target)
		case errors.Is(err, clusterqueue.ErrMaxLength):
			maxLenExceeded = true
		case err != nil:
			return "", err
		default:
			published++
			if gated == "" && b.depth.observePublish(target.Queue, result.Queue, len(header)+len(message.Body), 1) {
				gated = target.Queue
			}
		}
	}
	if exchange != "" && len(stale) > 0 {
		// Remove exact stale incarnations so a concurrent redeclaration is safe.
		pruneCtx, pruneCancel := clusterContext()
		defer pruneCancel()
		_, _ = b.exchange(pruneCtx, exchange, clusterExchangeCommand{Kind: exchangePrune, Prune: stale})
	}
	if maxLenExceeded {
		return gated, broker.ErrMaxLengthExceeded
	}
	if published == 0 && message.Mandatory {
		return "", broker.ErrNoRoute
	}
	return gated, nil
}

// PublishMessageAdmitted is the management HTTP publish. It never waits: a
// full shard fails at once so the caller can answer 503 with Retry-After.
func (b *ClusterBroker) PublishMessageAdmitted(exchange, key string, message *protocol.Message) (protocol.DepthGate, error) {
	return nil, b.publishMessage(exchange, key, message, nil, &capacityWaiter{deadline: time.Now()}, nil)
}

func (b *ClusterBroker) PublishMessageAsyncConfirm(exchange, key string, message *protocol.Message, _ func(error), lease protocol.PublishLeaseToken) (bool, protocol.DepthGate, error) {
	defer lease.BrokerDone()
	// The server confirms synchronously after a successful committed proposal.
	queue, err := b.publishMessageDepth(exchange, key, message, nil, newCapacityWaiter(nil), nil)
	if queue != "" {
		return false, b.depth.newGate(queue, b.describe), err
	}
	return false, nil, err
}

func (b *ClusterBroker) GetQueues() map[string]*protocol.Queue {
	result := make(map[string]*protocol.Queue)
	query, ok := b.cluster.(clusterShardReader)
	if !ok {
		return result
	}
	ctx, cancel := clusterContext()
	defer cancel()
	command, _ := clusterqueue.EncodeCommand(clusterqueue.QueueCommand{Kind: clusterqueue.ListQueues})
	replies, err := query.SubmitEachShard(ctx, command)
	if err != nil {
		return result
	}
	for _, data := range replies {
		reply, err := clusterqueue.DecodeResponse(data)
		if err != nil || reply.Err() != nil {
			continue
		}
		for _, info := range reply.Queues {
			q, err := queueFromClusterInfo(info)
			if err == nil {
				result[q.Name] = q
			}
		}
	}
	return result
}

// QueueReadyCount reports a queue's READY depth (messages available for
// delivery, excluding delivered-but-unacked). Unknown queues or RPC failures
// report 0.
func (b *ClusterBroker) QueueReadyCount(name string) uint32 {
	if b == nil || b.cluster == nil || name == "" {
		return 0
	}
	ctx, cancel := clusterContext()
	defer cancel()
	info, err := b.describe(ctx, name)
	if err != nil {
		return 0
	}
	return clusterCount(info.Ready)
}

// QueueMessageCounts reports a queue's ready/unacked/total depth from the
// replicated queue state machine. Unknown queues or RPC failures report
// Known: false.
func (b *ClusterBroker) QueueMessageCounts(name string) broker.QueueMessageCounts {
	if b == nil || b.cluster == nil || name == "" {
		return broker.QueueMessageCounts{}
	}
	ctx, cancel := clusterContext()
	defer cancel()
	info, err := b.describe(ctx, name)
	if err != nil {
		return broker.QueueMessageCounts{}
	}
	ready := int64(min(info.Ready, math.MaxInt64))
	unacked := int64(min(info.Unacknowledged, math.MaxInt64))
	total := int64(math.MaxInt64)
	if unacked <= math.MaxInt64-ready {
		total = ready + unacked
	}
	return broker.QueueMessageCounts{
		Ready:   ready,
		Unacked: unacked,
		Total:   total,
		Known:   true,
	}
}

// ConsumerViews returns one management view per live consumer on this gateway.
func (b *ClusterBroker) ConsumerViews() []broker.ConsumerView {
	if b == nil {
		return nil
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if len(b.consumers) == 0 {
		return nil
	}
	unackedByConsumer := make(map[string]int64)
	for _, d := range b.deliveries {
		unackedByConsumer[d.Consumer]++
	}
	views := make([]broker.ConsumerView, 0, len(b.consumers))
	for id, entry := range b.consumers {
		if entry == nil || entry.protocol == nil {
			continue
		}
		c := entry.protocol
		v := broker.ConsumerView{
			ID:            id,
			Tag:           c.Tag,
			Queue:         c.Queue,
			NoAck:         c.NoAck,
			Exclusive:     c.Exclusive,
			Args:          c.Args,
			PrefetchCount: c.PrefetchCount,
		}
		if c.Channel != nil {
			v.HasChannel = true
			v.ChannelID = c.Channel.ID
			if c.Channel.Connection != nil {
				v.ConnectionID = c.Channel.Connection.ID
			}
		}
		switch {
		case c.NoAck:
			v.Unacked = 0
			v.AckKnown = true
		case c.PrefetchCount > 0:
			v.Unacked = unackedByConsumer[id]
			v.AckKnown = true
		default:
			// Manual-ack, prefetch-count 0 ("unlimited"): keep Unacked unknown
			// (rendered as null) when prefetch is unlimited.
			v.Unacked = 0
			v.AckKnown = false
		}
		views = append(views, v)
	}
	return views
}
