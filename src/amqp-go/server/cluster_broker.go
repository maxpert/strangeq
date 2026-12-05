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
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"go.uber.org/zap"

	"github.com/maxpert/amqp-go/broker"
	"github.com/maxpert/amqp-go/internal/cluster"
	"github.com/maxpert/amqp-go/internal/clusterpayload"
	"github.com/maxpert/amqp-go/internal/clusterqueue"
	"github.com/maxpert/amqp-go/internal/clusterraft"
	"github.com/maxpert/amqp-go/internal/stagetrace"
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
	clusterDeliveryCredit = clusterqueue.MaxConsumerCredit
)

type ClusterSubmitter interface {
	Submit(context.Context, string, []byte) ([]byte, error)
}

type clusterShardReader interface {
	SubmitEachShard(context.Context, []byte) ([][]byte, error)
}

// clusterEachShardQuerier reads every shard behind its leader's quorum fence,
// appending nothing to any log.
type clusterEachShardQuerier interface {
	QueryEachShard(context.Context, []byte) ([][]byte, error)
}

// clusterLocalQueues lists queues from the node's own replicas.
type clusterLocalQueues interface {
	LocalQueueNames(context.Context) ([]string, error)
}

// ClusterBroker adapts AMQP to the replicated work-queue state machine.
type ClusterBroker struct {
	cluster             ClusterSubmitter
	exchangeViews       *ExchangeProjection // nil: every publish takes the fenced exchange read
	exchangeReplicas    exchangeReplicas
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
	stopped             map[*protocol.Channel][]*clusterSession    // sessions of cancelled manual-ack consumers, by the channel that still holds their deliveries
	nextTag             atomic.Uint64
	opens               queueLocks
	cancelConsumers     func([]string)
	capacity            clusterCapacityGate
	depth               clusterDepthTracker
	deadLetterRefMoves  atomic.Uint64
	// permitTransientNonexclQueues is deprecated_features.permit.transient_nonexcl_queues.
	permitTransientNonexclQueues bool
	// windowBytes is the wire bytes of every connection's issued, unsettled
	// publish window batches.
	windowBytes atomic.Int64
	// publishHoldMax bounds how long a partial burst waits behind its
	// connection's batches in flight (clusterPublishHoldMax).
	publishHoldMax time.Duration

	deadLetterLive          deadLetterLiveness
	deadLetterReads         deadLetterExchangeReads
	deadLetterBodies        deadLetterBodyReads
	deadLetterLends         atomic.Uint64
	deadLetterDrops         atomic.Uint64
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
	publishHeldRetries    atomic.Uint64

	queuedSettlesDropped atomic.Uint64
	lateSettlesIgnored   atomic.Uint64

	// stageTraces finds a sampled delivery's stage trace by its delivery tag,
	// from the offer until its ack is queued for the session.
	stageTraces stagetrace.Table

	consumerClaims atomic.Uint64
	pushPages      atomic.Uint64

	// settleAttemptBound, when set, replaces clusterRPCDeadline as attemptBound (ns).
	settleAttemptBound atomic.Int64
	pursuits           pursuits
	// rpc bounds the publish path's cluster calls without a context per call.
	rpc rpcDeadline
	log *zap.Logger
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

// clusterGateway names the gateway process a session belongs to, so the
// queue can release it when that process is proven dead.
type clusterGateway interface {
	Gateway() (node, boot uint64)
}

// A runtime that applies the AckAndClaim command in every storage mode lets a
// session's dispatcher piggyback its queued acknowledgements on the next claim.
type clusterAckClaimCommand interface {
	AppliesAckAndClaim() bool
}

func (b *ClusterBroker) DeadLetterLends() uint64 { return b.deadLetterLends.Load() }

// DeadLetterDrops counts the at-most-once dead letters this node's worker had
// dropped: by a full classic destination, or for want of a route. Each is
// counted once its commit applied, when nothing can deliver it any more.
func (b *ClusterBroker) DeadLetterDrops() uint64 { return b.deadLetterDrops.Load() }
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
	b := &ClusterBroker{
		cluster: cluster, compressBodies: support != nil && support.SupportsJournalBodyCompression(),
		compressSmallBodies: small != nil && small.SupportsJournalSmallBodyCompression(),
		consumers:           make(map[string]*clusterConsumer),
		gets:                make(map[clusterGetKey]*clusterSession), deliveries: make(map[uint64]clusterDelivery),
		publishHoldMax: clusterPublishHoldMax,
	}
	b.useExchangeProjection()
	return b
}

func (b *ClusterBroker) setMaxQueues(maxQueues int) { b.maxQueues = maxQueues }

func (b *ClusterBroker) setPermitTransientNonexclQueues(permit bool) {
	b.permitTransientNonexclQueues = permit
}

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

func (b *ClusterBroker) publishRecordWithTTL(header, body []byte, message *protocol.Message, now time.Time) clusterqueue.PublishRecord {
	record := b.publishRecord(header, body)
	record.NowUnixNS = now.UnixNano()
	if expMS, ok := message.ExpirationMillis(); ok {
		nowMS := now.UnixMilli()
		if expMS > math.MaxInt64-nowMS {
			record.ExpiresAtUnixMS = math.MaxInt64
		} else {
			record.ExpiresAtUnixMS = nowMS + expMS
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
	if repeatable {
		return b.executeReplay(ctx, nil, command)
	}
	encoded, err := clusterqueue.EncodeCommand(command)
	if err != nil {
		return clusterqueue.QueueResponse{}, err
	}
	return b.executeEncoded(ctx, command.Queue, encoded)
}

// executeReplay runs a command that is safe to replay, retrying until it is
// answered, ctx ends, or, for a busy refusal, life ends (see
// submitReplayTracked).
func (b *ClusterBroker) executeReplay(ctx, life context.Context, command clusterqueue.QueueCommand) (clusterqueue.QueueResponse, error) {
	encoded, err := clusterqueue.EncodeCommand(command)
	if err != nil {
		return clusterqueue.QueueResponse{}, err
	}
	data, uncertain, err := b.submitReplayTracked(ctx, life, command.Queue, encoded)
	return decodeReplay(data, uncertain, err)
}

func (b *ClusterBroker) executeEncoded(ctx context.Context, queue string, encoded []byte) (clusterqueue.QueueResponse, error) {
	data, err := b.cluster.Submit(ctx, queue, encoded)
	if err != nil {
		return clusterqueue.QueueResponse{}, err
	}
	return clusterqueue.DecodeResponse(data)
}

func decodeReplay(data []byte, uncertain bool, err error) (clusterqueue.QueueResponse, error) {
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
	reply, _, err := b.submitReplayTracked(ctx, nil, key, data)
	return reply, err
}

// submitReplayTracked submits data until it is answered, retrying any
// failure until ctx ends, and reports whether an attempt before the one that
// answered failed with an uncertain outcome.
//
// A busy refusal (journal quota pressure, a full queue, a stalled writer)
// came before the log, so nothing was committed. An attempt left unanswered
// (ErrUncertain) is a commit still running behind the log's backlog, or one
// that landed; the command is replay-safe, so a replay of one that landed is
// answered without changing anything (Machine.open answers a session ID it
// already holds for the same owner and settings). With a non-nil life the
// command stays queued past ctx's deadline while its last attempt was refused
// busy or left unanswered, and gives up only when life ends: a session's open
// and its lease renewals must not fail because the leader is under pressure or
// its commits are slow, as RabbitMQ keeps consumers moving under a disk alarm
// and never fails basic.consume on a slow commit. Any other failure still ends
// the retries when ctx does. Commands inside a session are replayed by its
// pursuer instead (clusterSession.replay).
func (b *ClusterBroker) submitReplayTracked(ctx, life context.Context, key string, data []byte) (reply []byte, uncertain bool, err error) {
	reply, uncertain, err = b.replayWithin(ctx, key, data, false, nil)
	for err != nil && life != nil && life.Err() == nil && slowNotRefused(err) {
		// The deadline bounds a refused command, not a slow one.
		reply, uncertain, err = b.replayFor(life, key, data, uncertain, err)
	}
	return reply, uncertain, err
}

func (b *ClusterBroker) replayFor(life context.Context, key string, data []byte, uncertain bool, last error) ([]byte, bool, error) {
	ctx, cancel := context.WithTimeout(life, clusterRPCDeadline)
	defer cancel()
	return b.replayWithin(ctx, key, data, uncertain, last)
}

// replayWithin submits data until it is answered or ctx ends. The error after
// ctx ends carries the last attempt's, or last, the refusal an earlier round
// met, when ctx ended before any attempt (a close cutting retries short).
func (b *ClusterBroker) replayWithin(ctx context.Context, key string, data []byte, uncertain bool, last error) ([]byte, bool, error) {
	for delay := 15 * time.Millisecond; ; delay = min(2*delay, 250*time.Millisecond) {
		if err := ctx.Err(); err != nil {
			return nil, uncertain, errors.Join(last, err)
		}
		reply, err := b.cluster.Submit(ctx, key, data)
		if err == nil {
			return reply, uncertain, nil
		}
		last = err
		uncertain = uncertain || errors.Is(err, cluster.ErrUncertain)
		if errors.Is(err, cluster.ErrClosed) {
			return nil, uncertain, err
		}
		timer := time.NewTimer(delay)
		select {
		case <-timer.C:
		case <-ctx.Done():
			timer.Stop()
			return nil, uncertain, errors.Join(err, ctx.Err())
		}
	}
}

// slowNotRefused reports whether ctx's deadline ended the replays while the
// last attempt was refused busy before the log or left unanswered: the leader
// is slow or under pressure, and nothing refused the command.
func slowNotRefused(err error) bool {
	return errors.Is(err, context.DeadlineExceeded) && (isBusy(err) || errors.Is(err, cluster.ErrUncertain))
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

// repeatableQueue runs a replayable command and returns its outcome's error.
// A non-nil life keeps busy or slow commands queued past ctx (submitReplayTracked).
func (b *ClusterBroker) repeatableQueue(ctx, life context.Context, command clusterqueue.QueueCommand) (clusterqueue.QueueResponse, error) {
	result, err := b.executeReplay(ctx, life, command)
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
		return broker.QueueInUseError(name)
	case errors.Is(err, clusterqueue.ErrQueueNotEmpty):
		return broker.QueueNotEmptyError(name)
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

// errQueueInExclusiveUse marks a consume refused because it conflicts with an
// exclusive consumer: RabbitMQ's 403 (rabbit_classic_queue consume/3 maps
// exclusive_consume_unavailable to access_refused "~ts in exclusive use").
var errQueueInExclusiveUse = errors.New("queue in exclusive use")

func clusterQueueInExclusiveUse(name string) error {
	return &broker.SemanticError{
		Msg:       fmt.Sprintf("queue '%s' in vhost '/' in exclusive use", name),
		Sentinels: []error{errQueueInExclusiveUse},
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
	result, err := b.repeatableQueue(ctx, nil, clusterqueue.QueueCommand{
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
		currentArgs = withDefaultQueueType(currentArgs)
		if key, differs := inequivalentQueueArgument(requestedArgs, currentArgs); differs {
			received, receivedOK := requestedArgs[key]
			stored, storedOK := currentArgs[key]
			// rabbit_misc.erl assert_args_equivalence1/4 prints a value present on
			// both sides bare, and a one-sided one with its type (val/1).
			describe := clusterArgumentDescription
			if receivedOK && storedOK {
				describe = func(value interface{}, _ bool) string { return "'" + erlangValue(value) + "'" }
			}
			return &broker.SemanticError{
				Msg: fmt.Sprintf("inequivalent arg '%s' for queue '%s' in vhost '/': received %s but current is %s",
					key, name, describe(received, receivedOK), describe(stored, storedOK)),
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
	return fmt.Sprintf("the value '%s' of type '%s'", erlangValue(value), clusterArgumentType(value))
}

// erlangValue prints an argument value as RabbitMQ does: a binary as text,
// anything else as ~tp prints the decoded AMQP value.
func erlangValue(value interface{}) string {
	switch v := value.(type) {
	case string:
		return v
	case []byte:
		return string(v)
	case float32:
		return erlangFloat(float64(v))
	case float64:
		return erlangFloat(v)
	case time.Time:
		return strconv.FormatInt(v.Unix(), 10)
	case protocol.Decimal:
		return fmt.Sprintf("{%d,%d}", v.Scale, v.Value)
	case nil:
		return "undefined"
	default:
		return fmt.Sprint(v)
	}
}

// erlangFloat prints f as Erlang's ~p does (io_lib_format fwrite_g/1): the
// shortest round-trip digits, in plain or exponent form, whichever is shorter,
// with plain on a tie; both forms keep a digit after the point ("100.0",
// "1.0e3").
func erlangFloat(f float64) string {
	plain := strconv.FormatFloat(f, 'f', -1, 64)
	if !strings.Contains(plain, ".") {
		plain += ".0"
	}
	exp := strconv.FormatFloat(f, 'e', -1, 64) // e.g. 1e+03, 1.5e-04
	mantissa, power, _ := strings.Cut(exp, "e")
	if !strings.Contains(mantissa, ".") {
		mantissa += ".0"
	}
	n, _ := strconv.Atoi(power)
	exp = mantissa + "e" + strconv.Itoa(n)
	if len(exp) < len(plain) {
		return exp
	}
	return plain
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
	if err != nil {
		return false
	}
	_, differs := inequivalentQueueArgument(requested, withDefaultQueueType(currentArgs))
	return !differs
}

// queueTypeArguments are each queue type's queue_arguments in RabbitMQ 4.4,
// in RabbitMQ's order (capabilities/0 of rabbit_classic_queue,
// rabbit_quorum_queue and rabbit_stream_queue). They are the arguments that
// take part in redeclare equivalence (rabbit_amqqueue.erl
// assert_args_equivalence/2), and a new queue of one type is refused an
// argument only another type defines (check_declare_arguments/3).
var queueTypeArguments = map[string][]string{
	"classic": {
		"x-expires", "x-message-ttl", "x-dead-letter-exchange", "x-dead-letter-routing-key",
		"x-max-length", "x-max-length-bytes", "x-max-priority", "x-overflow", "x-queue-mode",
		"x-queue-version", "x-single-active-consumer", "x-queue-type", "x-queue-master-locator",
		"x-queue-leader-locator",
	},
	"quorum": {
		"x-dead-letter-exchange", "x-dead-letter-routing-key", "x-dead-letter-strategy", "x-expires",
		"x-max-length", "x-max-length-bytes", "x-max-in-memory-length", "x-max-in-memory-bytes",
		"x-overflow", "x-single-active-consumer", "x-queue-type", "x-quorum-initial-group-size",
		"x-member-placement-tag", "x-delivery-limit", "x-message-ttl", "x-queue-leader-locator",
		"x-consumer-disconnected-timeout", "x-consumer-timeout", "x-delayed-retry-type",
		"x-delayed-retry-min", "x-delayed-retry-max",
	},
	"stream": {
		"x-max-length-bytes", "x-queue-type", "x-max-age", "x-stream-max-segment-size-bytes",
		"x-stream-filter-size-bytes", "x-stream-initial-offset", "x-initial-cluster-size",
		"x-queue-leader-locator",
	},
}

// queueTypeOf is the queue type an argument table names: an absent or empty
// x-queue-type is the default, classic (rabbit_amqqueue.erl
// maybe_inject_default_queue_type_shortcut_into_args/2). A type StrangeQ does
// not implement is "" (queueTypeError refuses it on a new queue) and keeps the
// classic equivalence list. That includes stream: until streams exist, a
// stream declare is refused rather than served as a classic work queue.
func queueTypeOf(args map[string]interface{}) string {
	value, ok := args["x-queue-type"]
	if !ok {
		return "classic"
	}
	switch name, _ := value.(string); name {
	case "", "undefined", "classic":
		return "classic"
	case "quorum":
		return name
	}
	return ""
}

// withDefaultQueueType returns args with x-queue-type set to the default,
// classic, when absent: RabbitMQ adds it to every declare before the
// equivalence check and stores it with the queue (rabbit_amqqueue.erl
// augment_declare_args/5). A present value, even "", is kept.
func withDefaultQueueType(args map[string]interface{}) map[string]interface{} {
	if _, ok := args["x-queue-type"]; ok {
		return args
	}
	augmented := make(map[string]interface{}, len(args)+1)
	maps.Copy(augmented, args)
	augmented["x-queue-type"] = "classic"
	return augmented
}

// queueTypeError refuses an x-queue-type RabbitMQ does not register, as
// rabbit_amqqueue.erl check_queue_type/2 does for a new queue: 406 "invalid
// arg 'x-queue-type' for queue ...: " with the reason printed by ~p.
func queueTypeError(name string, args map[string]interface{}) error {
	value, ok := args["x-queue-type"]
	if !ok {
		return nil
	}
	var reason string
	if typeName, isString := value.(string); isString {
		if queueTypeOf(args) != "" {
			return nil
		}
		reason = strconv.Quote("unsupported queue type '" + typeName + "'")
	} else {
		reason = "{unacceptable_type," + clusterArgumentType(value) + "}"
	}
	return &broker.SemanticError{
		Msg:       fmt.Sprintf("invalid arg 'x-queue-type' for queue '%s' in vhost '%s': %s", name, broker.DefaultVHost, reason),
		Sentinels: []error{broker.ErrInvalidQueueArgument},
	}
}

// quorumQueuePropertyError refuses the flags a quorum queue does not take, in
// the order rabbit_quorum_queue.erl declare/2 checks them: auto-delete,
// exclusive, then non-durable (rabbit_queue_type_util.erl).
func quorumQueuePropertyError(name string, spec clusterqueue.QueueSpec) error {
	var property string
	switch {
	case spec.AutoDelete:
		property = "auto-delete"
	case spec.Exclusive:
		property = "exclusive-owner"
	case !spec.Durable:
		property = "non-durable"
	default:
		return nil
	}
	return &broker.SemanticError{
		Msg:       fmt.Sprintf("invalid property '%s' for queue '%s' in vhost '%s'", property, name, broker.DefaultVHost),
		Sentinels: []error{broker.ErrInvalidQueueProperty},
	}
}

// serverNamedQueueTypeError refuses a server-named declare whose x-queue-type
// cannot be server-named: RabbitMQ looks the type up first, so an unknown one
// is "unknown queue type", and a quorum queue is never server-named
// (rabbit_channel.erl queue.declare, rabbit_amqqueue.erl
// is_server_named_allowed/1, rabbit_queue_type.erl discover/1).
func serverNamedQueueTypeError(args map[string]interface{}) error {
	typeName, ok := args["x-queue-type"].(string)
	if !ok {
		return nil
	}
	var msg string
	switch queueTypeOf(args) {
	case "quorum":
		msg = "Cannot declare a server-named queue for type rabbit_quorum_queue"
	case "":
		msg = "unknown queue type '" + typeName + "'"
	default:
		return nil
	}
	return &broker.SemanticError{Msg: msg, Sentinels: []error{broker.ErrInvalidQueueArgument}}
}

// newQueueArgumentsError checks the arguments of a queue a declare creates, in
// the order rabbit_amqqueue.erl check_declare_arguments/3 does: x-queue-type,
// then the values of the queue type's own arguments, then, in order (sorted
// when order is nil), the first argument only another queue type defines
// (check_arguments_key/4). It returns the policy the type's own
// arguments resolve to.
func newQueueArgumentsError(name string, args map[string]interface{}, order []string) (*broker.QueuePolicy, error) {
	if err := queueTypeError(name, args); err != nil {
		return nil, err
	}
	queueType := queueTypeOf(args)
	own := maps.Clone(args)
	maps.DeleteFunc(own, func(k string, _ interface{}) bool { return !slices.Contains(queueTypeArguments[queueType], k) })
	policy, err := broker.ResolveQueuePolicy(own)
	if err != nil {
		return nil, err
	}
	if order == nil {
		order = slices.Sorted(maps.Keys(args))
	}
	for _, key := range order {
		if _, present := args[key]; !present || slices.Contains(queueTypeArguments[queueType], key) {
			continue
		}
		for _, other := range []string{"classic", "quorum", "stream"} {
			if slices.Contains(queueTypeArguments[other], key) {
				return nil, &broker.SemanticError{
					Msg: fmt.Sprintf("invalid arg '%s' for queue '%s' in vhost '%s' of queue type rabbit_%s_queue",
						key, name, broker.DefaultVHost, queueType),
					Sentinels: []error{broker.ErrInvalidQueueArgument},
				}
			}
		}
	}
	return policy, nil
}

// inequivalentQueueArgument returns the first argument of the stored queue's
// type whose requested and stored values differ. Values compare as Erlang
// terms do (rabbit_misc assert_args_equivalence1/4): integer widths, binary
// and long strings, and timestamps and integers are equal when their values
// are; a float never equals an integer. Both tables carry x-queue-type
// (withDefaultQueueType), so a queue stored without one compares as classic.
func inequivalentQueueArgument(requested, stored map[string]interface{}) (string, bool) {
	keys := queueTypeArguments[queueTypeOf(stored)]
	if keys == nil {
		keys = queueTypeArguments["classic"]
	}
	for _, key := range keys {
		received, receivedOK := requested[key]
		current, currentOK := stored[key]
		if receivedOK && currentOK {
			if protocol.FieldTablesEqual(map[string]interface{}{key: received}, map[string]interface{}{key: current}) {
				continue
			}
			return key, true
		}
		if receivedOK != currentOK {
			return key, true
		}
	}
	return "", false
}

func (b *ClusterBroker) DeclareQueue(name string, durable, autoDelete, exclusive bool, args map[string]interface{}) (*protocol.Queue, error) {
	queue, _, _, err := b.DeclareQueueWithCounts(name, durable, autoDelete, exclusive, args)
	return queue, err
}

func (b *ClusterBroker) DeclareQueueWithCounts(name string, durable, autoDelete, exclusive bool, args map[string]interface{}) (*protocol.Queue, uint32, uint32, error) {
	return b.DeclareQueueWithOwner(name, durable, autoDelete, exclusive, args, "")
}

func (b *ClusterBroker) DeclareQueueWithOwner(name string, durable, autoDelete, exclusive bool, args map[string]interface{}, owner string) (*protocol.Queue, uint32, uint32, error) {
	return b.declareQueue(name, durable, autoDelete, exclusive, args, nil, owner)
}

// declareQueue declares a queue as RabbitMQ's queue.declare does
// (rabbit_channel.erl): the arguments get the default x-queue-type
// (augment_declare_args/5); an existing queue is checked for equivalence only;
// a queue the declare creates has its arguments checked
// (check_declare_arguments/3), then the transient_nonexcl_queues refusal and
// the queue limit apply. argOrder is the arguments' wire order, nil when the
// caller has none.
//
// The redeclare of an existing queue is fenced to the incarnation it was
// checked against, so a queue deleted or replaced in between is looked up
// again rather than created without the creation checks.
func (b *ClusterBroker) declareQueue(name string, durable, autoDelete, exclusive bool, args map[string]interface{}, argOrder []string, owner string) (*protocol.Queue, uint32, uint32, error) {
	if b.maxQueues > 0 {
		b.declareMu.Lock()
		defer b.declareMu.Unlock()
	}
	// Injecting the default type leaves RabbitMQ's argument table sorted, so a
	// request without x-queue-type has its other-type argument refused in
	// sorted order, and one with it in wire order (live pf3 A20/A21, B02-B07).
	if _, typed := args["x-queue-type"]; !typed {
		argOrder = nil
	}
	args = withDefaultQueueType(args)
	requested := clusterqueue.QueueSpec{Durable: durable, AutoDelete: autoDelete, Exclusive: exclusive}
	const lookups = 3
	for range lookups {
		ctx, cancel := clusterContext()
		current, err := b.describeAs(ctx, name, owner)
		cancel()
		var reply clusterqueue.QueueResponse
		switch {
		case err == nil:
			if !sameQueueFlags(requested, current.QueueSpec) || !clusterQueueArgumentsEquivalent(args, current.QueueSpec) {
				return nil, 0, 0, clusterQueueDeclarationMismatch(name, requested, current.QueueSpec, args)
			}
			reply, err = b.submitDeclare(name, owner, current.Incarnation, current.QueueSpec)
		case errors.Is(err, clusterqueue.ErrQueueNotFound):
			var spec clusterqueue.QueueSpec
			if spec, err = b.newQueueSpec(name, requested, args, argOrder); err != nil {
				return nil, 0, 0, err
			}
			reply, err = b.submitDeclare(name, owner, 0, spec)
		default:
			return nil, 0, 0, clusterQueueError(name, err)
		}
		switch {
		case err == nil:
			queue, err := queueFromClusterInfo(reply.Queue)
			if err == nil && exclusive && owner != "" {
				queue.OwnerConnID = owner
				b.recordExclusiveQueue(owner, name, reply.Queue.Incarnation)
			}
			return queue, clusterCount(reply.Queue.Ready), clusterCount(reply.Queue.Consumers), err
		case errors.Is(err, clusterqueue.ErrQueueNotFound), errors.Is(err, clusterqueue.ErrQueueIncarnation),
			errors.Is(err, clusterqueue.ErrQueueMismatch):
			// Deleted, replaced or created concurrently: look again.
		default:
			return nil, 0, 0, clusterQueueError(name, err)
		}
	}
	return nil, 0, 0, clusterQueueError(name, fmt.Errorf("queue changed during %d declare attempts", lookups))
}

// sameQueueFlags reports whether a redeclare's durable, auto-delete and
// exclusive flags match the stored queue's.
func sameQueueFlags(requested, current clusterqueue.QueueSpec) bool {
	return requested.Durable == current.Durable && requested.AutoDelete == current.AutoDelete &&
		requested.Exclusive == current.Exclusive
}

// newQueueSpec runs the checks RabbitMQ applies only when a declare creates a
// queue, in its order, and builds the queue's spec.
func (b *ClusterBroker) newQueueSpec(name string, spec clusterqueue.QueueSpec, args map[string]interface{}, argOrder []string) (clusterqueue.QueueSpec, error) {
	policy, err := newQueueArgumentsError(name, args, argOrder)
	if err != nil {
		return spec, err
	}
	if !spec.Durable && !spec.Exclusive && !b.permitTransientNonexclQueues {
		return spec, broker.ErrTransientNonexclQueuesDenied
	}
	if b.maxQueues > 0 {
		count, err := b.clusterQueueCount()
		if err != nil {
			return spec, err
		}
		if count >= b.maxQueues {
			return spec, clusterQueueLimitReached(b.maxQueues)
		}
	}
	if queueTypeOf(args) == "quorum" {
		if err := quorumQueuePropertyError(name, spec); err != nil {
			return spec, err
		}
	}
	if spec.DeadLetter, err = b.clusterDeadLetterPolicy(policy, spec.Durable); err != nil {
		return spec, err
	}
	if spec.Arguments, err = protocol.EncodeCanonicalFieldTable(args); err != nil {
		return spec, fmt.Errorf("%w: %w", broker.ErrInvalidQueueArgument, err)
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
	if warning := deadLetterStrategyWarning(name, policy, args); warning != "" && b.log != nil {
		b.log.Warn(warning, zap.String("queue", name), zap.String("vhost", broker.DefaultVHost))
	}
	return spec, nil
}

// deadLetterStrategyWarning is the WARNING RabbitMQ logs for a quorum queue
// whose x-dead-letter-strategy does not take effect (rabbit_quorum_queue.erl
// dlh/5): with no dead-letter exchange dead-lettering is off, and at-least-once
// without reject-publish falls back to at-most-once. Only a quorum queue takes
// the argument at all, so it is "" for every other queue.
func deadLetterStrategyWarning(name string, policy *broker.QueuePolicy, args map[string]interface{}) string {
	strategy, ok := args["x-dead-letter-strategy"].(string)
	if !ok || policy == nil {
		return ""
	}
	switch {
	case !policy.HasDeadLetterExchange:
		return fmt.Sprintf("Disabling dead-lettering for queue '%s' in vhost '%s' despite configured dead-letter-strategy '%s' "+
			"because dead-letter-exchange is not configured.", name, broker.DefaultVHost, strategy)
	case strategy == "at-least-once" && !policy.ReliableDeadLetter:
		return fmt.Sprintf("Falling back to dead-letter-strategy at-most-once for queue '%s' in vhost '%s' "+
			"because configured dead-letter-strategy at-least-once is incompatible with "+
			"effective overflow strategy drop-head. To enable dead-letter-strategy "+
			"at-least-once, set overflow strategy to reject-publish.", name, broker.DefaultVHost)
	}
	return ""
}

// submitDeclare commits a DeclareQueue. A non-zero incarnation redeclares
// exactly that queue: the machine refuses it if the queue is gone or replaced.
func (b *ClusterBroker) submitDeclare(name, owner string, incarnation clusterqueue.QueueID, spec clusterqueue.QueueSpec) (clusterqueue.QueueResponse, error) {
	ctx, cancel := clusterContext()
	defer cancel()
	return b.queue(ctx, clusterqueue.QueueCommand{
		Kind: clusterqueue.DeclareQueue, Queue: name, Owner: owner, Incarnation: incarnation,
		QueueSpec: spec, NowUnixNS: time.Now().UnixNano(),
	})
}

func (b *ClusterBroker) clusterQueueCount() (int, error) {
	query, ok := b.cluster.(clusterEachShardQuerier)
	if !ok {
		return 0, errors.New("cluster queue limit requires shard enumeration")
	}
	ctx, cancel := clusterContext()
	defer cancel()
	command, err := clusterqueue.EncodeCommand(clusterqueue.QueueCommand{Kind: clusterqueue.ListQueues})
	if err != nil {
		return 0, err
	}
	replies, err := query.QueryEachShard(ctx, command)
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
	ctx := b.rpc.context()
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
	record := b.publishRecordWithTTL(header, message.Body, message, time.Now())
	var stale []clusterTarget
	var gated string
	published := 0
	// failure is the first target's failure, in route order. The other
	// targets still store the message, as the fanout path does.
	var failure error
	for _, target := range targets {
		result, err := b.publishRecordWaiting(wait, target, record, len(header)+len(message.Body), pub)
		if err == nil {
			err = result.Err()
		}
		switch {
		case errors.Is(err, clusterqueue.ErrQueueNotFound), errors.Is(err, clusterqueue.ErrQueueIncarnation):
			stale = append(stale, target)
		case errors.Is(err, errCapacityWaitAborted):
			return "", err
		case errors.Is(err, clusterqueue.ErrMaxLength):
			if failure == nil {
				failure = broker.ErrMaxLengthExceeded
			}
		case err != nil:
			if failure == nil {
				failure = targetFailure(target.Queue, err)
			}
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
	if failure != nil {
		return gated, failure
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

// GetQueues lists the queues behind each shard leader's quorum fence. It is a
// read: it appends nothing to any shard's log.
func (b *ClusterBroker) GetQueues() map[string]*protocol.Queue {
	result := make(map[string]*protocol.Queue)
	query, ok := b.cluster.(clusterEachShardQuerier)
	if !ok {
		return result
	}
	ctx, cancel := clusterContext()
	defer cancel()
	command, _ := clusterqueue.EncodeCommand(clusterqueue.QueueCommand{Kind: clusterqueue.ListQueues})
	replies, err := query.QueryEachShard(ctx, command)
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

// LocalQueueNames lists the queue names this node's replicas hold, for the
// statistics poll. RabbitMQ samples queue metrics node-locally too
// (queue_coarse_metrics); this costs no Raft round and no journal write. It
// reports nil when the cluster cannot list locally or the read fails.
func (b *ClusterBroker) LocalQueueNames() []string {
	local, ok := b.cluster.(clusterLocalQueues)
	if !ok {
		return nil
	}
	ctx, cancel := clusterContext()
	defer cancel()
	names, err := local.LocalQueueNames(ctx)
	if err != nil {
		return nil
	}
	return names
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

// QueueDeadLettering reports, from one read of the replicated queue state
// machine, how many of the queue's dead letters no destination holds yet and
// how many messages the queue holds, ready or unacknowledged. A queue at zero
// for both has no message left that could still dead-letter or arrive at a
// destination.
func (b *ClusterBroker) QueueDeadLettering(name string) (deadLettering, depth uint64, err error) {
	ctx, cancel := clusterContext()
	defer cancel()
	info, err := b.describe(ctx, name)
	if err != nil {
		return 0, 0, err
	}
	return info.DeadLettering, info.Ready + info.Unacknowledged, nil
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
