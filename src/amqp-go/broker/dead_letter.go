package broker

import (
	"time"

	"github.com/maxpert/amqp-go/protocol"
)

// DeadLetterReason is the wire value recorded in the x-death "reason" field of
// a dead-lettered message. The three emitted reasons match RabbitMQ exactly and
// are part of the frozen contract; quorum-queue delivery_limit dead-
// lettering is out of scope here and is deliberately not defined here
// (reserved, never emitted).
type DeadLetterReason string

const (
	// DeadLetterRejected: a consumer rejected/nacked the message with
	// requeue=false. Cycle detection is skipped for this reason.
	DeadLetterRejected DeadLetterReason = "rejected"
	// DeadLetterExpired: the message's per-message or queue TTL elapsed. The
	// clone's Expiration is stripped and recorded as original-expiration.
	DeadLetterExpired DeadLetterReason = "expired"
	// DeadLetterMaxLen: the message was evicted to satisfy an x-max-length /
	// x-max-length-bytes limit (drop-head overflow).
	DeadLetterMaxLen DeadLetterReason = "maxlen"
)

// x-death / x-first-death-* header keys (RabbitMQ dead-letter extension).
const (
	xDeathHeader              = "x-death"
	xFirstDeathReasonHeader   = "x-first-death-reason"
	xFirstDeathQueueHeader    = "x-first-death-queue"
	xFirstDeathExchangeHeader = "x-first-death-exchange"
)

// x-death entry field keys.
const (
	xDeathCount              = "count"
	xDeathReason             = "reason"
	xDeathQueue              = "queue"
	xDeathTime               = "time"
	xDeathExchange           = "exchange"
	xDeathRoutingKeys        = "routing-keys"
	xDeathOriginalExpiration = "original-expiration"
)

// xDeathEvent describes a single dead-lettering occurrence to record in the
// message headers. It is grouped into a struct (rather than a long parameter
// list) so callers read at the call site and the annotation stays gofmt-clean.
type xDeathEvent struct {
	// queue is the source queue the message was dead-lettered from.
	queue string
	// reason is the wire reason (rejected/expired/maxlen).
	reason DeadLetterReason
	// exchange is the exchange the message carried when it entered the source
	// queue (recorded verbatim; RabbitMQ preserves it).
	exchange string
	// routingKeys are the routing key(s) the message carried; recorded as an
	// AMQP field array of longstr.
	routingKeys []string
	// deathTime is the time of this dead-lettering (recorded to second
	// resolution on the wire).
	deathTime time.Time
	// originalExpiration is the message's original expiration property. Recorded
	// as original-expiration only when reason==expired and it is non-empty.
	originalExpiration string
}

// annotateXDeath records a dead-lettering event in headers, maintaining the
// x-death field array and the x-first-death-* headers exactly as RabbitMQ does.
// It mutates and returns headers (allocating a fresh map when headers is nil).
//
// The x-death header is an AMQP field array ([]interface{}) of field tables
// (map[string]interface{}) with these exact field names/types:
//
//	count               int64
//	reason              longstr (string)
//	queue               longstr (string)
//	time                timestamp (time.Time, second resolution)
//	exchange            longstr (string)
//	routing-keys        field array of longstr ([]interface{} of string)
//	original-expiration longstr (string), present only when reason==expired
//
// Aggregation is keyed by the (queue,reason) pair: a repeat of an existing pair
// increments that entry's count and moves it to the front (head-insertion), so
// x-death[0] is always the most recent death; a new pair is prepended with
// count=1. On a repeat (RabbitMQ mc.erl update_death), the existing entry is
// preserved verbatim: exchange, routing-keys, time and ttl
// (original-expiration) are not merged from the new event; only count
// advances; time (first death) is preserved. x-first-death-{reason,queue,
// exchange} are set exactly once, gated on the absence of
// x-first-death-reason (so a message recovered with a prior first-death keeps
// it).
//
// Contract: annotateXDeath must be called on a message clone's Headers, never on
// the live message pointer (see MakeDeadLetter).
func annotateXDeath(headers map[string]interface{}, ev xDeathEvent) map[string]interface{} {
	if headers == nil {
		headers = make(map[string]interface{})
	}

	entry := map[string]interface{}{
		xDeathCount:       int64(1),
		xDeathReason:      string(ev.reason),
		xDeathQueue:       ev.queue,
		xDeathTime:        ev.deathTime,
		xDeathExchange:    ev.exchange,
		xDeathRoutingKeys: routingKeysToField(ev.routingKeys),
	}
	// original-expiration is recorded only for expired deaths that carried an
	// expiration property (queue-TTL-only expiry has no original value).
	if ev.reason == DeadLetterExpired && ev.originalExpiration != "" {
		entry[xDeathOriginalExpiration] = ev.originalExpiration
	}

	headers[xDeathHeader] = mergeXDeath(headers[xDeathHeader], entry, ev.queue, string(ev.reason))

	// x-first-death-* is written once, on the first death this message ever
	// experiences (gated on absence of the reason key).
	if _, ok := headers[xFirstDeathReasonHeader]; !ok {
		headers[xFirstDeathReasonHeader] = string(ev.reason)
		headers[xFirstDeathQueueHeader] = ev.queue
		headers[xFirstDeathExchangeHeader] = ev.exchange
	}

	return headers
}

// mergeXDeath folds entry into the existing x-death array (existing may be nil
// or of an unexpected type, in which case it is treated as empty). If an entry
// for (queue,reason) already exists, that entry is preserved verbatim with
// count+1 (RabbitMQ mc.erl update_death: exchange, routing-keys, first time and
// original-expiration are kept, not merged) and moved to the head; the freshly
// built entry is discarded. With no match, the fresh entry is prepended. Either
// way x-death[0] is the most recent death.
func mergeXDeath(existing interface{}, entry map[string]interface{}, queue, reason string) []interface{} {
	prev, _ := existing.([]interface{})
	head := entry
	matched := false
	rest := make([]interface{}, 0, len(prev))
	for _, e := range prev {
		tbl, ok := e.(map[string]interface{})
		if ok && !matched && xDeathMatches(tbl, queue, reason) { // first match only
			upd := make(map[string]interface{}, len(tbl))
			for k, v := range tbl {
				upd[k] = v
			}
			upd[xDeathCount] = asInt64(tbl[xDeathCount]) + 1
			head = upd
			matched = true
			continue
		}
		rest = append(rest, e)
	}
	return append([]interface{}{head}, rest...)
}

// xDeathMatches reports whether an existing x-death entry is for (queue,reason).
func xDeathMatches(entry map[string]interface{}, queue, reason string) bool {
	q, _ := entry[xDeathQueue].(string)
	r, _ := entry[xDeathReason].(string)
	return q == queue && r == reason
}

// routingKeysToField converts routing keys to an AMQP field array of longstr.
// A nil/empty input yields an empty (non-nil) field array, matching RabbitMQ
// which always emits the routing-keys field.
func routingKeysToField(keys []string) []interface{} {
	arr := make([]interface{}, len(keys))
	for i, k := range keys {
		arr[i] = k
	}
	return arr
}

// asInt64 coerces a decoded x-death count to int64. The count is written as
// int64, but a value recovered through a JSON durable-metadata path may
// arrive as float64 or a differently-sized integer; coercing defensively keeps
// aggregation correct across the storage boundary.
func asInt64(v interface{}) int64 {
	switch n := v.(type) {
	case int64:
		return n
	case int:
		return int64(n)
	case int32:
		return int64(n)
	case uint64:
		return int64(n)
	case uint32:
		return int64(n)
	case float64:
		return int64(n)
	case float32:
		return int64(n)
	default:
		return 0
	}
}

// MakeDeadLetter rewrites the routing fields and records the given death event.
func MakeDeadLetter(policy *QueuePolicy, source string, msg *protocol.Message, reason DeadLetterReason, deathTime time.Time) *protocol.Message {
	clone := cloneForDeadLetter(msg)
	originalExpiration := ""
	if reason == DeadLetterExpired {
		originalExpiration = clone.Expiration
		clone.Expiration = ""
	}
	clone.Headers = annotateXDeath(clone.Headers, xDeathEvent{
		queue:              source,
		reason:             reason,
		exchange:           msg.Exchange,
		routingKeys:        []string{msg.RoutingKey},
		deathTime:          deathTime,
		originalExpiration: originalExpiration,
	})
	clone.Exchange = policy.DeadLetterExchange
	if policy.HasDeadLetterRoutingKey {
		clone.RoutingKey = policy.DeadLetterRoutingKey
	}
	return clone
}

// cloneForDeadLetter produces a dead-letter copy of msg: a shallow struct copy
// with a deep-copied Headers map and DeliveryTag reset to 0. Annotation and any
// Expiration strip happen on this copy so the caller's live message is never
// mutated. Allocation here is acceptable: this is the cold dead-letter path.
func cloneForDeadLetter(msg *protocol.Message) *protocol.Message {
	clone := *msg
	clone.DeliveryTag = 0
	if msg.Headers != nil {
		h := make(map[string]interface{}, len(msg.Headers))
		for k, v := range msg.Headers {
			h[k] = v
		}
		clone.Headers = h
	}
	return &clone
}

// xDeathQueueSet returns the set of queue names recorded in the message's
// x-death header. It is the queue-name-only cycle key for expired/maxlen deaths:
// a target queue is cyclic iff its name appears here. Because
// annotateXDeath runs before this, the set includes the current source queue, so
// a DLX routing straight back to the source is correctly detected.
func xDeathQueueSet(headers map[string]interface{}) map[string]struct{} {
	set := make(map[string]struct{})
	arr, ok := headers[xDeathHeader].([]interface{})
	if !ok {
		return set
	}
	for _, e := range arr {
		tbl, ok := e.(map[string]interface{})
		if !ok {
			continue
		}
		if q, ok := tbl[xDeathQueue].(string); ok {
			set[q] = struct{}{}
		}
	}
	return set
}
