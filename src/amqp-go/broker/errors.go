package broker

import (
	"errors"
	"fmt"

	"github.com/maxpert/amqp-go/interfaces"
)

// TransientNonexclQueuesDeniedWarning is RabbitMQ's when_denied warning for the
// denied_by_default deprecated feature transient_nonexcl_queues
// (rabbit_deprecated_features.erl generate_warnings1/3).
const TransientNonexclQueuesDeniedWarning = "Feature `transient_nonexcl_queues` is deprecated.\n" +
	"By default, this feature is not permitted anymore.\n" +
	"The feature will be removed from a future major RabbitMQ version, regardless of the configuration; actual version to be determined.\n" +
	"To continue using this feature when it is not permitted by default, set the following parameter in your configuration:\n" +
	"    \"deprecated_features.permit.transient_nonexcl_queues = true\""

// DefaultVHost is used in RabbitMQ-shaped error texts. Vhost scoping is out of
// scope for now; when it lands, callers pass the real vhost.
const DefaultVHost = "/"

// Broker semantic sentinels. Each maps to an AMQP channel-error code via the
// server's brokerErrorReply table (server/broker_errors.go). Pre-existing
// not-found sentinels live in interfaces/storage.go (ErrQueueNotFound,
// ErrExchangeNotFound, ...); queue-argument validation sentinel lives in
// queue_policy.go (ErrInvalidQueueArgument).
var (
	ErrInequivalentArgs       = errors.New("inequivalent arg")         // 406
	ErrExchangeTypeMismatch   = errors.New("exchange type mismatch")   // 406
	ErrQueueInUse             = errors.New("queue in use")             // 406
	ErrQueueNotEmpty          = errors.New("queue not empty")          // 406
	ErrExchangeInUse          = errors.New("exchange in use")          // 406
	ErrQueueLocked            = errors.New("queue locked")             // 405
	ErrExchangeInternal       = errors.New("exchange is internal")     // 403
	ErrInvalidBindingArgument = errors.New("invalid binding argument") // 406
	ErrQueueLimitReached      = errors.New("queue limit reached")      // 406
	ErrExchangeLimitReached   = errors.New("exchange limit reached")   // 406

	// ErrTransientNonexclQueuesDenied refuses creating a non-durable,
	// non-exclusive queue while the deprecated feature transient_nonexcl_queues
	// is not permitted. It is a 541 connection error, not a channel error
	// (RabbitMQ rabbit_amqqueue.erl declare/7: protocol_error internal_error).
	ErrTransientNonexclQueuesDenied = errors.New(TransientNonexclQueuesDeniedWarning)

	// ErrInvalidQueueProperty refuses a queue flag the queue type does not
	// support, such as an auto-delete quorum queue (406;
	// rabbit_queue_type_util.erl check_auto_delete/1).
	ErrInvalidQueueProperty = errors.New("invalid queue property")

	// ErrNoRoute is returned when a message published with mandatory=true
	// cannot be routed to any queue.
	ErrNoRoute = errors.New("no route to destination queue")

	// ErrMaxLengthExceeded is returned when a target queue's
	// x-overflow=reject-publish policy refuses an incoming message because the
	// queue is at or over its x-max-length / x-max-length-bytes limit.
	ErrMaxLengthExceeded = errors.New("max-length exceeded (reject-publish)")
)

// SemanticError carries a RabbitMQ-shaped reply text (without the
// "CODE_NAME - " prefix, which the server mapping adds) plus the sentinel(s)
// it classifies as. errors.Is works through Unwrap() []error.
type SemanticError struct {
	Msg       string
	Sentinels []error
}

func (e *SemanticError) Error() string   { return e.Msg }
func (e *SemanticError) Unwrap() []error { return e.Sentinels }

func semErr(msg string, sentinels ...error) error {
	return &SemanticError{Msg: msg, Sentinels: sentinels}
}

func queueRS(name string) string { return fmt.Sprintf("queue '%s' in vhost '%s'", name, DefaultVHost) }
func exchangeRS(name string) string {
	return fmt.Sprintf("exchange '%s' in vhost '%s'", name, DefaultVHost)
}

func errNoQueue(name string) error {
	return semErr("no "+queueRS(name), interfaces.ErrQueueNotFound)
}
func errNoExchange(name string) error {
	return semErr("no "+exchangeRS(name), interfaces.ErrExchangeNotFound)
}

// QueueNotFoundError is exported for the server's non-storage-broker fallback
// (passive declare on a non-storage broker).
func QueueNotFoundError(name string) error    { return errNoQueue(name) }
func ExchangeNotFoundError(name string) error { return errNoExchange(name) }

// QueueInUseError, QueueNotEmptyError and ExchangeInUseError refuse an
// if-unused or if-empty delete (rabbit_channel.erl handle_method
// queue.delete / exchange.delete: precondition_failed "~ts in use",
// "~ts not empty").
func QueueInUseError(name string) error { return semErr(queueRS(name)+" in use", ErrQueueInUse) }
func QueueNotEmptyError(name string) error {
	return semErr(queueRS(name)+" not empty", ErrQueueNotEmpty)
}
func ExchangeInUseError(name string) error {
	return semErr(exchangeRS(name)+" in use", ErrExchangeInUse)
}

// ExchangeInternalError refuses a publish to an internal exchange
// (rabbit_channel.erl check_internal_exchange/1).
func ExchangeInternalError(name string) error {
	return semErr("cannot publish to internal "+exchangeRS(name), ErrExchangeInternal)
}

// ExchangeDeclarationMismatch describes a rejected redeclaration.
func ExchangeDeclarationMismatch(name, field, received, current string) error {
	if field == "type" {
		return inequivalent("exchange", name, field, received, current, ErrExchangeTypeMismatch)
	}
	return inequivalent("exchange", name, field, received, current)
}

// inequivalent builds the RabbitMQ-shaped redeclare-mismatch error:
// "inequivalent arg '<k>' for <rs>: received <received> but current is <current>".
// It always classifies as ErrInequivalentArgs; extra sentinels (e.g.
// ErrExchangeTypeMismatch for the exchange type check) stay errors.Is-reachable.
func inequivalent(kind, name, key, received, current string, extra ...error) error {
	rs := queueRS(name)
	if kind == "exchange" {
		rs = exchangeRS(name)
	}
	return semErr(fmt.Sprintf("inequivalent arg '%s' for %s: received %s but current is %s",
		key, rs, received, current), append([]error{ErrInequivalentArgs}, extra...)...)
}
