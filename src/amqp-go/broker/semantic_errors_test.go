package broker

import (
	"errors"
	"testing"

	"github.com/maxpert/amqp-go/interfaces"
	"github.com/stretchr/testify/assert"
)

// TestSemanticError_Classification verifies the shared sentinels
// and the SemanticError wrapper: errors.Is must reach every sentinel the error
// classifies as, and Error() carries the RabbitMQ-shaped text (without the
// "CODE - " prefix, which the server mapping adds).
func TestSemanticError_Classification(t *testing.T) {
	err := semErr("no queue 'q' in vhost '/'", interfaces.ErrQueueNotFound)
	assert.Equal(t, "no queue 'q' in vhost '/'", err.Error())
	assert.True(t, errors.Is(err, interfaces.ErrQueueNotFound))
	assert.False(t, errors.Is(err, interfaces.ErrExchangeNotFound))

	// Multi-sentinel: inequivalent-args + a specific sub-sentinel (keeps
	// ErrExchangeTypeMismatch reachable through inequivalent()).
	multi := inequivalent("exchange", "x", "type", "'direct'", "'fanout'", ErrExchangeTypeMismatch)
	assert.True(t, errors.Is(multi, ErrInequivalentArgs))
	assert.True(t, errors.Is(multi, ErrExchangeTypeMismatch))
	assert.Contains(t, multi.Error(), "inequivalent arg 'type' for exchange 'x' in vhost '/': received 'direct' but current is 'fanout'")
}

// TestSemanticError_QueueRS verifies the queue resource-string shape RabbitMQ
// uses in reply texts: queue 'name' in vhost '/'.
func TestSemanticError_QueueRS(t *testing.T) {
	err := errNoQueue("nope")
	assert.True(t, errors.Is(err, interfaces.ErrQueueNotFound))
	assert.Equal(t, "no queue 'nope' in vhost '/'", err.Error())

	xerr := errNoExchange("ex")
	assert.True(t, errors.Is(xerr, interfaces.ErrExchangeNotFound))
	assert.Equal(t, "no exchange 'ex' in vhost '/'", xerr.Error())

	// Exported constructors for not-found errors.
	assert.True(t, errors.Is(QueueNotFoundError("q"), interfaces.ErrQueueNotFound))
	assert.True(t, errors.Is(ExchangeNotFoundError("x"), interfaces.ErrExchangeNotFound))
}
