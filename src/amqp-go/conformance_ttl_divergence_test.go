//go:build conformance

package main

import (
	"testing"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// ----------------------------------------------------------------------------
// TTL behaviour locked against RabbitMQ: ttl=0 with a ready consumer (a divergence)
// and malformed per-message expiration (parity).
// ----------------------------------------------------------------------------

// ttl=0 with a ready consumer.
// RabbitMQ: delivers a ttl=0 message iff a consumer is ready at publish time.
// StrangeQ: has no publish-time direct-handoff, so a ttl=0 message is stamped
// deadline==enqueue and dropped at the first head-check, so it is never delivered.
// Documented divergence (ttl=0 decision).
func TestConformance_TTLZero_ReadyConsumer(t *testing.T) {
	b := newConfBroker(t)
	defer b.cleanup()
	_, ch := b.dial(t)

	q := uniqueName("ttl0")
	declareDurable(t, ch, q, nil)

	// Register the consumer first so a ready consumer exists at publish time:
	// consume-ok is sent once the consumer is registered.
	deliveries, err := ch.Consume(q, uniqueName("ctag"), false, false, false, false, nil)
	require.NoError(t, err)

	require.NoError(t, ch.PublishWithContext(t.Context(), "", q, false, false,
		amqp.Publishing{Body: []byte("zero"), Expiration: "0"}))
	// A marker without expiration, on the same channel, reaches the queue
	// after the ttl=0 message: if that one is delivered at all, it is
	// delivered first.
	require.NoError(t, ch.PublishWithContext(t.Context(), "", q, false, false,
		amqp.Publishing{Body: []byte("marker")}))

	wantDelivered := expectByTarget(t, "ttl0-ready-consumer-delivered",
		true /*rabbit: delivers to the ready consumer*/, false /*strangeq: drops*/)

	select {
	case d, ok := <-deliveries:
		require.True(t, ok)
		_ = d.Ack(false)
		lockLog(t, "ttl0 first delivered body", string(d.Body))
		assert.Equal(t, wantDelivered, string(d.Body) == "zero",
			"target=%s: ttl=0 delivered to a ready consumer (first delivery %q)", confTarget(), d.Body)
	case <-time.After(10 * time.Second):
		t.Fatal("neither the ttl=0 message nor the marker was delivered")
	}
}

// Malformed per-message expiration: parity. Both brokers close the channel with
// 406 PRECONDITION_FAILED "invalid expiration".
// RabbitMQ: rabbit_channel.erl check_expiration_header/1 raises precondition_failed
// when rabbit_basic:parse_expiration/1 fails.
func TestConformance_MalformedExpiration(t *testing.T) {
	b := newConfBroker(t)
	defer b.cleanup()
	conn, setup := b.dial(t)

	q := uniqueName("malexp")
	declareDurable(t, setup, q, nil)

	ch, err := conn.Channel()
	require.NoError(t, err)
	closed := ch.NotifyClose(make(chan *amqp.Error, 1))
	require.NoError(t, ch.PublishWithContext(t.Context(), "", q, false, false,
		amqp.Publishing{Body: []byte("bad-exp"), Expiration: "not-a-number"}))

	select {
	case aerr := <-closed:
		require.NotNil(t, aerr)
		lockLog(t, "malformed-expiration close", aerr.Error())
		assert.Equal(t, amqp.PreconditionFailed, aerr.Code)
		assert.Contains(t, aerr.Reason, "invalid expiration")
	case <-time.After(5 * time.Second):
		t.Fatalf("target=%s: channel not closed for a malformed expiration", confTarget())
	}
	assert.Zero(t, readyCount(t, setup, q), "the refused message is not stored")
}
