//go:build conformance

package main

// End-to-end conformance for the client paths that depend on the protocol
// codec (arguments tables, one-octet flags, no-wait), exercised with a real
// amqp091-go client against the embedded StrangeQ server (or RabbitMQ under
// AMQP_TARGET=rabbitmq).

import (
	"errors"
	"testing"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"
	"github.com/stretchr/testify/require"
)

// queue.bind with a non-empty arguments table must decode, and a headers
// binding must route.
func TestConformance_QueueBindWithArgumentsRoutesHeaders(t *testing.T) {
	b := newConfBroker(t)
	defer b.cleanup()
	_, ch := b.dial(t)

	ex := uniqueName("codec.headers")
	require.NoError(t, ch.ExchangeDeclare(ex, "headers", true, false, false, false, nil))
	t.Cleanup(func() { _ = ch.ExchangeDelete(ex, false, false) })
	q := uniqueName("codec.bindargs")
	declareDurable(t, ch, q, nil)

	err := ch.QueueBind(q, "", ex, false, amqp.Table{"x-match": "all", "k": "v"})
	require.NoError(t, err, "queue.bind with arguments must decode and succeed")

	require.NoError(t, ch.PublishWithContext(t.Context(), ex, "", false, false,
		amqp.Publishing{Headers: amqp.Table{"k": "v"}, Body: []byte("match")}))
	require.NoError(t, ch.PublishWithContext(t.Context(), ex, "", false, false,
		amqp.Publishing{Headers: amqp.Table{"k": "x"}, Body: []byte("nomatch")}))

	d := consumeOne(t, ch, q, 10*time.Second)
	require.Equal(t, []byte("match"), d.Body)
	require.NoError(t, d.Ack(false))

	// A marker that routes, published after "nomatch" on the same channel,
	// must be the next delivery: had "nomatch" routed, FIFO puts it first.
	requireMarkerNext(t, ch, ex, "", amqp.Table{"k": "v"}, q,
		"the k=x message must not route through an x-match=all k=v binding")
}

// queue.unbind carries an arguments table (and no no-wait octet): an
// argument-qualified unbind removes only the binding whose arguments match.
func TestConformance_QueueUnbindArgumentQualified(t *testing.T) {
	b := newConfBroker(t)
	defer b.cleanup()
	_, ch := b.dial(t)

	ex := uniqueName("codec.headers")
	require.NoError(t, ch.ExchangeDeclare(ex, "headers", true, false, false, false, nil))
	t.Cleanup(func() { _ = ch.ExchangeDelete(ex, false, false) })
	q := uniqueName("codec.unbindargs")
	declareDurable(t, ch, q, nil)

	bindingA := amqp.Table{"x-match": "all", "k": "v"}
	require.NoError(t, ch.QueueBind(q, "", ex, false, bindingA))

	// Unbind with different arguments: must succeed (unbind of a nonexistent
	// binding replies unbind-ok) and must not remove the real binding.
	err := ch.QueueUnbind(q, "", ex, amqp.Table{"x-match": "all", "k": "w"})
	require.NoError(t, err, "unbind with non-matching arguments is a no-op, not an error")
	lockLog(t, "unbind-nonmatching-args-ok", expectByTarget(t, "unbind-nonmatching-args-ok", true, true))

	require.NoError(t, ch.PublishWithContext(t.Context(), ex, "", false, false,
		amqp.Publishing{Headers: amqp.Table{"k": "v"}, Body: []byte("still-bound")}))
	d := consumeOne(t, ch, q, 10*time.Second)
	require.Equal(t, []byte("still-bound"), d.Body, "binding with different arguments must survive")
	require.NoError(t, d.Ack(false))

	// Unbind with the matching arguments: now the binding goes away.
	require.NoError(t, ch.QueueUnbind(q, "", ex, bindingA))
	require.NoError(t, ch.PublishWithContext(t.Context(), ex, "", false, false,
		amqp.Publishing{Headers: amqp.Table{"k": "v"}, Body: []byte("unbound")}))
	requireMarkerNext(t, ch, "", q, nil, q, "after unbind with matching arguments nothing may be delivered")
}

// exchange.bind/unbind was never decoded before the codec fix; and until a later fix the
// unbind-ok reply carried the wrong method id (40.41), which amqp091-go
// rejects with 501. This exercises the full round trip including routing.
func TestConformance_ExchangeBindUnbindRouting(t *testing.T) {
	b := newConfBroker(t)
	defer b.cleanup()
	_, ch := b.dial(t)

	src := uniqueName("codec.src")
	require.NoError(t, ch.ExchangeDeclare(src, "direct", true, false, false, false, nil))
	t.Cleanup(func() { _ = ch.ExchangeDelete(src, false, false) })
	dst := uniqueName("codec.dst")
	require.NoError(t, ch.ExchangeDeclare(dst, "direct", true, false, false, false, nil))
	t.Cleanup(func() { _ = ch.ExchangeDelete(dst, false, false) })
	q := uniqueName("codec.e2e")
	declareDurable(t, ch, q, nil)
	require.NoError(t, ch.QueueBind(q, "r", dst, false, nil))

	require.NoError(t, ch.ExchangeBind(dst, "r", src, false, nil), "exchange.bind must decode and succeed")
	require.NoError(t, ch.PublishWithContext(t.Context(), src, "r", false, false,
		amqp.Publishing{Body: []byte("via-e2e")}))
	d := consumeOne(t, ch, q, 10*time.Second)
	require.Equal(t, []byte("via-e2e"), d.Body, "message published to src must reach q via dst")
	require.NoError(t, d.Ack(false))

	require.NoError(t, ch.ExchangeUnbind(dst, "r", src, false, nil), "exchange.unbind must decode; unbind-ok must be 40.51")
	require.NoError(t, ch.PublishWithContext(t.Context(), src, "r", false, false,
		amqp.Publishing{Body: []byte("no-route")}))
	requireMarkerNext(t, ch, "", q, nil, q, "after exchange.unbind nothing may route src -> dst")
}

// queue.delete if-empty must decode as true (decoding it as false would delete
// a non-empty queue and lose data), so the refusal fires: a 406 channel error
// in RabbitMQ's words, with the connection kept.
func TestConformance_QueueDeleteIfEmptyRefusesNonEmpty(t *testing.T) {
	b := newConfBroker(t)
	defer b.cleanup()
	conn, ch := b.dial(t)

	q := uniqueName("codec.ifempty")
	_, err := ch.QueueDeclare(q, true, false, false, false, nil)
	require.NoError(t, err)

	require.NoError(t, ch.PublishWithContext(t.Context(), "", q, false, false,
		amqp.Publishing{Body: []byte("x")}))
	require.Eventually(t, func() bool { return queueDepth(t, ch, q) == 1 }, 5*time.Second, 100*time.Millisecond)

	_, err = ch.QueueDelete(q, false, true, false)
	requirePreconditionFailed(t, err, "queue '"+q+"' in vhost '/' not empty")

	// The refusal closed only the channel: a new channel on the same
	// connection sees the queue and its message intact.
	ch2, err := conn.Channel()
	require.NoError(t, err, "the connection survives the refusal")
	t.Cleanup(func() { _, _ = ch2.QueueDelete(q, false, false, false) })
	require.Equal(t, 1, queueDepth(t, ch2, q), "refused if-empty delete must leave the queue and its message intact")
}

// exchange.delete if-unused must decode as true. Same refusal shape as the
// queue case.
func TestConformance_ExchangeDeleteIfUnusedRefusesBound(t *testing.T) {
	b := newConfBroker(t)
	defer b.cleanup()
	conn, ch := b.dial(t)

	ex := uniqueName("codec.ifunused")
	require.NoError(t, ch.ExchangeDeclare(ex, "direct", true, false, false, false, nil))
	q := uniqueName("codec.ifunusedq")
	declareDurable(t, ch, q, nil)
	require.NoError(t, ch.QueueBind(q, "r", ex, false, nil))

	err := ch.ExchangeDelete(ex, true, false)
	requirePreconditionFailed(t, err, "exchange '"+ex+"' in vhost '/' in use")

	// Same connection, new channel: the exchange and its binding still route.
	ch2, err := conn.Channel()
	require.NoError(t, err, "the connection survives the refusal")
	t.Cleanup(func() { _ = ch2.ExchangeDelete(ex, false, false) })
	t.Cleanup(func() { _, _ = ch2.QueueDelete(q, false, false, false) })
	require.NoError(t, ch2.PublishWithContext(t.Context(), ex, "r", false, false,
		amqp.Publishing{Body: []byte("survived")}))
	d := consumeOne(t, ch2, q, 10*time.Second)
	require.Equal(t, []byte("survived"), d.Body, "refused if-unused delete must leave exchange and binding intact")
	require.NoError(t, d.Ack(false))
}

// requirePreconditionFailed checks a 406 channel error with RabbitMQ's text.
func requirePreconditionFailed(t *testing.T, err error, what string) {
	t.Helper()
	var ae *amqp.Error
	require.True(t, errors.As(err, &ae), "want *amqp.Error, got %T (%v)", err, err)
	require.Equal(t, amqp.PreconditionFailed, ae.Code)
	require.Equal(t, "PRECONDITION_FAILED - "+what, ae.Reason)
}

// With no-wait decoded, the server must not answer no-wait methods. A stray
// reply desynchronises amqp091-go's RPC state machine: the next RPC then fails
// with ErrCommandInvalid (amqp091-go channel.go).
func TestConformance_NoWaitMethodsSendNoReply(t *testing.T) {
	b := newConfBroker(t)
	defer b.cleanup()
	_, ch := b.dial(t)

	q := uniqueName("codec.nowait")
	declareDurable(t, ch, q, nil)

	probe := func(step string) {
		t.Helper()
		_, err := ch.QueueDeclarePassive(q, true, false, false, false, nil)
		require.NoError(t, err, "probe after %s: a stray reply would desync the channel RPC state", step)
	}

	_, err := ch.QueuePurge(q, true) // no-wait
	require.NoError(t, err)
	probe("queue.purge no-wait")

	// rabbit_channel.erl: basic.consume replies via ok_msg(NoWait, ...) and
	// queue.bind via return_ok(State, NoWait, ...), so neither replies under no-wait.
	_, err = ch.Consume(q, "nowait-consume", true, false, false, true, nil) // no-wait
	require.NoError(t, err)
	probe("basic.consume no-wait")
	require.NoError(t, ch.Cancel("nowait-consume", false))
	require.NoError(t, ch.QueueBind(q, q, "amq.direct", true, nil)) // no-wait
	probe("queue.bind no-wait")

	deliveries, err := ch.Consume(q, "nowait-consumer", true, false, false, false, nil)
	require.NoError(t, err)
	require.NotNil(t, deliveries)
	require.NoError(t, ch.Cancel("nowait-consumer", true)) // no-wait
	probe("basic.cancel no-wait")

	// Durable: RabbitMQ 4.3+ refuses a transient non-exclusive declare with 541
	// (transient_nonexcl_queues is denied_by_default; rabbit_amqqueue.erl declare/7).
	q2 := uniqueName("codec.nowait.del")
	_, err = ch.QueueDeclare(q2, true, false, false, false, nil)
	require.NoError(t, err)
	_, err = ch.QueueDelete(q2, false, false, true) // no-wait
	require.NoError(t, err)
	probe("queue.delete no-wait")

	src := uniqueName("codec.nw.src")
	require.NoError(t, ch.ExchangeDeclare(src, "direct", false, false, false, false, nil))
	t.Cleanup(func() { _ = ch.ExchangeDelete(src, false, false) })
	dst := uniqueName("codec.nw.dst")
	require.NoError(t, ch.ExchangeDeclare(dst, "direct", false, false, false, false, nil))
	t.Cleanup(func() { _ = ch.ExchangeDelete(dst, false, false) })
	require.NoError(t, ch.ExchangeBind(dst, "k", src, true, nil)) // no-wait
	probe("exchange.bind no-wait")
	require.NoError(t, ch.ExchangeUnbind(dst, "k", src, true, nil)) // no-wait
	probe("exchange.unbind no-wait")
}
