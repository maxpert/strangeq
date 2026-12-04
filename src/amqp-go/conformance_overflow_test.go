//go:build conformance

package main

import (
	"testing"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// collectConfirm waits for the publisher-confirm for a specific delivery tag.
func collectConfirm(t *testing.T, confirms <-chan amqp.Confirmation, tag uint64, timeout time.Duration) amqp.Confirmation {
	t.Helper()
	deadline := time.After(timeout)
	for {
		select {
		case c, ok := <-confirms:
			require.True(t, ok, "confirm channel closed before tag %d", tag)
			if c.DeliveryTag == tag {
				return c
			}
		case <-deadline:
			t.Fatalf("no confirm for delivery tag %d within %s", tag, timeout)
		}
	}
}

// ----------------------------------------------------------------------------
// Case 4: x-overflow reject-publish
// ----------------------------------------------------------------------------

func TestConformance_OverflowRejectPublish(t *testing.T) {
	b := newConfBroker(t)
	defer b.cleanup()

	t.Run("ConfirmChannel_RefusedGetsNack_NoAckCoversTag", func(t *testing.T) {
		_, ch := b.dial(t)
		require.NoError(t, ch.Confirm(false))
		confirms := ch.NotifyPublish(make(chan amqp.Confirmation, 8))

		q := uniqueName("rejpub")
		declareDurable(t, ch, q, amqp.Table{"x-max-length": int32(1), "x-overflow": "reject-publish"})

		// tag 1: accepted → ack
		require.NoError(t, ch.PublishWithContext(t.Context(), "", q, false, false, amqp.Publishing{Body: []byte("a")}))
		c1 := collectConfirm(t, confirms, 1, 5*time.Second)
		assert.True(t, c1.Ack, "first publish (queue below limit) must be ack'd")

		// tag 2: queue is full → refused → nack, and no ack may cover tag 2.
		require.NoError(t, ch.PublishWithContext(t.Context(), "", q, false, false, amqp.Publishing{Body: []byte("b")}))
		c2 := collectConfirm(t, confirms, 2, 5*time.Second)
		assert.False(t, c2.Ack, "refused publish must be NACK'd (SettleConfirmNack interlock: no ack covers tag 2)")

		assert.Equal(t, 1, readyCount(t, ch, q), "refused message must not be enqueued")
	})

	t.Run("PlainChannel_SilentlyDropped", func(t *testing.T) {
		_, ch := b.dial(t)
		q := uniqueName("rejpubplain")
		declareDurable(t, ch, q, amqp.Table{"x-max-length": int32(1), "x-overflow": "reject-publish"})

		require.NoError(t, ch.PublishWithContext(t.Context(), "", q, false, false, amqp.Publishing{Body: []byte("a")}))
		// This publish is refused; on a plain (no-confirm, no-mandatory) channel
		// the client is told nothing and the message is silently dropped.
		require.NoError(t, ch.PublishWithContext(t.Context(), "", q, false, false, amqp.Publishing{Body: []byte("b")}))
		// readyCount's basic.get on the same channel is answered after both
		// publishes reached the queue, refused or not.
		assert.Equal(t, 1, readyCount(t, ch, q), "refused publish on a plain channel is silently dropped")
	})

	// Mandatory + reject-publish (non-confirm): parity.
	// mandatory covers only messages that route to no queue, so a routable-but-full
	// message is dropped without a basic.return on both brokers.
	// RabbitMQ: rabbit_amqqueue_process.erl send_reject_publish(#delivery{confirm =
	// false}) is a no-op; rabbit_channel.erl process_routing_mandatory/5 returns only
	// for RoutedToQs = [].
	t.Run("D1_MandatoryRejectPublish_ReturnBehaviour", func(t *testing.T) {
		_, ch := b.dial(t)
		returns := ch.NotifyReturn(make(chan amqp.Return, 4))
		q := uniqueName("rejpubmand")
		declareDurable(t, ch, q, amqp.Table{"x-max-length": int32(1), "x-overflow": "reject-publish"})

		require.NoError(t, ch.PublishWithContext(t.Context(), "", q, true /*mandatory*/, false, amqp.Publishing{Body: []byte("a")}))
		require.NoError(t, ch.PublishWithContext(t.Context(), "", q, true /*mandatory*/, false, amqp.Publishing{Body: []byte("b")}))

		select {
		case r := <-returns:
			assert.Failf(t, "unexpected basic.return", "target=%s: routable-but-full mandatory publish returned %d %s", confTarget(), r.ReplyCode, r.ReplyText)
		case <-time.After(2 * time.Second):
		}
		assert.Equal(t, 1, readyCount(t, ch, q), "the refused publish is dropped")
	})

	// Fan-out where any reject-publish target is full.
	// StrangeQ nacks the whole publish (safest bounded signal) even though other
	// targets accepted it. Real RabbitMQ 4.3.2 does the same: the confirm is
	// nack'd (Ack=false) when a reject-publish target overflows, even though the
	// copy still lands in the unbounded target (open depth == 2 on both
	// brokers). So this is parity, not a divergence.
	t.Run("D4_FanoutAnyTargetFull", func(t *testing.T) {
		_, ch := b.dial(t)
		require.NoError(t, ch.Confirm(false))
		confirms := ch.NotifyPublish(make(chan amqp.Confirmation, 8))

		fx := uniqueName("fx")
		declareFanout(t, ch, fx)
		full := uniqueName("full") // reject-publish, capacity 1
		open := uniqueName("open") // unbounded
		declareDurable(t, ch, full, amqp.Table{"x-max-length": int32(1), "x-overflow": "reject-publish"})
		declareDurable(t, ch, open, nil)
		require.NoError(t, ch.QueueBind(full, "", fx, false, nil))
		require.NoError(t, ch.QueueBind(open, "", fx, false, nil))

		// Fill the bounded target to its limit first (tag 1).
		require.NoError(t, ch.PublishWithContext(t.Context(), fx, "", false, false, amqp.Publishing{Body: []byte("fill")}))
		_ = collectConfirm(t, confirms, 1, 5*time.Second)

		// tag 2: fans out to both; `full` is at capacity, `open` can accept.
		require.NoError(t, ch.PublishWithContext(t.Context(), fx, "", false, false, amqp.Publishing{Body: []byte("split")}))
		c2 := collectConfirm(t, confirms, 2, 5*time.Second)
		lockLog(t, "fanout-any-full confirm.Ack", c2.Ack)

		// Whatever the confirm verdict, lock the observable side effect: how many
		// copies landed in the unbounded target. The confirm is sent once every
		// target answered, so the copies are already where they will stay.
		openDepth := readyCount(t, ch, open)
		lockLog(t, "fanout-any-full open-target depth", openDepth)

		// Parity (both nack): RabbitMQ 4.3.2 and StrangeQ both nack the publish
		// when any reject-publish fan-out target is full.
		wantAck := expectByTarget(t, "fanout-any-full-confirm-ack", false /*rabbit: nacks*/, false /*strangeq: nacks*/)
		assert.Equal(t, wantAck, c2.Ack, "target=%s fanout-any-full confirm verdict", confTarget())
		assert.Equal(t, 2, openDepth, "the unbounded fan-out target still receives both copies on both brokers")
	})
}
