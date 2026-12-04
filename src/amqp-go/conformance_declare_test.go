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
// queue.declare-ok / queue.declare-passive-ok message-count semantics.
//
// RabbitMQ's declare-ok message_count is the ready count: messages available for
// delivery, excluding delivered-but-unacknowledged (inflight) messages. Both
// brokers report it. Sourcing the count from the storage ring would
// over-report by including unacked messages, since the ring retains them until
// ack.
// ----------------------------------------------------------------------------

func TestConformance_DeclareReadyCountExcludesUnacked(t *testing.T) {
	b := newConfBroker(t)
	defer b.cleanup()
	_, ch := b.dial(t)

	q := uniqueName("declcount")
	declareDurable(t, ch, q, nil)

	for i := 0; i < 3; i++ {
		require.NoError(t, ch.PublishWithContext(t.Context(), "", q, false, false,
			amqp.Publishing{Body: []byte{byte('a' + i)}}))
	}
	// All 3 ready before any delivery.
	require.Eventually(t, func() bool { return queueDepth(t, ch, q) == 3 }, 5*time.Second, 100*time.Millisecond,
		"all published messages must be ready before delivery")

	// Take one delivery and hold it unacked (autoAck=false, no ack). It becomes
	// inflight/unacked and must be excluded from the declared ready count.
	d, ok, err := ch.Get(q, false)
	require.NoError(t, err)
	require.True(t, ok, "expected a delivery")
	defer func() { _ = d.Nack(false, true) }() // requeue on cleanup

	// declare-ok ready count must be 2 (3 published − 1 unacked) on both brokers.
	// get-ok is sent once the delivery is claimed, and the passive declare on
	// the same channel is answered after it, so the count already excludes it.
	got := queueDepth(t, ch, q)
	lockLog(t, "declare ready-count with 1 unacked", got)
	want := expectByTarget(t, "declare-ready-count-excludes-unacked", 2, 2) // parity
	assert.Equal(t, want, got, "target=%s: declare-ok message_count must be READY only (excludes unacked)", confTarget())
}
