package main

import (
	"testing"
	"time"

	"github.com/maxpert/amqp-go/server"
	amqp "github.com/rabbitmq/amqp091-go"
	"github.com/stretchr/testify/require"
)

// Settlements that reach the deliveries of a consumer the client already
// cancelled. RabbitMQ 4.4 keeps a cancelled consumer's unacked deliveries on
// the channel (rabbit_channel.erl handle_method basic.cancel leaves the
// unacked map alone): they settle as usual, basic.recover and the channel's
// close requeue them, and the cancel itself requeues nothing.

type cancelFixture struct {
	node    *testClusterBroker
	conn    *amqp.Connection
	ch      *amqp.Channel
	live    <-chan amqp.Delivery
	oldTags []uint64 // deliveries of the cancelled consumer
	closed  chan *amqp.Error
}

// cancelSetup consumes n messages as "cancel-old" (tags 1..n), cancels it, then
// starts "cancel-new" on the same channel, which gets none of them.
func cancelSetup(t *testing.T, queue string, n int) *cancelFixture {
	t.Helper()
	node := startConsLocal(t)
	conn := node.dial(t)
	setup := openClusterChannel(t, conn)
	consDeclare(t, setup, queue, nil)
	require.NoError(t, consPublish(setup, queue, 0, n, 64))

	f := &cancelFixture{node: node, conn: conn, ch: openClusterChannel(t, conn)}
	f.closed = conn.NotifyClose(make(chan *amqp.Error, 1))
	require.NoError(t, f.ch.Qos(0, 0, false))
	old, err := f.ch.Consume(queue, "cancel-old", false, false, false, false, nil)
	require.NoError(t, err)
	consRecv(t, old, n, func(_ int, d amqp.Delivery) { f.oldTags = append(f.oldTags, d.DeliveryTag) })
	require.NoError(t, f.ch.Cancel("cancel-old", false))
	waitClusterQueueDepth(t, node, queue, 0, uint64(n))

	f.live, err = f.ch.Consume(queue, "cancel-new", false, false, false, false, nil)
	require.NoError(t, err)
	consExpectNone(t, f.live, 300*time.Millisecond, "the cancel requeued nothing")
	return f
}

func (f *cancelFixture) lateIgnored(t *testing.T) uint64 {
	t.Helper()
	b, ok := f.node.broker.Broker.(*server.ClusterBroker)
	require.True(t, ok)
	return b.LateSettlesIgnored()
}

// requireOpen does a round trip on the channel and checks nothing closed.
func (f *cancelFixture) requireOpen(t *testing.T) {
	t.Helper()
	require.NoError(t, f.ch.Qos(0, 0, false), "the channel still answers")
	select {
	case e := <-f.closed:
		t.Fatalf("connection closed: %v", e)
	default:
	}
}

func TestMultipleAckAfterCancel(t *testing.T) {
	const n, queue = 4, "cancel-multi-ack"
	f := cancelSetup(t, queue, n)
	require.NoError(t, f.ch.Ack(f.oldTags[n-1], true))
	f.requireOpen(t)
	consRequireSettled(t, f.node, queue)
	require.Zero(t, f.lateIgnored(t), "every cancelled delivery settles")
	consExpectNone(t, f.live, 300*time.Millisecond, "after the multiple ack")
}

func TestRequeueRejectAndNackAfterCancel(t *testing.T) {
	const n, queue = 4, "cancel-requeue"
	f := cancelSetup(t, queue, n)
	require.NoError(t, f.ch.Nack(f.oldTags[0], false, true))
	require.NoError(t, f.ch.Reject(f.oldTags[1], true))
	f.requireOpen(t)
	// The two requeued messages go to the live consumer.
	consRecv(t, f.live, 2, func(_ int, d amqp.Delivery) {
		require.True(t, d.Redelivered)
		require.NoError(t, d.Ack(false))
	})
	for _, tag := range f.oldTags[2:] {
		require.NoError(t, f.ch.Ack(tag, false))
	}
	f.requireOpen(t)
	consRequireSettled(t, f.node, queue)
	require.Zero(t, f.lateIgnored(t))
}

func TestRecoverAfterCancel(t *testing.T) {
	const n, queue = 4, "cancel-recover"
	f := cancelSetup(t, queue, n)
	//lint:ignore SA1019 basic.recover is the method under test; RabbitMQ still serves it
	require.NoError(t, f.ch.Recover(true))
	f.requireOpen(t)
	// basic.recover requeues every unacked delivery on the channel, the
	// cancelled consumer's included; they come back to the live one once each.
	consRecv(t, f.live, n, func(_ int, d amqp.Delivery) {
		require.True(t, d.Redelivered)
		require.NoError(t, d.Ack(false))
	})
	consExpectNone(t, f.live, 300*time.Millisecond, "after the recovered ones")
	f.requireOpen(t)
	consRequireSettled(t, f.node, queue)
	require.Zero(t, f.lateIgnored(t))
}

func TestMultipleNackAfterCancel(t *testing.T) {
	const n = 4
	t.Run("drop", func(t *testing.T) {
		const queue = "cancel-nack-drop"
		f := cancelSetup(t, queue, n)
		require.NoError(t, f.ch.Nack(f.oldTags[n-1], true, false))
		f.requireOpen(t)
		consRequireSettled(t, f.node, queue)
		require.Zero(t, f.lateIgnored(t))
		consExpectNone(t, f.live, 300*time.Millisecond, "after the dropping nack")
	})
	t.Run("requeue", func(t *testing.T) {
		const queue = "cancel-nack-requeue"
		f := cancelSetup(t, queue, n)
		require.NoError(t, f.ch.Nack(f.oldTags[n-1], true, true))
		f.requireOpen(t)
		consRecv(t, f.live, n, func(_ int, d amqp.Delivery) { require.NoError(t, d.Ack(false)) })
		consExpectNone(t, f.live, 300*time.Millisecond, "after the requeued ones")
		f.requireOpen(t)
		consRequireSettled(t, f.node, queue)
		require.Zero(t, f.lateIgnored(t))
	})
}

func TestChannelCloseRequeuesCancelledDeliveries(t *testing.T) {
	const n, queue = 4, "cancel-close"
	f := cancelSetup(t, queue, n)
	require.NoError(t, f.ch.Ack(f.oldTags[0], false))
	require.NoError(t, f.ch.Close())
	waitClusterQueueDepth(t, f.node, queue, n-1, 0)
}

// The live diff against RabbitMQ 4.4 (pf4-rmq-1): prefetch 50, 2000 messages,
// cancel after 10 deliveries, then ack every delivery received before
// cancel-ok. RabbitMQ: 50 received, ready 1950 after cancel-ok, after the acks
// and after the channel's close.
func TestAcksAfterCancelSettleLikeRabbitMQ(t *testing.T) {
	const total, prefetch, queue = 2000, 50, "cancel-rmq-diff"
	node := startConsLocal(t)
	conn := node.dial(t)
	setup := openClusterChannel(t, conn)
	consDeclare(t, setup, queue, nil)
	require.NoError(t, consPublish(setup, queue, 0, total, 16))
	ch := openClusterChannel(t, conn)
	require.NoError(t, ch.Qos(prefetch, 0, false))
	deliveries, err := ch.Consume(queue, "diff", false, false, false, false, nil)
	require.NoError(t, err)
	var tags []uint64
	consRecv(t, deliveries, 10, func(_ int, d amqp.Delivery) { tags = append(tags, d.DeliveryTag) })
	require.NoError(t, ch.Cancel("diff", false))
	for d := range deliveries { // closed by the client library at cancel-ok
		tags = append(tags, d.DeliveryTag)
	}
	require.LessOrEqual(t, len(tags), prefetch)
	waitClusterQueueDepth(t, node, queue, uint64(total-len(tags)), uint64(len(tags)))
	for _, tag := range tags {
		require.NoError(t, ch.Ack(tag, false))
	}
	waitClusterQueueDepth(t, node, queue, uint64(total-len(tags)), 0)
	require.NoError(t, ch.Close())
	waitClusterQueueDepth(t, node, queue, uint64(total-len(tags)), 0)
}
