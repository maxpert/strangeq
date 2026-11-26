package main

import (
	"testing"
	"time"

	"github.com/maxpert/amqp-go/server"
	amqp "github.com/rabbitmq/amqp091-go"
	"github.com/stretchr/testify/require"
)

// Settlements that reach a delivery of a consumer the client already
// cancelled. The cluster requeues those deliveries at basic.cancel, so their
// settlement is ignored and counted; it must never close the connection, and
// the live deliveries the same frame covers settle normally.

type cancelFixture struct {
	node     *testClusterBroker
	conn     *amqp.Connection
	ch       *amqp.Channel
	live     <-chan amqp.Delivery
	oldTags  []uint64 // deliveries of the cancelled consumer
	liveTags []uint64 // the same messages, redelivered to the live consumer
	closed   chan *amqp.Error
}

// cancelSetup consumes n messages as "cancel-old" (tags 1..n), cancels it, then
// consumes them again as "cancel-new" on the same channel (tags n+1..2n).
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

	f.live, err = f.ch.Consume(queue, "cancel-new", false, false, false, false, nil)
	require.NoError(t, err)
	consRecv(t, f.live, n, func(_ int, d amqp.Delivery) {
		require.True(t, d.Redelivered, "seq %d: cancel requeued it", consSeq(d))
		f.liveTags = append(f.liveTags, d.DeliveryTag)
	})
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
	before := f.lateIgnored(t)
	require.NoError(t, f.ch.Ack(f.liveTags[n-1], true))
	f.requireOpen(t)
	require.EqualValues(t, n, f.lateIgnored(t)-before, "each cancelled delivery is ignored and counted")
	consRequireSettled(t, f.node, queue)
	consExpectNone(t, f.live, 300*time.Millisecond, "after the multiple ack")
}

func TestRequeueRejectAndNackAfterCancel(t *testing.T) {
	const n, queue = 4, "cancel-requeue"
	f := cancelSetup(t, queue, n)
	before := f.lateIgnored(t)
	require.NoError(t, f.ch.Nack(f.oldTags[0], false, true))
	require.NoError(t, f.ch.Reject(f.oldTags[1], true))
	f.requireOpen(t)
	require.EqualValues(t, 2, f.lateIgnored(t)-before)
	consExpectNone(t, f.live, 300*time.Millisecond, "an ignored requeue redelivers nothing")
	for _, tag := range f.liveTags {
		require.NoError(t, f.ch.Ack(tag, false))
	}
	f.requireOpen(t)
	consRequireSettled(t, f.node, queue)
}

func TestRecoverAfterCancel(t *testing.T) {
	const n, queue = 4, "cancel-recover"
	f := cancelSetup(t, queue, n)
	before := f.lateIgnored(t)
	//lint:ignore SA1019 basic.recover is the method under test; RabbitMQ still serves it
	require.NoError(t, f.ch.Recover(true))
	f.requireOpen(t)
	require.EqualValues(t, n, f.lateIgnored(t)-before)
	// The live consumer's deliveries are requeued and come back once each.
	consRecv(t, f.live, n, func(_ int, d amqp.Delivery) {
		require.True(t, d.Redelivered)
		require.NoError(t, d.Ack(false))
	})
	consExpectNone(t, f.live, 300*time.Millisecond, "after the recovered ones")
	f.requireOpen(t)
	consRequireSettled(t, f.node, queue)
}

func TestMultipleNackAfterCancel(t *testing.T) {
	const n = 4
	t.Run("drop", func(t *testing.T) {
		const queue = "cancel-nack-drop"
		f := cancelSetup(t, queue, n)
		before := f.lateIgnored(t)
		require.NoError(t, f.ch.Nack(f.liveTags[n-1], true, false))
		f.requireOpen(t)
		require.EqualValues(t, n, f.lateIgnored(t)-before)
		consRequireSettled(t, f.node, queue)
		consExpectNone(t, f.live, 300*time.Millisecond, "after the dropping nack")
	})
	t.Run("requeue", func(t *testing.T) {
		const queue = "cancel-nack-requeue"
		f := cancelSetup(t, queue, n)
		before := f.lateIgnored(t)
		require.NoError(t, f.ch.Nack(f.liveTags[n-1], true, true))
		f.requireOpen(t)
		require.EqualValues(t, n, f.lateIgnored(t)-before)
		consRecv(t, f.live, n, func(_ int, d amqp.Delivery) { require.NoError(t, d.Ack(false)) })
		consExpectNone(t, f.live, 300*time.Millisecond, "after the requeued ones")
		f.requireOpen(t)
		consRequireSettled(t, f.node, queue)
	})
}
