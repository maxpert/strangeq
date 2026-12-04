package main

import (
	"context"
	"encoding/binary"
	"fmt"
	"sort"
	"testing"
	"time"

	"github.com/maxpert/amqp-go/config"
	"github.com/maxpert/amqp-go/interfaces"
	amqp "github.com/rabbitmq/amqp091-go"
	"github.com/stretchr/testify/require"
)

// Consume-path proofs. They use only the AMQP wire (plus the
// committed queue depth) and must hold before and after the async-settle change.
// Message bodies start with an 8-byte big-endian sequence number.

const consIdle = 30 * time.Second

func startConsLocal(t *testing.T) *testClusterBroker {
	t.Helper()
	nodes := newTestCluster(t, 1, 1, 1)
	nodes[0].config.Cluster = config.ClusterConfig{Local: true, Shards: 1}
	nodes[0].config.Storage.Durability = interfaces.DurabilityProcess
	nodes[0].start(t)
	return &nodes[0]
}

func startConsCluster(t *testing.T) []testClusterBroker {
	t.Helper()
	nodes := newTestCluster(t, 3, 3, 2)
	for i := range nodes {
		_, err := openCluster(nodes[i].config, true)
		require.NoError(t, err)
	}
	for i := range nodes {
		nodes[i].start(t)
	}
	for i := range nodes {
		waitClusterBroker(t, &nodes[i])
	}
	return nodes
}

func consBody(seq, size int) []byte {
	b := make([]byte, max(size, 8))
	binary.BigEndian.PutUint64(b, uint64(seq))
	return b
}

func consSeq(d amqp.Delivery) int { return int(binary.BigEndian.Uint64(d.Body)) }

// consPublish publishes seqs from..to-1 on a confirm channel with a window of
// 512 and returns an error unless every one is confirmed.
func consPublish(ch *amqp.Channel, queue string, from, to, size int) error {
	if err := ch.Confirm(false); err != nil {
		return err
	}
	confirms := ch.NotifyPublish(make(chan amqp.Confirmation, 1024))
	pending := 0
	wait := func() error {
		select {
		case c, ok := <-confirms:
			if !ok {
				return fmt.Errorf("confirm channel closed with %d pending", pending)
			}
			if !c.Ack {
				return fmt.Errorf("publish tag %d nacked", c.DeliveryTag)
			}
			pending--
			return nil
		case <-time.After(consIdle):
			return fmt.Errorf("no confirm for %v with %d pending", consIdle, pending)
		}
	}
	for seq := from; seq < to; seq++ {
		if pending >= 512 {
			if err := wait(); err != nil {
				return err
			}
		}
		err := ch.PublishWithContext(context.Background(), "", queue, false, false,
			amqp.Publishing{DeliveryMode: amqp.Persistent, Body: consBody(seq, size)})
		if err != nil {
			return err
		}
		pending++
	}
	for pending > 0 {
		if err := wait(); err != nil {
			return err
		}
	}
	return nil
}

func consDeclare(t *testing.T, ch *amqp.Channel, queue string, args amqp.Table) {
	t.Helper()
	_, err := ch.QueueDeclare(queue, true, false, false, false, args)
	require.NoError(t, err)
}

// consRecv reads n deliveries, failing on a closed channel or an idle gap.
func consRecv(t *testing.T, deliveries <-chan amqp.Delivery, n int, each func(i int, d amqp.Delivery)) {
	t.Helper()
	idle := time.NewTimer(consIdle)
	defer idle.Stop()
	for i := 0; i < n; i++ {
		select {
		case d, ok := <-deliveries:
			require.True(t, ok, "deliveries closed after %d of %d", i, n)
			each(i, d)
			idle.Reset(consIdle)
		case <-idle.C:
			t.Fatalf("no delivery for %v after %d of %d", consIdle, i, n)
		}
	}
}

// consMarker is the sequence of a marker message.
const consMarker = 1 << 30

// consExpectNone shows that deliveries gets nothing more from queue: it
// publishes a marker through conn and requires the marker to be the next
// delivery. Whatever the queue held, or got back, before the marker would be
// delivered ahead of it, so no wait is needed. The consumer must have credit
// for one more delivery; with ack it acknowledges the marker.
func consExpectNone(t *testing.T, conn *amqp.Connection, queue string, deliveries <-chan amqp.Delivery, ack bool, what string) {
	t.Helper()
	ch, err := conn.Channel()
	require.NoError(t, err)
	require.NoError(t, ch.PublishWithContext(t.Context(), "", queue, false, false, amqp.Publishing{Body: consBody(consMarker, 8)}))
	require.NoError(t, ch.Close())
	select {
	case d, ok := <-deliveries:
		require.True(t, ok, "%s: deliveries closed before the marker", what)
		require.Equal(t, consMarker, consSeq(d), "%s: unexpected delivery tag %d redelivered=%v", what, d.DeliveryTag, d.Redelivered)
		if ack {
			require.NoError(t, d.Ack(false))
		}
	case <-time.After(consIdle):
		t.Fatalf("%s: the marker never arrived", what)
	}
}

// consRequireExactlyOnce checks that counts hold seqs from..to-1 once each.
func consRequireExactlyOnce(t *testing.T, counts map[int]int, from, to int, what string) {
	t.Helper()
	missing, dup := 0, 0
	for s := from; s < to; s++ {
		switch n := counts[s]; {
		case n == 0:
			missing++
		case n > 1:
			dup += n - 1
		}
	}
	extra := 0
	for s, n := range counts {
		if s < from || s >= to {
			extra += n
		}
	}
	require.Zero(t, missing, "%s: missing", what)
	require.Zero(t, dup, "%s: duplicate deliveries", what)
	require.Zero(t, extra, "%s: out-of-range deliveries", what)
}

func consRequireSettled(t *testing.T, n *testClusterBroker, queue string) {
	t.Helper()
	waitClusterQueueDepth(t, n, queue, 0, 0)
}

func consConsume(t *testing.T, ch *amqp.Channel, queue string, prefetch int, autoAck bool) <-chan amqp.Delivery {
	t.Helper()
	require.NoError(t, ch.Qos(prefetch, 0, false))
	deliveries, err := ch.Consume(queue, "", autoAck, false, false, false, nil)
	require.NoError(t, err)
	return deliveries
}

// TestAckThenChannelCloseLeavesNothing covers case 1: 10k x 1 KiB, per-message ack, then channel.close at once and reopen:
// depth 0 and nothing redelivered.
func TestAckThenChannelCloseLeavesNothing(t *testing.T) {
	const total, queue = 10_000, "consume-1"
	n := startConsLocal(t)
	conn := n.dial(t)
	pub := openClusterChannel(t, conn)
	consDeclare(t, pub, queue, nil)
	require.NoError(t, consPublish(pub, queue, 0, total, 1024))

	ch, err := conn.Channel()
	require.NoError(t, err)
	deliveries := consConsume(t, ch, queue, 256, false)
	counts := map[int]int{}
	consRecv(t, deliveries, total, func(_ int, d amqp.Delivery) {
		counts[consSeq(d)]++
		require.NoError(t, d.Ack(false))
	})
	consRequireExactlyOnce(t, counts, 0, total, "first pass")
	require.NoError(t, ch.Close())

	consRequireSettled(t, n, queue)
	again := openClusterChannel(t, conn)
	consExpectNone(t, conn, queue, consConsume(t, again, queue, 256, false), true, "reopened consumer")
}

// TestUnknownTagKeepsPriorAcks covers case 2: after 50 acks an unknown tag closes the channel with 406. The 50 acked
// stay gone; the other 150 come back with redelivered=true.
func TestUnknownTagKeepsPriorAcks(t *testing.T) {
	const total, acked, queue = 200, 50, "consume-2"
	n := startConsLocal(t)
	conn := n.dial(t)
	setup := openClusterChannel(t, conn)
	consDeclare(t, setup, queue, nil)
	require.NoError(t, consPublish(setup, queue, 0, total, 1024))

	ch, err := conn.Channel()
	require.NoError(t, err)
	closed := ch.NotifyClose(make(chan *amqp.Error, 1))
	deliveries := consConsume(t, ch, queue, 0, false)
	var maxTag uint64
	ackedSeqs := map[int]bool{}
	consRecv(t, deliveries, total, func(i int, d amqp.Delivery) {
		maxTag = max(maxTag, d.DeliveryTag)
		require.False(t, d.Redelivered)
		if i < acked {
			ackedSeqs[consSeq(d)] = true
			require.NoError(t, d.Ack(false))
		}
	})
	require.Len(t, ackedSeqs, acked)
	require.NoError(t, ch.Ack(maxTag+1000, false))
	select {
	case e := <-closed:
		require.NotNil(t, e)
		require.Equal(t, 406, e.Code, "unknown delivery tag: %v", e)
	case <-time.After(10 * time.Second):
		t.Fatal("channel not closed after an ack of an unknown tag")
	}

	again := openClusterChannel(t, conn)
	counts := map[int]int{}
	deliveries = consConsume(t, again, queue, 0, false)
	consRecv(t, deliveries, total-acked, func(_ int, d amqp.Delivery) {
		counts[consSeq(d)]++
		require.False(t, ackedSeqs[consSeq(d)], "acked seq %d redelivered", consSeq(d))
		require.True(t, d.Redelivered, "seq %d not flagged redelivered", consSeq(d))
		require.NoError(t, d.Ack(false))
	})
	consExpectNone(t, conn, queue, deliveries, true, "after the 150")
	require.Len(t, counts, total-acked)
	consRequireSettled(t, n, queue)
}

// TestCancelReleasesOnlyUnacked covers case 3: ack 100 of 200, then basic.cancel. As in RabbitMQ, the cancel leaves
// the 100 unacked on the first channel; its close releases them, and a second consumer gets exactly those 100.
func TestCancelReleasesOnlyUnacked(t *testing.T) {
	const total, acked, queue = 200, 100, "consume-3"
	n := startConsLocal(t)
	conn := n.dial(t)
	setup := openClusterChannel(t, conn)
	consDeclare(t, setup, queue, nil)
	require.NoError(t, consPublish(setup, queue, 0, total, 1024))

	first := openClusterChannel(t, conn)
	require.NoError(t, first.Qos(0, 0, false))
	deliveries, err := first.Consume(queue, "consume-3-first", false, false, false, false, nil)
	require.NoError(t, err)
	ackedSeqs := map[int]bool{}
	consRecv(t, deliveries, total, func(i int, d amqp.Delivery) {
		if i < acked {
			ackedSeqs[consSeq(d)] = true
			require.NoError(t, d.Ack(false))
		}
	})
	require.NoError(t, first.Cancel("consume-3-first", false))

	second := openClusterChannel(t, conn)
	counts := map[int]int{}
	got := consConsume(t, second, queue, 0, false)
	consExpectNone(t, conn, queue, got, true, "the canceled consumer's channel still holds the 100")
	require.NoError(t, first.Close())
	consRecv(t, got, total-acked, func(_ int, d amqp.Delivery) {
		counts[consSeq(d)]++
		require.False(t, ackedSeqs[consSeq(d)], "acked seq %d redelivered", consSeq(d))
		require.True(t, d.Redelivered, "seq %d not flagged redelivered", consSeq(d))
		require.NoError(t, d.Ack(false))
	})
	consExpectNone(t, conn, queue, got, true, "after the 100")
	require.Len(t, counts, total-acked)
	consRequireSettled(t, n, queue)
}

// TestNoAckExactlyOnce covers case 4: a noAck consumer sees 50k messages exactly once.
func TestNoAckExactlyOnce(t *testing.T) {
	const total, queue = 50_000, "consume-4"
	n := startConsLocal(t)
	conn := n.dial(t)
	pub := openClusterChannel(t, conn)
	consDeclare(t, pub, queue, nil)
	require.NoError(t, consPublish(pub, queue, 0, total, 1024))

	ch := openClusterChannel(t, conn)
	deliveries := consConsume(t, ch, queue, 0, true)
	counts := make(map[int]int, total)
	consRecv(t, deliveries, total, func(_ int, d amqp.Delivery) { counts[consSeq(d)]++ })
	consRequireExactlyOnce(t, counts, 0, total, "noAck")
	consExpectNone(t, conn, queue, deliveries, false, "after noAck drain")
	consRequireSettled(t, n, queue)
}

// TestConfirmPublisherAndAckConsumerOneConnection covers case 5: one connection, a confirm publisher and a per-ack consumer on two
// channels run together: 20k all confirmed and consumed once.
func TestConfirmPublisherAndAckConsumerOneConnection(t *testing.T) {
	const total, queue = 20_000, "consume-5"
	n := startConsLocal(t)
	conn := n.dial(t)
	pub := openClusterChannel(t, conn)
	con := openClusterChannel(t, conn)
	consDeclare(t, pub, queue, nil)

	deliveries := consConsume(t, con, queue, 256, false)
	done := make(chan error, 1)
	go func() { done <- consPublish(pub, queue, 0, total, 1024) }()
	counts := make(map[int]int, total)
	consRecv(t, deliveries, total, func(_ int, d amqp.Delivery) {
		counts[consSeq(d)]++
		require.NoError(t, d.Ack(false))
	})
	select {
	case err := <-done:
		require.NoError(t, err, "publisher")
	case <-time.After(consIdle):
		t.Fatal("publisher did not finish")
	}
	consRequireExactlyOnce(t, counts, 0, total, "mixed channels")
	consExpectNone(t, conn, queue, deliveries, true, "after the 20k")
	consRequireSettled(t, n, queue)
}

// TestNonLeaderGatewayConsumer covers case 6: three nodes; the consumer sits on a gateway that doesn't lead the
// queue's shard, so acks travel as forwarded commands. 10k exactly once.
func TestNonLeaderGatewayConsumer(t *testing.T) {
	const total, queue = 10_000, "consume-6"
	nodes := startConsCluster(t)
	leader := waitShardLeader(t, nodes, queue, -1, true)
	gw := &nodes[(leader+1)%len(nodes)]
	t.Logf("queue %s leader node %d, consumer gateway node %d", queue, leader+1, (leader+1)%len(nodes)+1)

	pubConn := nodes[leader].dial(t)
	pub := openClusterChannel(t, pubConn)
	consDeclare(t, pub, queue, nil)
	require.NoError(t, consPublish(pub, queue, 0, total, 1024))

	conn := gw.dial(t)
	ch := openClusterChannel(t, conn)
	deliveries := consConsume(t, ch, queue, 256, false)
	counts := make(map[int]int, total)
	consRecv(t, deliveries, total, func(_ int, d amqp.Delivery) {
		counts[consSeq(d)]++
		require.NoError(t, d.Ack(false))
	})
	consRequireExactlyOnce(t, counts, 0, total, "non-leader gateway")
	consExpectNone(t, conn, queue, deliveries, true, "after the 10k")
	require.NoError(t, ch.Close())
	consRequireSettled(t, &nodes[leader], queue)
}

// TestRejectToDeadLetterExactlyOnce covers case 7: reject requeue=false into a DLX; every one of 5k lands in the DLQ once.
func TestRejectToDeadLetterExactlyOnce(t *testing.T) {
	const total, source, dlq, exchange = 5_000, "consume-7-src", "consume-7-dlq", "consume-7-dlx"
	n := startConsLocal(t)
	conn := n.dial(t)
	ch := openClusterChannel(t, conn)
	require.NoError(t, ch.ExchangeDeclare(exchange, "direct", true, false, false, false, nil))
	consDeclare(t, ch, dlq, nil)
	require.NoError(t, ch.QueueBind(dlq, "dead", exchange, false, nil))
	consDeclare(t, ch, source, clusterDeadLetterArguments(exchange, "dead"))
	require.NoError(t, consPublish(ch, source, 0, total, 1024))

	rejecter := openClusterChannel(t, conn)
	deliveries := consConsume(t, rejecter, source, 256, false)
	consRecv(t, deliveries, total, func(_ int, d amqp.Delivery) { require.NoError(t, d.Reject(false)) })

	reader := openClusterChannel(t, conn)
	got := consConsume(t, reader, dlq, 256, false)
	counts := make(map[int]int, total)
	consRecv(t, got, total, func(_ int, d amqp.Delivery) {
		counts[consSeq(d)]++
		require.NoError(t, d.Ack(false))
	})
	consRequireExactlyOnce(t, counts, 0, total, "dead-letter queue")
	consExpectNone(t, conn, dlq, got, true, "after the 5k in the DLQ")
	consRequireSettled(t, n, source)
	consRequireSettled(t, n, dlq)
}

// TestAckThenCloseChannelAndConnection covers case 8: the perftest pattern. Prefill, per-message acks (prefetch 100)
// until a cutoff in mid-stream, return, ch.Close, conn.Close. No acked message
// may come back, and exactly the unconsumed rest stays ready. Each shape runs
// once: every ack is written before channel.close, and the frame processor
// settles gathered acks before it handles any other method, so a repeat of
// the same sequence only re-samples scheduling.
func TestAckThenCloseChannelAndConnection(t *testing.T) {
	const total = 20_000
	n := startConsLocal(t)
	probe := n.dial(t)
	probeCh := openClusterChannel(t, probe)
	for _, shape := range []struct {
		name   string
		cutoff int
	}{{"consume-all", total}, {"cutoff-midstream", 12_000}} {
		t.Run(shape.name, func(t *testing.T) { consAckThenClose(t, n, probe, probeCh, shape.name, shape.cutoff, total) })
	}
}

func consAckThenClose(t *testing.T, n *testClusterBroker, probe *amqp.Connection, probeCh *amqp.Channel, name string, cutoff, total int) {
	queue := "consume-8-" + name
	consDeclare(t, probeCh, queue, nil)
	pubCh, err := probe.Channel()
	require.NoError(t, err)
	require.NoError(t, consPublish(pubCh, queue, 0, total, 1024))
	require.NoError(t, pubCh.Close())

	conn, err := amqp.Dial(n.amqpURL())
	require.NoError(t, err)
	ch, err := conn.Channel()
	require.NoError(t, err)
	deliveries := consConsume(t, ch, queue, 100, false)
	acked := make(map[int]bool, cutoff)
	consRecv(t, deliveries, cutoff, func(_ int, d amqp.Delivery) {
		acked[consSeq(d)] = true
		require.NoError(t, d.Ack(false))
	})
	require.NoError(t, ch.Close())
	require.NoError(t, conn.Close())

	var ready uint64
	require.Eventually(t, func() bool {
		var err error
		var unacked uint64
		ready, unacked, err = pdDepth(n, queue)
		return err == nil && unacked == 0
	}, 10*time.Second, 20*time.Millisecond, "unacked never reached 0")

	require.Equal(t, uint64(total-cutoff), ready, "ready count")
	drain := openClusterChannel(t, probe)
	got := consConsume(t, drain, queue, 0, true)
	var requeuedAcked []int
	consRecv(t, got, total-cutoff, func(_ int, d amqp.Delivery) {
		if acked[consSeq(d)] {
			requeuedAcked = append(requeuedAcked, consSeq(d))
		}
	})
	sort.Ints(requeuedAcked)
	require.Empty(t, requeuedAcked, "acked messages were redelivered")
}
