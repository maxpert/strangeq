package main

import (
	"errors"
	"fmt"
	"net"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/maxpert/amqp-go/config"
	"github.com/maxpert/amqp-go/interfaces"
	"github.com/maxpert/amqp-go/server"
	amqp "github.com/rabbitmq/amqp091-go"
	"github.com/stretchr/testify/require"
)

// Black-box push-delivery proofs. The AMQP wire and the committed queue depth are the
// only evidence, plus the gateway's two counters: ConsumerClaimCommands (claims
// issued by consumer sessions) and PushPages (assignment pages taken from the
// leader). Message bodies start with an 8-byte sequence number (consBody).

// pushEnv is a started cluster (or one lone process node) whose brokers are
// kept, so a test can read each gateway's counters.
type pushEnv struct {
	t       *testing.T
	nodes   []testClusterBroker
	brokers []*server.ClusterBroker
	local   bool
}

func newPushCluster(t *testing.T, shards uint64) *pushEnv {
	t.Helper()
	e := &pushEnv{t: t, nodes: newTestCluster(t, 3, 3, shards)}
	e.brokers = make([]*server.ClusterBroker, len(e.nodes))
	for i := range e.nodes {
		_, err := openCluster(e.nodes[i].config, true)
		require.NoError(t, err)
	}
	e.startAll()
	return e
}

func newPushLocal(t *testing.T) *pushEnv {
	t.Helper()
	e := &pushEnv{t: t, nodes: newTestCluster(t, 1, 1, 1), local: true}
	e.nodes[0].config.Cluster = config.ClusterConfig{Local: true, Shards: 1}
	e.nodes[0].config.Storage.Durability = interfaces.DurabilityProcess
	e.brokers = make([]*server.ClusterBroker, 1)
	e.startAll()
	return e
}

func (e *pushEnv) startAll() {
	for i := range e.nodes {
		e.startNode(i)
	}
	for i := range e.nodes {
		waitClusterBroker(e.t, &e.nodes[i])
	}
}

func (e *pushEnv) startNode(i int) {
	t, f := e.t, &e.nodes[i]
	t.Helper()
	require.NoError(t, f.config.Validate())
	n, err := openCluster(f.config, false)
	require.NoError(t, err)
	f.node = n
	e.brokers[i] = server.NewClusterBroker(n)
	b, err := server.NewServerBuilder().WithConfig(f.config).WithUnifiedBroker(e.brokers[i]).Build()
	require.NoError(t, err)
	f.broker = b
	go func() { _ = b.Start() }()
	require.Eventually(t, b.IsListening, 4*time.Second, 10*time.Millisecond)
}

// gateway is the node a client connects to: the one lone node, or a follower of
// the queue's shard, so polls cross the peer wait path.
func (e *pushEnv) gateway(queue string) (*testClusterBroker, int) {
	if e.local {
		return &e.nodes[0], 0
	}
	leader := waitShardLeader(e.t, e.nodes, queue, -1, true)
	i := (leader + 1) % len(e.nodes)
	return &e.nodes[i], leader
}

func (e *pushEnv) claims() (n uint64) {
	for _, b := range e.brokers {
		n += b.ConsumerClaimCommands()
	}
	return n
}

func (e *pushEnv) pushPages() (n uint64) {
	for _, b := range e.brokers {
		n += b.PushPages()
	}
	return n
}

// pushRecord notes a delivery by message sequence, with the redelivered flags in
// arrival order.
type pushRecord map[int][]bool

func (r pushRecord) add(d amqp.Delivery) int {
	seq := consSeq(d)
	r[seq] = append(r[seq], d.Redelivered)
	return seq
}

// pushPublishConfirmed publishes seqs from..to-1 on a fresh confirm channel.
func pushPublishConfirmed(t *testing.T, conn *amqp.Connection, queue string, from, to, size int) {
	t.Helper()
	ch, err := conn.Channel()
	require.NoError(t, err)
	require.NoError(t, consPublish(ch, queue, from, to, size))
	require.NoError(t, ch.Close())
}

// TestPushConsumerIssuesNoClaims is the push-delivery proof: on a cluster a consumer
// that acks and rejects to a dead-letter queue takes every message through
// assignment pages and issues no claim command. Without push assignments the counter would be the
// claims the same workload issues, and PushPages would stay zero.
func TestPushConsumerIssuesNoClaims(t *testing.T) {
	const total, size, source, dead = 400, 64 << 10, "push-claims-src", "push-claims-dlq"
	env := newPushCluster(t, 2)
	gw, _ := env.gateway(source)
	conn := gw.dial(t)
	admin := openClusterChannel(t, conn)
	consDeclare(t, admin, dead, nil)
	consDeclare(t, admin, source, clusterDeadLetterArguments("", dead))
	waitClusterQueueDepth(t, gw, source, 0, 0)

	deadCh := openClusterChannel(t, conn)
	deadDeliveries := consConsume(t, deadCh, dead, 64, false)
	sourceCh := openClusterChannel(t, conn)
	sourceDeliveries := consConsume(t, sourceCh, source, 64, false)

	published := make(chan error, 1)
	go func() {
		ch, err := conn.Channel()
		if err == nil {
			err = consPublish(ch, source, 0, total, size)
		}
		published <- err
	}()

	deadSeen := map[int]int{}
	var deadWG sync.WaitGroup
	deadWG.Add(1)
	var deadErr error
	go func() {
		defer deadWG.Done()
		timeout := time.NewTimer(2 * time.Minute)
		defer timeout.Stop()
		for len(deadSeen) < total/2 {
			select {
			case d, ok := <-deadDeliveries:
				if !ok {
					deadErr = errors.New("dead-letter deliveries closed")
					return
				}
				deadSeen[consSeq(d)]++
				if err := d.Ack(false); err != nil {
					deadErr = err
					return
				}
			case <-timeout.C:
				deadErr = fmt.Errorf("dead-letter consumer saw %d of %d", len(deadSeen), total/2)
				return
			}
		}
	}()

	sourceSeen := map[int]int{}
	consRecv(t, sourceDeliveries, total, func(_ int, d amqp.Delivery) {
		require.False(t, d.Redelivered, "seq %d", consSeq(d))
		seq := consSeq(d)
		sourceSeen[seq]++
		if seq%2 == 0 {
			require.NoError(t, d.Ack(false))
		} else {
			require.NoError(t, d.Reject(false))
		}
	})
	require.NoError(t, <-published)
	deadWG.Wait()
	require.NoError(t, deadErr)

	consRequireExactlyOnce(t, sourceSeen, 0, total, "source")
	for seq := range total {
		want := 0
		if seq%2 == 1 {
			want = 1
		}
		require.Equal(t, want, deadSeen[seq], "dead-letter deliveries of seq %d", seq)
	}
	waitClusterQueueDepth(t, gw, source, 0, 0)
	waitClusterQueueDepth(t, gw, dead, 0, 0)
	require.Zero(t, env.claims(), "a push consumer issues no claim command")
	require.Positive(t, env.pushPages(), "the consumers must take assignment pages")
	t.Logf("claims=%d push pages=%d", env.claims(), env.pushPages())
}

// TestLeaderFailoverRedeliversUnackedOnce holds unacknowledged deliveries
// across the loss of a node. Whatever the client acknowledged before the loss
// is never delivered again; whatever it held is delivered at most once more,
// flagged redelivered; every confirmed message is delivered.
func TestLeaderFailoverRedeliversUnackedOnce(t *testing.T) {
	const prefetch, first = 16, 60
	hold := func(i int) bool { return i%8 == 0 }

	// consumeFirst reads the first 60 deliveries in order, acks all but every
	// eighth, and waits until the committed depth shows the acks and the full
	// prefetch window assigned.
	consumeFirst := func(t *testing.T, gw *testClusterBroker, queue string, total int, rec pushRecord) (conn *amqp.Connection, deliveries <-chan amqp.Delivery, held []amqp.Delivery) {
		conn = gw.dial(t)
		pub := openClusterChannel(t, conn)
		consDeclare(t, pub, queue, nil)
		require.NoError(t, consPublish(pub, queue, 0, total, 1024))
		ch := openClusterChannel(t, conn)
		deliveries = consConsume(t, ch, queue, prefetch, false)
		acked := 0
		consRecv(t, deliveries, first, func(i int, d amqp.Delivery) {
			require.Equal(t, i, rec.add(d), "delivery order")
			require.False(t, d.Redelivered)
			if hold(i) {
				held = append(held, d)
				return
			}
			acked++
			require.NoError(t, d.Ack(false))
		})
		waitClusterQueueDepth(t, gw, queue, uint64(total-acked-prefetch), prefetch)
		return conn, deliveries, held
	}

	t.Run("leader lost, gateway survives", func(t *testing.T) {
		const queue, total = "push-leader-loss", 120
		env := newPushCluster(t, 1)
		gw, leader := env.gateway(queue)
		rec := pushRecord{}
		conn, deliveries, held := consumeFirst(t, gw, queue, total, rec)
		require.Len(t, held, 8)

		env.nodes[leader].close(t)
		for _, d := range held {
			require.NoError(t, d.Ack(false))
		}
		timeout := time.After(90 * time.Second)
		receive := func(d amqp.Delivery) {
			rec.add(d)
			require.NoError(t, d.Ack(false))
		}
		for len(rec) < total {
			select {
			case d, ok := <-deliveries:
				require.True(t, ok, "the consumer stream must survive the leader loss")
				receive(d)
			case <-timeout:
				t.Fatalf("delivered %d of %d after the leader loss", len(rec), total)
			}
		}
		// Every redelivery the loss caused is queued ahead of a marker
		// published now.
		marker, err := conn.Channel()
		require.NoError(t, err)
		require.NoError(t, marker.PublishWithContext(t.Context(), "", queue, false, false, amqp.Publishing{Body: consBody(consMarker, 8)}))
		require.NoError(t, marker.Close())
		for {
			d, ok := <-deliveries
			require.True(t, ok, "the consumer stream must survive the leader loss")
			if consSeq(d) == consMarker {
				require.NoError(t, d.Ack(false))
				break
			}
			receive(d)
		}

		redelivered := 0
		for seq := range total {
			flags := rec[seq]
			require.NotEmpty(t, flags, "seq %d never delivered", seq)
			require.False(t, flags[0], "seq %d first delivery flagged redelivered", seq)
			for _, f := range flags[1:] {
				require.True(t, f, "seq %d repeated without the redelivered flag", seq)
			}
			require.LessOrEqual(t, len(flags), 2, "seq %d delivered more than twice", seq)
			outstanding := seq < first && hold(seq) || seq >= first && seq < first+prefetch/2
			if !outstanding {
				require.Len(t, flags, 1, "seq %d was acknowledged before the loss yet came again", seq)
			}
			redelivered += len(flags) - 1
		}
		waitClusterQueueDepth(t, &env.nodes[(leader+1)%3], queue, 0, 0)
		t.Logf("redelivered after leader loss: %d", redelivered)
	})

	t.Run("gateway lost, leader survives", func(t *testing.T) {
		const queue, total = "push-gateway-loss", 100
		env := newPushCluster(t, 1)
		gw, leader := env.gateway(queue)
		rec := pushRecord{}
		_, _, held := consumeFirst(t, gw, queue, total, rec)
		require.Len(t, held, 8)

		gwIndex := (leader + 1) % 3
		env.nodes[gwIndex].close(t)
		survivor := &env.nodes[leader]
		survivorConn := survivor.dial(t)
		ch := openClusterChannel(t, survivorConn)
		again := consConsume(t, ch, queue, 200, false)

		// Everything not acknowledged comes back: the 8 held, the 8 assigned
		// but not yet read, and the 32 never assigned, in publish order. The
		// 16 the lost gateway's session held are requeued to their places at
		// the head, flagged.
		unacked := total - (first - len(held))
		got := pushRecord{}
		var order []int
		consRecv(t, again, unacked, func(_ int, d amqp.Delivery) {
			order = append(order, got.add(d))
			require.NoError(t, d.Ack(false))
		})
		consExpectNone(t, survivorConn, queue, again, true, "no further redelivery")
		require.True(t, slices.IsSorted(order), "redelivered in publish order: %v", order)
		flagged := 0
		for _, seq := range order {
			require.Len(t, got[seq], 1)
			outstanding := seq < first && hold(seq) || seq >= first && seq < first+prefetch/2
			require.Equal(t, outstanding, got[seq][0], "seq %d redelivered flag", seq)
			if outstanding {
				flagged++
			}
			require.False(t, seq < first && !hold(seq), "seq %d was acknowledged yet came again", seq)
		}
		require.Equal(t, len(held)+prefetch/2, flagged)
		waitClusterQueueDepth(t, survivor, queue, 0, 0)
	})
}

// TestWireSemantics runs the wire checklist against a 3-node
// cluster (a follower gateway polling the leader over the peer wait path) and
// a lone process node, which keeps the claim path (no peers to replicate to).
// Only the transport differs from the claim path: every behaviour here is what
// the claim path delivered.
func TestWireSemantics(t *testing.T) {
	for _, mode := range []struct {
		name  string
		start func(*testing.T) *pushEnv
	}{
		{"cluster", func(t *testing.T) *pushEnv { return newPushCluster(t, 2) }},
		{"lone-node", func(t *testing.T) *pushEnv { return newPushLocal(t) }},
	} {
		t.Run(mode.name, func(t *testing.T) {
			env := mode.start(t)
			cases := []struct {
				name string
				run  func(*testing.T, *pushEnv)
			}{
				{"prefetch", pushWirePrefetch},
				{"qos change mid-stream", pushWireQosChange},
				{"multiple ack", pushWireMultipleAck},
				{"nack requeue", pushWireNackRequeue},
				{"recover", pushWireRecover},
				{"cancel keeps unacked until close", pushWireCancel},
				{"connection loss", pushWireConnectionLoss},
				{"get mixed with push", pushWireGetMixed},
				{"noAck", pushWireNoAck},
				{"exclusive lock", pushWireExclusive},
			}
			for _, c := range cases {
				t.Run(c.name, func(t *testing.T) { c.run(t, env) })
			}
			if env.local {
				require.Zero(t, env.pushPages(), "a lone node keeps the claim path")
				require.Positive(t, env.claims(), "the manual consumers must have claimed")
			} else {
				require.Positive(t, env.pushPages(), "the manual consumers must have used the push path")
			}
		})
	}
}

// pushWireQueue declares queue and publishes seqs 0..n-1 (64 B bodies).
func pushWireQueue(t *testing.T, env *pushEnv, queue string, n int) (*testClusterBroker, *amqp.Connection) {
	t.Helper()
	gw, _ := env.gateway(queue)
	conn := gw.dial(t)
	admin := openClusterChannel(t, conn)
	consDeclare(t, admin, queue, nil)
	if n > 0 {
		pushPublishConfirmed(t, conn, queue, 0, n, 64)
	}
	return gw, conn
}

// pushNoClaims fails the test if a manual consumer issued a claim while run ran.
// A lone node claims by design, so it checks nothing there.
func pushNoClaims(t *testing.T, env *pushEnv) func() {
	if env.local {
		return func() {}
	}
	before := env.claims()
	return func() { require.Equal(t, before, env.claims(), "a manual consumer issued a claim command") }
}

func pushWirePrefetch(t *testing.T, env *pushEnv) {
	const queue = "push-wire-prefetch"
	defer pushNoClaims(t, env)()
	gw, conn := pushWireQueue(t, env, queue, 20)
	ch := openClusterChannel(t, conn)
	deliveries := consConsume(t, ch, queue, 5, false)
	var held []amqp.Delivery
	consRecv(t, deliveries, 5, func(i int, d amqp.Delivery) {
		require.Equal(t, i, consSeq(d))
		held = append(held, d)
	})
	// The committed state holds the consumer's assignments: five, no sixth.
	waitClusterQueueDepth(t, gw, queue, 15, 5)
	require.NoError(t, held[0].Ack(false))
	consRecv(t, deliveries, 1, func(_ int, d amqp.Delivery) { require.Equal(t, 5, consSeq(d)) })
	waitClusterQueueDepth(t, gw, queue, 14, 5) // one ack frees one delivery
	for _, d := range held[1:] {
		require.NoError(t, d.Ack(false))
	}
	consRecv(t, deliveries, 4, func(i int, d amqp.Delivery) { require.Equal(t, 6+i, consSeq(d)) })
}

// basic.qos with global=false sets the prefetch of the channel's next
// consumers only: RabbitMQ 4.4 rabbit_channel.erl handle_method basic.qos
// (global=false) stores conf.consumer_prefetch, which basic.consume reads; a
// running consumer keeps the credit it started with, raised or lowered.
func pushWireQosChange(t *testing.T, env *pushEnv) {
	const queue = "push-wire-qos"
	defer pushNoClaims(t, env)()
	gw, conn := pushWireQueue(t, env, queue, 30)
	ch := openClusterChannel(t, conn)
	deliveries := consConsume(t, ch, queue, 2, false)
	var held []amqp.Delivery
	take := func(n int) {
		consRecv(t, deliveries, n, func(_ int, d amqp.Delivery) {
			require.Equal(t, len(held), consSeq(d))
			held = append(held, d)
		})
	}
	// The committed state holds the consumers' assignments.
	take(2)
	waitClusterQueueDepth(t, gw, queue, 28, 2) // prefetch 2
	require.NoError(t, ch.Qos(6, 0, false))
	require.NoError(t, held[0].Ack(false))
	take(1)
	waitClusterQueueDepth(t, gw, queue, 27, 2) // a raised prefetch leaves the running consumer at 2
	require.NoError(t, ch.Qos(1, 0, false))
	require.NoError(t, held[1].Ack(false))
	take(1)
	waitClusterQueueDepth(t, gw, queue, 26, 2) // a lowered prefetch leaves the running consumer at 2
	// The channel's next consumer starts at the prefetch set last.
	next, err := ch.Consume(queue, "", false, false, false, false, nil)
	require.NoError(t, err)
	consRecv(t, next, 1, func(_ int, d amqp.Delivery) { require.Equal(t, len(held), consSeq(d)) })
	waitClusterQueueDepth(t, gw, queue, 25, 3) // the new consumer's prefetch of 1
}

func pushWireMultipleAck(t *testing.T, env *pushEnv) {
	const queue = "push-wire-multiack"
	defer pushNoClaims(t, env)()
	gw, conn := pushWireQueue(t, env, queue, 10)
	ch := openClusterChannel(t, conn)
	deliveries := consConsume(t, ch, queue, 10, false)
	var last amqp.Delivery
	consRecv(t, deliveries, 10, func(i int, d amqp.Delivery) {
		require.Equal(t, i, consSeq(d))
		last = d
	})
	require.NoError(t, last.Ack(true))
	waitClusterQueueDepth(t, gw, queue, 0, 0)
	pushPublishConfirmed(t, conn, queue, 10, 13, 64)
	consRecv(t, deliveries, 3, func(i int, d amqp.Delivery) {
		require.Equal(t, 10+i, consSeq(d))
		require.False(t, d.Redelivered)
	})
}

func pushWireNackRequeue(t *testing.T, env *pushEnv) {
	defer pushNoClaims(t, env)()
	t.Run("single", func(t *testing.T) {
		const queue = "push-wire-nack"
		gw, conn := pushWireQueue(t, env, queue, 3)
		ch := openClusterChannel(t, conn)
		deliveries := consConsume(t, ch, queue, 1, false)
		var first amqp.Delivery
		consRecv(t, deliveries, 1, func(_ int, d amqp.Delivery) { first = d })
		require.Equal(t, 0, consSeq(first))
		require.NoError(t, first.Nack(false, true))
		// Requeue goes back to its place at the head, flagged, as in a
		// RabbitMQ classic queue (rabbit_variable_queue.erl requeue/2).
		want := []struct {
			seq      int
			requeued bool
		}{{0, true}, {1, false}, {2, false}}
		consRecv(t, deliveries, 3, func(i int, d amqp.Delivery) {
			require.Equal(t, want[i].seq, consSeq(d))
			require.Equal(t, want[i].requeued, d.Redelivered, "seq %d", want[i].seq)
			require.NoError(t, d.Ack(false))
		})
		waitClusterQueueDepth(t, gw, queue, 0, 0)
	})
	t.Run("multiple", func(t *testing.T) {
		const queue = "push-wire-nack-multiple"
		gw, conn := pushWireQueue(t, env, queue, 4)
		ch := openClusterChannel(t, conn)
		deliveries := consConsume(t, ch, queue, 4, false)
		var last amqp.Delivery
		consRecv(t, deliveries, 4, func(_ int, d amqp.Delivery) { last = d })
		require.NoError(t, last.Nack(true, true))
		consRecv(t, deliveries, 4, func(i int, d amqp.Delivery) {
			require.Equal(t, i, consSeq(d))
			require.True(t, d.Redelivered)
			require.NoError(t, d.Ack(false))
		})
		waitClusterQueueDepth(t, gw, queue, 0, 0)
	})
}

func pushWireRecover(t *testing.T, env *pushEnv) {
	const queue = "push-wire-recover"
	defer pushNoClaims(t, env)()
	gw, conn := pushWireQueue(t, env, queue, 4)
	ch := openClusterChannel(t, conn)
	deliveries := consConsume(t, ch, queue, 4, false)
	consRecv(t, deliveries, 4, func(i int, d amqp.Delivery) { require.Equal(t, i, consSeq(d)) })
	//lint:ignore SA1019 basic.recover is the method under test; RabbitMQ still serves it
	require.NoError(t, ch.Recover(true))
	consRecv(t, deliveries, 4, func(i int, d amqp.Delivery) {
		require.Equal(t, i, consSeq(d))
		require.True(t, d.Redelivered)
		require.NoError(t, d.Ack(false))
	})
	waitClusterQueueDepth(t, gw, queue, 0, 0)
}

// A cancel stops deliveries and leaves the unacknowledged ones on the channel,
// where they still settle; the channel's close requeues the rest (RabbitMQ 4.4
// rabbit_channel.erl handle_method basic.cancel leaves the unacked map alone).
func pushWireCancel(t *testing.T, env *pushEnv) {
	const queue = "push-wire-cancel"
	defer pushNoClaims(t, env)()
	gw, conn := pushWireQueue(t, env, queue, 5)
	ch := openClusterChannel(t, conn)
	require.NoError(t, ch.Qos(3, 0, false))
	deliveries, err := ch.Consume(queue, "push-cancelled", false, false, false, false, nil)
	require.NoError(t, err)
	var held []amqp.Delivery
	consRecv(t, deliveries, 3, func(i int, d amqp.Delivery) {
		require.Equal(t, i, consSeq(d))
		held = append(held, d)
	})
	require.NoError(t, ch.Cancel("push-cancelled", false))
	waitClusterQueueDepth(t, gw, queue, 2, 3)
	require.NoError(t, held[0].Ack(false))
	waitClusterQueueDepth(t, gw, queue, 2, 2)

	// Another consumer gets only the two that were waiting.
	other := openClusterChannel(t, conn)
	again := consConsume(t, other, queue, 10, false)
	consRecv(t, again, 2, func(i int, d amqp.Delivery) {
		require.Equal(t, 3+i, consSeq(d))
		require.False(t, d.Redelivered)
		require.NoError(t, d.Ack(false))
	})
	consExpectNone(t, conn, queue, again, true, "the canceled consumer's unacked deliveries stay with its channel")
	waitClusterQueueDepth(t, gw, queue, 0, 2)
	require.False(t, ch.IsClosed())

	require.NoError(t, ch.Close())
	consRecv(t, again, 2, func(i int, d amqp.Delivery) {
		require.Equal(t, 1+i, consSeq(d))
		require.True(t, d.Redelivered)
		require.NoError(t, d.Ack(false))
	})
	waitClusterQueueDepth(t, gw, queue, 0, 0)
}

func pushWireConnectionLoss(t *testing.T, env *pushEnv) {
	const queue = "push-wire-connloss"
	defer pushNoClaims(t, env)()
	gw, admin := pushWireQueue(t, env, queue, 5)
	var raw net.Conn
	conn, err := amqp.DialConfig(gw.amqpURL(), amqp.Config{Dial: func(network, addr string) (net.Conn, error) {
		c, err := net.DialTimeout(network, addr, 5*time.Second)
		raw = c
		return c, err
	}})
	require.NoError(t, err)
	t.Cleanup(func() { _ = conn.Close() })
	ch, err := conn.Channel()
	require.NoError(t, err)
	deliveries := consConsume(t, ch, queue, 3, false)
	consRecv(t, deliveries, 3, func(i int, d amqp.Delivery) { require.Equal(t, i, consSeq(d)) })
	require.NoError(t, raw.Close()) // no connection.close: the broker sees the socket drop
	// The broker learns of the drop asynchronously, as RabbitMQ does: a consumer
	// that subscribes before the release is processed rightly gets 3 and 4 first.
	// The release is complete once all five are ready again.
	waitClusterQueueDepth(t, gw, queue, 5, 0)

	other := openClusterChannel(t, admin)
	again := consConsume(t, other, queue, 10, false)
	// The dropped connection's deliveries go back to their places at the head.
	wantSeq, wantFlag := []int{0, 1, 2, 3, 4}, []bool{true, true, true, false, false}
	consRecv(t, again, 5, func(i int, d amqp.Delivery) {
		require.Equal(t, wantSeq[i], consSeq(d))
		require.Equal(t, wantFlag[i], d.Redelivered, "seq %d", wantSeq[i])
		require.NoError(t, d.Ack(false))
	})
	waitClusterQueueDepth(t, gw, queue, 0, 0)
}

func pushWireGetMixed(t *testing.T, env *pushEnv) {
	const queue = "push-wire-getmixed"
	gw, conn := pushWireQueue(t, env, queue, 6)
	ch := openClusterChannel(t, conn)
	deliveries := consConsume(t, ch, queue, 2, false)
	var pushed []amqp.Delivery
	consRecv(t, deliveries, 2, func(i int, d amqp.Delivery) {
		require.Equal(t, i, consSeq(d))
		pushed = append(pushed, d)
	})
	// The push consumer holds 0 and 1 and is out of credit: a get takes the
	// next ready message, not one of its flights.
	getter := openClusterChannel(t, conn)
	got, ok, err := getter.Get(queue, false)
	require.NoError(t, err)
	require.True(t, ok)
	require.Equal(t, 2, consSeq(got))
	require.False(t, got.Redelivered)
	waitClusterQueueDepth(t, gw, queue, 3, 3) // the get does not free push credit
	require.NoError(t, got.Ack(false))
	for _, d := range pushed {
		require.NoError(t, d.Ack(false))
	}
	consRecv(t, deliveries, 3, func(i int, d amqp.Delivery) {
		require.Equal(t, 3+i, consSeq(d))
		require.False(t, d.Redelivered)
		require.NoError(t, d.Ack(false))
	})
	waitClusterQueueDepth(t, gw, queue, 0, 0)
	_, ok, err = getter.Get(queue, false)
	require.NoError(t, err)
	require.False(t, ok)
}

func pushWireNoAck(t *testing.T, env *pushEnv) {
	const queue = "push-wire-noack"
	gw, conn := pushWireQueue(t, env, queue, 10)
	ch := openClusterChannel(t, conn)
	deliveries := consConsume(t, ch, queue, 0, true)
	consRecv(t, deliveries, 10, func(i int, d amqp.Delivery) {
		require.Equal(t, i, consSeq(d))
		require.False(t, d.Redelivered)
	})
	consExpectNone(t, conn, queue, deliveries, false, "after the queue drained")
	waitClusterQueueDepth(t, gw, queue, 0, 0)
}

func pushWireExclusive(t *testing.T, env *pushEnv) {
	const queue = "push-wire-exclusive"
	_, conn := pushWireQueue(t, env, queue, 1)
	owner, err := conn.Channel()
	require.NoError(t, err)
	deliveries, err := owner.Consume(queue, "exclusive-owner", false, true, false, false, nil)
	require.NoError(t, err, "the first exclusive consumer acquires the queue lock")

	// Access-refused closes only the contender's channel. The owner keeps its
	// delivery and canceling it releases the replicated session lock. Live,
	// RabbitMQ 4.4 (pf4-rmq-1) with these operations: 403 "ACCESS_REFUSED -
	// queue 'q' in vhost '/' in exclusive use" (rabbit_classic_queue.erl
	// consume/3), the channel closed, the connection open.
	contender, err := conn.Channel()
	require.NoError(t, err)
	_, err = contender.Consume(queue, "contender", false, false, false, false, nil)
	require.Error(t, err)
	var amqpErr *amqp.Error
	require.ErrorAs(t, err, &amqpErr)
	require.Equal(t, 403, amqpErr.Code)
	require.Equal(t, "ACCESS_REFUSED - queue '"+queue+"' in vhost '/' in exclusive use", amqpErr.Reason)
	require.True(t, contender.IsClosed())
	require.False(t, conn.IsClosed())

	consRecv(t, deliveries, 1, func(_ int, d amqp.Delivery) {
		require.Equal(t, 0, consSeq(d))
		require.NoError(t, d.Ack(false))
	})
	require.NoError(t, owner.Cancel("exclusive-owner", false))

	after, err := conn.Channel()
	require.NoError(t, err)
	_, err = after.Consume(queue, "after-exclusive", false, false, false, false, nil)
	require.NoError(t, err, "canceling the exclusive consumer releases the queue lock")
}
