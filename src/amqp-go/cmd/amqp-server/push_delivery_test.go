package main

import (
	"errors"
	"fmt"
	"net"
	"sync"
	"testing"
	"time"

	"github.com/maxpert/amqp-go/config"
	"github.com/maxpert/amqp-go/interfaces"
	"github.com/maxpert/amqp-go/internal/cluster"
	"github.com/maxpert/amqp-go/internal/clusterqueue"
	"github.com/maxpert/amqp-go/internal/clusterraft"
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

// openClusterAtVersion is openCluster with a chosen machine version for the
// leaders' upgrade command: 5 keeps a shard on the claim path, 6 is the build.
func openClusterAtVersion(cfg *config.AMQPConfig, bootstrap bool, version uint8) (*cluster.Node, error) {
	clusterraft.SetFullFlushSync(cfg.Durability() == interfaces.DurabilityFlush)
	options, err := clusterOptions(cfg)
	if err != nil {
		return nil, err
	}
	options.UpgradeCommand, err = clusterqueue.EncodeUpgradeMachine(version)
	if err != nil {
		return nil, err
	}
	switch {
	case cfg.Cluster.Local:
		return cluster.OpenLocal(options)
	case bootstrap:
		return nil, cluster.Initialize(options)
	}
	return cluster.Open(options)
}

func newPushCluster(t *testing.T, shards uint64, version uint8) *pushEnv {
	t.Helper()
	if testing.Short() {
		t.Skip("push-delivery proofs run 3-node clusters")
	}
	e := &pushEnv{t: t, nodes: newTestCluster(t, 3, 3, shards)}
	e.brokers = make([]*server.ClusterBroker, len(e.nodes))
	for i := range e.nodes {
		_, err := openClusterAtVersion(e.nodes[i].config, true, version)
		require.NoError(t, err)
	}
	e.startAll(version)
	return e
}

func newPushLocal(t *testing.T, version uint8) *pushEnv {
	t.Helper()
	if testing.Short() {
		t.Skip("push-delivery proofs move thousands of messages")
	}
	e := &pushEnv{t: t, nodes: newTestCluster(t, 1, 1, 1), local: true}
	e.nodes[0].config.Cluster = config.ClusterConfig{Local: true, Shards: 1}
	e.nodes[0].config.Storage.Durability = interfaces.DurabilityProcess
	e.brokers = make([]*server.ClusterBroker, 1)
	e.startAll(version)
	return e
}

func (e *pushEnv) startAll(version uint8) {
	for i := range e.nodes {
		e.startNode(i, version)
	}
	for i := range e.nodes {
		waitClusterBroker(e.t, &e.nodes[i])
	}
}

func (e *pushEnv) startNode(i int, version uint8) {
	t, f := e.t, &e.nodes[i]
	t.Helper()
	require.NoError(t, f.config.Validate())
	n, err := openClusterAtVersion(f.config, false, version)
	require.NoError(t, err)
	f.node = n
	e.brokers[i] = server.NewClusterBroker(n)
	b, err := server.NewServerBuilder().WithConfig(f.config).WithUnifiedBroker(e.brokers[i]).Build()
	require.NoError(t, err)
	f.broker = b
	go func() { _ = b.Start() }()
	require.Eventually(t, b.IsListening, 4*time.Second, 10*time.Millisecond)
}

// restart stops every node and starts each again on its data dir.
func (e *pushEnv) restart(version uint8) {
	for i := range e.nodes {
		e.nodes[i].close(e.t)
	}
	e.startAll(version)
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

// TestPushConsumerIssuesNoClaims is the push-delivery proof: on a V6 cluster a consumer
// that acks and rejects to a dead-letter queue takes every message through
// assignment pages and issues no claim command. Without push assignments the counter would be the
// claims the same workload issues, and PushPages would stay zero.
func TestPushConsumerIssuesNoClaims(t *testing.T) {
	const total, size, source, dead = 400, 64 << 10, "push-claims-src", "push-claims-dlq"
	env := newPushCluster(t, 2, clusterqueue.MachineVersionPushAssignments)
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
	consumeFirst := func(t *testing.T, env *pushEnv, gw *testClusterBroker, queue string, total int, rec pushRecord) (deliveries <-chan amqp.Delivery, held []amqp.Delivery) {
		conn := gw.dial(t)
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
		return deliveries, held
	}

	t.Run("leader lost, gateway survives", func(t *testing.T) {
		const queue, total = "push-leader-loss", 120
		env := newPushCluster(t, 1, clusterqueue.MachineVersionPushAssignments)
		gw, leader := env.gateway(queue)
		rec := pushRecord{}
		deliveries, held := consumeFirst(t, env, gw, queue, total, rec)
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
	quiet:
		for {
			select {
			case d := <-deliveries:
				receive(d)
			case <-time.After(1500 * time.Millisecond):
				break quiet
			}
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
		env := newPushCluster(t, 1, clusterqueue.MachineVersionPushAssignments)
		gw, leader := env.gateway(queue)
		rec := pushRecord{}
		_, held := consumeFirst(t, env, gw, queue, total, rec)
		require.Len(t, held, 8)

		gwIndex := (leader + 1) % 3
		env.nodes[gwIndex].close(t)
		survivor := &env.nodes[leader]
		ch := openClusterChannel(t, survivor.dial(t))
		again := consConsume(t, ch, queue, 200, false)

		// Everything not acknowledged comes back: the 8 held, the 8 assigned
		// but not yet read, and the 32 never assigned. The first 16 are
		// requeued behind the rest, flagged.
		unacked := total - (first - len(held))
		got := pushRecord{}
		var order []int
		consRecv(t, again, unacked, func(_ int, d amqp.Delivery) {
			order = append(order, got.add(d))
			require.NoError(t, d.Ack(false))
		})
		consExpectNone(t, again, time.Second, "no further redelivery")
		flagged := 0
		for _, seq := range order {
			require.Len(t, got[seq], 1)
			outstanding := seq < first && hold(seq) || seq >= first && seq < first+prefetch/2
			require.Equal(t, outstanding, got[seq][0], "seq %d redelivered flag", seq)
			if outstanding {
				flagged++
			} else {
				require.Zero(t, flagged, "seq %d: a never-delivered message came after a requeued one", seq)
			}
			require.False(t, seq < first && !hold(seq), "seq %d was acknowledged yet came again", seq)
		}
		require.Equal(t, len(held)+prefetch/2, flagged)
		waitClusterQueueDepth(t, survivor, queue, 0, 0)
	})
}

// TestV5DataDirKeepsClaimsUntilUpgrade runs a cluster whose leaders propose
// machine version 5: consumers fall back to claims. After a restart on the same
// data with the V6 build the shards upgrade, new consumers take pages, and the
// messages that were waiting come out once each, in order, unflagged.
func TestV5DataDirKeepsClaimsUntilUpgrade(t *testing.T) {
	const drained, kept, drainedQueue, keptQueue, probeQueue = 60, 100, "push-v5-drained", "push-v5-kept", "push-v5-probe"
	env := newPushCluster(t, 1, clusterqueue.MachineVersionPipelines)
	gw, _ := env.gateway(keptQueue)
	conn := gw.dial(t)
	admin := openClusterChannel(t, conn)
	for _, q := range []string{drainedQueue, keptQueue, probeQueue} {
		consDeclare(t, admin, q, nil)
	}
	pushPublishConfirmed(t, conn, drainedQueue, 0, drained, 1024)
	pushPublishConfirmed(t, conn, keptQueue, 0, kept, 1024)

	ch := openClusterChannel(t, conn)
	seen := map[int]int{}
	consRecv(t, consConsume(t, ch, drainedQueue, 16, false), drained, func(_ int, d amqp.Delivery) {
		seen[consSeq(d)]++
		require.NoError(t, d.Ack(false))
	})
	consRequireExactlyOnce(t, seen, 0, drained, "V5 consume")
	waitClusterQueueDepth(t, gw, drainedQueue, 0, 0)
	require.Positive(t, env.claims(), "a shard at version 5 serves its consumers by claims")
	require.Zero(t, env.pushPages(), "a shard at version 5 cannot assign")

	env.restart(clusterqueue.MachineVersionPushAssignments)
	gw, _ = env.gateway(keptQueue)
	waitClusterQueueDepth(t, gw, keptQueue, kept, 0)
	conn = gw.dial(t)
	probe := openClusterChannel(t, conn)
	require.NoError(t, probe.Confirm(false))

	// Until the leader's upgrade commits, a new consumer still falls back to
	// claims; the first one that takes a page proves the shard is at version 6.
	deadline := time.Now().Add(60 * time.Second)
	for env.pushPages() == 0 {
		require.True(t, time.Now().Before(deadline), "the shard never upgraded to version 6")
		ch, err := conn.Channel()
		require.NoError(t, err)
		require.NoError(t, consPublish(ch, probeQueue, 0, 1, 64))
		deliveries := consConsume(t, ch, probeQueue, 4, false)
		consRecv(t, deliveries, 1, func(_ int, d amqp.Delivery) { require.NoError(t, d.Ack(false)) })
		require.NoError(t, ch.Close())
		time.Sleep(100 * time.Millisecond)
	}
	waitClusterQueueDepth(t, gw, probeQueue, 0, 0)

	claimsBefore := env.claims()
	ch = openClusterChannel(t, conn)
	next := 0
	consRecv(t, consConsume(t, ch, keptQueue, 32, false), kept, func(_ int, d amqp.Delivery) {
		require.Equal(t, next, consSeq(d), "the old data replays in order")
		require.False(t, d.Redelivered)
		next++
		require.NoError(t, d.Ack(false))
	})
	waitClusterQueueDepth(t, gw, keptQueue, 0, 0)
	require.Equal(t, claimsBefore, env.claims(), "after the upgrade the consumer issues no claim")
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
		{"cluster", func(t *testing.T) *pushEnv { return newPushCluster(t, 2, clusterqueue.MachineVersionPushAssignments) }},
		{"lone-node", func(t *testing.T) *pushEnv { return newPushLocal(t, clusterqueue.MachineVersionPushAssignments) }},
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
				{"cancel requeues", pushWireCancel},
				{"connection loss", pushWireConnectionLoss},
				{"get mixed with push", pushWireGetMixed},
				{"noAck", pushWireNoAck},
				{"exclusive refused", pushWireExclusive},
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
	consExpectNone(t, deliveries, 500*time.Millisecond, "a sixth unacked delivery")
	require.NoError(t, held[0].Ack(false))
	consRecv(t, deliveries, 1, func(_ int, d amqp.Delivery) { require.Equal(t, 5, consSeq(d)) })
	consExpectNone(t, deliveries, 300*time.Millisecond, "one ack frees one delivery")
	waitClusterQueueDepth(t, gw, queue, 14, 5)
	for _, d := range held[1:] {
		require.NoError(t, d.Ack(false))
	}
	consRecv(t, deliveries, 4, func(i int, d amqp.Delivery) { require.Equal(t, 6+i, consSeq(d)) })
}

func pushWireQosChange(t *testing.T, env *pushEnv) {
	const queue = "push-wire-qos"
	defer pushNoClaims(t, env)()
	_, conn := pushWireQueue(t, env, queue, 30)
	ch := openClusterChannel(t, conn)
	deliveries := consConsume(t, ch, queue, 2, false)
	var held []amqp.Delivery
	take := func(n int) {
		consRecv(t, deliveries, n, func(_ int, d amqp.Delivery) {
			require.Equal(t, len(held), consSeq(d))
			held = append(held, d)
		})
	}
	take(2)
	consExpectNone(t, deliveries, 300*time.Millisecond, "prefetch 2")
	require.NoError(t, ch.Qos(6, 0, false))
	take(4)
	consExpectNone(t, deliveries, 300*time.Millisecond, "prefetch raised to 6")
	// Lowering keeps what was delivered and stops new deliveries until the
	// unacked count drops below the new limit.
	require.NoError(t, ch.Qos(3, 0, false))
	for _, d := range held[:3] {
		require.NoError(t, d.Ack(false))
	}
	consExpectNone(t, deliveries, 500*time.Millisecond, "3 unacked at prefetch 3")
	require.NoError(t, held[3].Ack(false))
	take(1)
	consExpectNone(t, deliveries, 300*time.Millisecond, "prefetch 3 refilled")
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
		// Requeue goes to the tail, flagged; the rest keep their order.
		want := []struct {
			seq      int
			requeued bool
		}{{1, false}, {2, false}, {0, true}}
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

func pushWireCancel(t *testing.T, env *pushEnv) {
	const queue = "push-wire-cancel"
	defer pushNoClaims(t, env)()
	gw, conn := pushWireQueue(t, env, queue, 5)
	ch := openClusterChannel(t, conn)
	require.NoError(t, ch.Qos(3, 0, false))
	deliveries, err := ch.Consume(queue, "push-cancelled", false, false, false, false, nil)
	require.NoError(t, err)
	var held []amqp.Delivery
	consRecv(t, deliveries, 3, func(_ int, d amqp.Delivery) { held = append(held, d) })
	require.NoError(t, ch.Cancel("push-cancelled", false))
	waitClusterQueueDepth(t, gw, queue, 5, 0)

	// The unacknowledged three are requeued behind the two that were waiting.
	other := openClusterChannel(t, conn)
	again := consConsume(t, other, queue, 10, false)
	wantSeq, wantFlag := []int{3, 4, 0, 1, 2}, []bool{false, false, true, true, true}
	consRecv(t, again, 5, func(i int, d amqp.Delivery) {
		require.Equal(t, wantSeq[i], consSeq(d))
		require.Equal(t, wantFlag[i], d.Redelivered, "seq %d", wantSeq[i])
		require.NoError(t, d.Ack(false))
	})
	// A late acknowledgment of a delivery the cancel requeued changes nothing
	// and does not close the channel.
	require.NoError(t, held[0].Ack(false))
	waitClusterQueueDepth(t, gw, queue, 0, 0)
	require.False(t, ch.IsClosed())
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

	other := openClusterChannel(t, admin)
	again := consConsume(t, other, queue, 10, false)
	wantSeq, wantFlag := []int{3, 4, 0, 1, 2}, []bool{false, false, true, true, true}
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
	consExpectNone(t, deliveries, 300*time.Millisecond, "the get does not free push credit")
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
	consExpectNone(t, deliveries, 300*time.Millisecond, "after the queue drained")
	waitClusterQueueDepth(t, gw, queue, 0, 0)
}

func pushWireExclusive(t *testing.T, env *pushEnv) {
	const queue = "push-wire-exclusive"
	_, conn := pushWireQueue(t, env, queue, 1)
	// The refusal closes the channel, so this one is not shared with others.
	ch, err := conn.Channel()
	require.NoError(t, err)
	_, err = ch.Consume(queue, "", false, true, false, false, nil)
	require.Error(t, err, "exclusive consumers stay refused in cluster mode")
	require.True(t, ch.IsClosed() || conn.IsClosed())
}
