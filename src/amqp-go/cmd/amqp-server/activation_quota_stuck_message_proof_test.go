package main

import (
	"context"
	"encoding/binary"
	"fmt"
	"net"
	"path/filepath"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/maxpert/amqp-go/config"
	"github.com/maxpert/amqp-go/interfaces"
	"github.com/maxpert/amqp-go/server"
	amqp "github.com/rabbitmq/amqp091-go"
	"github.com/stretchr/testify/require"
)

// Proof tests for activation under load with a stuck message and quota
// exhaustion with a stuck message. They set can't-regress boundaries
// for the removal of the Raft queue caps.

// proofPublisher publishes sequence-numbered bodies on one confirm channel.
// count == 0 means publish until stop closes. A publish parked by the broker
// blocks inside the client write, so tests end it by closing the connection.
type proofPublisher struct {
	sent, acked, nacked atomic.Int64
	failure             atomic.Value
	done                chan struct{}
}

func proofStartPublisher(t testing.TB, ch *amqp.Channel, queue string, size, count, window int, pace time.Duration, stop <-chan struct{}) *proofPublisher {
	t.Helper()
	require.NoError(t, ch.Confirm(false))
	confirms := ch.NotifyPublish(make(chan amqp.Confirmation, 4096))
	p := &proofPublisher{done: make(chan struct{})}
	go func() {
		for c := range confirms {
			if c.Ack {
				p.acked.Add(1)
			} else {
				p.nacked.Add(1)
			}
		}
	}()
	go func() {
		defer close(p.done)
		body := make([]byte, size)
		for seq := 0; count == 0 || seq < count; seq++ {
			for p.sent.Load()-p.acked.Load()-p.nacked.Load() >= int64(window) {
				select {
				case <-stop:
					return
				case <-time.After(time.Millisecond):
				}
			}
			select {
			case <-stop:
				return
			default:
			}
			backlogBody(body, uint64(seq))
			err := ch.PublishWithContext(context.Background(), "", queue, false, false, amqp.Publishing{DeliveryMode: amqp.Persistent, Body: body})
			if err != nil {
				p.failure.Store(err)
				return
			}
			p.sent.Add(1)
			if pace > 0 {
				time.Sleep(pace)
			}
		}
	}()
	return p
}

// proofConsumer consumes and acks, recording how many times each sequence was seen.
type proofConsumer struct {
	mu      sync.Mutex
	seen    map[uint64]int
	total   atomic.Int64
	corrupt atomic.Int64
}

func proofStartConsumer(t *testing.T, ch *amqp.Channel, queue string, size int, prefetch int) *proofConsumer {
	t.Helper()
	require.NoError(t, ch.Qos(prefetch, 0, false))
	deliveries, err := ch.Consume(queue, "", false, false, false, false, nil)
	require.NoError(t, err)
	c := &proofConsumer{seen: map[uint64]int{}}
	go func() {
		var pending uint64
		flush := time.NewTicker(50 * time.Millisecond)
		defer flush.Stop()
		expect := make([]byte, size)
		for {
			select {
			case d, ok := <-deliveries:
				if !ok {
					return
				}
				seq := binary.BigEndian.Uint64(d.Body)
				if len(d.Body) != size || string(backlogBody(expect, seq)) != string(d.Body) {
					c.corrupt.Add(1)
				}
				c.mu.Lock()
				c.seen[seq]++
				c.mu.Unlock()
				c.total.Add(1)
				pending = d.DeliveryTag
				if c.total.Load()%64 == 0 {
					_ = ch.Ack(pending, true)
					pending = 0
				}
			case <-flush.C:
				if pending != 0 {
					_ = ch.Ack(pending, true)
					pending = 0
				}
			}
		}
	}()
	return c
}

// requireExactlyOnce asserts sequences [0, count) were each delivered once.
func (c *proofConsumer) requireExactlyOnce(t *testing.T, count int) {
	t.Helper()
	c.mu.Lock()
	defer c.mu.Unlock()
	require.Zero(t, c.corrupt.Load(), "corrupted bodies")
	require.Len(t, c.seen, count, "distinct sequences consumed")
	for seq := range uint64(count) {
		require.Equal(t, 1, c.seen[seq], "sequence %d delivery count", seq)
	}
}

func proofWaitFor(t *testing.T, timeout time.Duration, what string, ok func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for !ok() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out after %s waiting for %s", timeout, what)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

// proofRequireHealthy fails if any node's journal failed or any group lacks a leader.
func proofRequireHealthy(t *testing.T, nodes []testClusterBroker) {
	t.Helper()
	for i := range nodes {
		require.NoError(t, nodes[i].node.Ready(), "node %d not ready", i+1)
		statuses := nodes[i].node.LocalGroupStatuses()
		require.NotEmpty(t, statuses)
		for id, st := range statuses {
			require.NotZero(t, st.Leader, "node %d group %d has no leader", i+1, id)
		}
	}
}

// proofAppliedIndexes sums the applied index of every group on every node.
func proofAppliedIndexes(nodes []testClusterBroker) uint64 {
	var sum uint64
	for i := range nodes {
		for _, st := range nodes[i].node.LocalGroupStatuses() {
			sum += st.Applied
		}
	}
	return sum
}

func TestActivationUnderLoadWithStuckMessage(t *testing.T) {
	if testing.Short() {
		t.Skip("proof test activates a node under load")
	}
	for _, mode := range []string{interfaces.DurabilityBarrier, interfaces.DurabilityProcess} {
		t.Run(mode, func(t *testing.T) { checkActivation(t, mode) })
	}
}

func checkActivation(t *testing.T, mode string) {
	const (
		stuckQueue   = "act-stuck"
		loadQueue    = "act-load"
		backlogQueue = "act-backlog"
		stuckBody    = "act-stuck-body\x00\xff"
		backlogSize  = 65536
		backlogCount = 300
		loadSize     = 1024
	)
	nodes := newTestCluster(t, 3, 1, 1)
	transport := nodes[0].config.Cluster
	nodes[0].config.Cluster = config.ClusterConfig{Local: true, Shards: 1}
	nodes[0].config.Storage.Durability = mode
	nodes[0].start(t, false)
	original := nodes[0].node
	setup := waitQueue(t, &nodes[0], loadQueue, false)
	for _, q := range []string{stuckQueue, backlogQueue} {
		ch := openClusterChannel(t, setup)
		_, err := ch.QueueDeclare(q, true, false, false, false, nil)
		require.NoError(t, err)
	}

	// A 19 MiB backlog on its own queue makes the snapshot a real transfer.
	acked, nacked := publishBacklog(t, openClusterChannel(t, setup), backlogQueue, backlogSize, backlogCount)
	require.Zero(t, nacked)
	require.Equal(t, backlogCount, acked)

	// One message claimed and never acked, on a connection that stays open.
	stuckConn := nodes[0].dial(t)
	stuckCh := openClusterChannel(t, stuckConn)
	require.NoError(t, stuckCh.Confirm(false))
	publishClusterConfirm(t, stuckCh, stuckQueue, stuckBody)
	stuck := getClusterMessage(t, stuckCh, stuckQueue, stuckBody, false)
	require.NotZero(t, stuck.DeliveryTag)
	waitClusterQueueDepth(t, &nodes[0], stuckQueue, 0, 1)

	// Steady publish and consume load on separate connections.
	stop := make(chan struct{})
	pubConn, subConn := nodes[0].dial(t), nodes[0].dial(t)
	pub := proofStartPublisher(t, openClusterChannel(t, pubConn), loadQueue, loadSize, 0, 64, 2*time.Millisecond, stop)
	sub := proofStartConsumer(t, openClusterChannel(t, subConn), loadQueue, loadSize, 32)
	proofWaitFor(t, 20*time.Second, "warm-up confirms", func() bool { return pub.acked.Load() >= 100 })

	// Track the longest gap between confirms across the whole activation.
	var maxGap atomic.Int64
	monitorDone := make(chan struct{})
	go func() {
		defer close(monitorDone)
		last, lastAt := pub.acked.Load(), time.Now()
		for {
			select {
			case <-stop:
				return
			case <-time.After(50 * time.Millisecond):
			}
			if now := pub.acked.Load(); now != last {
				last, lastAt = now, time.Now()
			} else if gap := int64(time.Since(lastAt)); gap > maxGap.Load() {
				maxGap.Store(gap)
			}
		}
	}()

	lineage, id := nodes[0].node.Identity()
	activation := *nodes[0].config
	_, port, err := net.SplitHostPort(activation.Network.Address)
	require.NoError(t, err)
	activation.Network.Port, err = strconv.Atoi(port)
	require.NoError(t, err)
	activation.Cluster = transport
	activation.Cluster.Local = true
	activation.Cluster.ID = ""
	activation.Cluster.NodeID = 0
	activation.Cluster.Seeds = nil
	configPath := filepath.Join(t.TempDir(), "broker.yaml")
	require.NoError(t, activation.Save(configPath))
	groups := len(nodes[0].node.LocalGroupStatuses())
	require.Equal(t, 4, groups, "catalog, authentication, MQTT, and one data shard")
	activatedAt := time.Now()
	require.NoError(t, reloadClusterPeers(nodes[0].node, nodes[0].config, configPath))
	require.Same(t, original, nodes[0].node)
	t.Logf("activation call returned in %s", time.Since(activatedAt))

	allVoters := func(count int) bool {
		for i := 0; i < count; i++ {
			statuses := nodes[i].node.LocalGroupStatuses()
			if len(statuses) != groups {
				return false
			}
			for _, st := range statuses {
				if len(st.Voters) != count || len(st.Learners) != 0 || st.ConfigIndex == 0 || st.Applied < st.ConfigIndex {
					return false
				}
			}
		}
		return true
	}
	for i := 1; i < 3; i++ {
		before := pub.acked.Load()
		nodes[i].config.Cluster.ID = lineage
		nodes[i].config.Cluster.NodeID = id + uint64(i)
		nodes[i].config.Cluster.Seeds = []string{fmt.Sprintf("%d@%s", id, transport.PeerAddress)}
		nodes[i].config.Cluster.Discovery = nil
		started := time.Now()
		nodes[i].start(t, false)
		proofWaitFor(t, 30*time.Second, fmt.Sprintf("%d voters in every group", i+1), func() bool { return allVoters(i + 1) })
		joined := time.Since(started)
		t.Logf("mode=%s: node %d joined as voter in %s; confirms during join: %d", mode, i+1, joined, pub.acked.Load()-before)
		require.Less(t, joined, 30*time.Second)
		require.Greater(t, pub.acked.Load(), before, "publish confirms must continue during the join")
		require.Zero(t, pub.nacked.Load(), "load was nacked during the join")
		require.False(t, stuckConn.IsClosed())
	}
	time.Sleep(time.Second)

	// Stop the load, then settle everything that was confirmed.
	close(stop)
	<-pub.done
	<-monitorDone
	require.Nil(t, pub.failure.Load(), "publisher failed")
	require.Zero(t, pub.nacked.Load())
	sent := int(pub.sent.Load())
	proofWaitFor(t, 30*time.Second, "all confirms", func() bool { return int(pub.acked.Load()) == sent })
	proofWaitFor(t, 30*time.Second, "load fully consumed", func() bool { return int(sub.total.Load()) >= sent })
	sub.requireExactlyOnce(t, sent)
	t.Logf("mode=%s: %d load messages confirmed and consumed once; longest confirm gap %s", mode, sent, time.Duration(maxGap.Load()))
	require.Less(t, time.Duration(maxGap.Load()), 10*time.Second, "load stalled during activation")
	waitClusterQueueDepth(t, &nodes[2], loadQueue, 0, 0)

	// The stuck message is still claimed, then redeliverable from the new voter.
	waitClusterQueueDepth(t, &nodes[2], stuckQueue, 0, 1)
	require.NoError(t, stuckConn.Close())
	reader := openClusterChannel(t, waitQueue(t, &nodes[2], stuckQueue, true))
	var redelivered amqp.Delivery
	proofWaitFor(t, 20*time.Second, "stuck message requeued", func() bool {
		msg, ok, err := reader.Get(stuckQueue, false)
		if err != nil || !ok {
			return false
		}
		redelivered = msg
		return true
	})
	require.Equal(t, stuckBody, string(redelivered.Body))
	require.True(t, redelivered.Redelivered)
	require.NoError(t, redelivered.Ack(false))
	waitClusterQueueDepth(t, &nodes[2], stuckQueue, 0, 0)

	// The pre-activation backlog is intact on the new voter.
	drainBacklog(t, &nodes[2], openClusterChannel(t, waitQueue(t, &nodes[2], backlogQueue, true)), backlogQueue, backlogSize, backlogCount)
	proofRequireHealthy(t, nodes)
}

// journalUsedRatio reports the journal fill of one node.
func proofJournalRatio(n *testClusterBroker) float64 {
	used, limit, ok := n.node.JournalRetainedBytes()
	if !ok || limit == 0 {
		return 0
	}
	return float64(used) / float64(limit)
}

// This test uses the minimum quota (1 GiB) so the run stays short; a 2 GiB
// quota exercises the same code with twice the fill time.
func TestQuotaExhaustionWithStuckMessage(t *testing.T) {
	if testing.Short() {
		t.Skip("proof test fills a 1 GiB journal quota")
	}
	const (
		stuckQueue = "quota-stuck"
		acksQueue  = "quota-acks"
		fillQueue  = "quota-fill"
		stuckBody  = "quota-stuck-body"
		fillSize   = 65536
		fillTotal  = 18000 // about 1.1 GiB, past the quota
		acksTotal  = 400
	)
	nodes := newTestCluster(t, 3, 3, 1)
	for i := range nodes {
		nodes[i].config.Cluster.JournalQuotaBytes = 1 << 30
		nodes[i].config.ResourceAlarms.CheckIntervalMS = 250
		_, err := openCluster(nodes[i].config, true)
		require.NoError(t, err)
	}
	for i := range nodes {
		nodes[i].start(t, false)
	}
	setup := waitQueue(t, &nodes[0], fillQueue, false)
	for _, q := range []string{stuckQueue, acksQueue} {
		_, err := openClusterChannel(t, setup).QueueDeclare(q, true, false, false, false, nil)
		require.NoError(t, err)
	}
	for i := range nodes {
		waitClusterBroker(t, &nodes[i])
	}

	// One stuck message, plus small messages whose acks must keep working under pressure.
	stuckConn := nodes[0].dial(t)
	stuckCh := openClusterChannel(t, stuckConn)
	require.NoError(t, stuckCh.Confirm(false))
	publishClusterConfirm(t, stuckCh, stuckQueue, stuckBody)
	stuck := getClusterMessage(t, stuckCh, stuckQueue, stuckBody, false)
	acksPub := openClusterChannel(t, nodes[0].dial(t))
	require.NoError(t, acksPub.Confirm(false))
	for i := range acksTotal {
		publishClusterConfirm(t, acksPub, acksQueue, "ack-"+strconv.Itoa(i))
	}
	waitClusterQueueDepth(t, &nodes[0], stuckQueue, 0, 1)

	// Observe the alarm and the journal fill on every node for the whole run.
	var raised, cleared atomic.Bool
	var peakRatio atomic.Uint64
	stop := make(chan struct{})
	monitorDone := make(chan struct{})
	go func() {
		defer close(monitorDone)
		for {
			select {
			case <-stop:
				return
			case <-time.After(100 * time.Millisecond):
			}
			alarmed := nodes[0].broker.AlarmState()&server.AlarmDisk != 0
			if alarmed {
				raised.Store(true)
			} else if raised.Load() {
				cleared.Store(true)
			}
			if r := uint64(proofJournalRatio(&nodes[0]) * 1000); r > peakRatio.Load() {
				peakRatio.Store(r)
			}
		}
	}()
	defer func() {
		select {
		case <-stop:
		default:
			close(stop)
		}
		<-monitorDone
	}()

	// A parked publish holds its connection's frame loop, so a graceful close can never
	// complete. End the connection without waiting when the test is over.
	pubConn, err := amqp.Dial(nodes[0].amqpURL())
	require.NoError(t, err)
	t.Cleanup(func() { go func() { _ = pubConn.Close() }() })
	blocked := pubConn.NotifyBlocked(make(chan amqp.Blocking, 8))
	pubCh, err := pubConn.Channel()
	require.NoError(t, err)
	pub := proofStartPublisher(t, pubCh, fillQueue, fillSize, fillTotal, 512, 0, stop)
	started := time.Now()

	// Step 1: fill until the publisher blocks near the quota.
	var lastAcked, lastChange = int64(-1), time.Now()
	lastLog := time.Now()
	proofWaitFor(t, 3*time.Minute, "publishers to block at the quota", func() bool {
		if time.Since(lastLog) > 10*time.Second {
			lastLog = time.Now()
			t.Logf("fill progress: %d confirmed, %d sent, journal %.3f", pub.acked.Load(), pub.sent.Load(), proofJournalRatio(&nodes[0]))
		}
		if a := pub.acked.Load(); a != lastAcked {
			lastAcked, lastChange = a, time.Now()
		}
		return time.Since(lastChange) > 4*time.Second && proofJournalRatio(&nodes[0]) >= 0.8
	})
	t.Logf("publishers blocked after %s with %d confirmed (%d sent), journal %.3f, alarm raised=%v",
		time.Since(started).Round(time.Second), pub.acked.Load(), pub.sent.Load(), proofJournalRatio(&nodes[0]), raised.Load())

	t.Logf("data shard leader is node %d; publisher is attached to node 1; nacked=%d", nodes[0].node.LocalGroupStatuses()[1].Leader, pub.nacked.Load())

	// (a) blocked, never nacked.
	require.Zero(t, pub.nacked.Load(), "publishers must park, not nack")
	var blockedFrame bool
	select {
	case b := <-blocked:
		blockedFrame = b.Active
	default:
	}
	gated := false
	nodes[0].broker.Mutex.RLock()
	for _, c := range nodes[0].broker.Connections {
		gated = gated || c.DepthBackpressure.Load()
	}
	nodes[0].broker.Mutex.RUnlock()
	t.Logf("blocked evidence: connection.blocked received=%v, reader depth-gated=%v", blockedFrame, gated)
	require.True(t, blockedFrame || gated, "publisher must be visibly blocked (connection.blocked or parked reader)")

	// (b) acks of other messages keep succeeding, and (c) every group keeps committing.
	confirmedAtBlock := pub.acked.Load()
	appliedBefore := proofAppliedIndexes(nodes)
	ackCh := openClusterChannel(t, nodes[0].dial(t))
	for i := range 40 {
		msg := getClusterMessage(t, ackCh, acksQueue, "ack-"+strconv.Itoa(i), false)
		require.NoError(t, msg.Ack(false))
		time.Sleep(100 * time.Millisecond)
	}
	waitClusterQueueDepth(t, &nodes[0], acksQueue, acksTotal-40, 0)
	waitClusterQueueDepth(t, &nodes[0], stuckQueue, 0, 1)
	require.Greater(t, proofAppliedIndexes(nodes), appliedBefore, "groups must keep applying acks under pressure")
	proofRequireHealthy(t, nodes)
	require.Zero(t, pub.nacked.Load())
	require.LessOrEqual(t, pub.acked.Load()-confirmedAtBlock, int64(64), "publishers stayed blocked while acks flowed")

	// (d) consumers drain and ack; checkpoint and reclaim should free the journal.
	consumer := proofStartConsumer(t, openClusterChannel(t, nodes[0].dial(t)), fillQueue, fillSize, 256)
	drainStart := time.Now()
	freed := func() bool {
		return proofJournalRatio(&nodes[0]) <= 0.85 && pub.acked.Load() > confirmedAtBlock+256
	}
	deadline := time.Now().Add(45 * time.Second)
	for !freed() && time.Now().Before(deadline) {
		time.Sleep(100 * time.Millisecond)
	}
	pinned := !freed()
	if pinned {
		t.Errorf("liveness: journal still at %.3f after %s of draining with the stuck message held",
			proofJournalRatio(&nodes[0]), time.Since(drainStart).Round(time.Second))
		t.Logf("PINNED: after %s of draining %d messages the journal is still at %.3f and %d publishes were confirmed since the block; releasing the stuck message",
			time.Since(drainStart).Round(time.Second), consumer.total.Load(), proofJournalRatio(&nodes[0]), pub.acked.Load()-confirmedAtBlock)
		// Every acked message is committed, so only the journal's own reclaim is missing.
		waitClusterQueueDepth(t, &nodes[0], fillQueue, 0, 0)
		require.NoError(t, stuck.Ack(false))
		waitClusterQueueDepth(t, &nodes[0], stuckQueue, 0, 0)
		deadline = time.Now().Add(30 * time.Second)
		for !freed() && time.Now().Before(deadline) {
			time.Sleep(100 * time.Millisecond)
		}
		if !freed() {
			t.Errorf("the journal did not free after every message was acked and the stuck message released (ratio %.3f, %d confirms since the block); "+
				"publishers stay blocked with nothing in the queues", proofJournalRatio(&nodes[0]), pub.acked.Load()-confirmedAtBlock)
			// Diagnostic: more settlements do not unstick it either (600 extra commands).
			for i := 40; i < acksTotal; i++ {
				msg := getClusterMessage(t, ackCh, acksQueue, "ack-"+strconv.Itoa(i), false)
				require.NoError(t, msg.Ack(false))
			}
			t.Logf("after settling %d more small messages the journal is at %.3f, %d confirms since the block", acksTotal-40, proofJournalRatio(&nodes[0]), pub.acked.Load()-confirmedAtBlock)
			proofWaitFor(t, 15*time.Second, "recovery after extra settlements", freed)
		}
	} else {
		t.Logf("journal freed %s after draining began (%d consumed) with the message still stuck; %d blocked publishes resumed",
			time.Since(drainStart).Round(time.Second), consumer.total.Load(), pub.acked.Load()-confirmedAtBlock)
		waitClusterQueueDepth(t, &nodes[0], stuckQueue, 0, 1)
	}

	// Every blocked publish completes with a confirm and is consumed exactly once.
	proofWaitFor(t, 2*time.Minute, "all publishes confirmed", func() bool { return pub.acked.Load() == fillTotal })
	<-pub.done
	require.Nil(t, pub.failure.Load(), "publisher failed")
	require.Zero(t, pub.nacked.Load(), "publishes were nacked")
	proofWaitFor(t, 2*time.Minute, "all messages consumed", func() bool { return consumer.total.Load() >= fillTotal })
	consumer.requireExactlyOnce(t, fillTotal)
	waitClusterQueueDepth(t, &nodes[0], fillQueue, 0, 0)

	if !pinned {
		require.NoError(t, stuck.Ack(false))
	}
	waitClusterQueueDepth(t, &nodes[0], stuckQueue, 0, 0)
	proofRequireHealthy(t, nodes)
	t.Logf("pinned=%v peak journal ratio %.3f, total %s", pinned, float64(peakRatio.Load())/1000, time.Since(started).Round(time.Second))

	// (e) the journal alarm raises at 0.90 of the quota and clears below 0.85. Checked last so
	// a failure here still leaves the evidence for (a) to (d) above.
	require.True(t, raised.Load(), "journal alarm never raised: peak journal ratio %.3f while publishers parked", float64(peakRatio.Load())/1000)
	proofWaitFor(t, 60*time.Second, "alarm to clear", func() bool {
		return nodes[0].broker.AlarmState()&server.AlarmDisk == 0 && cleared.Load()
	})
}
