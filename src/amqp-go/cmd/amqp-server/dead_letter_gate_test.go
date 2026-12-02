package main

import (
	"context"
	"fmt"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/maxpert/amqp-go/internal/clusterqueue"
	"github.com/maxpert/amqp-go/server"
	amqp "github.com/rabbitmq/amqp091-go"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// dlDeadLettering is the number of a source's dead letters that no
// destination holds yet, as the machine reports it to the depth gate.
func dlDeadLettering(n *testClusterBroker, queue string) (uint64, bool) {
	request, err := clusterqueue.EncodeCommand(clusterqueue.QueueCommand{Kind: clusterqueue.DescribeQueue, Queue: queue})
	if err != nil {
		return 0, false
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	raw, err := n.node.Submit(ctx, queue, request)
	if err != nil {
		return 0, false
	}
	response, err := clusterqueue.DecodeResponse(raw)
	if err != nil || response.Err() != nil {
		return 0, false
	}
	return response.Queue.DeadLettering, true
}

// Under push delivery the source consumers hold full credit, so a source's
// ready count stays near zero and the dead letters it rejects are the backlog:
// staged entries that no destination holds yet. The dead-letter worker moves
// them slower than unthrottled publishers fill, so without a gate on them the
// backlog grows until the journal alarm raises (+24 s here, 45,000 pending).
// The gate has to pace publishers by the pending dead letters: the backlog stays
// bounded, no disk alarm raises, and every confirmed message reaches its DLQ
// exactly once.
//
// The quota is 4 GiB. At 1 GiB the Raft log owner's extents alone raise the
// alarm within 2 s at this rate, whatever the dead-letter backlog. The DLQ
// consumers are not paced: a paced one grows the DLQ's own ready queue, which
// no gate on the source can see.
func TestDeadLetterBacklogIsPacedByTheDepthGate(t *testing.T) {
	if testing.Short() {
		t.Skip("fills a 1 GiB journal quota")
	}
	const (
		pairs        = 2
		fillSize     = 65536
		quota        = int64(4 << 30)
		loadFor      = 40 * time.Second
		drainFor     = 90 * time.Second
		pendingBound = 4096
	)
	nodes := newTestCluster(t, 3, 3, 32)
	for i := range nodes {
		nodes[i].config.Cluster.JournalQuotaBytes = quota
		nodes[i].config.ResourceAlarms.CheckIntervalMS = 250
		_, err := openCluster(nodes[i].config, true)
		require.NoError(t, err)
	}
	for i := range nodes {
		nodes[i].start(t, false)
	}
	source := func(i int) string { return fmt.Sprintf("dlgate-source-%d", i) }
	dlq := func(i int) string { return fmt.Sprintf("dlgate-dlq-%d", i) }
	dlx := func(i int) string { return fmt.Sprintf("dlgate-dlx-%d", i) }
	setup := openClusterChannel(t, waitQueue(t, &nodes[0], "dlgate-ready", false))
	for i := range pairs {
		require.NoError(t, setup.ExchangeDeclare(dlx(i), "direct", true, false, false, false, nil))
		_, err := setup.QueueDeclare(source(i), true, false, false, false, clusterDeadLetterArguments(dlx(i), "dead"))
		require.NoError(t, err)
		_, err = setup.QueueDeclare(dlq(i), true, false, false, false, nil)
		require.NoError(t, err)
		require.NoError(t, setup.QueueBind(dlq(i), "dead", dlx(i), false, nil))
	}
	for i := range nodes {
		waitClusterBroker(t, &nodes[i])
	}

	consumers := make([]*retentionConsumer, pairs)
	var rejected atomic.Int64
	rejectedBy := make([]atomic.Int64, pairs)
	cancelledBy := make([]atomic.Value, pairs) // the broker's basic.cancel of a source consumer
	for i := range pairs {
		ch := openClusterChannel(t, nodes[(i+1)%len(nodes)].dial(t))
		require.NoError(t, ch.Qos(256, 0, false))
		cancels := ch.NotifyCancel(make(chan string, 1))
		deliveries, err := ch.Consume(source(i), "", false, false, false, false, nil)
		require.NoError(t, err)
		go func() {
			for d := range deliveries {
				if d.Reject(false) == nil {
					rejected.Add(1)
					rejectedBy[i].Add(1)
				}
			}
		}()
		go func() {
			for tag := range cancels {
				cancelledBy[i].Store(fmt.Sprintf("%s after %d rejects", tag, rejectedBy[i].Load()))
			}
		}()
		consumers[i] = &retentionConsumer{seen: map[uint64]int{}}
		consumers[i].start(t, openClusterChannel(t, nodes[(i+2)%len(nodes)].dial(t)), dlq(i), source(i), dlx(i), fillSize, 256)
	}

	stop := make(chan struct{})
	pubs := make([]*proofPublisher, pairs)
	conns := make([]*amqp.Connection, pairs)
	for i := range pairs {
		c, err := amqp.Dial(nodes[i%len(nodes)].amqpURL())
		require.NoError(t, err)
		conns[i] = c
		ch, err := c.Channel()
		require.NoError(t, err)
		pubs[i] = proofStartPublisher(t, ch, source(i), fillSize, 0, 512, 0, stop)
	}
	t.Cleanup(func() {
		for _, c := range conns {
			go func() { _ = c.Close() }()
		}
	})
	acked := func() (n int64) {
		for _, p := range pubs {
			n += p.acked.Load()
		}
		return n
	}
	delivered := func() (n int64) {
		for _, c := range consumers {
			n += c.total.Load()
		}
		return n
	}
	alarmed := func() bool {
		for i := range nodes {
			if nodes[i].broker.AlarmState()&server.AlarmDisk != 0 {
				return true
			}
		}
		return false
	}
	var peakPending uint64
	pending := func() (total uint64) {
		for i := range pairs {
			n, _ := dlDeadLettering(&nodes[0], source(i))
			total += n
		}
		peakPending = max(peakPending, total)
		return total
	}
	started := time.Now()
	var alarmAt time.Duration
	for last := time.Now(); time.Since(started) < loadFor && !alarmed(); {
		time.Sleep(250 * time.Millisecond)
		if time.Since(last) >= 500*time.Millisecond {
			last = time.Now()
			st, _ := nodes[0].node.RetentionStats()
			t.Logf("load +%4dms confirmed=%d rejected=%d dlq-delivered=%d pending=%d journal %.3f/%.3f/%.3f n1 leased=%d owner=%d uncovered=%d pinned_only=%d MiB",
				time.Since(started).Milliseconds(), acked(), rejected.Load(), delivered(), pending(),
				proofJournalRatio(&nodes[0]), proofJournalRatio(&nodes[1]), proofJournalRatio(&nodes[2]),
				st.LeasedBytes>>20, st.OwnerExtentBytes>>20, st.UncoveredBytes>>20, st.PinnedOnlyBytes>>20)
		} else {
			pending()
		}
	}
	if alarmed() {
		alarmAt = time.Since(started)
	}
	require.Zero(t, alarmAt, "a disk alarm raised at +%ds with %d dead letters pending (peak %d)", int(alarmAt.Seconds()), pending(), peakPending)
	t.Logf("load ended with confirmed=%d rejected=%d dlq-delivered=%d, peak pending dead letters %d", acked(), rejected.Load(), delivered(), peakPending)

	close(stop)
	settle := time.Now()
	for time.Since(settle) < 20*time.Second {
		open := false
		for _, p := range pubs {
			if p.sent.Load() != p.acked.Load()+p.nacked.Load() {
				open = true
			}
		}
		if !open {
			break
		}
		time.Sleep(100 * time.Millisecond)
	}
	confirmed := make([]int64, pairs)
	var nacked int64
	for i, p := range pubs {
		confirmed[i] = p.acked.Load()
		nacked += p.nacked.Load()
	}
	assert.Zero(t, nacked, "publishers were nacked instead of held")

	drainStart := time.Now()
	drained := func() bool {
		for i, c := range consumers {
			if c.missing(confirmed[i]) != 0 {
				return false
			}
		}
		for i := range pairs {
			for _, q := range []string{source(i), dlq(i)} {
				r, u, ok := dlDepth(t, &nodes[0], q)
				if !ok || r+u != 0 {
					return false
				}
			}
		}
		return true
	}
	depths := func() string {
		var b strings.Builder
		for i := range pairs {
			for _, q := range []string{source(i), dlq(i)} {
				r, u, ok := dlDepth(t, &nodes[0], q)
				fmt.Fprintf(&b, " %s ready=%d unacked=%d ok=%v;", q, r, u, ok)
			}
			fmt.Fprintf(&b, " pair %d rejected=%d dlq-delivered=%d missing=%d broker-cancel=%v;", i, rejectedBy[i].Load(), consumers[i].total.Load(), consumers[i].missing(confirmed[i]), cancelledBy[i].Load())
		}
		return b.String()
	}
	for !drained() {
		if time.Since(drainStart) > drainFor {
			t.Errorf("within %s the dead-letter backlog did not drain: confirmed %v, rejected %d, dlq-delivered %d, pending %d;%s",
				drainFor, confirmed, rejected.Load(), delivered(), pending(), depths())
			break
		}
		time.Sleep(500 * time.Millisecond)
		pending()
	}

	for i := range pairs {
		assert.Nil(t, cancelledBy[i].Load(), "pair %d: the broker cancelled the source consumer", i)
	}
	for i, c := range consumers {
		assert.Zero(t, c.corrupt.Load(), "pair %d: corrupted dead-letter bodies", i)
		first, _ := c.firstBad.Load().(string)
		assert.Zero(t, c.mismatches.Load(), "pair %d: dead-letter metadata mismatches (first: %s)", i, first)
		assert.Zero(t, c.duplicates.Load(), "pair %d: sequences delivered twice without a redelivery flag", i)
		assert.Zero(t, c.missing(confirmed[i]), "pair %d: confirmed sequences never reached the DLQ", i)
	}
	assert.False(t, alarmed(), "a disk alarm raised while draining")
	assert.LessOrEqual(t, peakPending, uint64(pendingBound), "pending dead letters stayed bounded")
	assert.Greater(t, delivered(), int64(0))
}
