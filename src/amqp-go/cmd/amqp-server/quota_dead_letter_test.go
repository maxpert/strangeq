package main

import (
	"fmt"
	"sync/atomic"
	"testing"
	"time"

	"github.com/maxpert/amqp-go/server"
	amqp "github.com/rabbitmq/amqp091-go"
	"github.com/stretchr/testify/require"
)

// TestQuotaAlarmDeadLetterBacklogDrains has publishers fill a 1 GiB journal
// quota with a ready backlog in several dead-lettering source queues before
// anything consumes them. Rejecting consumers then dead-letter the backlog
// and DLQ consumers ack it. RabbitMQ keeps
// consumers, rejects and dead-lettering running under its disk alarm, so the
// backlog must reach the DLQs and the alarm must clear. The restart shape
// closes every node while the alarm is up and only then starts consuming.
func TestQuotaAlarmDeadLetterBacklogDrains(t *testing.T) {
	if testing.Short() {
		t.Skip("proof test fills a 1 GiB journal quota")
	}
	t.Run("live", func(t *testing.T) { quotaRun(t, false) })
	t.Run("restart-while-alarmed", func(t *testing.T) { quotaRun(t, true) })
}

func quotaRun(t *testing.T, restart bool) {
	// One publisher connection per pair. With fewer, the in-flight publishes
	// that land past the pressure line are too few to fill the band
	// dead-letter moves need, and the wedge doesn't show.
	const (
		pairs      = 24
		fillSize   = 65536
		quota      = int64(1 << 30)
		drainBound = 90 * time.Second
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
	source := func(i int) string { return fmt.Sprintf("quota-source-%d", i) }
	dlq := func(i int) string { return fmt.Sprintf("quota-dlq-%d", i) }
	dlx := func(i int) string { return fmt.Sprintf("quota-dlx-%d", i) }
	setup := openClusterChannel(t, waitQueue(t, &nodes[0], "quota-ready", false))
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

	alarmed := func() []bool {
		out := make([]bool, len(nodes))
		for i := range nodes {
			out[i] = nodes[i].broker.AlarmState()&server.AlarmDisk != 0
		}
		return out
	}
	anyAlarmed := func() bool {
		for _, a := range alarmed() {
			if a {
				return true
			}
		}
		return false
	}
	depths := func() (src, dl uint64) {
		for i := range pairs {
			r, u, _ := dlDepth(t, &nodes[0], source(i))
			src += r + u
			r, u, _ = dlDepth(t, &nodes[0], dlq(i))
			dl += r + u
		}
		return src, dl
	}
	var rejected atomic.Int64
	var dlqConsumers []*dlConsumer
	delivered := func() (n int64) {
		for _, c := range dlqConsumers {
			n += c.total.Load()
		}
		return n
	}
	logState := func(phase string, started time.Time) {
		src, dl := depths()
		var pending, refMoves, lends, releases uint64
		for i := range pairs {
			n, _ := dlDeadLettering(&nodes[0], source(i))
			pending += n
		}
		for i := range nodes {
			b := nodes[i].broker.Broker.(*server.ClusterBroker)
			refMoves += b.DeadLetterRefMoves()
			lends += b.DeadLetterLends()
			releases += b.BorrowReleases()
		}
		t.Logf("%s +%3ds journal %.3f/%.3f/%.3f alarm=%v source=%d dead-lettering=%d dlq=%d rejected=%d dlq-delivered=%d ref-moves=%d lends=%d releases=%d",
			phase, int(time.Since(started).Seconds()), proofJournalRatio(&nodes[0]), proofJournalRatio(&nodes[1]), proofJournalRatio(&nodes[2]),
			alarmed(), src, pending, dl, rejected.Load(), delivered(), refMoves, lends, releases)
	}

	// Step 1: one publisher per source queue, no consumers, until the alarm
	// raises and the confirms stall.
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
	started := time.Now()
	lastAcked, lastChange, lastLog := int64(-1), time.Now(), time.Now()
	var firstAlarm time.Time
	proofWaitFor(t, 4*time.Minute, "publishers to stall at the alarm", func() bool {
		if time.Since(lastLog) > 5*time.Second {
			lastLog = time.Now()
			logState("fill", started)
		}
		if a := acked(); a != lastAcked {
			lastAcked, lastChange = a, time.Now()
		}
		if !anyAlarmed() {
			return false
		}
		if firstAlarm.IsZero() {
			firstAlarm = time.Now()
		}
		return time.Since(lastChange) > 4*time.Second || time.Since(firstAlarm) > 30*time.Second
	})
	close(stop)
	for _, c := range conns {
		go func() { _ = c.Close() }()
	}
	confirmed := make([]int64, pairs)
	for i, p := range pubs {
		confirmed[i] = p.acked.Load()
		require.Zero(t, p.nacked.Load(), "publisher %d was nacked instead of held by the alarm", i)
	}
	logState("fill-done", started)
	t.Logf("publishers stalled with %d confirmed per queue", confirmed)

	if restart {
		for i := range nodes {
			nodes[i].close(t)
		}
		for i := range nodes {
			nodes[i].start(t, false)
		}
		for i := range nodes {
			waitClusterBroker(t, &nodes[i])
		}
		require.Eventually(t, func() bool {
			src, dl := depths()
			return src > 0 || dl > 0
		}, 30*time.Second, 250*time.Millisecond, "queues unreadable after restart")
		logState("restarted", started)
	}

	// Step 2: rejecting consumers on every source, acking consumers on every DLQ.
	for i := range pairs {
		ch := openClusterChannel(t, nodes[(i+1)%len(nodes)].dial(t))
		require.NoError(t, ch.Qos(256, 0, false))
		deliveries, err := ch.Consume(source(i), "", false, false, false, false, nil)
		require.NoError(t, err)
		go func() {
			for d := range deliveries {
				if d.Reject(false) == nil {
					rejected.Add(1)
				}
			}
		}()
		dlqConsumers = append(dlqConsumers, dlStartConsumer(t, openClusterChannel(t, nodes[(i+2)%len(nodes)].dial(t)), dlq(i), source(i), dlx(i), fillSize, 256))
	}
	drainStart := time.Now()
	done := func() bool {
		for i, c := range dlqConsumers {
			c.mu.Lock()
			distinct := int64(len(c.seen))
			c.mu.Unlock()
			if distinct < confirmed[i] {
				return false
			}
		}
		src, dl := depths()
		return src == 0 && dl == 0 && !anyAlarmed()
	}
	lastLog = time.Time{}
	for !done() {
		if time.Since(lastLog) > 5*time.Second {
			lastLog = time.Now()
			logState("drain", drainStart)
		}
		if time.Since(drainStart) > drainBound {
			logState("drain-end", drainStart)
			t.Fatalf("within %s the dead-letter backlog did not drain through the DLQs with the alarm cleared: confirmed %v, rejected %d, dlq delivered %d",
				drainBound, confirmed, rejected.Load(), delivered())
		}
		time.Sleep(250 * time.Millisecond)
	}
	logState("drained", drainStart)
	for i, c := range dlqConsumers {
		require.Zero(t, c.corrupt.Load(), "pair %d: corrupted dead-letter bodies", i)
		first, _ := c.firstBad.Load().(string)
		require.Zero(t, c.mismatches.Load(), "pair %d: dead-letter metadata mismatches (first: %s)", i, first)
		c.mu.Lock()
		for seq := range uint64(confirmed[i]) {
			require.Positive(t, c.seen[seq], "pair %d: confirmed sequence %d never reached the DLQ", i, seq)
		}
		c.mu.Unlock()
	}
	for i := range nodes {
		require.NoError(t, nodes[i].node.Ready(), "node %d is not ready", i+1)
	}
}
