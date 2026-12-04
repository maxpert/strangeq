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

// BenchmarkDeadLetterCopyRatio reports the share of journal bytes that dead
// letters still write as full-body copies (copy-%), with the by-reference moves
// and capacity holds of the same run. Each iteration is one fixed 20 s
// workload; run it with -benchtime=1x. The target is under 1%: a copy fallback
// that fires on every lend refused for capacity (held shards copying 10.8% of
// writer bytes) breaks it, and so does a release outbox that lets the borrowed
// cap fill. Four pairs: at ten this harness's DLQ consumers fall behind on some
// pairs, those queues pass the live depth bound (4096) and take copies by
// design.
func BenchmarkDeadLetterCopyRatio(b *testing.B) {
	var copyBytes, journalBytes, lends, holds uint64
	for range b.N {
		run := runDeadLetterCopyWorkload(b)
		copyBytes += run.copyBytes
		journalBytes += run.journalBytes
		lends += run.lends
		holds += run.holds
	}
	b.ReportMetric(100*float64(copyBytes)/float64(journalBytes), "copy-%")
	b.ReportMetric(float64(lends)/float64(b.N), "by-ref-moves/op")
	b.ReportMetric(float64(holds)/float64(b.N), "capacity-holds/op")
}

// deadLetterCopyRun is what one dead-letter copy workload left behind.
type deadLetterCopyRun struct {
	copyBytes, journalBytes, lends, holds, retries uint64
}

// runDeadLetterCopyWorkload has four publishers fill four dead-lettering
// queues for 20 s on a three node cluster while consumers reject every message
// into four consumed DLQs, then waits for the dead letters to drain.
func runDeadLetterCopyWorkload(t testing.TB) deadLetterCopyRun {
	const (
		pairs    = 4
		bodySize = 65536
		quota    = int64(4 << 30)
		loadFor  = 20 * time.Second
		drainFor = 90 * time.Second
	)
	nodes := newTestCluster(t, 3, 3, 32)
	for i := range nodes {
		nodes[i].config.Cluster.JournalQuotaBytes = quota
		nodes[i].config.ResourceAlarms.CheckIntervalMS = 250
		_, err := openCluster(nodes[i].config, true)
		require.NoError(t, err)
	}
	for i := range nodes {
		nodes[i].start(t)
	}
	source := func(i int) string { return fmt.Sprintf("dlbudget-source-%d", i) }
	dlq := func(i int) string { return fmt.Sprintf("dlbudget-dlq-%d", i) }
	dlx := func(i int) string { return fmt.Sprintf("dlbudget-dlx-%d", i) }
	setup := openClusterChannel(t, waitQueue(t, &nodes[0], "dlbudget-ready", false))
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
	before := make([]uint64, len(nodes))
	for i := range nodes {
		before[i] = journalStats(t, &nodes[i]).Bytes
	}

	consumers := make([]*dlConsumer, pairs)
	var rejected atomic.Int64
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
		consumers[i] = dlStartConsumer(t, openClusterChannel(t, nodes[(i+2)%len(nodes)].dial(t)), dlq(i), source(i), dlx(i), bodySize, 256)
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
		pubs[i] = proofStartPublisher(t, ch, source(i), bodySize, 0, 512, stop)
	}
	t.Cleanup(func() {
		for _, c := range conns {
			go func() { _ = c.Close() }()
		}
	})
	time.Sleep(loadFor)
	close(stop)
	confirmed := deadLetterCopyConfirmed(pubs, 20*time.Second)
	deadLetterCopyDrain(t, consumers, confirmed, drainFor, &rejected)
	run := deadLetterCopyTotals(t, nodes, before)
	t.Logf("confirmed %v rejected %d: copy bytes %d of journal bytes %d (%.3f%%), by-reference moves %d, capacity holds %d, capacity retries %d",
		confirmed, rejected.Load(), run.copyBytes, run.journalBytes, 100*float64(run.copyBytes)/float64(run.journalBytes), run.lends, run.holds, run.retries)
	return run
}

// deadLetterCopyConfirmed gives the stopped publishers up to within to have
// every sent message answered, and returns each one's acks.
func deadLetterCopyConfirmed(pubs []*proofPublisher, within time.Duration) []int64 {
	for settle := time.Now(); time.Since(settle) < within; time.Sleep(100 * time.Millisecond) {
		open := false
		for _, p := range pubs {
			open = open || p.sent.Load() != p.acked.Load()+p.nacked.Load()
		}
		if !open {
			break
		}
	}
	confirmed := make([]int64, len(pubs))
	for i, p := range pubs {
		confirmed[i] = p.acked.Load()
	}
	return confirmed
}

// deadLetterCopyDrain waits up to drainFor for every confirmed message to
// reach its DLQ.
func deadLetterCopyDrain(t testing.TB, consumers []*dlConsumer, confirmed []int64, drainFor time.Duration, rejected *atomic.Int64) {
	for drainStart := time.Now(); ; time.Sleep(500 * time.Millisecond) {
		done := true
		for i, c := range consumers {
			done = done && c.missing(confirmed[i]) == 0
		}
		if done {
			return
		}
		if time.Since(drainStart) > drainFor {
			t.Errorf("within %s the dead letters did not drain: confirmed %v, rejected %d", drainFor, confirmed, rejected.Load())
			return
		}
	}
}

// deadLetterCopyTotals sums the nodes' dead-letter counters and the journal
// bytes written since before.
func deadLetterCopyTotals(t testing.TB, nodes []testClusterBroker, before []uint64) deadLetterCopyRun {
	var run deadLetterCopyRun
	for i := range nodes {
		b := nodes[i].broker.Broker.(*server.ClusterBroker)
		run.copyBytes += b.DeadLetterCopyBytes()
		run.lends += b.DeadLetterLends() + b.DeadLetterRefMoves()
		run.holds += b.LendCapacityHolds()
		run.retries += b.LendCapacityRetries()
		run.journalBytes += journalStats(t, &nodes[i]).Bytes - before[i]
	}
	return run
}
