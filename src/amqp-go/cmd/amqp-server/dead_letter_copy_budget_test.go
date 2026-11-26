package main

import (
	"fmt"
	"sync/atomic"
	"testing"
	"time"

	"github.com/maxpert/amqp-go/server"
	amqp "github.com/rabbitmq/amqp091-go"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// Write-budget fence: with consumers on the dead-letter queues the dead
// letters move by reference, so full-body copies stay a rounding error of what
// the journals write. A copy fallback that fires on every lend refused for
// capacity (held shards copying 10.8% of writer bytes) breaks the 1%
// bound, and so does a release outbox that lets the borrowed cap fill. No disk
// alarm may raise, and every confirmed message reaches its DLQ exactly once.
// Four pairs: at ten this harness's DLQ consumers fall behind on some pairs,
// those queues pass the live depth bound (4096) and take copies by design.
func TestDeadLetterCopyBytesStayUnderOnePercentOfJournal(t *testing.T) {
	if testing.Short() {
		t.Skip("runs a 20 s three node 64 KiB dead-letter workload")
	}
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
		nodes[i].start(t, false)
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

	consumers := make([]*retentionConsumer, pairs)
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
		consumers[i] = &retentionConsumer{seen: map[uint64]int{}}
		consumers[i].start(t, openClusterChannel(t, nodes[(i+2)%len(nodes)].dial(t)), dlq(i), source(i), dlx(i), bodySize, 256)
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
		pubs[i] = proofStartPublisher(t, ch, source(i), bodySize, 0, 512, 0, stop)
	}
	t.Cleanup(func() {
		for _, c := range conns {
			go func() { _ = c.Close() }()
		}
	})
	alarmed := func() bool {
		for i := range nodes {
			if nodes[i].broker.AlarmState()&server.AlarmDisk != 0 {
				return true
			}
		}
		return false
	}
	var alarmSeen bool
	for started := time.Now(); time.Since(started) < loadFor; time.Sleep(250 * time.Millisecond) {
		alarmSeen = alarmSeen || alarmed()
	}
	close(stop)
	settle := time.Now()
	for time.Since(settle) < 20*time.Second {
		open := false
		for _, p := range pubs {
			open = open || p.sent.Load() != p.acked.Load()+p.nacked.Load()
		}
		if !open {
			break
		}
		time.Sleep(100 * time.Millisecond)
	}
	confirmed := make([]int64, pairs)
	for i, p := range pubs {
		confirmed[i] = p.acked.Load()
		assert.Zero(t, p.nacked.Load(), "pair %d: publishers were nacked instead of held", i)
	}

	for drainStart := time.Now(); ; time.Sleep(500 * time.Millisecond) {
		alarmSeen = alarmSeen || alarmed()
		done := true
		for i, c := range consumers {
			done = done && c.missing(confirmed[i]) == 0
		}
		if done {
			break
		}
		if time.Since(drainStart) > drainFor {
			t.Errorf("within %s the dead letters did not drain: confirmed %v, rejected %d", drainFor, confirmed, rejected.Load())
			break
		}
	}

	var copyBytes, journalBytes, lends, holds, retries uint64
	for i := range nodes {
		b := nodes[i].broker.Broker.(*server.ClusterBroker)
		copyBytes += b.DeadLetterCopyBytes()
		lends += b.DeadLetterLends() + b.DeadLetterRefMoves()
		holds += b.LendCapacityHolds()
		retries += b.LendCapacityRetries()
		journalBytes += journalStats(t, &nodes[i]).Bytes - before[i]
	}
	t.Logf("confirmed %v rejected %d: copy bytes %d of journal bytes %d (%.3f%%), by-reference moves %d, capacity holds %d, capacity retries %d",
		confirmed, rejected.Load(), copyBytes, journalBytes, 100*float64(copyBytes)/float64(journalBytes), lends, holds, retries)
	assert.False(t, alarmSeen, "a disk alarm raised")
	assert.Positive(t, lends, "the dead letters must move by reference")
	assert.Less(t, float64(copyBytes), 0.01*float64(journalBytes), "full-body copies are under 1% of the journal bytes")
	for i, c := range consumers {
		assert.Zero(t, c.corrupt.Load(), "pair %d: corrupted dead-letter bodies", i)
		assert.Zero(t, c.mismatches.Load(), "pair %d: dead-letter metadata mismatches", i)
		assert.Zero(t, c.duplicates.Load(), "pair %d: sequences delivered twice without a redelivery flag", i)
		assert.Zero(t, c.missing(confirmed[i]), "pair %d: confirmed sequences never reached the DLQ", i)
	}
}
