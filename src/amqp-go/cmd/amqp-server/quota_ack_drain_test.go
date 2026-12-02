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

// TestQuotaAlarmAckingConsumersDrain has many publishers fill a 1 GiB
// journal quota until the alarm stalls them, then plain consumers ack every
// message. Under a disk alarm RabbitMQ blocks publishers only; acks commit,
// so the queues must empty and the alarm clear. More publishers land more
// in-flight publishes past the pressure line on followers, which is how a
// group could end with a refused publish at the head of its log and stall
// the acks queued behind it.
func TestQuotaAlarmAckingConsumersDrain(t *testing.T) {
	if testing.Short() {
		t.Skip("fills a 1 GiB journal quota")
	}
	for _, publishers := range []int{48, 96} {
		t.Run(fmt.Sprint(publishers), func(t *testing.T) { quotaAckDrain(t, publishers) })
	}
}

func quotaAckDrain(t *testing.T, publishers int) {
	const (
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
	queue := func(i int) string { return fmt.Sprintf("quota-ack-%d", i) }
	setup := openClusterChannel(t, waitQueue(t, &nodes[0], "quota-ack-ready", false))
	for i := range publishers {
		_, err := setup.QueueDeclare(queue(i), true, false, false, false, nil)
		require.NoError(t, err)
	}
	for i := range nodes {
		waitClusterBroker(t, &nodes[i])
	}
	anyAlarmed := func() bool {
		for i := range nodes {
			if nodes[i].broker.AlarmState()&server.AlarmDisk != 0 {
				return true
			}
		}
		return false
	}
	depth := func() (n uint64) {
		for i := range publishers {
			r, u, _ := dlDepth(t, &nodes[0], queue(i))
			n += r + u
		}
		return n
	}
	var acks atomic.Int64
	logState := func(phase string, started time.Time) {
		t.Logf("%s +%3ds journal %.3f/%.3f/%.3f alarm=%v depth=%d acked=%d", phase, int(time.Since(started).Seconds()),
			proofJournalRatio(&nodes[0]), proofJournalRatio(&nodes[1]), proofJournalRatio(&nodes[2]), anyAlarmed(), depth(), acks.Load())
	}

	stop := make(chan struct{})
	pubs := make([]*proofPublisher, publishers)
	conns := make([]*amqp.Connection, publishers)
	for i := range publishers {
		c, err := amqp.Dial(nodes[i%len(nodes)].amqpURL())
		require.NoError(t, err)
		conns[i] = c
		ch, err := c.Channel()
		require.NoError(t, err)
		pubs[i] = proofStartPublisher(t, ch, queue(i), fillSize, 0, 512, 0, stop)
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
	for i, p := range pubs {
		require.Zero(t, p.nacked.Load(), "publisher %d was nacked instead of held by the alarm", i)
	}
	logState("fill-done", started)

	for i := range publishers {
		ch := openClusterChannel(t, nodes[(i+1)%len(nodes)].dial(t))
		require.NoError(t, ch.Qos(256, 0, false))
		deliveries, err := ch.Consume(queue(i), "", false, false, false, false, nil)
		require.NoError(t, err)
		go func() {
			for d := range deliveries {
				if d.Ack(false) == nil {
					acks.Add(1)
				}
			}
		}()
	}
	drainStart := time.Now()
	lastLog = time.Time{}
	for depth() != 0 || anyAlarmed() {
		if time.Since(lastLog) > 5*time.Second {
			lastLog = time.Now()
			logState("drain", drainStart)
		}
		if time.Since(drainStart) > drainBound {
			logState("drain-end", drainStart)
			t.Fatalf("within %s the acking consumers did not empty the queues with the alarm cleared: confirmed %d, acked %d",
				drainBound, acked(), acks.Load())
		}
		time.Sleep(250 * time.Millisecond)
	}
	logState("drained", drainStart)
	require.GreaterOrEqual(t, acks.Load(), acked(), "every confirmed message was delivered and acked")
	for i := range nodes {
		require.NoError(t, nodes[i].node.Ready(), "node %d is not ready", i+1)
	}
}
