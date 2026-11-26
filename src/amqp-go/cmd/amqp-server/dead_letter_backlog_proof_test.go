package main

import (
	"context"
	"encoding/binary"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/maxpert/amqp-go/internal/clusterqueue"
	"github.com/maxpert/amqp-go/server"
	amqp "github.com/rabbitmq/amqp091-go"
	"github.com/stretchr/testify/require"
)

// Proof test: a queue with a dead-letter exchange, a consumer that
// rejects everything with requeue=false, and publishers that fill the journal
// to the alarm band. RabbitMQ keeps internal dead-lettering going while its
// disk alarm blocks publishers, so once publishers stop and a DLQ consumer
// acks, the DLQ must receive the dead letters, the source must drain and the
// alarm must clear.

// dlDepth reads ready and unacknowledged counts through the replicated state.
func dlDepth(t *testing.T, n *testClusterBroker, queue string) (ready, unacked uint64, ok bool) {
	t.Helper()
	request, err := clusterqueue.EncodeCommand(clusterqueue.QueueCommand{Kind: clusterqueue.DescribeQueue, Queue: queue})
	require.NoError(t, err)
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	raw, err := n.node.Submit(ctx, queue, request)
	if err != nil {
		return 0, 0, false
	}
	response, err := clusterqueue.DecodeResponse(raw)
	if err != nil || response.Err() != nil {
		return 0, 0, false
	}
	return response.Queue.Ready, response.Queue.Unacknowledged, true
}

// dlConsumer consumes the DLQ and acks, checking the body and the dead-letter
// metadata of every delivery against what the rejecting consumer produced.
type dlConsumer struct {
	mu         sync.Mutex
	seen       map[uint64]int
	total      atomic.Int64
	corrupt    atomic.Int64
	mismatches atomic.Int64
	firstBad   atomic.Value

	// redelivered counts deliveries flagged redelivered of a sequence already
	// seen. A redelivery is the broker returning an unacked copy, not a second
	// stored copy, so it is left out of seen.
	redelivered atomic.Int64

	// pace, in nanoseconds, is how long the consumer sleeps after each delivery.
	pace atomic.Int64
}

func dlAsInt(v interface{}) (int64, bool) {
	switch n := v.(type) {
	case int64:
		return n, true
	case int32:
		return int64(n), true
	case int:
		return int64(n), true
	}
	return 0, false
}

// dlHeaderProblem returns "" when the delivery carries the exact RabbitMQ
// dead-letter metadata for a first rejection from dl-source, else a description.
func dlHeaderProblem(d amqp.Delivery, source, dlx string) string {
	if d.Exchange != dlx || d.RoutingKey != "dead" {
		return "exchange/routing key " + d.Exchange + "/" + d.RoutingKey
	}
	if d.DeliveryMode != amqp.Persistent {
		return "delivery mode not persistent"
	}
	if d.Headers["x-first-death-queue"] != source || d.Headers["x-first-death-reason"] != "rejected" {
		return "x-first-death-queue/reason mismatch"
	}
	deaths, ok := d.Headers["x-death"].([]interface{})
	if !ok || len(deaths) < 1 {
		return "x-death missing"
	}
	death, ok := deaths[0].(amqp.Table)
	if !ok {
		return "x-death[0] is not a table"
	}
	if count, ok := dlAsInt(death["count"]); !ok || count != 1 {
		return "x-death count"
	}
	if death["reason"] != "rejected" || death["queue"] != source {
		return "x-death reason/queue mismatch"
	}
	keys, ok := death["routing-keys"].([]interface{})
	if !ok || len(keys) != 1 || keys[0] != source {
		return "x-death routing-keys"
	}
	return ""
}

func dlStartConsumer(t *testing.T, ch *amqp.Channel, queue, source, dlx string, size, prefetch int) *dlConsumer {
	t.Helper()
	require.NoError(t, ch.Qos(prefetch, 0, false))
	deliveries, err := ch.Consume(queue, "", false, false, false, false, nil)
	require.NoError(t, err)
	c := &dlConsumer{seen: map[uint64]int{}}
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
				if len(d.Body) != size {
					c.corrupt.Add(1)
				} else if seq := binary.BigEndian.Uint64(d.Body); string(backlogBody(expect, seq)) != string(d.Body) {
					c.corrupt.Add(1)
				} else {
					c.mu.Lock()
					if d.Redelivered && c.seen[seq] > 0 {
						c.redelivered.Add(1)
					} else {
						c.seen[seq]++
					}
					c.mu.Unlock()
				}
				if problem := dlHeaderProblem(d, source, dlx); problem != "" {
					if c.mismatches.Add(1) == 1 {
						c.firstBad.Store(problem)
					}
				}
				c.total.Add(1)
				pending = d.DeliveryTag
				if c.total.Load()%64 == 0 {
					_ = ch.Ack(pending, true)
					pending = 0
				}
				if pace := c.pace.Load(); pace > 0 {
					time.Sleep(time.Duration(pace))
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

// Two shapes of the same load. "dlq-backlog" starts the DLQ consumer only after the
// alarm, so the DLQ holds acked-able dead letters that free space and let moves resume.
// "dlq-consumer-from-start" has the DLQ consumer running during the fill. The depth gate
// paces publishers by the pending dead letters, so only a DLQ consumer slower than the
// fill (2 ms a message) brings the journal to the alarm: its backlog grows in the DLQ
// itself, which the source's gate can't see. It runs at full speed once publishers stop.
func TestDeadLetterBacklogUnderPressure(t *testing.T) {
	if testing.Short() {
		t.Skip("proof test fills a 1 GiB journal quota")
	}
	t.Run("dlq-backlog", func(t *testing.T) { dlRun(t, false) })
	t.Run("dlq-consumer-from-start", func(t *testing.T) { dlRun(t, true) })
}

func dlRun(t *testing.T, dlqConsumerFromStart bool) {
	const (
		source, dlq, dlx = "dl-source", "dl-dlq", "dl-dlx"
		fillSize         = 65536
		drainBound       = 60 * time.Second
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
	setup := openClusterChannel(t, waitQueue(t, &nodes[0], "dl-ready", false))
	require.NoError(t, setup.ExchangeDeclare(dlx, "direct", true, false, false, false, nil))
	_, err := setup.QueueDeclare(source, true, false, false, false, clusterDeadLetterArguments(dlx, "dead"))
	require.NoError(t, err)
	_, err = setup.QueueDeclare(dlq, true, false, false, false, nil)
	require.NoError(t, err)
	require.NoError(t, setup.QueueBind(dlq, "dead", dlx, false, nil))
	for i := range nodes {
		waitClusterBroker(t, &nodes[i])
	}

	var rejected atomic.Int64
	var dlqConsumer *dlConsumer
	state := func() (ratio float64, srcReady, srcUnacked, dlqDepth uint64, pending int64, alarmed bool) {
		ratio = proofJournalRatio(&nodes[0])
		srcReady, srcUnacked, _ = dlDepth(t, &nodes[0], source)
		r, u, _ := dlDepth(t, &nodes[0], dlq)
		dlqDepth = r + u
		// No accessor exposes the machine's pending dead-letter map, so derive it: every
		// rejected message is pending until its copy is in the DLQ, then consumed or queued.
		pending = rejected.Load() - int64(dlqDepth)
		if dlqConsumer != nil {
			pending -= dlqConsumer.total.Load()
		}
		return ratio, srcReady, srcUnacked, dlqDepth, pending, nodes[0].broker.AlarmState()&server.AlarmDisk != 0
	}
	logState := func(phase string, started time.Time) {
		ratio, ready, unacked, dlqDepth, pending, alarmed := state()
		t.Logf("%s +%3ds journal %.3f (n2 %.3f n3 %.3f) source ready=%d unacked=%d dlq=%d rejected=%d pending~%d alarm=%v",
			phase, int(time.Since(started).Seconds()), ratio, proofJournalRatio(&nodes[1]), proofJournalRatio(&nodes[2]),
			ready, unacked, dlqDepth, rejected.Load(), pending, alarmed)
	}

	// The rejecting consumer runs for the whole test.
	rejectCh := openClusterChannel(t, nodes[0].dial(t))
	require.NoError(t, rejectCh.Qos(256, 0, false))
	deliveries, err := rejectCh.Consume(source, "", false, false, false, false, nil)
	require.NoError(t, err)
	go func() {
		for d := range deliveries {
			if d.Reject(false) == nil {
				rejected.Add(1)
			}
		}
	}()

	if dlqConsumerFromStart {
		dlqConsumer = dlStartConsumer(t, openClusterChannel(t, nodes[0].dial(t)), dlq, source, dlx, fillSize, 256)
		dlqConsumer.pace.Store(int64(2 * time.Millisecond))
	}
	// Step 1: publishers fill until the journal alarm raises and the confirms stall.
	stop := make(chan struct{})
	pubConn, err := amqp.Dial(nodes[0].amqpURL())
	require.NoError(t, err)
	t.Cleanup(func() { go func() { _ = pubConn.Close() }() })
	pubCh, err := pubConn.Channel()
	require.NoError(t, err)
	pub := proofStartPublisher(t, pubCh, source, fillSize, 0, 512, 0, stop)
	started := time.Now()
	lastAcked, lastChange, lastLog := int64(-1), time.Now(), time.Now()
	var firstAlarm time.Time
	proofWaitFor(t, 4*time.Minute, "publishers to stall at the alarm band", func() bool {
		if time.Since(lastLog) > 5*time.Second {
			lastLog = time.Now()
			logState("fill", started)
		}
		if a := pub.acked.Load(); a != lastAcked {
			lastAcked, lastChange = a, time.Now()
		}
		if nodes[0].broker.AlarmState()&server.AlarmDisk == 0 {
			return false
		}
		if firstAlarm.IsZero() {
			firstAlarm = time.Now()
		}
		// By-reference moves can keep a trickle of confirms flowing, so a stall is not required forever.
		return time.Since(lastChange) > 4*time.Second || time.Since(firstAlarm) > 30*time.Second
	})
	require.Zero(t, pub.nacked.Load(), "publishers were nacked instead of held by the alarm")
	logState("fill-done", started)
	t.Logf("publishers stalled with %d confirmed, %d nacked", pub.acked.Load(), pub.nacked.Load())

	// Step 2: stop publishers. A parked publish holds its connection, so drop it without waiting.
	close(stop)
	go func() { _ = pubConn.Close() }()
	if dlqConsumerFromStart {
		dlqConsumer.pace.Store(0)
	}
	idle := time.Now()
	for time.Since(idle) < 6*time.Second {
		time.Sleep(2 * time.Second)
		logState("publishers-stopped", idle)
	}

	// Step 3: the DLQ consumer acks everything while the rejecting consumer keeps going.
	if dlqConsumer == nil {
		dlqConsumer = dlStartConsumer(t, openClusterChannel(t, nodes[0].dial(t)), dlq, source, dlx, fillSize, 256)
	}
	_, band, clearLine, ok := nodes[0].node.JournalAlarmBand()
	require.True(t, ok)
	_, limit, _ := nodes[0].node.JournalRetainedBytes()
	t.Logf("alarm band: set %.3f clear %.3f of the %d byte quota", float64(band)/float64(limit), float64(clearLine)/float64(limit), limit)

	// Step 4: bounded wait for the RabbitMQ-parity outcome.
	drainStart := time.Now()
	var srcDrained, journalFreed, alarmCleared, dlqReceived bool
	for time.Since(drainStart) < drainBound {
		ratio, ready, unacked, _, _, alarmed := state()
		srcDrained = ready == 0 && unacked == 0
		journalFreed = ratio < float64(clearLine)/float64(limit)
		alarmCleared = !alarmed
		dlqReceived = dlqConsumer.total.Load() > 0
		logState("drain", drainStart)
		if srcDrained && journalFreed && alarmCleared && dlqReceived {
			break
		}
		time.Sleep(2 * time.Second)
	}
	logState("drain-end", drainStart)
	t.Logf("parity: dlq consumed %d, source drained=%v, journal below clear=%v, alarm cleared=%v",
		dlqConsumer.total.Load(), srcDrained, journalFreed, alarmCleared)

	// Step 5: the purge escape hatch. Purging the source only removes ready messages, so
	// if pending dead letters hold the journal, also try deleting the source queue.
	freedWithin := func(phase string, bound time.Duration) bool {
		start := time.Now()
		for time.Since(start) < bound {
			ratio, _, _, _, _, alarmed := state()
			logState(phase, start)
			if ratio < float64(clearLine)/float64(limit) && !alarmed {
				return true
			}
			time.Sleep(2 * time.Second)
		}
		logState(phase+"-end", start)
		return false
	}
	purged, err := rejectCh.QueuePurge(source, false)
	require.NoError(t, err)
	t.Logf("purged %d ready messages from the source queue", purged)
	freedAfterPurge := freedWithin("purge", 15*time.Second)
	t.Logf("journal freed after purge: %v", freedAfterPurge)
	if !freedAfterPurge {
		_, err = setup.QueueDelete(source, false, false, false)
		t.Logf("deleted the source queue (err=%v)", err)
		require.NoError(t, err, "deleting the source queue failed")
		freedAfterDelete := freedWithin("delete", 30*time.Second)
		t.Logf("journal freed after queue delete: %v", freedAfterDelete)
		// Separate property: deleting a queue must always free its pending dead letters.
		require.True(t, freedAfterDelete, "deleting the source queue did not bring the journal below the alarm clear line and clear the alarm")
	}

	require.True(t, freedAfterPurge, "purging the source queue did not free the journal")
	require.True(t, dlqReceived, "the DLQ received no dead letters")
	require.True(t, srcDrained, "the source queue did not drain")
	require.True(t, journalFreed, "the journal did not fall below the alarm clear line")
	require.True(t, alarmCleared, "the alarm did not clear")
	require.Zero(t, dlqConsumer.corrupt.Load(), "corrupted dead-letter bodies")
	first, _ := dlqConsumer.firstBad.Load().(string)
	require.Zero(t, dlqConsumer.mismatches.Load(), "dead letters with wrong exchange, routing key, delivery mode or x-death headers (first: %s)", first)
	require.Zero(t, pub.nacked.Load(), "publishers were nacked")
	var refMoves uint64
	for i := range nodes {
		refMoves += nodes[i].broker.Broker.(*server.ClusterBroker).DeadLetterRefMoves()
	}
	t.Logf("result: dlq delivered %d, ref moves %d, nacked %d, header mismatches %d, corrupt %d",
		dlqConsumer.total.Load(), refMoves, pub.nacked.Load(), dlqConsumer.mismatches.Load(), dlqConsumer.corrupt.Load())
	if dlqConsumerFromStart {
		require.Positive(t, refMoves, "no dead letter moved by reference under pressure")
	}
}
