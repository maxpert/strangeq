package main

import (
	"encoding/binary"
	"maps"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/maxpert/amqp-go/server"
	amqp "github.com/rabbitmq/amqp091-go"
	"github.com/stretchr/testify/require"
)

type dlCrossShape int

const (
	// The DLQ consumer starts after the publishers stop.
	dlCrossBacklog dlCrossShape = iota
	// The DLQ consumer runs during the fill, paced slower than the fill so its backlog
	// grows in the DLQ, where the source's depth gate can't see it, and the journal
	// reaches the alarm. It runs at full speed once publishers stop.
	dlCrossFromStart
	// No DLQ consumer until the whole backlog sits in the DLQ and the source is deleted.
	dlCrossDeleteSource
)

// The cross-shard case at the default 32 shards: dl-source and dl-dlq land on different
// shards, so a dead letter cannot move by reference. Under pressure the source
// shard lends the body (custodial lending) instead of copying it. The bar is
// the same as the co-sharded case: the backlog drains through the DLX, the alarm
// clears, and every rejected sequence reaches the DLQ with its exact body and
// headers. The journal stays below F and within C + 1 MiB on every node for
// the whole run, and a lent body survives deleting the source queue.
func TestCrossShardDeadLetterStaysSafe(t *testing.T) {
	if testing.Short() {
		t.Skip("proof test fills a 1 GiB journal quota")
	}
	t.Run("dlq-backlog", func(t *testing.T) { dlCrossRun(t, dlCrossBacklog) })
	t.Run("dlq-consumer-from-start", func(t *testing.T) { dlCrossRun(t, dlCrossFromStart) })
	t.Run("lend-then-delete-source", func(t *testing.T) { dlCrossRun(t, dlCrossDeleteSource) })
}

// dlRequireDLQExactlyOnce waits until the DLQ consumer has been delivered exactly one
// copy of every distinct rejected sequence and the DLQ is empty, then requires that to hold
// for 3 consecutive samples. Any surplus fails at once: a sequence delivered twice, or more
// deliveries than distinct rejected sequences. A delivery flagged redelivered is the broker
// returning an unacked copy, not a stored duplicate, so it does not count.
func dlRequireDLQExactlyOnce(t *testing.T, c *dlConsumer, rejectedSeqs func() []uint64, dlqDepth func() (uint64, bool), bound time.Duration) {
	t.Helper()
	deadline := time.Now().Add(bound)
	stable := 0
	for {
		seqs := rejectedSeqs()
		distinct := len(seqs)
		// total is read first: the consumer counts a redelivery before it counts
		// the delivery, so the other order could overcount fresh deliveries.
		total := c.total.Load()
		total -= c.redelivered.Load()
		depth, depthOK := dlqDepth()
		missing, duplicates, surplus := 0, 0, 0
		c.mu.Lock()
		for _, seq := range seqs {
			switch n := c.seen[seq]; {
			case n == 0:
				missing++
			case n > 1:
				duplicates++
				surplus += n - 1
			}
		}
		c.mu.Unlock()
		if surplus > 0 || total > int64(distinct) {
			t.Fatalf("the DLQ consumer saw a surplus: %d deliveries for %d distinct rejected sequences, %d sequences delivered more than once (extra copies %d), DLQ depth %d", total, distinct, duplicates, surplus, depth)
		}
		if depthOK && missing == 0 && total == int64(distinct) && depth == 0 {
			stable++
		} else {
			stable = 0
		}
		if stable >= 3 {
			t.Logf("exactly-once: distinct rejected %d, dlq delivered %d, depth %d, surplus 0, duplicates 0, missing 0 (3 stable samples)", distinct, total, depth)
			return
		}
		require.True(t, time.Now().Before(deadline), "the DLQ never settled at exactly one copy of each rejected sequence within %s: distinct %d, delivered %d, missing %d, depth %d (known=%t)", bound, distinct, total, missing, depth, depthOK)
		time.Sleep(500 * time.Millisecond)
	}
}

func TestRequireDLQExactlyOnceIgnoresRedeliveries(t *testing.T) {
	c := &dlConsumer{seen: map[uint64]int{1: 1, 2: 1, 3: 1}}
	c.total.Store(5)
	c.redelivered.Store(2)
	dlRequireDLQExactlyOnce(t, c, func() []uint64 { return []uint64{1, 2, 3} },
		func() (uint64, bool) { return 0, true }, 10*time.Second)
}

func dlCrossRun(t *testing.T, shape dlCrossShape) {
	const (
		source, dlq, dlx = "dl-source", "dl-dlq", "dl-dlx"
		fillSize         = 65536
		// The alarm fires 5-7 s into the fill under -race (measured); the stall
		// then takes at most the 30 s trickle cap below.
		fillBound   = 90 * time.Second
		parityBound = 60 * time.Second
		moveBound   = 120 * time.Second
		// 1 GiB quota: reserve 64 MiB, frame headroom 64 MiB. F is the followers'
		// append refusal line (limit - 96 MiB), C the bounded ceiling (limit - 112 MiB).
		quota        = int64(1 << 30)
		followerLine = quota - 96<<20
		ceilingLine  = quota - 112<<20
		ceilingSlack = int64(1 << 20)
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
	shards := map[string]uint64{}
	for _, q := range []string{source, dlq} {
		for i := range nodes {
			q, i := q, i
			require.Eventually(t, func() bool {
				status, _, ok := nodes[i].node.LocalQueueShardStatus(q)
				if ok && status.Leader != 0 {
					shards[q] = status.GroupID
				}
				return ok && status.Leader != 0
			}, 30*time.Second, 50*time.Millisecond, "no shard leader for %s on node %d", q, i+1)
		}
	}
	t.Logf("shards: %s=%d %s=%d", source, shards[source], dlq, shards[dlq])
	require.NotEqual(t, shards[source], shards[dlq], "the queues are co-sharded; this test needs a cross-shard pair")

	// Every node's journal use, sampled every 250 ms for the whole run, plus a
	// corrupt-journal check on each sample.
	var maxUsed [3]atomic.Int64
	var corruptJournal atomic.Value
	t.Cleanup(func() {
		for i := range nodes {
			used := maxUsed[i].Load()
			t.Logf("node %d max journal used %d (%.3f) vs C %d, F %d", i+1, used, float64(used)/float64(quota), ceilingLine, followerLine)
		}
	})
	stopSampler := make(chan struct{})
	var samplerDone sync.WaitGroup
	samplerDone.Add(1)
	go func() {
		defer samplerDone.Done()
		tick := time.NewTicker(250 * time.Millisecond)
		defer tick.Stop()
		for {
			select {
			case <-stopSampler:
				return
			case <-tick.C:
				for i := range nodes {
					if used, _, ok := nodes[i].node.JournalRetainedBytes(); ok && used > maxUsed[i].Load() {
						maxUsed[i].Store(used)
					}
					if err := nodes[i].node.Ready(); err != nil && strings.Contains(err.Error(), "corrupt raft journal") {
						corruptJournal.CompareAndSwap(nil, err.Error())
					}
				}
			}
		}
	}()
	stopSamplerOnce := sync.OnceFunc(func() {
		close(stopSampler)
		samplerDone.Wait()
	})
	t.Cleanup(stopSamplerOnce)
	alarmedAny := func() bool {
		for i := range nodes {
			if nodes[i].broker.AlarmState()&server.AlarmDisk != 0 {
				return true
			}
		}
		return false
	}
	allBelow := func(line int64) bool {
		for i := range nodes {
			if used, _, _ := nodes[i].node.JournalRetainedBytes(); used >= line {
				return false
			}
		}
		return true
	}
	sum := func(counter func(*server.ClusterBroker) uint64) (n uint64) {
		for i := range nodes {
			n += counter(nodes[i].broker.Broker.(*server.ClusterBroker))
		}
		return n
	}
	lends := func() uint64 { return sum((*server.ClusterBroker).DeadLetterLends) }
	orphans := func() uint64 { return sum((*server.ClusterBroker).BorrowedOrphans) }

	// The rejecting consumer runs for the whole test and records which sequences it rejected.
	var rejected atomic.Int64
	var rejectedMu sync.Mutex
	rejectedSeqs := map[uint64]struct{}{}
	var dlqConsumerMu sync.Mutex
	var dlqConsumer *dlConsumer
	currentDLQConsumer := func() *dlConsumer {
		dlqConsumerMu.Lock()
		defer dlqConsumerMu.Unlock()
		return dlqConsumer
	}
	startDLQConsumer := func() {
		c := dlStartConsumer(t, openClusterChannel(t, nodes[0].dial(t)), dlq, source, dlx, fillSize, 256)
		dlqConsumerMu.Lock()
		dlqConsumer = c
		dlqConsumerMu.Unlock()
	}
	// undelivered counts the rejected sequences the DLQ consumer has not seen yet.
	undelivered := func() (undelivered, total int) {
		c := currentDLQConsumer()
		rejectedMu.Lock()
		defer rejectedMu.Unlock()
		total = len(rejectedSeqs)
		if c == nil {
			return total, total
		}
		c.mu.Lock()
		defer c.mu.Unlock()
		for seq := range rejectedSeqs {
			if c.seen[seq] == 0 {
				undelivered++
			}
		}
		return undelivered, total
	}
	delivered := func() int64 {
		if c := currentDLQConsumer(); c != nil {
			return c.total.Load()
		}
		return 0
	}
	logState := func(phase string, started time.Time) {
		ready, unacked, _ := dlDepth(t, &nodes[0], source)
		r, u, _ := dlDepth(t, &nodes[0], dlq)
		undone, _ := undelivered()
		t.Logf("%s +%3ds journal %.3f (n2 %.3f n3 %.3f) source ready=%d unacked=%d dlq=%d rejected=%d dlq-delivered=%d undelivered=%d lends=%d alarm=%v",
			phase, int(time.Since(started).Seconds()), proofJournalRatio(&nodes[0]), proofJournalRatio(&nodes[1]), proofJournalRatio(&nodes[2]),
			ready, unacked, r+u, rejected.Load(), delivered(), undone, lends(), alarmedAny())
	}

	rejectCh := openClusterChannel(t, nodes[0].dial(t))
	require.NoError(t, rejectCh.Qos(256, 0, false))
	deliveries, err := rejectCh.Consume(source, "", false, false, false, false, nil)
	require.NoError(t, err)
	go func() {
		for d := range deliveries {
			if d.Reject(false) != nil {
				continue
			}
			rejected.Add(1)
			if len(d.Body) >= 8 {
				rejectedMu.Lock()
				rejectedSeqs[binary.BigEndian.Uint64(d.Body)] = struct{}{}
				rejectedMu.Unlock()
			}
		}
	}()
	if shape == dlCrossFromStart {
		startDLQConsumer()
		currentDLQConsumer().pace.Store(int64(2 * time.Millisecond))
	}

	// Step 1: publishers fill until the journal alarm raises and the confirms stall.
	// The alarm is the cluster's: a disk alarm on any node blocks publishers on every
	// node, as in RabbitMQ, and the followers usually cross the line first, so the
	// fill watches every node, the same as the drain below.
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
	var alarmedNodes []int
	proofWaitFor(t, fillBound, "publishers to stall at the alarm band", func() bool {
		if time.Since(lastLog) > 5*time.Second {
			lastLog = time.Now()
			logState("fill", started)
		}
		if a := pub.acked.Load(); a != lastAcked {
			lastAcked, lastChange = a, time.Now()
		}
		if !alarmedAny() {
			return false
		}
		if firstAlarm.IsZero() {
			firstAlarm = time.Now()
			for i := range nodes {
				if nodes[i].broker.AlarmState()&server.AlarmDisk != 0 {
					alarmedNodes = append(alarmedNodes, i+1)
				}
			}
		}
		// Moves can keep a trickle of confirms flowing, so a stall is not required forever.
		return time.Since(lastChange) > 4*time.Second || time.Since(firstAlarm) > 30*time.Second
	})
	require.Zero(t, pub.nacked.Load(), "publishers were nacked instead of held by the alarm")
	logState("fill-done", started)
	t.Logf("publishers stalled with %d confirmed, %d nacked; the alarm fired %v into the fill on nodes %v", pub.acked.Load(), pub.nacked.Load(), firstAlarm.Sub(started).Round(100*time.Millisecond), alarmedNodes)

	// Step 2: stop publishers. A parked publish holds its connection, so drop it without waiting.
	close(stop)
	go func() { _ = pubConn.Close() }()
	if shape == dlCrossFromStart {
		currentDLQConsumer().pace.Store(0)
	}
	stopped := time.Now()
	_, _, clearLine, ok := nodes[0].node.JournalAlarmBand()
	require.True(t, ok)

	// waitParity polls until the source is empty, every node is below the clear line, the
	// alarm is clear and every rejected sequence has been delivered, or the bound passes.
	waitParity := func(phase string, from time.Time) (time.Duration, bool) {
		var lastLog time.Time
		for time.Since(from) < parityBound {
			ready, unacked, _ := dlDepth(t, &nodes[0], source)
			undone, total := undelivered()
			if time.Since(lastLog) >= 2*time.Second {
				lastLog = time.Now()
				logState(phase, from)
			}
			if ready == 0 && unacked == 0 && total > 0 && undone == 0 && allBelow(clearLine) && !alarmedAny() {
				return time.Since(from), true
			}
			time.Sleep(500 * time.Millisecond)
		}
		logState(phase+"-end", from)
		return 0, false
	}

	var parityAt time.Duration
	var parityOK bool
	if shape == dlCrossDeleteSource {
		// Let the whole backlog reach the DLQ with nobody consuming it, delete the source,
		// then consume. The lent bodies must survive the delete. The DLQ must hold exactly one
		// copy per distinct rejected sequence: wait for depth == distinct that has stopped
		// moving, and fail on any surplus.
		moveDeadline := time.Now().Add(moveBound)
		lastDepth, steady := uint64(0), 0
		for {
			ready, unacked, _ := dlDepth(t, &nodes[0], source)
			r, u, _ := dlDepth(t, &nodes[0], dlq)
			_, distinct := undelivered()
			logState("move", stopped)
			if depth := r + u; depth == lastDepth {
				steady++
			} else {
				lastDepth, steady = depth, 0
			}
			if ready == 0 && unacked == 0 && distinct > 0 && steady >= 3 {
				require.LessOrEqual(t, lastDepth, uint64(distinct), "the DLQ holds a surplus: depth %d for %d distinct rejected sequences", lastDepth, distinct)
				if lastDepth == uint64(distinct) {
					break
				}
			}
			require.True(t, time.Now().Before(moveDeadline), "the DLQ never received every rejected message with an empty source (source ready=%d unacked=%d, dlq depth=%d, rejected=%d, distinct rejected=%d)", ready, unacked, r+u, rejected.Load(), distinct)
			time.Sleep(time.Second)
		}
		require.Positive(t, lends(), "nothing was lent, so the delete proves nothing about custody")
		_, err = setup.QueueDelete(source, false, false, false)
		require.NoError(t, err, "deleting the source queue failed")
		logState("source-deleted", stopped)
		startDLQConsumer()
		parityAt, parityOK = waitParity("drain", time.Now())
		require.True(t, parityOK, "after deleting the source and starting the DLQ consumer, within %s not every rejected sequence was delivered with every node below the alarm clear line and the alarm cleared", parityBound)
	} else {
		if shape == dlCrossBacklog {
			for time.Since(stopped) < 6*time.Second {
				time.Sleep(2 * time.Second)
				logState("publishers-stopped", stopped)
			}
			startDLQConsumer()
		}
		parityAt, parityOK = waitParity("drain", stopped)
		require.True(t, parityOK, "within %s of the publishers stopping, the source did not drain, a node stayed above the alarm clear line, the alarm did not clear, or a rejected sequence was not delivered", parityBound)
	}

	// Stop the sampler before judging the maxima so every sample is included.
	stopSamplerOnce()
	undone, total := undelivered()
	c := currentDLQConsumer()
	t.Logf("result: rejected %d (distinct %d), dlq delivered %d (undelivered %d), lends %d, orphans %d, nacked %d, header mismatches %d, corrupt %d, time to alarm clear %v",
		rejected.Load(), total, c.total.Load(), undone, lends(), orphans(), pub.nacked.Load(), c.mismatches.Load(), c.corrupt.Load(), parityAt.Round(100*time.Millisecond))
	for i := range nodes {
		used := maxUsed[i].Load()
		require.Less(t, used, followerLine, "node %d journal reached F", i+1)
		require.LessOrEqual(t, used, ceilingLine+ceilingSlack, "node %d journal passed C", i+1)
		require.NoError(t, nodes[i].node.Ready(), "node %d is not ready", i+1)
	}
	if bad, _ := corruptJournal.Load().(string); bad != "" {
		t.Fatalf("corrupt raft journal reported: %s", bad)
	}
	require.Zero(t, undone, "rejected sequences never delivered to the DLQ consumer")
	rejectedList := func() []uint64 {
		rejectedMu.Lock()
		defer rejectedMu.Unlock()
		return slices.Collect(maps.Keys(rejectedSeqs))
	}
	dlqDepth := func() (uint64, bool) {
		r, u, ok := dlDepth(t, &nodes[0], dlq)
		return r + u, ok
	}
	dlRequireDLQExactlyOnce(t, c, rejectedList, dlqDepth, 30*time.Second)
	require.Zero(t, pub.nacked.Load(), "publishers were nacked")
	require.Zero(t, orphans(), "borrowed bodies were reported as orphans")
	require.Zero(t, c.corrupt.Load(), "corrupted dead-letter bodies")
	first, _ := c.firstBad.Load().(string)
	require.Zero(t, c.mismatches.Load(), "dead letters with wrong exchange, routing key, delivery mode or x-death headers (first: %s)", first)
	if shape != dlCrossBacklog {
		require.Positive(t, lends(), "no dead letter was lent across shards under pressure")
	}
}
