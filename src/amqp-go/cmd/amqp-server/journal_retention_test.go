package main

import (
	"encoding/binary"
	"fmt"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/maxpert/amqp-go/config"
	"github.com/maxpert/amqp-go/internal/clusterraft"
	"github.com/maxpert/amqp-go/server"
	amqp "github.com/rabbitmq/amqp091-go"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap"
	"go.uber.org/zap/zaptest/observer"
)

func TestJournalRetentionStatsLineAndDebugLog(t *testing.T) {
	line := journalRetentionStatsLine(clusterraft.JournalRetentionStats{
		Used: 1, Limit: 2, Extents: 3, SealedBytes: 4, LeasedBytes: 5, PinnedOnlyBytes: 6, OwnerExtentBytes: 7, RootExtentBytes: 8,
		UncoveredBytes: 9, ActiveBytes: 10, DeferredRetiringBytes: 11, OldestLeaseLagBytes: 12,
		PunchPasses: 13, PunchedBytes: 14, PunchSyncs: 15, PunchFailures: 16,
	})
	require.Equal(t, "journal retention: used=1 limit=2 extents=3 sealed=4 leased=5 pinned_only=6 owner=7 root=8 uncovered=9 active=10 deferred_retiring=11 oldest_lease_lag=12 punch_passes=13 punched=14 punch_syncs=15 punch_failures=16", line)

	nodes := newTestCluster(t, 1, 1, 1)
	nodes[0].config.Cluster = config.ClusterConfig{Local: true, Shards: 1}
	nodes[0].start(t, false)
	waitClusterBroker(t, &nodes[0])

	debugCore, debugLogs := observer.New(zap.DebugLevel)
	stop := startJournalRetentionLog(zap.New(debugCore), nodes[0].node, 20*time.Millisecond)
	require.Eventually(t, func() bool { return debugLogs.Len() >= 2 }, 5*time.Second, 10*time.Millisecond, "one line per tick")
	stop()
	after := debugLogs.Len()
	for _, entry := range debugLogs.All() {
		require.Equal(t, zap.DebugLevel, entry.Level)
		require.True(t, strings.HasPrefix(entry.Message, "journal retention: used="), entry.Message)
	}
	time.Sleep(60 * time.Millisecond)
	require.Equal(t, after, debugLogs.Len(), "stop ends the ticker")
	stop()

	infoCore, infoLogs := observer.New(zap.InfoLevel)
	stopInfo := startJournalRetentionLog(zap.New(infoCore), nodes[0].node, time.Millisecond)
	time.Sleep(20 * time.Millisecond)
	stopInfo()
	require.Zero(t, infoLogs.Len(), "nothing is read or logged unless debug is on")
	startJournalRetentionLog(zap.New(debugCore), nil, time.Millisecond)()
	startJournalRetentionLog(nil, nodes[0].node, time.Millisecond)()
}

// Retention premise, black box. Four dead-letter pairs share each node's one journal
// at 64 KiB bodies and a 1 GiB quota. Pair 0's DLQ consumer is paced at 2 ms a
// message and pair 0 publishes a little faster than that, so one slow queue keeps a
// DLQ backlog whose old bodies stay live while three fast pairs write ahead of it. Whole-extent
// reclaim alone holds every extent that slow set touches, so the journal's
// charge would track the sealed extents instead of the live bytes. The punch
// worker frees dead ranges, so retained bytes must stay within the bytes
// something holds, plus slack.
//
// Opt-in with STRANGEQ_RETENTION_PREMISE=1: it fills a 1 GiB journal quota on a
// three-node cluster and runs for up to a few minutes.
func TestInterleavedDeadLetterRetentionTracksLive(t *testing.T) {
	if os.Getenv("STRANGEQ_RETENTION_PREMISE") != "1" {
		t.Skip("fills a 1 GiB journal quota and runs for minutes. Set STRANGEQ_RETENTION_PREMISE=1 to run it")
	}
	if testing.Short() {
		t.Skip("fills a 1 GiB journal quota")
	}
	const (
		pairs     = 4
		fillSize  = 65536
		quota     = int64(1 << 30)
		slack     = int64(64 << 20)
		loadFor   = 30 * time.Second
		drainFor  = 120 * time.Second
		slowPace  = 2 * time.Millisecond
		pubPaceSl = 1600 * time.Microsecond // a little faster than the paced consumer drains, so pair 0 keeps a growing DLQ backlog
		pubPace   = time.Millisecond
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
	source := func(i int) string { return fmt.Sprintf("retention-source-%d", i) }
	dlq := func(i int) string { return fmt.Sprintf("retention-dlq-%d", i) }
	dlx := func(i int) string { return fmt.Sprintf("retention-dlx-%d", i) }
	setup := openClusterChannel(t, waitQueue(t, &nodes[0], "retention-ready", false))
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
	var consumerConns []*amqp.Connection
	startConsumers := func() {
		consumerConns = consumerConns[:0]
		dial := func(n int) *amqp.Connection {
			c := nodes[n%len(nodes)].dial(t)
			consumerConns = append(consumerConns, c)
			return c
		}
		for i := range pairs {
			ch := openClusterChannel(t, dial(i+1))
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
			if consumers[i] == nil {
				consumers[i] = &retentionConsumer{seen: map[uint64]int{}}
				if i == 0 {
					consumers[i].pace.Store(int64(slowPace))
				}
			}
			consumers[i].start(t, openClusterChannel(t, dial(i+2)), dlq(i), source(i), dlx(i), fillSize, 256)
		}
	}
	startConsumers()

	stop := make(chan struct{})
	pubs := make([]*proofPublisher, pairs)
	conns := make([]*amqp.Connection, pairs)
	for i := range pairs {
		c, err := amqp.Dial(nodes[i%len(nodes)].amqpURL())
		require.NoError(t, err)
		conns[i] = c
		ch, err := c.Channel()
		require.NoError(t, err)
		pace := pubPace
		if i == 0 {
			pace = pubPaceSl
		}
		pubs[i] = proofStartPublisher(t, ch, source(i), fillSize, 0, 512, pace, stop)
	}
	t.Cleanup(func() {
		for _, c := range conns {
			go func() { _ = c.Close() }()
		}
	})

	series := &retentionSeries{t: t, nodes: nodes}
	delivered := func() (n int64) {
		for _, c := range consumers {
			n += c.total.Load()
		}
		return n
	}
	acked := func() (n int64) {
		for _, p := range pubs {
			n += p.acked.Load()
		}
		return n
	}
	started := time.Now()

	// Load: every second, one line per node.
	for time.Since(started) < loadFor {
		time.Sleep(time.Second)
		series.sample("load", started)
		t.Logf("load +%2ds published-confirmed=%d rejected=%d dlq-delivered=%d", int(time.Since(started).Seconds()), acked(), rejected.Load(), delivered())
	}

	// Stop the publishers and let their last confirms settle. A publish parked
	// by an alarm never settles, so that wait is bounded and the connection dropped.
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
		series.sampleEvery(time.Second, "settle", started)
	}
	for _, c := range conns {
		go func() { _ = c.Close() }()
	}
	confirmed := make([]int64, pairs)
	var nacked int64
	for i, p := range pubs {
		confirmed[i] = p.acked.Load()
		nacked += p.nacked.Load()
	}
	t.Logf("publishers stopped with %d confirmed per pair, %d nacked, rejected %d, dlq-delivered %d", confirmed, nacked, rejected.Load(), delivered())

	// Restart every node mid-flight: dead letters are still moving. Consumers
	// disconnect first so each broker's shutdown isn't waiting on their traffic.
	for _, c := range consumerConns {
		go func() { _ = c.Close() }()
	}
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
		for i := range pairs {
			if _, _, ok := dlDepth(t, &nodes[0], source(i)); !ok {
				return false
			}
		}
		return true
	}, 30*time.Second, 250*time.Millisecond, "queues unreadable after restart")
	series.sample("restarted", started)
	startConsumers()

	// Drain: every confirmed sequence reaches its DLQ consumer and the queues empty.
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
	for !drained() {
		if time.Since(drainStart) > drainFor {
			t.Errorf("within %s the dead-letter backlog did not drain: confirmed %v, rejected %d, dlq-delivered %d", drainFor, confirmed, rejected.Load(), delivered())
			break
		}
		time.Sleep(time.Second)
		series.sample("drain", started)
	}
	series.sample("drained", started)
	time.Sleep(3 * time.Second)

	series.report(slack)
	for i, c := range consumers {
		assert.Zero(t, c.corrupt.Load(), "pair %d: corrupted dead-letter bodies", i)
		first, _ := c.firstBad.Load().(string)
		assert.Zero(t, c.mismatches.Load(), "pair %d: dead-letter metadata mismatches (first: %s)", i, first)
		assert.Zero(t, c.duplicates.Load(), "pair %d: sequences delivered twice without a redelivery flag", i)
		assert.Zero(t, c.missing(confirmed[i]), "pair %d: confirmed sequences never reached the DLQ", i)
	}
	assert.Zero(t, nacked, "publishers were nacked instead of held")
	assert.False(t, series.alarmed, "a disk alarm raised at +%ds", int(series.firstAlarm.Seconds()))
	assert.LessOrEqual(t, series.maxExcess, slack,
		"retained bytes stayed above leased + pin-only + owner + uncovered + active by %d MiB for 3 samples (allowed %d MiB)", series.maxExcess>>20, slack>>20)
}

// retentionConsumer acks a DLQ and keeps what it saw across a broker restart.
type retentionConsumer struct {
	mu          sync.Mutex
	seen        map[uint64]int
	total       atomic.Int64
	corrupt     atomic.Int64
	mismatches  atomic.Int64
	redelivered atomic.Int64
	duplicates  atomic.Int64
	firstBad    atomic.Value
	pace        atomic.Int64 // ns slept after each delivery
}

func (c *retentionConsumer) start(t testing.TB, ch *amqp.Channel, queue, source, dlx string, size, prefetch int) {
	t.Helper()
	require.NoError(t, ch.Qos(prefetch, 0, false))
	deliveries, err := ch.Consume(queue, "", false, false, false, false, nil)
	require.NoError(t, err)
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
					switch {
					case d.Redelivered && c.seen[seq] > 0:
						c.redelivered.Add(1)
					case c.seen[seq] > 0:
						c.duplicates.Add(1)
						c.seen[seq]++
					default:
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
}

// missing counts the sequences in [0, confirmed) the consumer has not seen.
func (c *retentionConsumer) missing(confirmed int64) (n int64) {
	c.mu.Lock()
	defer c.mu.Unlock()
	for seq := range uint64(confirmed) {
		if c.seen[seq] == 0 {
			n++
		}
	}
	return n
}

// retentionSeries samples every node's retention stats, logs one line per node and
// second, and keeps the extremes the assertions and the report need.
type retentionSeries struct {
	t      *testing.T
	nodes  []testClusterBroker
	lastAt time.Time

	alarmed    bool
	firstAlarm time.Duration
	// maxExcess is the most a node's Used passed everything that holds bytes
	// (leased, pin-only, owner, uncovered and active), for at least three
	// samples in a row: a fully dead extent waits a second or two for reclaim
	// whether or not dead ranges are punched. maxExcessNow is the same without
	// the persistence rule, and maxExcessSpec the spec's formula (no uncovered
	// extents) without it.
	maxExcess, maxExcessNow, maxExcessSpec int64
	recent                                 [3][]int64
	peakUsed                               [3]uint64
	peak                                   clusterraft.JournalRetentionStats // field-wise maxima over every node and sample
}

func (s *retentionSeries) sampleEvery(every time.Duration, phase string, started time.Time) {
	if time.Since(s.lastAt) >= every {
		s.sample(phase, started)
	}
}

func (s *retentionSeries) sample(phase string, started time.Time) {
	s.lastAt = time.Now()
	at := time.Since(started)
	mib := func(b uint64) int { return int(b >> 20) }
	for i := range s.nodes {
		if s.nodes[i].node == nil {
			continue
		}
		st, ok := s.nodes[i].node.RetentionStats()
		if !ok {
			continue
		}
		alarm := s.nodes[i].broker != nil && s.nodes[i].broker.AlarmState()&server.AlarmDisk != 0
		if alarm && !s.alarmed {
			s.alarmed, s.firstAlarm = true, at
		}
		held := st.LeasedBytes + st.PinnedOnlyBytes + st.OwnerExtentBytes + st.UncoveredBytes + st.ActiveBytes
		excess := int64(st.Used) - int64(held)
		spec := int64(st.Used) - int64(held-st.UncoveredBytes)
		s.maxExcessNow, s.maxExcessSpec = max(s.maxExcessNow, excess), max(s.maxExcessSpec, spec)
		s.recent[i] = append(s.recent[i], excess)
		if n := len(s.recent[i]); n >= 3 {
			s.maxExcess = max(s.maxExcess, min(s.recent[i][n-1], s.recent[i][n-2], s.recent[i][n-3]))
		}
		s.peakUsed[i] = max(s.peakUsed[i], st.Used)
		s.peak.Extents = max(s.peak.Extents, st.Extents)
		s.peak.LeasedBytes = max(s.peak.LeasedBytes, st.LeasedBytes)
		s.peak.PinnedOnlyBytes = max(s.peak.PinnedOnlyBytes, st.PinnedOnlyBytes)
		s.peak.OwnerExtentBytes = max(s.peak.OwnerExtentBytes, st.OwnerExtentBytes)
		s.peak.UncoveredBytes = max(s.peak.UncoveredBytes, st.UncoveredBytes)
		s.peak.OldestLeaseLagBytes = max(s.peak.OldestLeaseLagBytes, st.OldestLeaseLagBytes)
		s.peak.DeferredRetiringBytes = max(s.peak.DeferredRetiringBytes, st.DeferredRetiringBytes)
		s.t.Logf("series t=%3ds %-9s n%d used=%4d leased=%4d pinned_only=%4d owner=%4d uncovered=%4d active=%4d deferred_retiring=%4d oldest_lease_lag=%4d (MiB) sealed=%4d extents=%2d excess=%4d excess_spec=%4d alarm=%v",
			int(at.Seconds()), phase, i+1, mib(st.Used), mib(st.LeasedBytes), mib(st.PinnedOnlyBytes), mib(st.OwnerExtentBytes),
			mib(st.UncoveredBytes), mib(st.ActiveBytes), mib(st.DeferredRetiringBytes), mib(st.OldestLeaseLagBytes),
			mib(st.SealedBytes), st.Extents, excess>>20, spec>>20, alarm)
	}
}

func (s *retentionSeries) report(slack int64) {
	mib := func(b uint64) int { return int(b >> 20) }
	s.t.Logf("peak used per node %d/%d/%d MiB; peak leased %d, pinned-only %d, owner %d, uncovered %d, oldest lease lag %d, deferred retiring %d MiB, extents %d",
		mib(s.peakUsed[0]), mib(s.peakUsed[1]), mib(s.peakUsed[2]), mib(s.peak.LeasedBytes), mib(s.peak.PinnedOnlyBytes),
		mib(s.peak.OwnerExtentBytes), mib(s.peak.UncoveredBytes), mib(s.peak.OldestLeaseLagBytes), mib(s.peak.DeferredRetiringBytes), s.peak.Extents)
	s.t.Logf("excess over holders: sustained 3 samples %d MiB, instantaneous max %d MiB (%d MiB by the spec formula without uncovered extents), allowed %d MiB; alarm=%v",
		s.maxExcess>>20, s.maxExcessNow>>20, s.maxExcessSpec>>20, slack>>20, s.alarmed)
}
