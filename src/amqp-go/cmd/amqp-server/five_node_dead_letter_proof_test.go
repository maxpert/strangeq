package main

import (
	"encoding/binary"
	"fmt"
	"maps"
	"os"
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

// dlFiveShard is the settled placement of one queue's shard, read from every node.
type dlFiveShard struct {
	group, leader, preferred uint64
	replicas                 []uint64
}

// dlFiveShardView reports a queue's shard when it is settled: exactly the three
// voters host the group, all agree on the voters and the leader, and nobody is a learner.
func dlFiveShardView(nodes []testClusterBroker, queue string) (dlFiveShard, bool) {
	var view dlFiveShard
	var hosts []uint64
	for i := range nodes {
		status, preferred, ok := nodes[i].node.LocalQueueShardStatus(queue)
		if !ok {
			continue
		}
		id := uint64(i + 1)
		if status.Leader == 0 || len(status.Learners) != 0 || len(status.Voters) != 3 {
			return dlFiveShard{}, false
		}
		voters := slices.Clone(status.Voters)
		slices.Sort(voters)
		if len(hosts) == 0 {
			view = dlFiveShard{group: status.GroupID, leader: status.Leader, preferred: preferred, replicas: voters}
		} else if view.group != status.GroupID || view.leader != status.Leader || view.preferred != preferred || !slices.Equal(view.replicas, voters) {
			return dlFiveShard{}, false
		}
		hosts = append(hosts, id)
	}
	if !slices.Equal(hosts, view.replicas) {
		return dlFiveShard{}, false
	}
	return view, true
}

// The cross-shard from-start proof on five nodes, three replicas per
// shard and 32 shards. The DLQ is chosen so its preferred leader is not a replica
// of the source shard, which makes the node in both replica sets a follower
// of the DLQ that does not lead the source. Peer pressure is then the only thing
// that can stop that node from passing the bounded ceiling C.
//
// A DLQ consumer that keeps up holds every dead letter as a lent body, so the
// journal never reaches the alarm. The DLQ consumer is therefore live from the
// start but slower than the rejecter: the DLQ deepens past the live depth, the
// source stops lending and copies again, and the copies fill to the alarm.
func TestFiveNodeCrossShardDeadLetterStaysSafe(t *testing.T) {
	if os.Getenv("STRANGEQ_LONG_PROOFS") != "1" {
		t.Skip("five-node proof fills a 1 GiB journal quota on five nodes; set STRANGEQ_LONG_PROOFS=1 to run it")
	}
	const (
		source, dlx = "dl-source", "dl-dlx"
		fillSize    = 65536
		parityBound = 60 * time.Second
		leaderBound = 90 * time.Second
		// 1 GiB quota: reserve 64 MiB, frame headroom 64 MiB. F is the followers'
		// append refusal line (limit - 96 MiB), C the bounded ceiling (limit - 112 MiB).
		quota        = int64(1 << 30)
		followerLine = quota - 96<<20
		ceilingLine  = quota - 112<<20
		ceilingSlack = int64(1 << 20)
		// liveDepth is the server's bound on a live DLQ's ready plus unacked;
		// fillPace holds the DLQ consumer under 500 msgs/s during the fill.
		liveDepth = 4096
		fillPace  = 2 * time.Millisecond
	)
	testStart := time.Now()
	nodes := newTestCluster(t, 5, 3, 32)
	for i := range nodes {
		nodes[i].config.Cluster.JournalQuotaBytes = quota
		nodes[i].config.ResourceAlarms.CheckIntervalMS = 250
	}
	for i := range 3 {
		_, err := openCluster(nodes[i].config, true)
		require.NoError(t, err)
	}
	for i := range nodes {
		nodes[i].start(t, false)
	}
	for i := range nodes {
		waitClusterBroker(t, &nodes[i])
	}

	// Joiners 4 and 5 enter as learners and shards move onto them, so wait until the
	// source shard and some DLQ candidate are both settled.
	var sourceView dlFiveShard
	var dlq string
	var dlqView dlFiveShard
	// The DLQ shard's preferred leader must not host the source shard, so the
	// DLQ leader is off the source's nodes. Placement is read through LocalQueueShardStatus.
	require.Eventually(t, func() bool {
		sv, ok := dlFiveShardView(nodes, source)
		if !ok {
			return false
		}
		for n := range 1000 {
			name := fmt.Sprintf("dl-five-dlq-%d", n)
			v, ok := dlFiveShardView(nodes, name)
			if ok && v.group != sv.group && !slices.Contains(sv.replicas, v.preferred) && slices.Contains(v.replicas, v.preferred) {
				sourceView, dlq, dlqView = sv, name, v
				return true
			}
		}
		return false
	}, 120*time.Second, 500*time.Millisecond, "no settled DLQ shard has a preferred leader off the source's replicas")
	var overlap []uint64
	for _, id := range sourceView.replicas {
		if slices.Contains(dlqView.replicas, id) {
			overlap = append(overlap, id)
		}
	}
	t.Logf("placement: %s shard %d replicas %v leader %d; %s shard %d replicas %v preferred leader %d, leader now %d; overlap nodes %v",
		source, sourceView.group, sourceView.replicas, sourceView.leader, dlq, dlqView.group, dlqView.replicas, dlqView.preferred, dlqView.leader, overlap)
	require.NotEmpty(t, overlap, "five nodes, three replicas each: the two replica sets must overlap")

	// Wait until D's shard leader actually is the preferred node, or fail.
	var last dlFiveShard
	leaderDeadline := time.Now().Add(leaderBound)
	for {
		v, ok := dlFiveShardView(nodes, dlq)
		last = v
		if ok && v.leader == dlqView.preferred && slices.Equal(v.replicas, dlqView.replicas) {
			dlqView = v
			break
		}
		require.True(t, time.Now().Before(leaderDeadline), "the DLQ shard leader never became its preferred node %d within %s (settled=%t, leader %d, replicas %v)", dlqView.preferred, leaderBound, ok, last.leader, last.replicas)
		time.Sleep(200 * time.Millisecond)
	}
	// The source shard must not have moved either.
	sv, ok := dlFiveShardView(nodes, source)
	require.True(t, ok && slices.Equal(sv.replicas, sourceView.replicas), "the source shard's replica set changed while waiting")
	sourceView = sv
	t.Logf("placement settled: %s leader %d replicas %v; %s leader %d (preferred %d) replicas %v", source, sourceView.leader, sourceView.replicas, dlq, dlqView.leader, dlqView.preferred, dlqView.replicas)

	// Use an overlap node as the gateway so its alarm is the one the publishers see:
	// it holds both shards' bodies and fills first. Prefer the source leader if it is one.
	gatewayID := overlap[0]
	if slices.Contains(overlap, sourceView.leader) {
		gatewayID = sourceView.leader
	}
	gateway := &nodes[gatewayID-1]
	t.Logf("gateway: node %d", gatewayID)
	setup := openClusterChannel(t, waitQueue(t, gateway, "dl-ready", false))
	require.NoError(t, setup.ExchangeDeclare(dlx, "direct", true, false, false, false, nil))
	_, err := setup.QueueDeclare(source, true, false, false, false, clusterDeadLetterArguments(dlx, "dead"))
	require.NoError(t, err)
	_, err = setup.QueueDeclare(dlq, true, false, false, false, nil)
	require.NoError(t, err)
	require.NoError(t, setup.QueueBind(dlq, "dead", dlx, false, nil))

	role := func(i int) string {
		id := uint64(i + 1)
		var parts []string
		if slices.Contains(sourceView.replicas, id) {
			parts = append(parts, "S")
		}
		if slices.Contains(dlqView.replicas, id) {
			parts = append(parts, "D")
		}
		if slices.Contains(overlap, id) {
			parts = append(parts, "overlap")
		}
		if sourceView.leader == id {
			parts = append(parts, "S-leader")
		}
		if dlqView.leader == id {
			parts = append(parts, "D-leader")
		}
		if len(parts) == 0 {
			return "none"
		}
		return strings.Join(parts, "+")
	}

	// Every node's journal use, sampled every 250 ms for the whole run, plus a
	// corrupt-journal check on each sample.
	var maxUsed [5]atomic.Int64
	var corruptJournal atomic.Value
	t.Cleanup(func() {
		for i := range nodes {
			used := maxUsed[i].Load()
			t.Logf("node %d [%s] peak journal used %d (%.3f of quota) vs C %d (%.3f), F %d (%.3f)", i+1, role(i), used, float64(used)/float64(quota), ceilingLine, float64(ceilingLine)/float64(quota), followerLine, float64(followerLine)/float64(quota))
		}
		for _, id := range overlap {
			used := maxUsed[id-1].Load()
			t.Logf("overlap node %d peak journal used %d (%.3f), margin to C+1MiB %d bytes", id, used, float64(used)/float64(quota), ceilingLine+ceilingSlack-used)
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
	// undelivered counts the rejected sequences the DLQ consumer has not seen yet.
	var dlqConsumer *dlConsumer
	undelivered := func() (undelivered, total int) {
		rejectedMu.Lock()
		defer rejectedMu.Unlock()
		total = len(rejectedSeqs)
		dlqConsumer.mu.Lock()
		defer dlqConsumer.mu.Unlock()
		for seq := range rejectedSeqs {
			if dlqConsumer.seen[seq] == 0 {
				undelivered++
			}
		}
		return undelivered, total
	}
	logState := func(phase string, started time.Time) {
		ready, unacked, _ := dlDepth(t, gateway, source)
		r, u, _ := dlDepth(t, gateway, dlq)
		undone, _ := undelivered()
		var ratios []string
		for i := range nodes {
			ratios = append(ratios, fmt.Sprintf("n%d %.3f", i+1, proofJournalRatio(&nodes[i])))
		}
		t.Logf("%s +%3ds journal (%s) source ready=%d unacked=%d dlq=%d rejected=%d dlq-delivered=%d undelivered=%d lends=%d alarm=%v",
			phase, int(time.Since(started).Seconds()), strings.Join(ratios, ", "),
			ready, unacked, r+u, rejected.Load(), dlqConsumer.total.Load(), undone, lends(), alarmedAny())
	}

	rejectCh := openClusterChannel(t, gateway.dial(t))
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
	dlqConsumer = dlStartConsumer(t, openClusterChannel(t, gateway.dial(t)), dlq, source, dlx, fillSize, 256)
	dlqConsumer.pace.Store(int64(fillPace))
	// arrived counts dead letters that reached the DLQ: those delivered plus those still ready.
	arrived := func(ready uint64) int {
		dlqConsumer.mu.Lock()
		defer dlqConsumer.mu.Unlock()
		return len(dlqConsumer.seen) + int(ready)
	}

	// Step 1: publishers fill until the journal alarm raises and the confirms stall.
	stop := make(chan struct{})
	pubConn, err := amqp.Dial(gateway.amqpURL())
	require.NoError(t, err)
	t.Cleanup(func() { go func() { _ = pubConn.Close() }() })
	pubCh, err := pubConn.Channel()
	require.NoError(t, err)
	pub := proofStartPublisher(t, pubCh, source, fillSize, 0, 512, 0, stop)
	started := time.Now()
	lastAcked, lastChange, lastLog := int64(-1), time.Now(), time.Now()
	var firstAlarm, deepAt, lastDepthCheck time.Time
	var lendsAtDeep, arrivedAtDeep int
	proofWaitFor(t, 4*time.Minute, "publishers to stall at the alarm band", func() bool {
		if time.Since(lastLog) > 5*time.Second {
			lastLog = time.Now()
			logState("fill", started)
		}
		if deepAt.IsZero() && time.Since(lastDepthCheck) > 250*time.Millisecond {
			lastDepthCheck = time.Now()
			if r, u, ok := dlDepth(t, gateway, dlq); ok && r+u > liveDepth {
				deepAt, lendsAtDeep, arrivedAtDeep = time.Now(), int(lends()), arrived(r)
				t.Logf("dlq depth %d passed the live depth %d at fill +%ds with %d lends and %d dead letters arrived", r+u, liveDepth, int(deepAt.Sub(started).Seconds()), lendsAtDeep, arrivedAtDeep)
			}
		}
		if a := pub.acked.Load(); a != lastAcked {
			lastAcked, lastChange = a, time.Now()
		}
		if gateway.broker.AlarmState()&server.AlarmDisk == 0 {
			return false
		}
		if firstAlarm.IsZero() {
			firstAlarm = time.Now()
		}
		// Moves can keep a trickle of confirms flowing, so a stall is not required forever.
		return time.Since(lastChange) > 4*time.Second || time.Since(firstAlarm) > 30*time.Second
	})
	require.Zero(t, pub.nacked.Load(), "publishers were nacked instead of held by the alarm")
	logState("fill-done", started)
	t.Logf("publishers stalled with %d confirmed, %d nacked", pub.acked.Load(), pub.nacked.Load())

	// Step 2: stop publishers. A parked publish holds its connection, so drop it without waiting.
	close(stop)
	dlqConsumer.pace.Store(0)
	go func() { _ = pubConn.Close() }()
	stopped := time.Now()
	_, _, clearLine, ok := gateway.node.JournalAlarmBand()
	require.True(t, ok)

	var parityAt time.Duration
	var parityOK bool
	var lastLogAt time.Time
	for time.Since(stopped) < parityBound {
		ready, unacked, _ := dlDepth(t, gateway, source)
		undone, total := undelivered()
		if time.Since(lastLogAt) >= 2*time.Second {
			lastLogAt = time.Now()
			logState("drain", stopped)
		}
		if ready == 0 && unacked == 0 && total > 0 && undone == 0 && allBelow(clearLine) && !alarmedAny() {
			parityAt, parityOK = time.Since(stopped), true
			break
		}
		time.Sleep(500 * time.Millisecond)
	}
	if !parityOK {
		logState("drain-end", stopped)
	}

	// Stop the sampler before judging the maxima so every sample is included.
	stopSamplerOnce()
	undone, total := undelivered()
	c := dlqConsumer
	finalSource, sourceSettled := dlFiveShardView(nodes, source)
	finalDLQ, dlqSettled := dlFiveShardView(nodes, dlq)
	t.Logf("result: rejected %d (distinct %d), dlq delivered %d (undelivered %d), lends %d, orphans %d, nacked %d, header mismatches %d, corrupt %d, time to alarm clear %v, test time so far %v",
		rejected.Load(), total, c.total.Load(), undone, lends(), orphans(), pub.nacked.Load(), c.mismatches.Load(), c.corrupt.Load(), parityAt.Round(100*time.Millisecond), time.Since(testStart).Round(time.Second))
	t.Logf("placement at the end: %s leader %d (settled=%t), %s leader %d (settled=%t)", source, finalSource.leader, sourceSettled, dlq, finalDLQ.leader, dlqSettled)
	for i := range nodes {
		used := maxUsed[i].Load()
		require.Less(t, used, followerLine, "node %d [%s] journal reached F", i+1, role(i))
		require.LessOrEqual(t, used, ceilingLine+ceilingSlack, "node %d [%s] journal passed C", i+1, role(i))
		require.NoError(t, nodes[i].node.Ready(), "node %d is not ready", i+1)
	}
	require.True(t, parityOK, "within %s of the publishers stopping, the source did not drain, a node stayed above the alarm clear line, the alarm did not clear, or a rejected sequence was not delivered", parityBound)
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
		r, u, ok := dlDepth(t, gateway, dlq)
		return r + u, ok
	}
	dlRequireDLQExactlyOnce(t, c, rejectedList, dlqDepth, 30*time.Second)
	require.Zero(t, pub.nacked.Load(), "publishers were nacked")
	require.Zero(t, orphans(), "borrowed bodies were reported as orphans")
	require.Zero(t, c.corrupt.Load(), "corrupted dead-letter bodies")
	first, _ := c.firstBad.Load().(string)
	require.Zero(t, c.mismatches.Load(), "dead letters with wrong exchange, routing key, delivery mode or x-death headers (first: %s)", first)
	require.Positive(t, lends(), "no dead letter was lent across shards under pressure")

	// The handover: the source lent into the live DLQ before the alarm, and copied
	// once the DLQ was deeper than a live destination may be.
	require.False(t, deepAt.IsZero(), "the DLQ never got deeper than the live depth %d during the fill", liveDepth)
	require.True(t, deepAt.Before(firstAlarm), "the alarm raised %v before the DLQ passed the live depth", deepAt.Sub(firstAlarm))
	require.Positive(t, lendsAtDeep, "no dead letter was lent into the live DLQ before it passed the live depth")
	copiesAfterDeep := (total - arrivedAtDeep) - (int(lends()) - lendsAtDeep)
	t.Logf("handover: %d lends before the DLQ passed the live depth, %d after; %d copies after", lendsAtDeep, int(lends())-lendsAtDeep, copiesAfterDeep)
	require.Positive(t, copiesAfterDeep, "no dead letter was copied after the DLQ passed the live depth")
}
