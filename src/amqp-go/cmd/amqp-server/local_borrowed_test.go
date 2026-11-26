package main

import (
	"fmt"
	"sync/atomic"
	"testing"
	"time"

	"github.com/maxpert/amqp-go/server"
	"github.com/stretchr/testify/require"
)

// A DLQ consumer on a node resolves the bodies lent from another shard from
// that node's own replica of the custodian shard, not through the custodian
// leader's quorum fence. Every dead letter must still reach the DLQ exactly
// once while the custodian's leader restarts in the middle of the moves.
func TestLocalBorrowedBodiesResolveExactlyOnceAcrossCustodianKill(t *testing.T) {
	const (
		count  = 600
		size   = 16 << 10
		source = "push-local-source"
		dlx    = "push-local-dlx"
	)
	nodes := newTestCluster(t, 3, 3, 8)
	for i := range nodes {
		_, err := openCluster(nodes[i].config, true)
		require.NoError(t, err)
	}
	for i := range nodes {
		nodes[i].start(t, false)
	}
	for i := range nodes {
		waitClusterBroker(t, &nodes[i])
	}
	group := func(queue string) uint64 {
		status, _, ok := nodes[0].node.LocalQueueShardStatus(queue)
		require.True(t, ok)
		return status.GroupID
	}
	dlq := ""
	for i := 0; dlq == ""; i++ {
		require.Less(t, i, 10000, "no queue name on another shard")
		if name := fmt.Sprintf("push-local-dlq-%d", i); group(name) != group(source) {
			dlq = name
		}
	}

	victim := waitShardLeader(t, nodes, source, -1, true)
	client := &nodes[(victim+1)%len(nodes)]
	setup := openClusterChannel(t, waitQueue(t, client, "push-local-ready", false))
	require.NoError(t, setup.ExchangeDeclare(dlx, "direct", true, false, false, false, nil))
	_, err := setup.QueueDeclare(source, true, false, false, false, clusterDeadLetterArguments(dlx, "dead"))
	require.NoError(t, err)
	_, err = setup.QueueDeclare(dlq, true, false, false, false, nil)
	require.NoError(t, err)
	require.NoError(t, setup.QueueBind(dlq, "dead", dlx, false, nil))

	// The DLQ consumer runs from the start, so the DLQ is live and the dead
	// letters are lent instead of copied.
	consumer := dlStartConsumer(t, openClusterChannel(t, client.dial(t)), dlq, source, dlx, size, 64)
	stop := make(chan struct{})
	defer close(stop)
	p := proofStartPublisher(t, openClusterChannel(t, client.dial(t)), source, size, count, 128, 0, stop)
	proofWaitFor(t, time.Minute, "confirms", func() bool { return p.acked.Load()+p.nacked.Load() == count })
	require.Zero(t, p.nacked.Load())

	var rejected atomic.Int64
	ch := openClusterChannel(t, client.dial(t))
	require.NoError(t, ch.Qos(64, 0, false))
	deliveries, err := ch.Consume(source, "", false, false, false, false, nil)
	require.NoError(t, err)
	go func() {
		for d := range deliveries {
			// Slow enough that the leader restart lands mid-stream.
			time.Sleep(200 * time.Microsecond)
			if d.Reject(false) == nil {
				rejected.Add(1)
			}
		}
	}()
	distinct := func() int {
		consumer.mu.Lock()
		defer consumer.mu.Unlock()
		return len(consumer.seen)
	}
	clientBroker := client.broker.Broker.(*server.ClusterBroker)
	proofWaitFor(t, time.Minute, "a third of the dead letters", func() bool { return distinct() >= count/3 })
	require.Positive(t, clientBroker.BorrowLocalHits(), "bodies are read from the local replica before the custodian is killed")
	nodes[victim].close(t)
	nodes[victim].start(t, false)
	waitClusterBroker(t, &nodes[victim])

	proofWaitFor(t, 2*time.Minute, "every dead letter in its DLQ", func() bool { return distinct() == count })
	// A late second copy would show up as a delivery that isn't a redelivery.
	time.Sleep(time.Second)
	require.Zero(t, consumer.corrupt.Load(), "corrupted bodies")
	first, _ := consumer.firstBad.Load().(string)
	require.Zero(t, consumer.mismatches.Load(), "dead-letter metadata (first: %s)", first)
	consumer.mu.Lock()
	for seq := range uint64(count) {
		require.Equal(t, 1, consumer.seen[seq], "sequence %d stored copies in the DLQ", seq)
	}
	consumer.mu.Unlock()

	var lends, orphans uint64
	for i := range nodes {
		b := nodes[i].broker.Broker.(*server.ClusterBroker)
		lends += b.DeadLetterLends()
		orphans += b.BorrowedOrphans()
	}
	require.Positive(t, lends, "the cross-shard pair must lend into its live DLQ")
	require.Zero(t, orphans, "a local miss must never become an orphan")
	require.Eventually(t, func() bool {
		r, u, ok := dlDepth(t, client, source)
		if !ok || r+u != 0 {
			return false
		}
		r, u, ok = dlDepth(t, client, dlq)
		return ok && r+u == 0
	}, 30*time.Second, 100*time.Millisecond, "source and DLQ drain")
	t.Logf("rejected=%d lends=%d local-hits=%d redelivered=%d", rejected.Load(), lends, clientBroker.BorrowLocalHits(), consumer.redelivered.Load())
}
