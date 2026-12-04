package main

import (
	"fmt"
	"sync/atomic"
	"testing"
	"time"

	"github.com/maxpert/amqp-go/server"
	"github.com/stretchr/testify/require"
)

// TestLiveDeadLetterMovesByReferenceExactlyOnce checks that a dead letter bound
// for a queue that has consumers moves by reference, so its body is written
// once: a loan (kind 26) into a DLQ on another shard, a
// shared body (kind 25) into one on the source's shard. Every confirmed
// message must still reach its DLQ exactly once while the source shard's
// leader restarts in the middle of the moves.
func TestLiveDeadLetterMovesByReferenceExactlyOnce(t *testing.T) {
	const (
		count = 600
		size  = 16 << 10
	)
	nodes := newTestCluster(t, 3, 3, 8)
	for i := range nodes {
		_, err := openCluster(nodes[i].config, true)
		require.NoError(t, err)
	}
	for i := range nodes {
		nodes[i].start(t)
	}
	for i := range nodes {
		waitClusterBroker(t, &nodes[i])
	}
	group := func(queue string) uint64 {
		status, _, ok := nodes[0].node.LocalQueueShardStatus(queue)
		require.True(t, ok)
		return status.GroupID
	}
	// Pair 0 crosses shards, pair 1 stays on its source's shard.
	sources := []string{"live-source-cross", "live-source-same"}
	dlqs := make([]string, 2)
	for i := 0; dlqs[0] == "" || dlqs[1] == ""; i++ {
		require.Less(t, i, 10000, "no queue names with the wanted placement")
		name := fmt.Sprintf("live-dlq-%d", i)
		switch {
		case dlqs[0] == "" && group(name) != group(sources[0]):
			dlqs[0] = name
		case dlqs[1] == "" && group(name) == group(sources[1]):
			dlqs[1] = name
		}
	}
	dlx := func(i int) string { return fmt.Sprintf("live-dlx-%d", i) }

	victim := waitShardLeader(t, nodes, sources[0], -1, true)
	client := &nodes[(victim+1)%len(nodes)]
	setup := openClusterChannel(t, waitQueue(t, client, "live-ready", false))
	for i := range sources {
		require.NoError(t, setup.ExchangeDeclare(dlx(i), "direct", true, false, false, false, nil))
		_, err := setup.QueueDeclare(sources[i], true, false, false, false, clusterDeadLetterArguments(dlx(i), "dead"))
		require.NoError(t, err)
		_, err = setup.QueueDeclare(dlqs[i], true, false, false, false, nil)
		require.NoError(t, err)
		require.NoError(t, setup.QueueBind(dlqs[i], "dead", dlx(i), false, nil))
	}

	// The DLQ consumers run from the start, so each DLQ is live.
	consumers := make([]*dlConsumer, len(sources))
	for i := range sources {
		consumers[i] = dlStartConsumer(t, openClusterChannel(t, client.dial(t)), dlqs[i], sources[i], dlx(i), size, 64)
	}
	stop := make(chan struct{})
	defer close(stop)
	for i := range sources {
		p := proofStartPublisher(t, openClusterChannel(t, client.dial(t)), sources[i], size, count, 128, stop)
		require.Eventually(t, func() bool { return p.acked.Load()+p.nacked.Load() == count }, time.Minute, 20*time.Millisecond, "confirms")
		require.Zero(t, p.nacked.Load())
	}

	var rejected atomic.Int64
	for i := range sources {
		ch := openClusterChannel(t, client.dial(t))
		require.NoError(t, ch.Qos(64, 0, false))
		deliveries, err := ch.Consume(sources[i], "", false, false, false, false, nil)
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
	}
	distinct := func(c *dlConsumer) int {
		c.mu.Lock()
		defer c.mu.Unlock()
		return len(c.seen)
	}
	require.Eventually(t, func() bool { return distinct(consumers[0]) >= count/3 }, time.Minute, 20*time.Millisecond, "a third of the cross-shard dead letters")
	victimBroker := nodes[victim].broker.Broker.(*server.ClusterBroker)
	nodes[victim].close(t)
	lends, refMoves := victimBroker.DeadLetterLends(), victimBroker.DeadLetterRefMoves()
	nodes[victim].start(t)
	waitClusterBroker(t, &nodes[victim])

	require.Eventually(t, func() bool {
		return distinct(consumers[0]) == count && distinct(consumers[1]) == count
	}, 2*time.Minute, 20*time.Millisecond, "every dead letter in its DLQ")
	// Once a source is drained it makes no further dead-letter copy, and once
	// a DLQ is drained its consumer counted every copy it was given: a second
	// stored copy shows up by now as a delivery that isn't a redelivery.
	require.Eventually(t, func() bool {
		for i := range sources {
			if !dlDrained(t, client, sources[i]) || !dlDrained(t, client, dlqs[i]) {
				return false
			}
		}
		return true
	}, 30*time.Second, 100*time.Millisecond, "sources and DLQs drain")
	for i, c := range consumers {
		require.Zero(t, c.corrupt.Load(), "pair %d: corrupted bodies", i)
		first, _ := c.firstBad.Load().(string)
		require.Zero(t, c.mismatches.Load(), "pair %d: dead-letter metadata (first: %s)", i, first)
		c.mu.Lock()
		for seq := range uint64(count) {
			require.Equal(t, 1, c.seen[seq], "pair %d: sequence %d stored copies in the DLQ", i, seq)
		}
		c.mu.Unlock()
	}
	for i := range nodes {
		b := nodes[i].broker.Broker.(*server.ClusterBroker)
		lends += b.DeadLetterLends()
		refMoves += b.DeadLetterRefMoves()
	}
	require.Positive(t, lends, "the cross-shard pair must lend into its live DLQ")
	require.Positive(t, refMoves, "the same-shard pair must move by reference into its live DLQ")
	t.Logf("rejected=%d lends=%d ref-moves=%d redelivered=%d/%d", rejected.Load(), lends, refMoves,
		consumers[0].redelivered.Load(), consumers[1].redelivered.Load())
}
