package cluster

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"hash/crc32"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/maxpert/amqp-go/internal/clusterqueue"
	"github.com/maxpert/amqp-go/internal/clusterraft"
	"github.com/stretchr/testify/require"
)

// TestLaggingFollowerBacklogCannotWedgeItsJournal covers a follower that lags behind its
// leaders. It owes them every entry they committed without it. Its journal
// looked roomy when they admitted those entries, so the backlog lands past its
// addsBody line in one burst. Past that line it refuses every later append
// that adds a body, and past its free line every append, including the commands that would free its
// space, and while no leader compacts past it nothing
// ever frees it: its alarm never clears. The leaders must compact past a
// follower that answers but stops appending, so it catches up by snapshot and
// frees its space once the queues are gone, with every committed message held
// exactly once on every replica.
func TestLaggingFollowerBacklogCannotWedgeItsJournal(t *testing.T) {
	if testing.Short() {
		t.Skip("fills a 1 GiB journal quota")
	}
	const (
		shards        = 16
		followerQuota = int64(1 << 30)
		// The addsBody line for a 1 GiB single-stream journal: the quota less
		// the 64 MiB frame headroom, the 32 MiB catch-up budget and half the
		// 64 MiB reserve.
		refusalLine = followerQuota - 64<<20 - 32<<20 - 32<<20
		prefill     = int64(450 << 20)
		backlogGoal = int64(520 << 20)
		bodySize    = 64 << 10
		batchBodies = 4
	)
	c := newQueueClusterShards(t, 3, 3, 8<<30, shards)
	c.cfgs[2].JournalQuotaBytes = followerQuota
	var machinesMu sync.Mutex
	machines := map[[2]uint64]*clusterqueue.Machine{}
	for i := range c.cfgs {
		node := uint64(i)
		c.cfgs[i].NewMachine = func(group uint64) clusterraft.Machine {
			m := &clusterqueue.Machine{}
			machinesMu.Lock()
			machines[[2]uint64{node, group}] = m
			machinesMu.Unlock()
			return queueMachine{m}
		}
	}
	machine := func(node int, group uint64) *clusterqueue.Machine {
		machinesMu.Lock()
		defer machinesMu.Unlock()
		return machines[[2]uint64{uint64(node), group}]
	}
	gateway := c.start(0)
	c.start(1)
	c.leader()
	// One queue per shard, so every leader holds a small share of the backlog
	// and none of them has enough of it to checkpoint past the follower.
	var queues []string
	incarnations := map[string]clusterqueue.QueueID{}
	seen := map[uint64]bool{}
	for i := 0; len(queues) < shards; i++ {
		name := fmt.Sprintf("lag-%d", i)
		if shard := groupFor(name, shards); !seen[shard] {
			seen[shard] = true
			queues = append(queues, name)
		}
	}
	for _, name := range queues {
		declared := submitCommand(t, gateway, clusterqueue.QueueCommand{Kind: clusterqueue.DeclareQueue, Queue: name})
		incarnations[name] = declared.Queue.Incarnation
	}
	follower := c.start(2)
	followerID := c.cfgs[2].Peer.ID
	leading := func(group uint64) (int, *clusterraft.Group) {
		for i := range c.nodes {
			if g := c.nodes[i].group(group); g != nil && g.Status().Leader == c.cfgs[i].Peer.ID {
				return i, g
			}
		}
		return -1, nil
	}
	caughtUp := func() bool {
		for id := uint64(1); id <= shards; id++ {
			if i, g := leading(id); g == nil || (i != 2 && !g.CaughtUp(followerID)) {
				return false
			}
		}
		return follower.Ready() == nil
	}
	require.Eventually(t, caughtUp, 60*time.Second, 50*time.Millisecond, "the follower never caught up")
	followerUsed := func() int64 {
		used, _, _ := follower.JournalRetainedBytes()
		return used
	}

	var maxUsed, lastCommit, dropped atomic.Int64
	lastCommit.Store(time.Now().UnixNano())
	var countMu sync.Mutex
	committed, uncertain := map[string]int{}, map[string]int{}
	ctx, stop := context.WithCancel(t.Context())
	sampling, stopSampling := context.WithCancel(t.Context())
	var work, publishers sync.WaitGroup
	t.Cleanup(func() { stop(); stopSampling(); publishers.Wait(); work.Wait() })
	work.Go(func() {
		tick := time.NewTicker(5 * time.Millisecond)
		defer tick.Stop()
		for {
			if used := followerUsed(); used > maxUsed.Load() {
				maxUsed.Store(used)
			}
			select {
			case <-sampling.Done():
				return
			case <-tick.C:
			}
		}
	})
	// Every body has its own CRC, so a CRC held twice is a message held twice.
	castagnoli := crc32.MakeTable(crc32.Castagnoli)
	var crcMu sync.Mutex
	crcs := map[uint32]bool{}
	uniqueBody := func() []byte {
		body := make([]byte, bodySize)
		for {
			_, _ = rand.Read(body)
			sum := crc32.Checksum(body, castagnoli)
			crcMu.Lock()
			fresh := !crcs[sum]
			crcs[sum] = true
			crcMu.Unlock()
			if fresh {
				return body
			}
		}
	}
	for p := range 8 {
		publishers.Go(func() {
			bodies := make([][]byte, batchBodies)
			for n := p; ctx.Err() == nil; n++ {
				for i := range bodies {
					bodies[i] = uniqueBody()
				}
				queue := queues[n%len(queues)]
				batch, err := clusterqueue.EncodePublishBatch(queue, 0, bodies)
				if err != nil {
					return
				}
				if _, err := gateway.Submit(ctx, queue, batch); err != nil {
					if !errors.Is(err, ErrUnavailable) {
						countMu.Lock()
						uncertain[queue] += batchBodies
						countMu.Unlock()
					}
					time.Sleep(5 * time.Millisecond)
					continue
				}
				countMu.Lock()
				committed[queue] += batchBodies
				countMu.Unlock()
				if follower.dropAppends.Load() {
					dropped.Add(batchBodies * bodySize)
				}
				lastCommit.Store(time.Now().UnixNano())
			}
		})
	}
	stalled := func() bool { return time.Since(time.Unix(0, lastCommit.Load())) > 3*time.Second }

	// Fill the follower close to its pressure line while it keeps up, then
	// make it drop every append and keep publishing until the leaders owe it
	// more than the room it has left, or until publishes stall.
	require.Eventually(t, func() bool { return followerUsed() >= prefill || stalled() }, 3*time.Minute, 10*time.Millisecond,
		"the follower never filled")
	follower.dropAppends.Store(true)
	require.Eventually(t, func() bool { return dropped.Load() >= backlogGoal || stalled() }, 3*time.Minute, 10*time.Millisecond,
		"the backlog never grew")
	stop()
	publishers.Wait()
	follower.dropAppends.Store(false)
	time.Sleep(3 * time.Second)
	t.Logf("committed while dropping %d MiB; follower journal peak %d MiB, now %d MiB; refusal line %d MiB",
		dropped.Load()>>20, maxUsed.Load()>>20, followerUsed()>>20, refusalLine>>20)

	// Every committed body is held once on its shard's leader, and no body
	// that wasn't committed is, beyond the publishes whose outcome is unknown.
	for _, name := range queues {
		i, _ := leading(groupFor(name, shards))
		require.GreaterOrEqual(t, i, 0)
		crcs := captureImage(t, machine(i, groupFor(name, shards))).crcs
		require.GreaterOrEqual(t, len(crcs), committed[name], "queue %s lost committed messages", name)
		require.LessOrEqual(t, len(crcs), committed[name]+uncertain[name], "queue %s holds messages nobody published", name)
		sorted := slices.Clone(crcs)
		slices.Sort(sorted)
		require.Len(t, slices.Compact(sorted), len(crcs), "queue %s holds a message twice on node %d", name, i+1)
	}

	// Deleting the queues frees every body once each replica applies it.
	for _, name := range queues {
		submitCommand(t, gateway, clusterqueue.QueueCommand{Kind: clusterqueue.DeleteQueue, Queue: name, Incarnation: incarnations[name]})
	}
	_, _, clear, ok := follower.JournalAlarmBand()
	require.True(t, ok)
	deadline := time.Now().Add(60 * time.Second)
	for used := followerUsed(); used >= clear; used = followerUsed() {
		if time.Now().After(deadline) {
			t.Fatalf("the follower's journal stayed at %d MiB, above its alarm clear line %d MiB, for 60 s after its queues were deleted (peak %d MiB, refusal line %d MiB)",
				used>>20, clear>>20, maxUsed.Load()>>20, refusalLine>>20)
		}
		time.Sleep(100 * time.Millisecond)
	}
	stopSampling()
	work.Wait()
	t.Logf("follower journal %d MiB, below its alarm clear line %d MiB", followerUsed()>>20, clear>>20)

	// The follower holds the same state as each shard's leader and takes new
	// appends again.
	require.Eventually(t, caughtUp, 60*time.Second, 50*time.Millisecond, "the follower never caught up again")
	probe := queues[0]
	submitCommand(t, gateway, clusterqueue.QueueCommand{Kind: clusterqueue.DeclareQueue, Queue: probe})
	batch, err := clusterqueue.EncodePublishBatch(probe, 0, [][]byte{make([]byte, 1024), make([]byte, 1024)})
	require.NoError(t, err)
	submitData(t, gateway, probe, batch)
	require.Eventually(t, func() bool {
		for id := uint64(1); id <= shards; id++ {
			i, g := leading(id)
			if g == nil || i == 2 {
				continue
			}
			fg := follower.group(id)
			if fg == nil || fg.Status().Applied < g.Status().Applied {
				return false
			}
		}
		return true
	}, 60*time.Second, 50*time.Millisecond, "the follower never applied the leaders' logs")
	for id := uint64(1); id <= shards; id++ {
		i, _ := leading(id)
		if i == 2 {
			continue
		}
		want, have := captureImage(t, machine(i, id)), captureImage(t, machine(2, id))
		require.Equal(t, want, have, "shard %d differs on the follower", id)
	}
	require.Len(t, captureImage(t, machine(2, groupFor(probe, shards))).crcs, 2, "the probe reached the follower once")
}
