package cluster

import (
	"context"
	"math"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// A node past its refusal line hands every data shard it leads to the voter
// with room, never to one that is itself excluded, and no leader hands a
// shard back to it while it stays excluded.
func TestNodePastItsRefusalLineHandsOffItsShards(t *testing.T) {
	const shards = 6
	c := newQueueClusterShards(t, 3, 3, 0, shards)
	for i := range c.nodes {
		c.start(i)
	}
	leaderOf := func(id uint64) uint64 {
		for i, n := range c.nodes {
			if g := n.group(id); g != nil && g.Status().Leader == c.cfgs[i].Peer.ID {
				return c.cfgs[i].Peer.ID
			}
		}
		return 0
	}
	require.Eventually(t, func() bool {
		for id := uint64(1); id <= shards; id++ {
			if leaderOf(id) == 0 {
				return false
			}
		}
		return true
	}, 30*time.Second, 25*time.Millisecond)
	full := c.nodes[leaderOf(1)-1]
	fullID := full.cfg.Peer.ID
	roomy, excluded := fullID%3+1, (fullID+1)%3+1
	var led []uint64
	for id := uint64(1); id <= shards; id++ {
		if leaderOf(id) == fullID {
			led = append(led, id)
		}
	}

	// The full node and the excluded one report rooms past their refusal
	// lines, and the roomy one reports room. A base above any real send keeps
	// these in place of the statuses real traffic records.
	line := full.pressure.refusalLine()
	ctx, stop := context.WithCancel(t.Context())
	var reporting sync.WaitGroup
	t.Cleanup(func() { stop(); reporting.Wait() })
	report := func() {
		now := time.Now()
		for _, n := range c.nodes {
			n.pressure.peer(fullID).record(pressuredStatus(line, 1), math.MaxInt64, now)
			n.pressure.peer(excluded).record(pressuredStatus(line-miB, 1), math.MaxInt64, now)
			n.pressure.peer(roomy).record(peerStatus{room: 512 * miB, k: 1}, math.MaxInt64, now)
		}
	}
	report()
	reporting.Go(func() {
		tick := time.NewTicker(100 * time.Millisecond)
		defer tick.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-tick.C:
				report()
			}
		}
	})

	require.Eventually(t, func() bool {
		full.handOffLeadership(time.Now())
		for _, id := range led {
			if leaderOf(id) != roomy {
				return false
			}
		}
		return true
	}, 20*time.Second, 100*time.Millisecond, "the full node never handed its shards to the voter with room")
	// Reconcile runs every 250 ms on every leader and would hand a shard back
	// to its preferred leader.
	for range 12 {
		time.Sleep(250 * time.Millisecond)
		for _, id := range led {
			require.Equal(t, roomy, leaderOf(id), "shard %d left the voter with room", id)
		}
	}
}

// Only voters with fresh, positive room that are not excluded are hand-off
// targets, most room first.
func TestHandOffTargetsPreferTheMostRoom(t *testing.T) {
	now := time.Now()
	n := &Node{cfg: Config{Peer: Peer{ID: 1}}}
	n.pressure.peer(2).record(peerStatus{room: 10 * miB, k: 1}, 0, now)
	n.pressure.peer(3).record(peerStatus{room: 40 * miB, k: 1}, 0, now)
	n.pressure.peer(4).record(pressuredStatus(-20*miB, 1), 0, now)
	n.pressure.peer(5).record(pressuredStatus(-miB, 1), 0, now)
	n.pressure.peer(6).record(peerStatus{room: 90 * miB, k: 1}, 0, now.Add(-pressureFresh-time.Millisecond))
	require.Equal(t, []uint64{3, 2}, n.handOffTargets([]uint64{1, 2, 3, 4, 5, 6, 7}, now))
	require.True(t, n.excludedPeer(4))
	require.False(t, n.excludedPeer(5), "past its ceiling, short of its refusal line")
	require.False(t, n.excludedPeer(7), "no status")
}
