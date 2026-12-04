package cluster

import (
	"slices"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// A follower whose journal is past its pressure line refuses every append, so
// it owes its leader every entry committed without it, and no append can ever
// catch it up: only a snapshot can. Here the follower answers but drops every
// append that carries entries. The leader must compact past it, so it catches
// up by snapshot while it still drops appends, holds every committed message
// exactly once, as the leader does, and applies new entries once it appends
// again. The group-level rule (a follower that answers but stops appending is
// compacted past) is clusterraft/stalled_follower_test.go:
// TestLeaderCompactsPastAStalledFollower.
func TestFollowerThatStopsAppendingCatchesUpBySnapshot(t *testing.T) {
	c := newQueueCluster(t, 3, 3, 256<<20)
	for i := range c.nodes {
		c.start(i)
	}
	leaderIndex := c.leader()
	followerIndex := (leaderIndex + 1) % 3
	leader, follower := c.nodes[leaderIndex], c.nodes[followerIndex]
	s := openQueueSession(t, leader, "lagging")
	c.waitCaughtUp(followerIndex, leaderIndex)

	installed := snapshotFiles(t, c.cfgs[followerIndex].Directory)
	follower.dropAppends.Store(true)
	const batch, published = 8, 32
	for first := 0; first < published; first += batch {
		s.publish(leader, queueBodies(first, batch, 64<<10))
	}
	// Every append that carries entries is dropped, so only an installed
	// snapshot can bring the follower to the leader's applied index.
	require.Eventually(t, func() bool {
		fg, lg := follower.group(1), leader.group(1)
		return fg.Status().Applied >= lg.Status().Applied
	}, 30*time.Second, 10*time.Millisecond, "the leader never compacted past a follower that stopped appending")
	fresh := 0
	for path := range snapshotFiles(t, c.cfgs[followerIndex].Directory) {
		if !installed[path] {
			fresh++
		}
	}
	require.Positive(t, fresh, "the follower wrote no installed snapshot")
	want, have := captureImage(t, c.machine(leaderIndex)), captureImage(t, c.machine(followerIndex))
	require.Len(t, have.crcs, published)
	sorted := slices.Clone(have.crcs)
	slices.Sort(sorted)
	require.Len(t, slices.Compact(sorted), published, "the follower holds a message twice")
	require.Equal(t, want, have, "the follower's replica differs from the leader's")

	follower.dropAppends.Store(false)
	s.publish(leader, queueBodies(published, 1, 64<<10))
	c.waitCaughtUp(followerIndex, leaderIndex)
	want, have = captureImage(t, c.machine(leaderIndex)), captureImage(t, c.machine(followerIndex))
	require.Len(t, have.crcs, published+1)
	require.Equal(t, want, have, "the follower's replica differs from the leader's after it appends again")
}
