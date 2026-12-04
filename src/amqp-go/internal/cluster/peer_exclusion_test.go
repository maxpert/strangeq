package cluster

import (
	"math"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// A peer whose reported room reaches its refusal line drops every append that
// carries entries, so it stops limiting publishes and bounded growth into its
// groups until its room is back to zero.
func TestPeerPastItsRefusalLineStopsCounting(t *testing.T) {
	now := time.Now()
	members := []uint64{1, 2}
	var table peerPressureTable
	table.refusalRoom.Store(-16 * miB)
	p := table.peer(2)

	p.record(pressuredStatus(-10*miB, 1), 0, now)
	table.refresh(now)
	require.EqualValues(t, 1, table.pressuredPeers.Load(), "past its ceiling but short of the refusal line it still counts")
	require.False(t, table.debit(members, 1, 1, 4*miB, now), "and refuses bounded growth")

	p.record(pressuredStatus(-16*miB, 1), 0, now)
	table.refresh(now)
	require.Zero(t, table.pressuredPeers.Load(), "at the refusal line it is excluded")
	pressured, room := table.pressure(members, 1, 4*miB, now)
	require.False(t, pressured, "publishes into its groups are admitted")
	require.EqualValues(t, int64(math.MaxInt64), room)
	require.True(t, table.debit(members, 1, miB, 4*miB, now), "and so is bounded growth")
	_, excluded, ok := table.standing(2, now)
	require.True(t, ok)
	require.True(t, excluded)

	p.record(pressuredStatus(-miB, 1), 0, now)
	table.refresh(now)
	require.Zero(t, table.pressuredPeers.Load(), "it stays excluded until its room is back to zero")

	p.record(pressuredStatus(8*miB, 1), 0, now)
	table.refresh(now)
	require.EqualValues(t, 1, table.pressuredPeers.Load(), "then it counts again")
	pressured, room = table.pressure(members, 1, 4*miB, now)
	require.True(t, pressured)
	require.EqualValues(t, 3*miB, room, "(8 MiB - 4 MiB slack) less the 1 MiB admitted since the report")
	_, excluded, _ = table.standing(2, now)
	require.False(t, excluded)

	_, _, ok = table.standing(2, now.Add(pressureFresh+time.Millisecond))
	require.False(t, ok, "a silent peer has no standing")
}

// An excluded status raises nothing on the fast path, and a table without a
// configured line uses the one for the smallest reserve.
func TestExcludedStatusRaisesNoPressure(t *testing.T) {
	now := time.Now()
	var table peerPressureTable
	table.peer(2).record(pressuredStatus(-9*miB, 1), 0, now)
	require.Zero(t, table.pressuredPeers.Load(), "-9 MiB is past the -8 MiB line of a 64 MiB reserve")
	table.peer(3).record(pressuredStatus(-7*miB, 1), 0, now)
	require.EqualValues(t, 1, table.pressuredPeers.Load())
}

// Open takes the refusal line from the node's own quota: an eighth of its
// reserve below zero room, where it is past its free line.
func TestOpenSetsTheRefusalLineFromTheQuota(t *testing.T) {
	for _, tc := range []struct {
		quota int64
		line  int64
	}{{0, -32 * miB}, {2 << 30, -8 * miB}} {
		c := newQueueCluster(t, 1, 1, tc.quota)
		node := c.start(0)
		require.EqualValues(t, tc.line, node.pressure.refusalLine(), "quota %d", tc.quota)
		c.stop(0)
	}
}
