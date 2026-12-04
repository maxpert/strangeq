package clusterraft

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.etcd.io/raft/v3/raftpb"
)

// A follower that answers heartbeats but appends nothing gets a snapshot: the
// leader compacts past it and probes it, so it catches up by install instead
// of waiting forever for appends it drops.
func TestLeaderCompactsPastAStalledFollower(t *testing.T) {
	// A stall period passes between watches on a clock of the test's own; the
	// period is an hour, so the watch each Tick runs at the real time never
	// sees one pass.
	saved := stalledFollowerAfter
	stalledFollowerAfter = time.Hour
	t.Cleanup(func() { stalledFollowerAfter = saved })
	cluster := newTestCluster(t)
	for _, id := range []uint64{1, 2, 3} {
		cluster.open(id, []uint64{1, 2, 3})
	}
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	leader := cluster.groups[1]
	now := time.Now()
	watch := func() {
		now = now.Add(stalledFollowerAfter)
		leader.mu.Lock()
		defer leader.mu.Unlock()
		leader.watchStalledFollowers(now)
	}
	require.NoError(t, leader.Campaign(ctx))
	cluster.drain()

	// Node 3 drops every append that carries entries and answers the rest.
	dropping := true
	route := func(message *raftpb.Message) (snapshot bool) {
		if message.GetTo() == 3 && dropping && message.GetType() == raftpb.MsgApp && len(message.GetEntries()) != 0 {
			return false
		}
		cluster.deliver(message)
		return message.GetType() == raftpb.MsgSnap && message.GetTo() == 3
	}
	const commands = 8
	for i := range commands {
		done := make(chan error, 1)
		go func() {
			_, err := leader.Propose(ctx, fmt.Appendf(nil, "command-%d", i))
			done <- err
		}()
		for committed := false; !committed; {
			select {
			case message := <-cluster.out:
				route(message)
			case err := <-done:
				require.NoError(t, err)
				committed = true
			case <-ctx.Done():
				t.Fatal("the proposal did not commit with two of three voters")
			}
		}
	}
	match := leader.Status().Progress[3].Match
	require.Less(t, match, leader.Status().Commit, "node 3 lags")

	// Each round a stall period passes, heartbeats go out and every answer
	// comes back: the first watch notes the match, the next finds it stalled
	// and asks for a checkpoint, a tick takes it, and the watch after moves
	// the follower to probe, so Raft sends the snapshot.
	snapshotted := false
	for round := 0; !snapshotted; round++ {
		require.Less(t, round, 20, "the leader never sent the stalled follower a snapshot")
		watch()
		require.NoError(t, leader.Tick(ctx))
		for drained := false; !drained; {
			select {
			case message := <-cluster.out:
				snapshotted = route(message) || snapshotted
			default:
				drained = true
			}
		}
	}
	leader.mu.Lock()
	snapshotIndex := leader.snapshotIndex
	leader.mu.Unlock()
	require.Greater(t, snapshotIndex, match, "the leader compacted past the follower")

	dropping = false
	require.Eventually(t, func() bool {
		require.NoError(t, leader.Tick(ctx))
		cluster.drain()
		return cluster.groups[3].Status().Applied == leader.Status().Applied
	}, 10*time.Second, 10*time.Millisecond, "the follower never caught up")
	machine := cluster.groups[3].cfg.Machine.(*testMachine)
	require.Len(t, machine.entries, commands, "every command applied once on the follower")
}

// A follower that keeps appending, however slowly, is never compacted past,
// and neither is one the leader has nothing more for.
func TestLeaderLeavesAnAdvancingFollowerAlone(t *testing.T) {
	// A stall period passes between watches on a clock of the test's own; the
	// period is an hour, so the watch each Tick runs at the real time never
	// sees one pass.
	saved := stalledFollowerAfter
	stalledFollowerAfter = time.Hour
	t.Cleanup(func() { stalledFollowerAfter = saved })
	cluster := newTestCluster(t)
	for _, id := range []uint64{1, 2, 3} {
		cluster.open(id, []uint64{1, 2, 3})
	}
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	leader := cluster.groups[1]
	now := time.Now()
	watch := func() {
		now = now.Add(stalledFollowerAfter)
		leader.mu.Lock()
		defer leader.mu.Unlock()
		leader.watchStalledFollowers(now)
	}
	require.NoError(t, leader.Campaign(ctx))
	cluster.drain()
	for i := range 6 {
		require.NoError(t, cluster.commit(func() error {
			_, err := leader.Propose(ctx, fmt.Appendf(nil, "command-%d", i))
			return err
		}))
		watch()
		require.NoError(t, leader.Tick(ctx))
		for drained := false; !drained; {
			select {
			case message := <-cluster.out:
				require.NotEqual(t, raftpb.MsgSnap, message.GetType(), "a follower that appends needs no snapshot")
				cluster.deliver(message)
			default:
				drained = true
			}
		}
	}
	for range 5 {
		watch()
		require.NoError(t, leader.Tick(ctx))
		for drained := false; !drained; {
			select {
			case message := <-cluster.out:
				require.NotEqual(t, raftpb.MsgSnap, message.GetType(), "a caught-up follower needs no snapshot")
				cluster.deliver(message)
			default:
				drained = true
			}
		}
	}
	leader.mu.Lock()
	defer leader.mu.Unlock()
	require.Zero(t, leader.snapshotIndex-1, "no checkpoint past the bootstrap snapshot")
}
