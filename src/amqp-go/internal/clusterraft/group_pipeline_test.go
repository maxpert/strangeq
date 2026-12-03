package clusterraft

import (
	"context"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	pb "go.etcd.io/raft/v3/raftpb"
)

// pipelineCluster is a deferred-commit 3-voter cluster whose leader, node 1,
// journals on a strict segmented node whose armed syncs wait for the test.
type pipelineCluster struct {
	*applyAheadCluster
	held       *heldJournalSyncs
	leaderDir  string
	stopHolder sync.Once
}

func openPipelineCluster(t *testing.T, ctx context.Context) *pipelineCluster {
	t.Helper()
	c := &pipelineCluster{
		applyAheadCluster: &applyAheadCluster{testCluster: newTestCluster(t), files: make(map[uint64]*applyAheadFile)},
		held:              newHeldJournalSyncs(),
		leaderDir:         filepath.Join(t.TempDir(), "journal"),
	}
	for _, id := range []uint64{1, 2, 3} {
		var node *journalGroupNode
		if id == 1 {
			var err error
			node, err = openSegmentedGroupNode(c.leaderDir, true, false, 4<<20, 128<<20, nil, c.held.hooks())
			require.NoError(t, err)
			t.Cleanup(func() { _ = node.close() })
		} else {
			node = openTestJournalGroupNode(t, t.TempDir(), nil)
		}
		c.groups[id] = openTestJournalGroup(t, node, Config{
			ID: id, GroupID: 11, Dir: filepath.Join(t.TempDir(), "group-11"), Peers: []uint64{1, 2, 3},
			Machine: &testMachine{}, TickInterval: -1, DeferJournalCommit: true,
			Send: func(message *pb.Message) error { c.out <- message; return nil },
		})
	}
	// Registered after the groups, so it runs before their Close.
	t.Cleanup(c.releaseAll)
	require.NoError(t, c.groups[1].Campaign(ctx))
	c.settle(ctx)
	require.Equal(t, uint64(1), c.groups[1].Leader())
	return c
}

// releaseAll disarms the hold and releases every held sync.
func (c *pipelineCluster) releaseAll() {
	c.stopHolder.Do(func() {
		c.held.armed.Store(false)
		close(c.held.stop)
	})
}

// heldPair proposes a, then b behind a's held sync, and returns both held
// syncs. Later syncs pass.
func (c *pipelineCluster) heldPair(t *testing.T, ctx context.Context) (a, b <-chan response, first, second heldJournalSync) {
	t.Helper()
	leader := c.groups[1]
	c.held.armed.Store(true)
	a = proposeJournalGroup(ctx, leader, "a")
	first = c.held.held(t, "first append")
	b = proposeJournalGroup(ctx, leader, "b")
	second = c.held.held(t, "second append")
	c.held.armed.Store(false)
	return a, b, first, second
}

func pipelineNoReply(t *testing.T, reply <-chan response, what string) {
	t.Helper()
	if got, ok := applyAheadReply(t, reply, 100*time.Millisecond); ok {
		t.Fatalf("%s: %+v", what, got)
	}
}

// A hot leader keeps its second append moving while the first one's sync is
// in flight, and durability publishes in order: b's sync returning first
// answers nobody.
func TestGroupPipelinesAppendBehindSyncInFlight(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	c := openPipelineCluster(t, ctx)
	a, b, first, second := c.heldPair(t, ctx)
	c.replicate("a")
	c.replicate("b")

	second.release <- nil
	pipelineNoReply(t, a, "a answered before its own sync returned")
	pipelineNoReply(t, b, "b answered before a, which precedes it, was durable")
	first.release <- nil
	c.settle(ctx)
	require.NoError(t, awaitTestReadResult(t, ctx, a).err, "a")
	require.NoError(t, awaitTestReadResult(t, ctx, b).err, "b")
	for id, group := range c.groups {
		require.Equal(t, []string{"a", "b"}, applyAheadMachine(t, ctx, group), "node %d", id)
	}
}

// A failed append fails every append behind it: b's durable sync never
// answers b, and the group stops.
func TestGroupPipelineFailedAppendFailsItsFollowers(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	c := openPipelineCluster(t, ctx)
	_, before := earlyTakeLog(c.groups[1])
	a, b, first, second := c.heldPair(t, ctx)
	c.replicate("a")
	c.replicate("b")

	second.release <- nil
	first.release <- os.ErrDeadlineExceeded
	for name, reply := range map[string]<-chan response{"a": a, "b": b} {
		require.Error(t, awaitTestReadResult(t, ctx, reply).err, "%s answered OK after the head append failed", name)
	}
	leader := c.groups[1]
	require.ErrorIs(t, leader.Close(), os.ErrDeadlineExceeded, "close reports the head append's failed sync")
	leader.mu.Lock()
	terminal := leader.terminal
	last, err := leader.store.LastIndex()
	leader.mu.Unlock()
	require.Error(t, terminal, "the group must stop on a failed append")
	require.NoError(t, err)
	require.Equal(t, before, last, "b's durable write published over a's failed one")
}

// A crash with two appends in flight recovers a contiguous prefix: b's
// record, written after a's in the same extent, never survives without a's.
func TestGroupPipelineCrashRecoversAPrefix(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	c := openPipelineCluster(t, ctx)
	_, _, first, second := c.heldPair(t, ctx)

	// b's record follows a's in the same extent. The crash keeps the extent
	// up to the end of a's record, the bytes a's sync covered, and loses b's.
	require.Equal(t, first.file.Name(), second.file.Name(), "b's record follows a's in one extent")
	require.Greater(t, second.size, first.size, "b's record was written after a's sync was issued")
	image := earlyApplyCopyKernelImage(t, c.leaderDir)
	require.NoError(t, os.Truncate(filepath.Join(image, filepath.Base(first.file.Name())), first.size))
	c.releaseAll()

	node, err := openSegmentedGroupNode(image, false, false, 4<<20, 128<<20, nil, journalSegmentHooks{})
	require.NoError(t, err)
	t.Cleanup(func() { _ = node.close() })
	recovered := openTestJournalGroup(t, node, Config{
		ID: 1, GroupID: 11, Dir: filepath.Join(t.TempDir(), "group-11"), Peers: []uint64{1, 2, 3},
		Machine: &testMachine{}, TickInterval: -1, DeferJournalCommit: true,
		Send: func(*pb.Message) error { return nil },
	})
	recovered.mu.Lock()
	first64, err := recovered.store.FirstIndex()
	require.NoError(t, err)
	last, err := recovered.store.LastIndex()
	require.NoError(t, err)
	entries, err := recovered.store.Entries(first64, last+1, 1<<30)
	recovered.mu.Unlock()
	require.NoError(t, err)
	var commands []string
	for _, entry := range entries {
		if data := entry.GetData(); len(data) > len(key{}) {
			commands = append(commands, string(data[len(key{}):]))
		}
	}
	require.Equal(t, []string{"a"}, commands, "the crash must recover exactly a's prefix, without b")
}

// A stream of proposals on a hot leader keeps every job in submit order: the
// writer never sees a later job before an earlier one.
func TestGroupPipelineStreamKeepsSubmitOrder(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	c := openPipelineCluster(t, ctx)
	const proposals = 64
	replies := make([]<-chan response, proposals)
	for i := range replies {
		replies[i] = proposeJournalGroup(ctx, c.groups[1], string(rune('A'+i%26))+string(rune('a'+i/26)))
	}
	c.settle(ctx)
	for i, reply := range replies {
		require.NoError(t, awaitTestReadResult(t, ctx, reply).err, "proposal %d", i)
	}
	want := applyAheadMachine(t, ctx, c.groups[1])
	require.Len(t, want, proposals)
	for id, group := range c.groups {
		require.Equal(t, want, applyAheadMachine(t, ctx, group), "node %d", id)
	}
}

// A leader's synchronous checkpoint due when a publishes must wait for b's
// job in flight: it trims the entries that job's write was planned against.
// The pipeline drains, the leader checkpoints, and every follower keeps up.
func TestGroupPipelineCheckpointWaitsForTheTrailingJob(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	c := openPipelineCluster(t, ctx)
	leader := c.groups[1]
	leader.mu.Lock()
	leader.cfg.SnapshotEntries = 1
	snapshotIndex := leader.snapshotIndex
	leader.mu.Unlock()
	a, b, first, second := c.heldPair(t, ctx)
	c.replicate("a")
	c.replicate("b")

	first.release <- nil
	second.release <- nil
	c.settle(ctx)
	require.NoError(t, awaitTestReadResult(t, ctx, a).err, "a")
	require.NoError(t, awaitTestReadResult(t, ctx, b).err, "b")
	leader.mu.Lock()
	terminal, after := leader.terminal, leader.snapshotIndex
	leader.mu.Unlock()
	require.NoError(t, terminal)
	require.Greater(t, after, snapshotIndex, "the drained pipeline must checkpoint")

	later := proposeJournalGroup(ctx, leader, "c")
	c.settle(ctx)
	require.NoError(t, awaitTestReadResult(t, ctx, later).err, "a later proposal")
	for id, group := range c.groups {
		require.Equal(t, []string{"a", "b", "c"}, applyAheadMachine(t, ctx, group), "node %d", id)
	}
}
