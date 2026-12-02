package clusterraft

import (
	"context"
	"fmt"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	pb "go.etcd.io/raft/v3/raftpb"
)

// Lever 7 (certify-arch section 3): a process-mode sole voter journals its
// commit floor on the next entry frame, as a strict group does, instead of
// writing a commit-only frame per proposal.

type lever7Fixture struct {
	t     *testing.T
	dir   string
	node  *journalGroupNode
	group *Group
}

func openLever7(t *testing.T) *lever7Fixture {
	t.Helper()
	dir := t.TempDir()
	node := openPrototypeProcessNodeQuota(t, dir, "kernel-A", true, true, nil, 1<<30)
	group := openTestJournalGroup(t, node, Config{ID: 1, GroupID: 11, Dir: filepath.Join(dir, "group"), Peers: []uint64{1},
		Machine: &testMachine{}, TickInterval: -1, DeferJournalCommit: true, ProcessDurability: true, SnapshotBytes: 1 << 30})
	require.NoError(t, group.Campaign(t.Context()))
	require.NoError(t, waitTestLocalWrites(t.Context(), group))
	return &lever7Fixture{t: t, dir: dir, node: node, group: group}
}

func (f *lever7Fixture) propose(ctx context.Context, i int) {
	f.t.Helper()
	body := fmt.Appendf(nil, "entry-%03d", i)
	reply, err := f.group.Propose(ctx, body)
	require.NoError(f.t, err)
	require.Equal(f.t, append([]byte("applied "), body...), reply)
}

// reopen opens a copied image the way production does: the sole voter runs
// its own election clock and leads inside the open.
func (f *lever7Fixture) reopen(image, boot string) *Group {
	f.t.Helper()
	node := openPrototypeProcessNode(f.t, image, boot, false, true, nil)
	return openTestJournalGroup(f.t, node, Config{ID: 1, GroupID: 11, Dir: filepath.Join(image, "group"),
		Machine: &testMachine{}, TickInterval: 10 * time.Millisecond, DeferJournalCommit: true, ProcessDurability: true, SnapshotBytes: 1 << 30})
}

// durableHard opens image without an election clock and returns the hard
// state its journal holds, before any replay or new term can change it.
func (f *lever7Fixture) durableHard(image string) *pb.HardState {
	f.t.Helper()
	node := openPrototypeProcessNode(f.t, image, "kernel-A", false, true, nil)
	group := openTestJournalGroup(f.t, node, Config{ID: 1, GroupID: 11, Dir: filepath.Join(image, "group"),
		Machine: &testMachine{}, TickInterval: -1, DeferJournalCommit: true, ProcessDurability: true, SnapshotBytes: 1 << 30})
	hard, _, err := group.store.InitialState()
	require.NoError(f.t, err)
	require.NoError(f.t, group.Close())
	require.NoError(f.t, node.close())
	return hard
}

// requireRecovered asserts that the reopened group applied exactly the
// pre-crash machine: every confirmed entry once, nothing else.
func (f *lever7Fixture) requireRecovered(restored *Group, applied uint64, want []string) {
	f.t.Helper()
	// The open leads in a new term, whose empty entry follows the old log.
	require.Eventually(f.t, func() bool { return restored.Status().Applied >= applied+1 }, 5*time.Second, time.Millisecond,
		"the open must apply everything the crashed node applied")
	require.Equal(f.t, applied+1, restored.Status().Applied, "the pre-crash log plus the new term's entry")
	require.Equal(f.t, want, machineEntries(f.t, restored), "each confirmed entry is applied exactly once")
}

// T-7a: N sequential proposals write about N frames, not 2N.
func TestLever7ProcessSoleVoterWritesOneFramePerProposal(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	f := openLever7(t)
	const n = 64
	before := f.node.writer.stats.snapshot()
	for i := range n {
		f.propose(ctx, i)
	}
	require.NoError(t, waitTestLocalWrites(ctx, f.group))
	after := f.node.writer.stats.snapshot()
	frames, entries := after.Frames-before.Frames, after.Entries-before.Entries
	require.EqualValues(t, n, entries)
	t.Logf("frames=%d entries=%d", frames, entries)
	require.LessOrEqual(t, frames*10, entries*11, "a commit floor rides the next entry frame (frames per entry <= 1.1)")
}

// T-7b: a crash image after each proposal holds the entry but not its
// commit-only frame (the commit floor waits for the next entry frame), and
// reopened with the production clock it applies exactly what the crashed node
// applied.
func TestLever7CrashImageAfterEachProposalRecoversApplied(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	f := openLever7(t)
	for i := range 6 {
		f.propose(ctx, i)
		applied, want := f.group.Status().Applied, machineEntries(t, f.group)
		require.Equal(t, applied-1, f.durableHard(copyPrototypeImage(t, f.dir)).GetCommit(),
			"no commit-only frame: the image's commit floor is the previous entry's")
		image := copyPrototypeImage(t, f.dir)
		restored := f.reopen(image, "kernel-A")
		f.requireRecovered(restored, applied, want)
		require.NoError(t, restored.Close())
	}
}

// T-7c: a checkpoint taken over deferred commits journals the commit before
// the Snap record, and the image replays to the same machine.
func TestLever7CheckpointAfterDeferredCommitsReplays(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	f := openLever7(t)
	for i := range 8 {
		f.propose(ctx, i)
	}
	require.NoError(t, f.group.Snapshot(ctx))
	for i := 8; i < 12; i++ {
		f.propose(ctx, i)
	}
	require.NoError(t, waitTestLocalWrites(ctx, f.group))
	applied, want := f.group.Status().Applied, machineEntries(t, f.group)
	restored := f.reopen(copyPrototypeImage(t, f.dir), "kernel-A")
	f.requireRecovered(restored, applied, want)
}

// T-7d: after the durability latch, a host reset keeps every confirmed entry.
func TestLever7LatchThenHostResetKeepsConfirmed(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	f := openLever7(t)
	for i := range 8 {
		f.propose(ctx, i)
	}
	require.NoError(t, f.group.Snapshot(ctx))
	for i := 8; i < 12; i++ {
		f.propose(ctx, i)
	}
	require.NoError(t, f.node.writer.requireFullDurability())
	applied, want := f.group.Status().Applied, machineEntries(t, f.group)
	restored := f.reopen(copyPrototypeImage(t, f.dir), "kernel-B")
	f.requireRecovered(restored, applied, want)
}

// T-7e: publishing a checkpoint over deferred commits adds no sync.
func TestLever7CheckpointOverDeferredCommitAddsNoSync(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	f := openLever7(t)
	for i := range 8 {
		f.propose(ctx, i)
	}
	require.NoError(t, waitTestLocalWrites(ctx, f.group))
	f.group.mu.Lock()
	pending := f.group.store.pendingCommit
	f.group.mu.Unlock()
	require.NotZero(t, pending, "the proof needs a deferred commit at checkpoint time")
	before := f.node.writer.stats.snapshot().Syncs
	require.NoError(t, f.group.Snapshot(ctx))
	require.NoError(t, waitTestLocalWrites(ctx, f.group))
	require.Equal(t, before, f.node.writer.stats.snapshot().Syncs, "a checkpoint with no pinned bodies needs no certify")
}

// BenchmarkProposeProcessSoleVoter1KiB is lever 7's A/B: sequential 1 KiB
// proposals on a rooted process-mode sole voter, reporting frames per entry.
func BenchmarkProposeProcessSoleVoter1KiB(b *testing.B) {
	dir := b.TempDir()
	node, err := openSegmentedGroupNode(dir, true, false, 64<<20, 1<<30, nil, journalSegmentHooks{processRoots: true, processBootID: "bench"})
	if err != nil {
		b.Fatal(err)
	}
	node.writer.durability = &journalDurability{}
	defer func() { _ = node.close() }()
	group, err := node.openGroup(Config{
		ID: 1, GroupID: 11, Dir: filepath.Join(dir, "group"), Peers: []uint64{1}, Machine: proposeBenchMachine{},
		TickInterval: -1, SnapshotEntries: 1 << 40, SnapshotBytes: 1 << 40, DeferJournalCommit: true, ProcessDurability: true,
	})
	if err != nil {
		b.Fatal(err)
	}
	defer func() { _ = group.Close() }()
	if err := group.Campaign(b.Context()); err != nil {
		b.Fatal(err)
	}
	if err := waitTestLocalWrites(b.Context(), group); err != nil {
		b.Fatal(err)
	}
	data := make([]byte, 1024)
	b.SetBytes(int64(len(data)))
	b.ReportAllocs()
	before := node.writer.stats.snapshot()
	for b.Loop() {
		if _, err := group.Propose(b.Context(), data); err != nil {
			b.Fatal(err)
		}
	}
	after := node.writer.stats.snapshot()
	b.ReportMetric(float64(after.Frames-before.Frames)/float64(max(1, after.Entries-before.Entries)), "frames/entry")
}
