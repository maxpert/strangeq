package clusterraft

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// writeBudget is a ceiling on what the node journal writer may do for one
// workload. A change that makes any number larger fails here and has to say why.
type writeBudget struct {
	frames, syncs, records, entries uint64
	// Bytes the workload may add beyond its payload: per message and per
	// proposal (record, frame and Raft entry framing).
	bytesPerMessage, bytesPerProposal uint64
}

// writeBudgets are the measured numbers for each workload plus 10% (rounded
// down). The workloads are deterministic, so the measured numbers repeat
// exactly. The ready-groups frames and syncs are the structural ceiling the
// test's held syncs impose: four frames, not a measurement. Each proposal
// costs two records: its append, then the commit index that follows once the
// append is durable. For bytes-per-publish, bytesPerMessage is the length
// prefix this test puts before each body.
var writeBudgets = map[string]writeBudget{
	"concurrent proposers": {frames: 3, syncs: 3, records: 3, entries: 18},
	"ready groups":         {frames: 4, syncs: 4, records: 143, entries: 71},
	"bytes per publish":    {frames: 35, syncs: 35, records: 35, entries: 17, bytesPerMessage: 4, bytesPerProposal: 222},
}

type budgetFixture struct {
	node    *journalGroupNode
	gate    *journalGroupSyncGate
	ctx     context.Context
	dir     string
	unblock func() // ungates every sync for good; safe to call more than once
}

func newBudgetFixture(t *testing.T) *budgetFixture {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	t.Cleanup(cancel)
	f := &budgetFixture{ctx: ctx, dir: t.TempDir(), gate: &journalGroupSyncGate{started: make(chan struct{}, 16), release: make(chan struct{}, 16)}}
	f.unblock = sync.OnceFunc(func() {
		f.gate.enabled.Store(false)
		close(f.gate.release)
	})
	f.node = openTestJournalGroupNode(t, f.dir, func(file *os.File) journalFile {
		f.gate.File = file
		return f.gate
	})
	return f
}

func (f *budgetFixture) openGroup(t *testing.T, id uint64) *Group {
	t.Helper()
	group := openTestJournalGroup(t, f.node, Config{
		ID: 1, GroupID: id, Dir: filepath.Join(f.dir, fmt.Sprintf("group-%d", id)),
		Peers: []uint64{1}, Machine: &testMachine{}, TickInterval: -1, SnapshotEntries: 1 << 40, SnapshotBytes: 1 << 40,
	})
	require.NoError(t, group.Campaign(f.ctx))
	require.NoError(t, waitTestLocalWrites(f.ctx, group))
	return group
}

// holdFirstSync proposes on blocker and returns once its frame is written and
// its sync is held. Syncs stay gated until release.
func (f *budgetFixture) holdFirstSync(t *testing.T, blocker *Group) <-chan response {
	t.Helper()
	f.gate.enabled.Store(true)
	// A test that fails with a sync held lets it go before its groups close.
	t.Cleanup(f.unblock)
	reply := proposeJournalGroup(f.ctx, blocker, "blocker")
	waitJournalGroupFence(t, f.ctx, f.gate, reply)
	return reply
}

// release ungates every later sync and lets the held one return.
func (f *budgetFixture) release() {
	f.gate.enabled.Store(false)
	f.gate.release <- struct{}{}
}

func (f *budgetFixture) delta(before JournalWriteStats) JournalWriteStats {
	after := f.node.writer.stats.snapshot()
	return JournalWriteStats{
		Frames: after.Frames - before.Frames, Syncs: after.Syncs - before.Syncs, Records: after.Records - before.Records,
		Entries: after.Entries - before.Entries, Bytes: after.Bytes - before.Bytes,
	}
}

// widestFrame is the most distinct groups of want any one frame in the
// journal holds a record of.
func (f *budgetFixture) widestFrame(t *testing.T, want map[uint64]bool) int {
	t.Helper()
	info, err := f.node.reader.(*os.File).Stat()
	require.NoError(t, err)
	widest := 0
	_, err = scanJournal(f.node.reader, info.Size(), -1, 1, func(batch []journalRecord) error {
		groups := make(map[uint64]bool)
		for _, record := range batch {
			if want[record.group] {
				groups[record.group] = true
			}
		}
		widest = max(widest, len(groups))
		return nil
	})
	require.NoError(t, err)
	return widest
}

// passHeldSync lets the held sync return with the gate still armed, and waits
// until the writer holds the next one, so that sync's frame is written.
func (f *budgetFixture) passHeldSync(t *testing.T) {
	t.Helper()
	f.gate.release <- struct{}{}
	select {
	case <-f.gate.started:
	case <-f.ctx.Done():
		t.Fatal("the writer never reached its next sync")
	}
}

// waitQueued waits until every one of want records since before is written
// or queued behind the held sync, so the next frame takes all that remain.
func (f *budgetFixture) waitQueued(t *testing.T, before *JournalWriteStats, want uint64) {
	t.Helper()
	require.Eventually(t, func() bool {
		w := f.node.writer
		w.mu.Lock()
		defer w.mu.Unlock()
		return f.delta(*before).Records+uint64(len(w.queue)) >= want
	}, 10*time.Second, time.Millisecond, "records never queued behind the held sync")
}

func requireWithinBudget(t *testing.T, name string, got JournalWriteStats) {
	t.Helper()
	b := writeBudgets[name]
	t.Logf("%s: frames=%d syncs=%d records=%d entries=%d bytes=%d", name, got.Frames, got.Syncs, got.Records, got.Entries, got.Bytes)
	require.LessOrEqual(t, got.Frames, b.frames, "frames")
	require.LessOrEqual(t, got.Syncs, b.syncs, "syncs")
	require.LessOrEqual(t, got.Records, b.records, "records")
	require.LessOrEqual(t, got.Entries, b.entries, "entries")
}

// While one sync is held, concurrent proposals to the same group wait in the
// Raft log and must go out as one frame and one sync, not one each.
func TestJournalWriteBudgetConcurrentProposersShareFrames(t *testing.T) {
	const proposers, commandsPerProposal = 16, 64
	f := newBudgetFixture(t)
	group := f.openGroup(t, 1)
	defer f.unblock()
	before := f.node.writer.stats.snapshot()

	blocker := f.holdFirstSync(t, group)
	payload := make([]byte, commandsPerProposal*16)
	replies := make([]<-chan response, proposers)
	for i := range replies {
		replies[i] = proposeJournalGroup(f.ctx, group, string(payload))
	}
	require.Eventually(t, func() bool {
		group.mu.Lock()
		defer group.mu.Unlock()
		return group.bufferedOps >= proposers
	}, 5*time.Second, time.Millisecond, "every proposer must be waiting behind the held sync")
	f.release()
	for _, reply := range append(replies, blocker) {
		select {
		case result := <-reply:
			require.NoError(t, result.err)
		case <-f.ctx.Done():
			t.Fatal("proposal did not complete")
		}
	}
	require.NoError(t, waitTestLocalWrites(f.ctx, group))
	got := f.delta(before)
	require.GreaterOrEqual(t, got.Entries, uint64(proposers+1), "every proposal reaches the journal")
	requireWithinBudget(t, "concurrent proposers", got)
}

// Groups with a ready append while one sync is held share the next frame.
// The writer is held at every sync until what can still come has queued, so
// the frames are fixed by the held syncs, not by timing: the blocker's
// append; the 64 appends, which take the blocker's commit index if it
// queued in time; then the commit indexes, which reach the writer only once
// the shared frame is durable: the first to arrive goes out alone or with
// whatever came with it, and the rest queue behind its held sync.
func TestJournalWriteBudgetReadyGroupsShareOneFrame(t *testing.T) {
	const groups = 64
	const records = 2 * (groups + 1) // every proposal's append and commit index
	f := newBudgetFixture(t)
	defer f.unblock()
	blocker := f.openGroup(t, 1000)
	members := make([]*Group, groups)
	memberIDs := make(map[uint64]bool, groups)
	for i := range members {
		members[i] = f.openGroup(t, uint64(i+1))
		memberIDs[uint64(i+1)] = true
	}
	before := f.node.writer.stats.snapshot()

	held := f.holdFirstSync(t, blocker)
	replies := make([]<-chan response, groups)
	for i, group := range members {
		replies[i] = proposeJournalGroup(f.ctx, group, "one proposal")
	}
	require.Eventually(t, func() bool {
		f.node.writer.mu.Lock()
		defer f.node.writer.mu.Unlock()
		return len(f.node.writer.queue) >= groups
	}, 5*time.Second, time.Millisecond, "every group must queue its append behind the held sync")
	// The shared frame is held at its sync; only the blocker's commit index can
	// queue behind it, since the members' wait for that sync.
	f.passHeldSync(t)
	f.waitQueued(t, &before, groups+2)
	// The first commit index after the shared sync goes out and is held; every
	// other one queues behind it.
	f.passHeldSync(t)
	f.waitQueued(t, &before, records)
	f.release()
	for _, reply := range append(replies, held) {
		select {
		case result := <-reply:
			require.NoError(t, result.err)
		case <-f.ctx.Done():
			t.Fatal("proposal did not complete")
		}
	}
	for _, group := range members {
		require.NoError(t, waitTestLocalWrites(f.ctx, group))
	}
	got := f.delta(before)
	require.Equal(t, groups, f.widestFrame(t, memberIDs), "the groups queued behind the held sync share one frame")
	require.Equal(t, uint64(records), got.Records, "every proposal's append and commit index")
	requireWithinBudget(t, "ready groups", got)
}

// A 64-message batch costs its payload plus framing that does not grow with
// the number of messages beyond the budgeted per-message overhead.
func TestJournalWriteBudgetBytesPerPublish(t *testing.T) {
	const messages, batch, bodyBytes, lengthPrefix = 1024, 64, 1024, 4
	f := newBudgetFixture(t)
	group := f.openGroup(t, 1)
	before := f.node.writer.stats.snapshot()

	frame := make([]byte, 0, batch*(lengthPrefix+bodyBytes))
	for range batch {
		frame = append(frame, 0, 0, 4, 0)
		frame = append(frame, make([]byte, bodyBytes)...)
	}
	for range messages / batch {
		_, err := group.Propose(f.ctx, frame)
		require.NoError(t, err)
	}
	require.NoError(t, waitTestLocalWrites(f.ctx, group))
	got := f.delta(before)
	b := writeBudgets["bytes per publish"]
	proposals := uint64((messages + batch - 1) / batch)
	ceiling := messages*(bodyBytes+b.bytesPerMessage) + proposals*b.bytesPerProposal
	t.Logf("bytes per publish: bytes=%d ceiling=%d per proposal overhead=%d", got.Bytes, ceiling, (got.Bytes-uint64(messages*(bodyBytes+lengthPrefix)))/proposals)
	requireWithinBudget(t, "bytes per publish", got)
	require.LessOrEqual(t, got.Bytes, ceiling, "bytes written for %d publishes", messages)
}

// openGroupWith is openGroup with a different pending-proposal limit.
func (f *budgetFixture) openGroupWith(t *testing.T, id uint64, maxPending int) *Group {
	t.Helper()
	group := openTestJournalGroup(t, f.node, Config{
		ID: 1, GroupID: id, Dir: filepath.Join(f.dir, fmt.Sprintf("group-%d", id)),
		Peers: []uint64{1}, Machine: &testMachine{}, TickInterval: -1, SnapshotEntries: 1 << 40, SnapshotBytes: 1 << 40,
		MaxPending: maxPending,
	})
	require.NoError(t, group.Campaign(f.ctx))
	require.NoError(t, waitTestLocalWrites(f.ctx, group))
	return group
}

// A group buffers up to its pending limit, not a fixed 64, behind a stalled
// write. The extra proposals must not be refused with ErrBusy.
func TestJournalGroupBuffersPastSixtyFourBehindHeldSync(t *testing.T) {
	const proposers = 65
	f := newBudgetFixture(t)
	group := f.openGroup(t, 1)
	defer f.unblock()

	blocker := f.holdFirstSync(t, group)
	replies := make([]<-chan response, proposers)
	for i := range replies {
		replies[i] = proposeJournalGroup(f.ctx, group, "buffered")
	}
	require.Eventually(t, func() bool {
		group.mu.Lock()
		defer group.mu.Unlock()
		return group.bufferedOps >= proposers
	}, 5*time.Second, time.Millisecond, "all %d proposals must be buffered behind the held sync", proposers)
	f.release()
	for _, reply := range append(replies, blocker) {
		select {
		case result := <-reply:
			require.NoError(t, result.err)
		case <-f.ctx.Done():
			t.Fatal("proposal did not complete")
		}
	}
}

// The buffer holds as many proposals as the group's pending limit allows
// (the held blocker counts as one) and refuses the next.
func TestJournalGroupBufferedOpsFollowMaxPending(t *testing.T) {
	const maxPending, proposers = 80, 79
	f := newBudgetFixture(t)
	group := f.openGroupWith(t, 1, maxPending)
	defer f.unblock()

	blocker := f.holdFirstSync(t, group)
	replies := make([]<-chan response, proposers)
	for i := range replies {
		replies[i] = proposeJournalGroup(f.ctx, group, "buffered")
	}
	require.Eventually(t, func() bool {
		group.mu.Lock()
		defer group.mu.Unlock()
		return group.bufferedOps >= proposers
	}, 5*time.Second, time.Millisecond, "the buffer must fill to the pending limit")
	_, err := group.Propose(f.ctx, []byte("over"))
	require.ErrorIs(t, err, ErrBusy, "one past the pending limit")
	f.release()
	for _, reply := range append(replies, blocker) {
		select {
		case result := <-reply:
			require.NoError(t, result.err)
		case <-f.ctx.Done():
			t.Fatal("proposal did not complete")
		}
	}
}
