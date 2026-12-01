package clusterraft

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	pb "go.etcd.io/raft/v3/raftpb"
)

// earlyApplyOpen builds a one-voter strict journal group whose every fsync can
// be held with the returned gate. The group directory is dir/group-11.
func earlyApplyOpen(t *testing.T, mutate func(*Config)) (*Group, *journalCommitFenceFile, *journalGroupSyncGate, string) {
	t.Helper()
	dir := t.TempDir()
	gate := &journalGroupSyncGate{started: make(chan struct{}, 4), release: make(chan struct{}, 8)}
	file := &journalCommitFenceFile{gate: gate}
	node := openTestJournalGroupNode(t, dir, func(underlying *os.File) journalFile {
		file.File, gate.File = underlying, underlying
		return file
	})
	config := Config{
		ID: 1, GroupID: 11, Dir: filepath.Join(dir, "group-11"),
		Peers: []uint64{1}, Machine: &testMachine{}, TickInterval: -1, DeferJournalCommit: true,
	}
	if mutate != nil {
		mutate(&config)
	}
	return openTestJournalGroup(t, node, config), file, gate, dir
}

// earlyApplyFree unblocks any held fence so Group.Close can finish. Call it
// with defer from the test body, which runs before the registered cleanups.
func earlyApplyFree(gate *journalGroupSyncGate) {
	gate.enabled.Store(false)
	close(gate.release)
}

func earlyApplyWaitBuffered(t *testing.T, group *Group, ops int) {
	t.Helper()
	require.Eventually(t, func() bool {
		group.mu.Lock()
		defer group.mu.Unlock()
		return group.bufferedOps == ops
	}, 2*time.Second, time.Millisecond, "the proposal was not buffered behind the in-flight append")
}

func earlyApplyAwaitFence(t *testing.T, ctx context.Context, gate *journalGroupSyncGate, what string) {
	t.Helper()
	select {
	case <-gate.started:
	case <-ctx.Done():
		t.Fatalf("%s did not reach its journal fence", what)
	}
}

func earlyApplyReply(ch <-chan response, within time.Duration) (response, bool) {
	select {
	case got := <-ch:
		return got, true
	case <-time.After(within):
		return response{}, false
	}
}

func earlyApplyRequireNoReply(t *testing.T, ch <-chan response, what string) {
	t.Helper()
	select {
	case got := <-ch:
		t.Fatalf("%s completed while its append was held: %+v", what, got)
	default:
	}
}

// earlyApplyHeldChain proposes "a", then "b" behind a held first append, then
// lets the first append finish so the second one carries a's commit. It
// returns with that second append held and both reply channels open.
func earlyApplyHeldChain(t *testing.T, ctx context.Context, group *Group, gate *journalGroupSyncGate) (a, b <-chan response) {
	t.Helper()
	gate.enabled.Store(true)
	a = proposeJournalGroup(ctx, group, "a")
	earlyApplyAwaitFence(t, ctx, gate, "the first append")
	b = proposeJournalGroup(ctx, group, "b")
	earlyApplyWaitBuffered(t, group, 1)
	gate.release <- struct{}{}
	earlyApplyAwaitFence(t, ctx, gate, "the second append")
	return a, b
}

func TestEarlyApplyRepliesBeforeTheNextAppendPersists(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	group, file, gate, _ := earlyApplyOpen(t, nil)
	defer earlyApplyFree(gate)
	require.NoError(t, group.Campaign(ctx))
	require.NoError(t, waitTestLocalWrites(ctx, group))

	a, b := earlyApplyHeldChain(t, ctx, group, gate)
	got, ok := earlyApplyReply(a, time.Second)
	require.True(t, ok, "a's reply waited for the next append to persist")
	require.NoError(t, got.err)
	require.Equal(t, []byte("applied a"), got.body)
	earlyApplyRequireNoReply(t, b, "b")
	aIndex := group.Status().Applied

	image := openJournalCommitCrashImage(t, group, file)
	require.Less(t, image.Status().Commit, aIndex, "the commit record must still lag the reply")
	last, err := image.store.LastIndex()
	require.NoError(t, err)
	require.GreaterOrEqual(t, last, aIndex, "the confirmed entry must be on disk")
	queried := false
	_, err = image.Read(ctx, func(Machine) ([]byte, error) { queried = true; return nil, nil })
	require.ErrorIs(t, err, ErrNotLeader)
	require.False(t, queried)
	require.NoError(t, image.Campaign(ctx))
	snapshot, err := image.MachineSnapshot(ctx)
	require.NoError(t, err)
	require.JSONEq(t, `["a"]`, string(snapshot))

	gate.enabled.Store(false)
	gate.release <- struct{}{}
	got, ok = earlyApplyReply(b, 2*time.Second)
	require.True(t, ok, "b never completed")
	require.NoError(t, got.err)
	require.Equal(t, []byte("applied b"), got.body)
}

type earlyApplyHold struct {
	entered, release chan struct{}
	once             sync.Once
}

func (h *earlyApplyHold) free() { h.once.Do(func() { close(h.release) }) }

// earlyApplyDisk holds the next kernel write of a segmented journal.
type earlyApplyDisk struct {
	hold atomic.Pointer[earlyApplyHold]
}

func (d *earlyApplyDisk) arm() *earlyApplyHold {
	h := &earlyApplyHold{entered: make(chan struct{}), release: make(chan struct{})}
	d.hold.Store(h)
	return h
}

func (d *earlyApplyDisk) writeAt(file *os.File, data []byte, at int64) (int, error) {
	if h := d.hold.Swap(nil); h != nil {
		close(h.entered)
		<-h.release
	}
	return file.WriteAt(data, at)
}

func earlyApplyCopyKernelImage(t *testing.T, dir string) string {
	t.Helper()
	image := t.TempDir()
	files, err := os.ReadDir(dir)
	require.NoError(t, err)
	for _, file := range files {
		if file.IsDir() || file.Name() == journalSegmentLockName {
			continue
		}
		data, err := os.ReadFile(filepath.Join(dir, file.Name()))
		require.NoError(t, err)
		require.NoError(t, os.WriteFile(filepath.Join(image, file.Name()), data, 0600))
	}
	return image
}

func TestEarlyApplyProcessRepliesBeforeTheNextKernelWrite(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	dir := t.TempDir()
	disk := &earlyApplyDisk{}
	node, err := openSegmentedGroupNode(dir, true, false, journalServingExtentBytes, journalGroupMaxFileBytes, nil, journalSegmentHooks{writeAt: disk.writeAt})
	require.NoError(t, err)
	node.writer.durability = &journalDurability{}
	t.Cleanup(func() { _ = node.close() })
	group := openTestJournalGroup(t, node, Config{
		ID: 1, GroupID: 11, Dir: filepath.Join(dir, "group"), Peers: []uint64{1},
		Machine: &testMachine{}, TickInterval: -1, DeferJournalCommit: true, ProcessDurability: true,
	})
	require.NoError(t, group.Campaign(ctx))
	require.NoError(t, waitTestLocalWrites(ctx, group))

	first := disk.arm()
	defer first.free()
	a := proposeJournalGroup(ctx, group, "a")
	select {
	case <-first.entered:
	case <-ctx.Done():
		t.Fatal("the first kernel write was not reached")
	}
	b := proposeJournalGroup(ctx, group, "b")
	earlyApplyWaitBuffered(t, group, 1)
	second := disk.arm()
	defer second.free()
	first.free()
	select {
	case <-second.entered:
	case <-ctx.Done():
		t.Fatal("the second kernel write was not reached")
	}

	got, ok := earlyApplyReply(a, time.Second)
	require.True(t, ok, "a's reply waited for the next kernel write")
	require.NoError(t, got.err)
	require.Equal(t, []byte("applied a"), got.body)
	earlyApplyRequireNoReply(t, b, "b")
	aIndex := group.Status().Applied

	imageDir := earlyApplyCopyKernelImage(t, dir)
	recoveredStore, err := openSegmentedGroupNode(imageDir, false, false, journalServingExtentBytes, journalGroupMaxFileBytes, nil, journalSegmentHooks{})
	require.NoError(t, err)
	recoveredStore.writer.durability = &journalDurability{}
	recovered := &NodeJournal{store: recoveredStore}
	t.Cleanup(func() { _ = recovered.Close() })
	restored, err := recovered.OpenGroup(Config{
		ID: 1, GroupID: 11, Dir: imageDir, Machine: &testMachine{}, TickInterval: -1,
		DeferJournalCommit: true, ProcessDurability: true,
	})
	require.NoError(t, err)
	t.Cleanup(func() { _ = restored.Close() })
	require.Less(t, restored.Status().Commit, aIndex, "the commit frame must still lag the reply")
	require.NoError(t, restored.Campaign(ctx))
	snapshot, err := restored.MachineSnapshot(ctx)
	require.NoError(t, err)
	require.JSONEq(t, `["a"]`, string(snapshot), "a must be applied exactly once and b must be absent")

	second.free()
	got, ok = earlyApplyReply(b, 2*time.Second)
	require.True(t, ok, "b never completed")
	require.NoError(t, got.err)
}

type earlyApplySlowMachine struct {
	testMachine
	started chan struct{}
	unblock chan struct{}
}

func (m *earlyApplySlowMachine) Apply(entry []byte) []byte {
	if string(entry) == "slow" {
		close(m.started)
		<-m.unblock
	}
	return m.testMachine.Apply(entry)
}

func TestEarlyApplyOverlapsTheNextLocalAppend(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	machine := &earlyApplySlowMachine{started: make(chan struct{}), unblock: make(chan struct{})}
	group, file, gate, _ := earlyApplyOpen(t, func(config *Config) {
		config.Machine = machine
	})
	defer earlyApplyFree(gate)
	release := sync.OnceFunc(func() { close(machine.unblock) })
	defer release()
	require.NoError(t, group.Campaign(ctx))
	require.NoError(t, waitTestLocalWrites(ctx, group))

	gate.enabled.Store(true)
	first := proposeJournalGroup(ctx, group, "slow")
	earlyApplyAwaitFence(t, ctx, gate, "the first append")
	second := proposeJournalGroup(ctx, group, "next")
	earlyApplyWaitBuffered(t, group, 1)
	gate.release <- struct{}{}

	select {
	case <-machine.started:
	case <-ctx.Done():
		t.Fatal("the first entry did not enter Apply")
	}
	earlyApplyAwaitFence(t, ctx, gate, "the second append while the first apply is held")
	earlyApplyRequireNoReply(t, first, "the blocked apply")
	earlyApplyRequireNoReply(t, second, "the second append")

	release()
	got, ok := earlyApplyReply(first, time.Second)
	require.True(t, ok)
	require.NoError(t, got.err)
	require.Equal(t, []byte("applied slow"), got.body)
	earlyApplyRequireNoReply(t, second, "the second append")

	image := openJournalCommitCrashImage(t, group, file)
	require.NoError(t, image.Campaign(ctx))
	snapshot, err := image.MachineSnapshot(ctx)
	require.NoError(t, err)
	require.JSONEq(t, `["slow"]`, string(snapshot))

	gate.enabled.Store(false)
	gate.release <- struct{}{}
	got, ok = earlyApplyReply(second, time.Second)
	require.True(t, ok)
	require.NoError(t, got.err)
	require.Equal(t, []byte("applied next"), got.body)
}

type earlyApplyFailingMachine struct{ earlyApplySlowMachine }

func (m *earlyApplyFailingMachine) ApplyCommitted(entry []byte, _ bool) ([]byte, error) {
	if string(entry) != "slow" {
		return m.Apply(entry), nil
	}
	close(m.started)
	<-m.unblock
	return nil, errors.New("injected apply failure")
}

func TestEarlyApplyParallelAppendDoesNotPersistFailedCommit(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	machine := &earlyApplyFailingMachine{earlyApplySlowMachine{
		started: make(chan struct{}), unblock: make(chan struct{}),
	}}
	group, file, gate, _ := earlyApplyOpen(t, func(config *Config) {
		config.Machine = machine
	})
	defer earlyApplyFree(gate)
	release := sync.OnceFunc(func() { close(machine.unblock) })
	defer release()
	require.NoError(t, group.Campaign(ctx))
	require.NoError(t, waitTestLocalWrites(ctx, group))
	appliedBefore := group.Status().Applied
	syncsBefore := file.syncs.Load()

	gate.enabled.Store(true)
	first := proposeJournalGroup(ctx, group, "slow")
	earlyApplyAwaitFence(t, ctx, gate, "the first append")
	second := proposeJournalGroup(ctx, group, "next")
	earlyApplyWaitBuffered(t, group, 1)
	gate.release <- struct{}{}
	earlyApplyAwaitFence(t, ctx, gate, "the successor append")
	gate.release <- struct{}{}
	require.Eventually(t, func() bool { return file.syncs.Load() == syncsBefore+2 }, time.Second, time.Millisecond)
	earlyApplyRequireNoReply(t, first, "the blocked apply")
	earlyApplyRequireNoReply(t, second, "the successor while apply is held")

	image := openJournalCommitCrashImage(t, group, file)
	require.Equal(t, appliedBefore, image.Status().Commit, "the successor must not persist the failed entry as committed")
	last, err := image.store.LastIndex()
	require.NoError(t, err)
	require.Equal(t, appliedBefore+2, last, "both entries are physically durable")

	release()
	for _, pending := range []<-chan response{first, second} {
		got, ok := earlyApplyReply(pending, time.Second)
		require.True(t, ok)
		require.ErrorIs(t, got.err, ErrLeadershipLost)
	}
	require.ErrorContains(t, group.Close(), "injected apply failure")
}

func TestEarlyApplyOverlapsTheIdleWriter(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	dir := t.TempDir()
	gate := &journalGroupSyncGate{started: make(chan struct{}, 4), release: make(chan struct{}, 8)}
	file := &journalCommitFenceFile{gate: gate}
	node := openTestJournalGroupNode(t, dir, func(underlying *os.File) journalFile {
		file.File, gate.File = underlying, underlying
		return file
	})
	machine := &earlyApplySlowMachine{started: make(chan struct{}), unblock: make(chan struct{})}
	sent := make(chan *pb.Message, 16)
	group := openTestJournalGroup(t, node, Config{
		ID: 2, GroupID: 11, Dir: filepath.Join(dir, "group-11"),
		Peers: []uint64{1, 2, 3}, Machine: machine, TickInterval: -1, DeferJournalCommit: true,
		Send: func(message *pb.Message) error { sent <- message; return nil },
	})
	var unblock sync.Once
	release := func() { unblock.Do(func() { close(machine.unblock) }) }
	defer release()
	defer earlyApplyFree(gate)

	entry := func(index uint64, body string) *pb.Entry {
		return &pb.Entry{
			Type: pb.EntryNormal.Enum(), Term: new(uint64(2)), Index: new(index),
			Data: append(make([]byte, len(key{})), []byte(body)...),
		}
	}
	require.NoError(t, group.Step(ctx, &pb.Message{
		Type: pb.MsgApp.Enum(), From: new(uint64(1)), To: new(uint64(2)), Term: new(uint64(2)),
		Index: new(uint64(1)), LogTerm: new(uint64(1)), Commit: new(uint64(1)),
		Entries: []*pb.Entry{entry(2, "slow")},
	}))
	require.Equal(t, pb.MsgAppResp, awaitJournalCommitResponse(t, ctx, sent).GetType())
	require.NoError(t, waitTestLocalWrites(ctx, group))

	gate.enabled.Store(true)
	stepped := make(chan error, 1)
	go func() {
		stepped <- group.Step(ctx, &pb.Message{
			Type: pb.MsgApp.Enum(), From: new(uint64(1)), To: new(uint64(2)), Term: new(uint64(2)),
			Index: new(uint64(2)), LogTerm: new(uint64(2)), Commit: new(uint64(2)),
			Entries: []*pb.Entry{entry(3, "next")},
		})
	}()
	fence, applyStarted := (<-chan struct{})(gate.started), (<-chan struct{})(machine.started)
	deadline := time.After(2 * time.Second)
	for fence != nil || applyStarted != nil {
		select {
		case <-fence:
			fence = nil
		case <-applyStarted:
			applyStarted = nil
		case <-deadline:
			t.Fatalf("with the apply blocked: write at its fence=%v, apply started=%v; both must overlap", fence == nil, applyStarted == nil)
		}
	}
	select {
	case err := <-stepped:
		t.Fatalf("Step returned with the apply blocked: %v", err)
	default:
	}

	release()
	gate.enabled.Store(false)
	gate.release <- struct{}{}
	select {
	case err := <-stepped:
		require.NoError(t, err)
	case <-ctx.Done():
		t.Fatal("Step did not finish after the apply and the write were released")
	}
	require.NoError(t, waitTestLocalWrites(ctx, group))
	require.Equal(t, uint64(2), group.Status().Applied, "entry 3 stays unapplied until its commit arrives")
}

func TestEarlyApplyDefersConfigurationEntries(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	group, _, gate, _ := earlyApplyOpen(t, nil)
	defer earlyApplyFree(gate)
	require.NoError(t, group.Campaign(ctx))
	require.NoError(t, waitTestLocalWrites(ctx, group))

	group.mu.Lock()
	defer group.mu.Unlock()
	applied := group.applied
	machine := group.cfg.Machine.(*testMachine)
	before := len(machine.entries)
	apply := &pb.Message{Entries: []*pb.Entry{
		{Type: pb.EntryNormal.Enum(), Term: new(uint64(1)), Index: new(applied + 1), Data: append(make([]byte, len(key{})), "x"...)},
		{Type: pb.EntryConfChange.Enum(), Term: new(uint64(1)), Index: new(applied + 2)},
	}}
	job := &appendJob{apply: apply}
	require.NoError(t, group.applyAtTake(job))
	require.Same(t, apply, job.apply, "a Ready holding a configuration entry must keep its whole apply for finishReady")
	require.Equal(t, applied, group.applied)
	require.Len(t, machine.entries, before)
	require.Zero(t, group.store.pendingCommit)
}

func TestEarlyApplyCatalogWaitsForCommitRecord(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	group, _, gate, _ := earlyApplyOpen(t, func(c *Config) { c.DeferJournalCommit = false })
	defer earlyApplyFree(gate)
	require.NoError(t, group.Campaign(ctx))
	require.NoError(t, waitTestLocalWrites(ctx, group))

	a, b := earlyApplyHeldChain(t, ctx, group, gate)
	if got, ok := earlyApplyReply(a, 300*time.Millisecond); ok {
		t.Fatalf("a catalog group answered before its commit-carrying append persisted: %+v", got)
	}
	earlyApplyRequireNoReply(t, b, "b")
	gate.enabled.Store(false)
	gate.release <- struct{}{}
	got, ok := earlyApplyReply(a, 2*time.Second)
	require.True(t, ok, "a never completed")
	require.NoError(t, got.err)
	got, ok = earlyApplyReply(b, 2*time.Second)
	require.True(t, ok, "b never completed")
	require.NoError(t, got.err)
}

func TestEarlyApplyCheckpointAtBoundary(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	group, file, gate, _ := earlyApplyOpen(t, func(c *Config) { c.SnapshotEntries = 1 })
	defer earlyApplyFree(gate)
	require.NoError(t, group.Campaign(ctx))
	require.NoError(t, waitTestLocalWrites(ctx, group))
	base := group.Status().Applied

	// Raft hands out at most MaxSizePerMsg (1 MiB) of unapplied entries, so a
	// missing apply response stalls this run only above that budget.
	const writers, perWriter, bodyBytes = 4, 50, 8 << 10
	var mismatch atomic.Pointer[string]
	var samples, inFlight atomic.Int64
	stop := make(chan struct{})
	var sampler sync.WaitGroup
	sampler.Add(1)
	go func() {
		defer sampler.Done()
		for {
			select {
			case <-stop:
				return
			default:
			}
			group.mu.Lock()
			if group.terminal == nil {
				samples.Add(1)
				if group.appending != nil {
					inFlight.Add(1)
				}
				if raftApplied := group.node.BasicStatus().Applied; raftApplied != group.applied {
					text := fmt.Sprintf("raft applied %d != group applied %d (appending=%v)", raftApplied, group.applied, group.appending != nil)
					mismatch.CompareAndSwap(nil, &text)
				}
			}
			group.mu.Unlock()
			time.Sleep(50 * time.Microsecond)
		}
	}()
	var failures atomic.Int64
	var first atomic.Pointer[error]
	var wg sync.WaitGroup
	for w := range writers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := range perWriter {
				body := fmt.Sprintf("w%d-%03d-", w, i)
				body += strings.Repeat("x", bodyBytes-len(body))
				got, err := group.Propose(ctx, []byte(body))
				if err == nil && string(got) != "applied "+body {
					err = fmt.Errorf("reply %q does not match its proposal", got[:min(len(got), 24)])
				}
				if err != nil {
					failures.Add(1)
					first.CompareAndSwap(nil, &err)
				}
			}
		}()
	}
	wg.Wait()
	close(stop)
	sampler.Wait()
	if err := first.Load(); err != nil {
		t.Fatalf("%d of %d proposals failed, first: %v", failures.Load(), writers*perWriter, *err)
	}
	if text := mismatch.Load(); text != nil {
		t.Fatal(*text)
	}
	require.Positive(t, inFlight.Load(), "the sampler never observed an append in flight (%d samples)", samples.Load())
	require.NoError(t, waitTestLocalWrites(ctx, group))
	group.mu.Lock()
	require.NoError(t, group.terminal, "the group must never stop")
	require.Equal(t, base+writers*perWriter, group.applied)
	require.Equal(t, group.applied, group.node.BasicStatus().Applied)
	group.mu.Unlock()
	live, err := group.MachineSnapshot(ctx)
	require.NoError(t, err)

	image := openJournalCommitCrashImage(t, group, file)
	require.NoError(t, image.Campaign(ctx))
	recovered, err := image.MachineSnapshot(ctx)
	require.NoError(t, err)
	require.Equal(t, string(live), string(recovered), "a crash image must rebuild the live state")

	require.NoError(t, group.Snapshot(ctx))
	checkpointed := openJournalCommitCrashImage(t, group, file)
	first2, err := checkpointed.store.FirstIndex()
	require.NoError(t, err)
	require.Equal(t, checkpointed.Status().Commit+1, first2, "the replayed checkpoint must cover the trimmed prefix")
	again, err := checkpointed.MachineSnapshot(ctx)
	require.NoError(t, err)
	require.Equal(t, string(live), string(again))
}

// A confirmed entry whose append is abandoned at stop must still have its
// commit journaled by Close. The apply error on y stops the group inside the
// take that confirms x, so the job carrying that take is never persisted.
func TestEarlyApplyCloseJournalsTheConfirmedFloor(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	group, _, gate, dir := earlyApplyOpen(t, nil)
	defer earlyApplyFree(gate)
	require.NoError(t, group.Campaign(ctx))
	require.NoError(t, waitTestLocalWrites(ctx, group))
	base := group.Status().Applied

	gate.enabled.Store(true)
	h := proposeJournalGroup(ctx, group, "h")
	earlyApplyAwaitFence(t, ctx, gate, "h's append")
	x := proposeJournalGroup(ctx, group, "x")
	earlyApplyWaitBuffered(t, group, 1)
	// A command shorter than its key prefix cannot be applied.
	require.NoError(t, group.change(ctx, func() error { return group.node.Propose([]byte{1}) }))
	earlyApplyWaitBuffered(t, group, 2)
	gate.release <- struct{}{}
	earlyApplyAwaitFence(t, ctx, gate, "the append carrying x and y")
	got, ok := earlyApplyReply(h, time.Second)
	require.True(t, ok, "h's reply waited for the next append")
	require.NoError(t, got.err)
	z := proposeJournalGroup(ctx, group, "z")
	earlyApplyWaitBuffered(t, group, 1)

	gate.enabled.Store(false)
	gate.release <- struct{}{}
	got, ok = earlyApplyReply(x, 3*time.Second)
	require.True(t, ok, "x was never confirmed")
	require.NoError(t, got.err)
	require.Equal(t, []byte("applied x"), got.body)
	got, ok = earlyApplyReply(z, 3*time.Second)
	require.True(t, ok, "z was never released by the stop")
	require.ErrorIs(t, got.err, ErrLeadershipLost)

	require.ErrorContains(t, group.Close(), "invalid committed Raft command")
	require.NoError(t, group.store.node.close())
	node := openTestJournalGroupNode(t, dir, nil)
	reopened := openTestJournalGroup(t, node, Config{
		ID: 1, GroupID: 11, Dir: filepath.Join(dir, "group-11"),
		Machine: &testMachine{}, TickInterval: -1, DeferJournalCommit: true,
	})
	require.GreaterOrEqual(t, reopened.Status().Commit, base+2, "Close must journal the commit of the confirmed entry")
	last, err := reopened.store.LastIndex()
	require.NoError(t, err)
	require.Equal(t, base+3, last, "the abandoned append must not have been persisted")
	snapshot, err := reopened.MachineSnapshot(ctx)
	require.NoError(t, err)
	require.JSONEq(t, `["h", "x"]`, string(snapshot))
}

func BenchmarkProposeDeferredParallel(b *testing.B) {
	dir := b.TempDir()
	hooks := journalSegmentHooks{
		syncFile: func(*os.File) error { time.Sleep(250 * time.Microsecond); return nil },
		syncDir:  func(string) error { return nil },
	}
	node, err := openSegmentedGroupNode(dir, true, false, 64<<20, 1<<30, nil, hooks)
	if err != nil {
		b.Fatal(err)
	}
	defer func() { _ = node.close() }()
	group, err := node.openGroup(Config{
		ID: 1, GroupID: 11, Dir: filepath.Join(dir, "group"), Peers: []uint64{1}, Machine: proposeBenchMachine{},
		TickInterval: -1, SnapshotEntries: 1 << 40, SnapshotBytes: 1 << 40, DeferJournalCommit: true,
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
	// Admission refuses a proposal with ErrBusy while 64 are buffered behind an
	// append, so stay under that many workers whatever the core count.
	b.SetParallelism(max(1, 48/runtime.GOMAXPROCS(0)))
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			if _, err := group.Propose(b.Context(), data); err != nil {
				b.Error(err)
				return
			}
		}
	})
}
