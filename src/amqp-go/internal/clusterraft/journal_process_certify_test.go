package clusterraft

import (
	"bytes"
	"context"
	"os"
	"path/filepath"
	"slices"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/maxpert/amqp-go/internal/clusterqueue"
	"github.com/stretchr/testify/require"
)

// Tests of step 1 of the c2-plan ruling: a process checkpoint asks for a root
// and does not wait (C3), roots are spaced, and certification runs in two
// phases (C2a): a helper syncs the sealed closure, then the writer captures,
// syncs what is left and publishes.

// setCertifyVars changes the root schedule before any writer starts and
// restores it after the node has closed.
func setCertifyVars(t testing.TB, spacing time.Duration, spacingBytes int64, idle time.Duration) {
	t.Helper()
	oldSpacing, oldBytes, oldIdle := processRootSpacing, processRootSpacingBytes, processRootIdleBound
	processRootSpacing, processRootSpacingBytes, processRootIdleBound = spacing, spacingBytes, idle
	t.Cleanup(func() {
		processRootSpacing, processRootSpacingBytes, processRootIdleBound = oldSpacing, oldBytes, oldIdle
	})
}

// noRootSchedule leaves strict fences, pressure and close as the only roots.
func noRootSchedule(t testing.TB) { setCertifyVars(t, time.Hour, 1<<50, time.Hour) }

type syncEvent struct {
	dir  bool
	path string // base name
}

// syncRecorder is a powerLossDisk that also logs every sync in order, and
// can hold or fail one before it runs.
type syncRecorder struct {
	disk   *powerLossDisk
	mu     sync.Mutex
	events []syncEvent
	before atomic.Pointer[func(syncEvent) error]
}

func newSyncRecorder(dir string) (*syncRecorder, journalSegmentHooks) {
	r := &syncRecorder{disk: newPowerLossDisk(dir)}
	run := func(e syncEvent, sync func() error) error {
		if before := r.before.Load(); before != nil {
			if err := (*before)(e); err != nil {
				return err
			}
		}
		if err := sync(); err != nil {
			return err
		}
		r.mu.Lock()
		r.events = append(r.events, e)
		r.mu.Unlock()
		return nil
	}
	return r, journalSegmentHooks{
		syncFile: func(file *os.File) error {
			return run(syncEvent{path: filepath.Base(file.Name())}, func() error { return r.disk.syncFile(file) })
		},
		syncDir: func(path string) error {
			return run(syncEvent{dir: true, path: filepath.Base(path)}, func() error { return r.disk.syncDir(path) })
		},
	}
}

func (r *syncRecorder) setBefore(f func(syncEvent) error) { r.before.Store(&f) }

func (r *syncRecorder) reset() {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.events = nil
}

func (r *syncRecorder) log() []syncEvent {
	r.mu.Lock()
	defer r.mu.Unlock()
	return slices.Clone(r.events)
}

// files counts the file syncs of name.
func (r *syncRecorder) files(name string) int {
	n := 0
	for _, e := range r.log() {
		if !e.dir && e.path == name {
			n++
		}
	}
	return n
}

// demand raises process demand through everything written so far, as an
// un-waited checkpoint fence does.
func (p *pinnedSurvivors) demand() {
	p.storage.mu.RLock()
	end := p.storage.completedEnd
	p.storage.mu.RUnlock()
	p.node.writer.demandCertify(end)
}

// waitRootPast waits for a root with a later End than before.
func (p *pinnedSurvivors) waitRootPast(before processRecoveryRoot) processRecoveryRoot {
	p.t.Helper()
	var root processRecoveryRoot
	require.Eventually(p.t, func() bool {
		root = p.readRoot()
		return root.End > before.End
	}, 10*time.Second, time.Millisecond, "no root after End %d", before.End)
	return root
}

func (p *pinnedSurvivors) extentName(id uint64) string { return filepath.Base(p.storage.path(id)) }

func rootManifest(t *testing.T, root processRecoveryRoot) journalSegmentManifest {
	t.Helper()
	manifest, err := decodeJournalSegmentManifest(root.Manifest)
	require.NoError(t, err)
	return manifest
}

// T-C1: a process checkpoint whose pinned bodies lie above durableEnd
// publishes while every sync hook is held, proposals keep completing, and the
// writer syncs nothing meanwhile.
func TestProcessCheckpointPublishesWhileSyncsAreHeld(t *testing.T) {
	setCertifyVars(t, 0, 0, time.Hour) // the demand would root at once if it could
	dir := t.TempDir()
	rec, hooks := newSyncRecorder(dir)
	p := newPinnedSurvivors(t, dir, hooks, 11)
	g := p.groups[0]
	before := p.readRoot()
	held := make(chan struct{})
	var once sync.Once
	release := func() { once.Do(func() { close(held) }) }
	t.Cleanup(release) // before the node closes
	rec.setBefore(func(syncEvent) error { <-held; return nil })
	syncNanos, syncs := p.node.writer.stats.syncNanos.Load(), p.node.writer.stats.syncs.Load()

	g.survivor = bytes.Repeat([]byte{0xc1}, 24<<10)
	p.apply(g, clusterqueue.QueueCommand{Kind: clusterqueue.PublishMessage, Queue: "held", Incarnation: g.held.Incarnation, Body: g.survivor})
	require.NoError(t, waitTestLocalWrites(p.ctx, g.group))
	require.False(t, p.storage.durableThrough(p.storage.completedEndForTest()), "the survivor's body is above durableEnd")
	// A fence that waits blocks in the held hook whatever the context says, so
	// the checkpoint runs aside and the test gives up on it, not the binary.
	checkpointed := make(chan error, 1)
	go func() { checkpointed <- g.group.Snapshot(p.ctx) }()
	select {
	case err := <-checkpointed:
		require.NoError(t, err)
	case <-time.After(5 * time.Second):
		t.Fatal("a process checkpoint must not wait for a root")
	}
	require.Len(t, p.pinnedExtents(g), 1, "the checkpoint pins the survivor's body")
	for range 3 {
		p.churn(g) // proposals keep completing
	}
	require.Equal(t, syncNanos, p.node.writer.stats.syncNanos.Load(), "the writer synced nothing")
	require.Equal(t, syncs, p.node.writer.stats.syncs.Load(), "the writer synced nothing")
	require.Equal(t, before, p.readRoot(), "no root while every sync is held")
	release()
	root := p.waitRootPast(before)
	require.Contains(t, rootExtentIDs(t, root), p.pinnedExtents(g)[0], "the demanded root names the survivor's body")
}

func (s *journalSegmentStorage) completedEndForTest() int64 {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.completedEnd
}

// T-C3s: a strict group's checkpoint fence, and a process group's fence once
// activation has withdrawn process durability, still wait for a root.
func TestStrictCheckpointFencesStillWaitForARoot(t *testing.T) {
	noRootSchedule(t)
	dir := t.TempDir()
	rec, hooks := newSyncRecorder(dir)
	hooks.processRoots, hooks.processBootID = true, "kernel-A"
	node := openPinNode(t, dir, true, hooks)
	t.Cleanup(func() { _ = node.close() })
	store := node.pinStore()
	// The strict group journals first: its own strict records certify, and
	// nothing after them may.
	strict := &pinEnv{t: t, dir: dir, node: node, groupID: 12}
	strict.group = openPinGroup(t, node, strict.groupID, false)
	process := &pinEnv{t: t, dir: dir, node: node, groupID: 11, process: true}
	process.group = openPinGroup(t, node, process.groupID, true)
	uncertified := func() journalRetirementRange {
		t.Helper()
		for range 3 {
			_, err := process.group.Propose(t.Context(), make([]byte, 4<<10))
			require.NoError(t, err)
		}
		require.NoError(t, waitTestLocalWrites(t.Context(), process.group))
		extents := process.extents()
		span := journalRetirementRange{start: extents[len(extents)-1].base, end: store.completedEndForTest()}
		require.Greater(t, span.end-span.start, int64(1024))
		require.False(t, store.durableThrough(span.end), "the process bodies are above durableEnd")
		return span
	}
	stage := func(env *pinEnv, span journalRetirementRange) {
		t.Helper()
		refs := pinTestRefsFor(t, node, span, 100)
		env.group.mu.Lock()
		defer env.group.mu.Unlock()
		_, err := env.stageCheckpointLocked(0, refs)
		require.NoError(t, err)
	}

	t.Run("strict group", func(t *testing.T) {
		span := uncertified()
		stage(strict, span)
		require.True(t, store.durableThrough(span.end), "a strict group's fence waits for a root through its pinned bodies")
	})
	t.Run("after activation", func(t *testing.T) {
		span := uncertified()
		stage(process, span)
		require.False(t, store.durableThrough(span.end), "a process group's fence only asks for a root")
		// requireFullDurability's first two steps, before its own fence: a
		// checkpoint in that window must not use the withdrawn relaxation.
		node.writer.durability.strict.Store(true)
		store.processRoots.process.Store(false)
		// The writer, strict now, may sync the tail by itself; hold the
		// journal's sync so only a fence that waits for it is seen waiting.
		// (Strict, the fence is a journal fsync; the blob's own sync is not held.)
		held := make(chan struct{})
		var once sync.Once
		release := func() { once.Do(func() { close(held) }) }
		t.Cleanup(release)
		rec.setBefore(func(e syncEvent) error {
			if !e.dir && strings.HasPrefix(e.path, "extent-") {
				<-held
			}
			return nil
		})
		staged := make(chan struct{})
		go func() { defer close(staged); stage(process, span) }()
		select {
		case <-staged:
			t.Fatal("after activation the fence waits for the journal")
		case <-time.After(300 * time.Millisecond):
		}
		release()
		<-staged
		require.True(t, store.durableThrough(span.end), "after activation the fence waits for a root")
	})
}

// T-HP2 on the real path is requirePinnedSurvivorAcrossHostReset(t, true) in
// journal_process_roots_closure_test.go: the survivor's checkpoint runs C3's
// un-waited fence itself.

// T-spacing: process demand never roots sooner than the spacing after the last
// root; a strict fence is never spaced; close certifies the tail at once.
func TestProcessDemandRootsAreSpaced(t *testing.T) {
	const spacing = 600 * time.Millisecond
	setCertifyVars(t, spacing, 0, time.Hour)
	p := newPinnedSurvivors(t, t.TempDir(), journalSegmentHooks{}, 11)
	g := p.groups[0]

	p.churn(g)
	first := p.certify()
	start := time.Now()
	p.churn(g)
	second := p.certify()
	require.Greater(t, second.End, first.End, "a strict fence roots at once")
	require.Less(t, time.Since(start), spacing/2, "a strict fence is never spaced")

	published := time.Now()
	p.churn(g)
	p.demand()
	third := p.waitRootPast(second)
	require.GreaterOrEqual(t, time.Since(published), spacing-100*time.Millisecond, "process demand waits out the spacing")
	require.Greater(t, third.End, second.End)

	p.churn(g)
	p.demand()
	for _, group := range p.groups {
		require.NoError(t, group.group.Close())
	}
	start = time.Now()
	require.NoError(t, p.node.close())
	require.Less(t, time.Since(start), spacing/2, "close is never spaced")
	require.Equal(t, p.storage.end, p.readRoot().End, "close certifies the whole tail")
}

// T-C10: with no demand at all, an uncertified tail is certified within the
// idle bound, again after every root.
func TestIdleTailIsCertifiedWithinTheBound(t *testing.T) {
	const idle = 300 * time.Millisecond
	setCertifyVars(t, time.Hour, 1<<50, idle)
	p := newPinnedSurvivors(t, t.TempDir(), journalSegmentHooks{}, 11)
	g := p.groups[0]
	root := p.readRoot()
	for round := range 3 {
		p.churn(g) // no checkpoint: no demand
		written := time.Now()
		end := p.storage.completedEndForTest()
		require.Eventually(t, func() bool { return p.readRoot().End >= end }, 5*time.Second, 5*time.Millisecond,
			"round %d: the idle tail is certified", round)
		require.GreaterOrEqual(t, time.Since(written), idle/2, "round %d: the tail waited for the bound", round)
		next := p.readRoot()
		require.Greater(t, next.End, root.End)
		root = next
	}
}

// T-CR2: an idle journal under pressure with a stale root still certifies,
// with no new frame and no spacing.
func TestPressureReleaseCertifiesUnspaced(t *testing.T) {
	setPressureVars(t, 0, 0, maxJournalSegmentCount/2)
	noRootSchedule(t)
	env := newPinEnv(t, journalSegmentHooks{processRoots: true, processBootID: "kernel-A"})
	store := env.node.pinStore()
	extents := env.extents()
	first := env.checkpoint(3, pinTestRefsFor(t, env.node, env.firstSpan(), 100))
	second := env.checkpoint(0, pinTestRefsFor(t, env.node, journalRetirementRange{
		start: extents[len(extents)-1].base, end: store.completedEndForTest(),
	}, 100))
	frames := env.node.writer.stats.frames.Load()
	require.Eventually(t, func() bool {
		store.mu.RLock()
		defer store.mu.RUnlock()
		_, held := store.pins[journalPinOwner{group: env.groupID, name: first.name}]
		return !held && store.manifest.extents[0].base > 0
	}, 10*time.Second, 10*time.Millisecond, "the pressure root reaps the retired blob")
	require.Equal(t, frames, env.node.writer.stats.frames.Load(), "no new frame")
	require.NoFileExists(t, filepath.Join(env.node.dir, first.name))
	require.Contains(t, store.pins, journalPinOwner{group: env.groupID, name: second.name})
}

// T-PS1: after the presync, phase two syncs only the active extent, the
// extents sealed since the capture, the root temp file and directories.
func TestPresyncLeavesPhaseTwoOnlyTheTail(t *testing.T) {
	setCertifyVars(t, 0, 0, time.Hour)
	dir := t.TempDir()
	rec, hooks := newSyncRecorder(dir)
	p := newPinnedSurvivors(t, dir, hooks, 11)
	g := p.groups[0]
	before := p.readRoot()
	first := p.activeExtentID()
	for p.activeExtentID() < first+3 {
		require.Less(t, g.round, 32)
		p.churn(g) // no checkpoint, no demand
	}
	rec.reset()
	// The rounds acked every body, so the checkpoint pins nothing above
	// durableEnd and its fence asks for nothing; demand as a pinning one would.
	p.snapshot(g)
	p.demand()
	root := p.waitRootPast(before)
	previous, manifest := rootManifest(t, before), rootManifest(t, root)
	active := manifest.extents[len(manifest.extents)-1]
	sealed := 0
	for _, extent := range manifest.extents[:len(manifest.extents)-1] {
		if !slices.Contains(previous.extents, extent) {
			require.Equal(t, 1, rec.files(p.extentName(extent.id)), "sealed extent %d is synced once, by the presync", extent.id)
			sealed++
		}
	}
	require.GreaterOrEqual(t, sealed, 2)
	for _, name := range root.Snapshots {
		if !slices.Contains(before.Snapshots, name) {
			require.Equal(t, 1, rec.files(name), "blob %s is synced once, by the presync", name)
		}
	}
	if ckpt := manifest.checkpoint; ckpt.name != "" && ckpt != previous.checkpoint {
		require.Equal(t, 1, rec.files(ckpt.name), "index %s is synced once, by the presync", ckpt.name)
	}
	require.Equal(t, 2, rec.files(p.extentName(active.id)), "the active extent: presync flush, then the writer's sync")
	temps := 0
	for _, e := range rec.log() {
		if !e.dir && strings.HasPrefix(e.path, processRootTempPrefix) {
			temps++
		}
	}
	require.Equal(t, 1, temps)
}

// T-PS2: a presync fdatasync error fails the journal and publishes no root.
func TestPresyncErrorFailsTheJournal(t *testing.T) {
	setCertifyVars(t, 0, 0, time.Hour)
	dir := t.TempDir()
	rec, hooks := newSyncRecorder(dir)
	p := newPinnedSurvivors(t, dir, hooks, 11)
	g := p.groups[0]
	before := p.readRoot()
	first := p.activeExtentID()
	for p.activeExtentID() < first+2 {
		require.Less(t, g.round, 32)
		p.churn(g)
	}
	victim := p.extentName(first)
	var failed atomic.Bool
	rec.setBefore(func(e syncEvent) error {
		if !e.dir && e.path == victim && failed.CompareAndSwap(false, true) {
			return syscall.EIO
		}
		return nil
	})
	_ = g.group.Snapshot(p.ctx)
	p.demand() // nothing is pinned, so demand as a pinning checkpoint would; it starts the presync
	select {
	case <-p.node.writer.failed:
	case <-time.After(10 * time.Second):
		t.Fatal("a presync error must fail the journal")
	}
	require.True(t, failed.Load())
	require.ErrorIs(t, p.node.writer.failure(), syscall.EIO)
	require.Equal(t, before, p.readRoot(), "a failed presync publishes no root")
	image := rec.disk.powerCut(t)
	reopened, err := openSegmentedGroupNode(image, false, false, p.extent, 1<<30, nil, journalSegmentHooks{processRoots: true, processBootID: "kernel-B"})
	require.NoError(t, err, "another boot opens the last published root")
	t.Cleanup(func() { _ = reopened.close() })
	require.Equal(t, before.End, reopened.reader.(*journalSegmentReader).store.processRoots.physical.End)
}

// T-PS3: an extent active at the capture and sealed before phase two is
// synced in phase two.
func TestExtentSealedDuringPresyncIsSyncedByTheWriter(t *testing.T) {
	setCertifyVars(t, 0, 0, time.Hour)
	dir := t.TempDir()
	rec, hooks := newSyncRecorder(dir)
	p := newPinnedSurvivors(t, dir, hooks, 11)
	g := p.groups[0]
	before := p.readRoot()
	active := p.activeExtentID()
	name := p.extentName(active)
	entered, held := make(chan struct{}), make(chan struct{})
	var holding atomic.Bool
	var once sync.Once
	release := func() { once.Do(func() { close(held) }) }
	t.Cleanup(release)
	rec.reset() // the node's open and first root synced this extent too
	rec.setBefore(func(e syncEvent) error {
		if !e.dir && e.path == name && holding.CompareAndSwap(false, true) {
			close(entered)
			<-held
		}
		return nil
	})
	p.churn(g)
	p.snapshot(g)
	p.demand() // the churned body is acked: nothing pinned, so demand as a pinning checkpoint would
	select {
	case <-entered:
	case <-time.After(10 * time.Second):
		t.Fatal("the presync never flushed the active extent")
	}
	for p.activeExtentID() == active {
		require.Less(t, g.round, 32)
		p.churn(g) // the writer keeps appending while the presync is held
	}
	require.Equal(t, before, p.readRoot())
	release()
	root := p.waitRootPast(before)
	require.Contains(t, rootExtentIDs(t, root), active)
	require.Equal(t, 2, rec.files(name), "flushed by the presync while active, synced by the writer once sealed")
}

// T-PS4: a file reclaimed while the presync runs is skipped; any other error
// fails the presync.
func TestPresyncToleratesOnlyAMissingFile(t *testing.T) {
	dir := t.TempDir()
	r := &journalProcessRoots{dir: dir, strict: journalSegmentHooks{syncFile: syncJournalFile, syncDir: syncDirectory}}
	kept := journalSegmentExtent{id: 1, firstSequence: 1, sealedBytes: 4}
	gone := journalSegmentExtent{id: 2, firstSequence: 2, base: 4, sealedBytes: 4}
	keptPath, gonePath := filepath.Join(dir, "kept"), filepath.Join(dir, "gone")
	require.NoError(t, os.WriteFile(keptPath, []byte("kept"), 0600))
	done, err := r.presync(journalPresyncJob{files: []journalPresyncFile{
		{path: gonePath, extent: gone}, {path: keptPath, extent: kept}, {path: filepath.Join(dir, "gone-blob"), name: "gone-blob"},
	}})
	require.NoError(t, err, "a reclaimed file is not an error")
	require.Equal(t, map[uint64]journalSegmentExtent{kept.id: kept}, done.extents, "only a synced extent is reported")
	require.Empty(t, done.names)

	require.NoError(t, os.Mkdir(filepath.Join(dir, "not-a-file"), 0700))
	_, err = r.presync(journalPresyncJob{files: []journalPresyncFile{{path: filepath.Join(dir, "not-a-file"), name: "not-a-file"}}})
	require.Error(t, err, "an error other than a missing file fails the presync")
}

// T-PS5: a presynced blob new to the root still gets the directory fence
// before the root file is written.
func TestPresyncedNewBlobKeepsTheDirectoryFence(t *testing.T) {
	setCertifyVars(t, 0, 0, time.Hour)
	dir := t.TempDir()
	rec, hooks := newSyncRecorder(dir)
	p := newPinnedSurvivorsSized(t, dir, punchableExtentBytes, hooks, 11)
	g := p.groups[0]
	before := p.readRoot()
	active := p.activeExtentID()
	rec.reset()
	// An acked body pins nothing, so the checkpoint completes without demand
	// and the demand after it captures the new blob for the presync.
	p.churn(g)
	p.snapshot(g)
	p.demand()
	root := p.waitRootPast(before)
	require.Equal(t, active, p.activeExtentID(), "no rotation: the blob is the only new closure member")
	require.Equal(t, rootManifest(t, before).checkpoint, rootManifest(t, root).checkpoint)
	var blob string
	for _, name := range root.Snapshots {
		if !slices.Contains(before.Snapshots, name) {
			blob = name
		}
	}
	require.NotEmpty(t, blob)
	require.Equal(t, 1, rec.files(blob), "the blob is synced once, by the presync")
	events := rec.log()
	synced := slices.IndexFunc(events, func(e syncEvent) bool { return !e.dir && e.path == blob })
	temp := slices.IndexFunc(events, func(e syncEvent) bool { return !e.dir && strings.HasPrefix(e.path, processRootTempPrefix) })
	require.Less(t, synced, temp)
	require.False(t, slices.ContainsFunc(events[:synced], func(e syncEvent) bool { return !e.dir && e.path == p.extentName(active) }),
		"the presync syncs the blob before it flushes the active extent: %v", events)
	require.True(t, slices.ContainsFunc(events[synced:temp], func(e syncEvent) bool { return e.dir && e.path == filepath.Base(dir) }),
		"a directory fence between the blob's presync and the root file: %v", events)
}

// -race stress: the presync helper against punch, reclaim and rotation, with a
// watchdog. Every round demands a root at once.
func TestPresyncStressWithPunchReclaimAndRotation(t *testing.T) {
	setPunchVars(t, 4096, 4096)
	setCertifyVars(t, 0, 0, time.Hour)
	dir := t.TempDir()
	p := newPinnedSurvivorsSized(t, dir, punchableExtentBytes, journalSegmentHooks{}, 11, 12)
	done := make(chan struct{})
	go func() {
		defer close(done)
		for round := range 24 {
			for _, g := range p.groups {
				p.roll(g)
			}
			if round%4 == 3 {
				p.fullPunch()
			}
		}
	}()
	select {
	case <-done:
	case <-time.After(60 * time.Second):
		t.Fatal("watchdog: the writer, the presync and punch stopped making progress")
	}
	require.NoError(t, p.node.writer.failure())
	require.Greater(t, p.node.writer.stats.certifies.Load(), uint64(4), "the rounds' demands published roots")
	for _, g := range p.groups {
		p.publishSurvivor(g, false)
	}
	p.requireHostReset(copyPrototypeImage(t, p.dir), true)
}

// P1 (c2-plan ruling, perf built in): a rooted process node at a fixed rate
// through three checkpoints. It reports the longest gap between consecutive
// proposal completions and the writer's sync time per published root; the gate
// is writer sync per root <= 8 ms and a shorter longest gap than main's.
func BenchmarkProcessRootCompletionGap(b *testing.B) {
	const (
		rate     = 2000 // proposals per second
		duration = 16 * time.Second
		body     = 1 << 10
		inflight = 64
	)
	for range b.N {
		dir := b.TempDir()
		var roots atomic.Int64
		hooks := journalSegmentHooks{processRoots: true, processBootID: "kernel-A",
			syncFile: func(file *os.File) error {
				if strings.HasPrefix(filepath.Base(file.Name()), processRootTempPrefix) {
					roots.Add(1)
				}
				return syncJournalFile(file)
			},
			syncDir: syncDirectory,
		}
		node, err := openSegmentedGroupNode(dir, true, false, 32<<20, 1<<30, nil, hooks)
		require.NoError(b, err)
		node.writer.durability = &journalDurability{}
		config := survivorGroupConfig(dir, 11)
		config.Peers, config.DeferJournalCommit, config.SnapshotBytes = []uint64{1}, true, 1<<30
		group, err := node.openGroup(config)
		require.NoError(b, err)
		ctx, cancel := context.WithTimeout(context.Background(), duration+time.Minute)
		require.NoError(b, group.Campaign(ctx))
		propose := func(command clusterqueue.QueueCommand) clusterqueue.QueueResponse {
			wire, err := clusterqueue.EncodeCommand(command)
			require.NoError(b, err)
			reply, err := group.Propose(ctx, wire)
			require.NoError(b, err)
			result, err := clusterqueue.DecodeResponse(reply)
			require.NoError(b, err)
			require.NoError(b, result.Err())
			return result
		}
		held := propose(clusterqueue.QueueCommand{Kind: clusterqueue.DeclareQueue, Queue: "held"}).Queue
		wire, err := clusterqueue.EncodeCommand(clusterqueue.QueueCommand{Kind: clusterqueue.PublishMessage, Queue: "held", Incarnation: held.Incarnation, Body: make([]byte, body)})
		require.NoError(b, err)
		stats0, roots0 := node.writer.stats.snapshot(), roots.Load()

		var mu sync.Mutex
		completions := make([]time.Time, 0, int(duration.Seconds())*rate)
		slots := make(chan struct{}, inflight)
		var wg sync.WaitGroup
		checkpoints := make(chan error, 3)
		start := time.Now()
		go func() {
			for i := range 3 {
				time.Sleep(time.Until(start.Add(time.Duration(i+1) * duration / 4)))
				checkpoints <- group.Snapshot(ctx)
			}
		}()
		for i := 0; ; i++ {
			at := start.Add(time.Duration(i) * time.Second / rate)
			if at.Sub(start) >= duration {
				break
			}
			time.Sleep(time.Until(at))
			slots <- struct{}{}
			wg.Add(1)
			go func() {
				defer wg.Done()
				_, err := group.Propose(ctx, wire)
				now := time.Now()
				<-slots
				if err == nil {
					mu.Lock()
					completions = append(completions, now)
					mu.Unlock()
				}
			}()
		}
		wg.Wait()
		for range 3 {
			require.NoError(b, <-checkpoints)
		}
		stats, published := node.writer.stats.snapshot(), roots.Load()-roots0
		sort.Slice(completions, func(i, j int) bool { return completions[i].Before(completions[j]) })
		var gap time.Duration
		for i := 1; i < len(completions); i++ {
			gap = max(gap, completions[i].Sub(completions[i-1]))
		}
		cancel()
		require.NoError(b, group.Close())
		require.NoError(b, node.close())
		b.ReportMetric(float64(gap)/1e6, "max-gap-ms")
		b.ReportMetric(float64(len(completions)), "completions")
		b.ReportMetric(float64(published), "roots")
		if published > 0 {
			b.ReportMetric(float64(stats.SyncNanos-stats0.SyncNanos)/1e6/float64(published), "writer-sync-ms/root")
			b.ReportMetric(float64(stats.PresyncNanos-stats0.PresyncNanos)/1e6/float64(published), "presync-ms/root")
		}
	}
}
