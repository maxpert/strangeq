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
	"github.com/stretchr/testify/assert"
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
	file string // the synced file's full name, for a hook to read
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
			return run(syncEvent{path: filepath.Base(file.Name()), file: file.Name()}, func() error { return r.disk.syncFile(file) })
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
		// Hold the journal's sync BEFORE the writer turns strict: strict, it may
		// sync the tail by itself, and a sync that lands before the hold makes
		// the span durable already, so the fence below would return at once and
		// prove nothing. (Strict, the fence is a journal fsync; the blob's own
		// sync is not held.)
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
		// requireFullDurability's first two steps, before its own fence: a
		// checkpoint in that window must not use the withdrawn relaxation.
		node.writer.durability.strict.Store(true)
		store.processRoots.process.Store(false)
		require.False(t, store.durableThrough(span.end), "the span is not durable before the fence runs")
		// The fence either reaches the journal and waits on the held sync, or
		// returns without it. Nothing else releases the hold, so whichever
		// happens first decides the test, not the machine's speed.
		waiting := make(chan struct{})
		var waitOnce sync.Once
		node.fenceHook = func() { waitOnce.Do(func() { close(waiting) }) }
		t.Cleanup(func() { node.fenceHook = nil })
		staged := make(chan struct{})
		var durableAtReturn bool
		go func() {
			defer close(staged)
			stage(process, span)
			durableAtReturn = store.durableThrough(span.end)
		}()
		select {
		case <-staged:
			t.Fatal("after activation the fence returned without waiting for the held journal sync")
		case <-waiting:
		}
		release()
		<-staged
		require.True(t, durableAtReturn, "after activation the fence returns only once its pinned bodies are durable")
	})
}

// T-HP2 on the real path is requirePinnedSurvivorAcrossHostReset(t, true) in
// journal_process_roots_closure_test.go: the survivor's checkpoint runs C3's
// un-waited fence itself.

// T-spacing: process demand never roots sooner than the spacing after the last
// root; a strict fence is never spaced; close certifies the tail at once.
// A strict fence and close certify inline: with an hour of spacing and the
// spacing bytes already written, both still root at once while process
// demand waits. TestRootDueFollowsTheSchedule states the spacing itself.
func TestProcessDemandRootsAreSpaced(t *testing.T) {
	setCertifyVars(t, time.Hour, 0, time.Hour)
	p := newPinnedSurvivors(t, t.TempDir(), journalSegmentHooks{}, 11)
	g := p.groups[0]

	p.churn(g)
	first := p.certify()
	p.churn(g)
	second := p.certify()
	require.Greater(t, second.End, first.End, "a strict fence is never spaced")

	p.churn(g)
	p.demand()
	for _, group := range p.groups {
		require.NoError(t, group.group.Close())
	}
	require.NoError(t, p.node.close())
	require.Equal(t, p.storage.end, p.readRoot().End, "close is never spaced: it certifies the whole tail")
}

// T-C10: with no demand at all, an uncertified tail is certified by the idle
// bound, again after every root. The bound is zero here, so the idle path is
// the only one due; TestRootDueFollowsTheSchedule states the bound itself.
func TestIdleTailIsCertifiedWithoutDemand(t *testing.T) {
	setCertifyVars(t, time.Hour, 1<<50, 0)
	p := newPinnedSurvivors(t, t.TempDir(), journalSegmentHooks{}, 11)
	g := p.groups[0]
	root := p.readRoot()
	for round := range 3 {
		p.churn(g) // no checkpoint: no demand
		end := p.storage.completedEndForTest()
		require.Eventually(t, func() bool { return p.readRoot().End >= end }, 10*time.Second, time.Millisecond,
			"round %d: the idle tail is certified", round)
		next := p.readRoot()
		require.Greater(t, next.End, root.End)
		root = next
	}
}

// rootDue and rootPublished are the writer's schedule, evaluated at given
// times. The times lie far in the past, so a deadline still ahead of them
// never arms the wake timer.
func TestRootDueFollowsTheSchedule(t *testing.T) {
	const spacing, spacingBytes, idle = time.Second, int64(1 << 20), 5 * time.Second
	setCertifyVars(t, spacing, spacingBytes, idle)
	at := time.Unix(1_000_000, 0)
	schedule := func(written int64) (*journalProcessRoots, *journalSegmentOutput) {
		r := &journalProcessRoots{}
		r.physical.End = 1 << 30
		return r, &journalSegmentOutput{store: &journalSegmentStorage{end: r.physical.End + written}}
	}

	r, out := schedule(0)
	require.False(t, r.rootDue(out, at), "nothing past the root")
	r.schedule.pressure = 1
	require.True(t, r.rootDue(out, at), "pressure is unspaced and needs no tail")

	// Process demand waits for both the spacing time and the spacing bytes.
	r, out = schedule(spacingBytes)
	r.schedule.lastRoot = at
	r.schedule.demand.Store(out.store.end)
	require.False(t, r.rootDue(out, at.Add(spacing-1)), "demand inside the spacing")
	require.True(t, r.rootDue(out, at.Add(spacing)), "demand once the spacing passed")
	r, out = schedule(spacingBytes - 1)
	r.schedule.lastRoot = at
	r.schedule.demand.Store(out.store.end)
	require.False(t, r.rootDue(out, at.Add(time.Hour)), "demand short of the spacing bytes")

	// An idle tail is due at the bound with no demand at all.
	r, out = schedule(1)
	r.schedule.tailSince = at
	require.False(t, r.rootDue(out, at.Add(idle-1)), "the tail is younger than the bound")
	require.True(t, r.rootDue(out, at.Add(idle)), "the tail reached the bound")

	// A root adopted with a tail past it dates the tail from the capture, so
	// the bound runs from there and not from the adoption.
	r, out = schedule(1)
	r.schedule.rootPublished(at.Add(idle), at, 0)
	require.Equal(t, at, r.schedule.tailSince)
	require.True(t, r.rootDue(out, at.Add(idle)), "the bound runs from the capture")
	r.schedule.rootPublished(at.Add(idle), time.Time{}, 0)
	require.False(t, r.rootDue(out, at.Add(2*idle)), "a root with no tail past it leaves nothing idle")

	// Pressure raised after a ticket's capture is still owed a root once the
	// ticket is adopted, with no further raise.
	r, out = schedule(0)
	r.schedule.pressure = 2
	r.schedule.rootPublished(at, time.Time{}, 1)
	require.True(t, r.rootDue(out, at), "the raise after the capture is unanswered")
	r.schedule.rootPublished(at, time.Time{}, 2)
	require.False(t, r.rootDue(out, at), "a root captured after every raise answers them")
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

// T-PS1: a scheduled root syncs each new closure file once, flushes the
// capture's active extent once, and writes one root temp file.
func TestScheduledRootSyncsEachFileOnce(t *testing.T) {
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
	require.Equal(t, 1, rec.files(p.extentName(active.id)), "the active extent: the presync's flush only")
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

// T-K1 (C2b): a scheduled root publishes phase 1's capture, so the writer
// syncs no data for it. Every sync of an extent the writer opened after the
// capture is held for the rest of the test: the root still publishes, at the
// capture's end, and appends keep completing.
func TestScheduledRootSyncsNoDataOnTheWriter(t *testing.T) {
	setCertifyVars(t, 0, 0, time.Hour)
	dir := t.TempDir()
	rec, hooks := newSyncRecorder(dir)
	p := newPinnedSurvivors(t, dir, hooks, 11)
	g := p.groups[0]
	before := p.readRoot()
	active := p.activeExtentID()
	name := p.extentName(active)
	entered, held, after := make(chan struct{}), make(chan struct{}), make(chan struct{})
	var holding atomic.Bool
	var once, afterOnce sync.Once
	release := func() { once.Do(func() { close(held) }) }
	t.Cleanup(func() { release(); afterOnce.Do(func() { close(after) }) })
	rec.reset() // the node's open and first root synced this extent too
	rec.setBefore(func(e syncEvent) error {
		if e.dir {
			return nil
		}
		if e.path == name && holding.CompareAndSwap(false, true) {
			close(entered)
			<-held
		}
		if id, ok := journalExtentID(e.path); ok && id > active {
			<-after // a sync of data written after the capture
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
	p.storage.mu.RLock()
	captured := p.storage.end
	p.storage.mu.RUnlock()
	for p.activeExtentID() == active {
		require.Less(t, g.round, 32)
		p.churn(g) // the writer keeps appending while the presync is held
	}
	require.Equal(t, before, p.readRoot())
	release()
	var root processRecoveryRoot
	require.Eventually(t, func() bool { root = p.readRoot(); return root.End > before.End }, 10*time.Second, time.Millisecond,
		"the scheduled root waits on a data sync of bytes written after its capture")
	require.LessOrEqual(t, root.End, captured, "the root is the capture's")
	require.Contains(t, rootExtentIDs(t, root), active)
	require.Equal(t, 1, rec.files(name), "flushed by the presync while active; the writer never syncs it")
	var durable, end int64
	require.Eventually(t, func() bool { // published() runs after the rename the test observed
		p.storage.mu.RLock()
		defer p.storage.mu.RUnlock()
		durable, end = p.storage.durableEnd, p.storage.end
		return durable >= root.End
	}, 10*time.Second, time.Millisecond, "durableEnd reaches the published root")
	require.Equal(t, root.End, durable, "durableEnd stops at the root")
	require.Less(t, durable, end)
	p.churn(g) // appends still complete
}

// T-K6: the in-flight pins keep every file a ticket names, so a missing one
// fails the helper as any other error does and no root temp is written.
func TestPresyncFailsOnAMissingFile(t *testing.T) {
	dir := t.TempDir()
	r := &journalProcessRoots{dir: dir, strict: journalSegmentHooks{syncFile: syncJournalFile, syncDir: syncDirectory}}
	kept := filepath.Join(dir, "kept")
	require.NoError(t, os.WriteFile(kept, []byte("kept"), 0600))
	_, err := r.presync(journalPresyncJob{files: []string{filepath.Join(dir, "gone")}, active: kept, root: []byte("root")})
	require.ErrorIs(t, err, os.ErrNotExist, "a ticket file that vanished fails the journal")
	_, err = r.presync(journalPresyncJob{files: []string{kept}, active: filepath.Join(dir, "gone-active"), root: []byte("root")})
	require.ErrorIs(t, err, os.ErrNotExist, "so does a missing active extent")
	entries, err := os.ReadDir(dir)
	require.NoError(t, err)
	require.Len(t, entries, 1, "no root temp is left behind")
	temp, err := r.presync(journalPresyncJob{files: []string{kept}, active: kept, directory: true, root: []byte("root")})
	require.NoError(t, err)
	data, err := os.ReadFile(temp)
	require.NoError(t, err)
	require.Equal(t, "root", string(data), "the helper writes the root temp last")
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

// T-K8 (C2b proof, item 9): a Group retires a blob that a ticket names while
// the ticket is in flight. Its deferRetiredSnapshot and the writer's in-flight
// pins are serialized by r.mu, so the blob and the spans it pins survive until
// adoption, and a power cut after adoption recovers at the ticket with the
// survivor's body, which only the ticket's helper synced.
func TestTicketPinsSurviveARetiringGroup(t *testing.T) {
	setCertifyVars(t, 0, 0, time.Hour)
	dir := t.TempDir()
	rec, hooks := newSyncRecorder(dir)
	p := newPinnedSurvivors(t, dir, hooks, 11)
	g := p.groups[0]
	before := p.readRoot()
	entered, held, frozen := make(chan struct{}), make(chan struct{}), make(chan struct{})
	var holding, adopted atomic.Bool
	var once, frozenOnce sync.Once
	release := func() { once.Do(func() { close(held) }) }
	t.Cleanup(func() { release(); frozenOnce.Do(func() { close(frozen) }) })
	var blob string
	// newBlob is the snapshot the root being written names that before does
	// not, read from its temp file, so the hold never depends on the pins. A
	// root captured between the publish and the snapshot record names none; it
	// is adopted unheld and the next one is held.
	newBlob := func(e syncEvent) string {
		root, err := readProcessRecoveryRoot(e.file)
		if !assert.NoError(t, err, "the root temp file decodes at its sync") { // the writer's goroutine: no FailNow
			return ""
		}
		for _, name := range root.Snapshots {
			if !slices.Contains(before.Snapshots, name) {
				return name
			}
		}
		return ""
	}
	rec.setBefore(func(e syncEvent) error {
		switch {
		case e.dir:
		case adopted.Load():
			<-frozen // the next ticket waits, so the power cut sees the adopted root
		case strings.HasPrefix(e.path, processRootTempPrefix) && !holding.Load():
			if blob = newBlob(e); blob != "" {
				holding.Store(true)
				close(entered)
				<-held
				adopted.Store(true)
			}
		}
		return nil
	})
	g.survivor = bytes.Repeat([]byte{0xa0 + byte(g.id)}, 24<<10)
	p.apply(g, clusterqueue.QueueCommand{Kind: clusterqueue.PublishMessage, Queue: "held", Incarnation: g.held.Incarnation, Body: g.survivor})
	p.snapshot(g)
	p.demand()
	select {
	case <-entered:
	case <-time.After(10 * time.Second):
		t.Fatal("no ticket reached its root temp file")
	}
	p.roll(g) // a replacement blob: the Group retires the ticket's blob now
	require.FileExists(t, filepath.Join(dir, blob), "a blob the ticket names survives its retirement until adoption")
	release()
	require.Eventually(t, func() bool { return slices.Contains(p.readRoot().Snapshots, blob) }, 10*time.Second, time.Millisecond,
		"the adopted root is the ticket's")
	p.requireHostReset(rec.disk.powerCut(t), true)
}

// heldRoot is a root being written, decoded from its temp file.
type heldRoot struct {
	root     processRecoveryRoot
	manifest journalSegmentManifest
	replay   []uint64 // the extents recovery at the root reads whole: past the checkpoint's cutoff
}

// holdTicket holds the first root that match accepts at its temp file's sync,
// until release. It reads the root from the file, not from the writer's
// in-flight ticket, so the hold engages whether or not the ticket is pinned.
// match runs under roots.mu with the root and the published root; roots it
// rejects are adopted unheld.
func holdTicket(t *testing.T, rec *syncRecorder, roots *journalProcessRoots, match func(held heldRoot) bool) (entered <-chan struct{}, release func()) {
	in, held := make(chan struct{}), make(chan struct{})
	var holding atomic.Bool
	var once sync.Once
	release = func() { once.Do(func() { close(held) }) }
	t.Cleanup(release)
	matches := func(e syncEvent) bool {
		var h heldRoot
		var err error
		h.root, err = readProcessRecoveryRoot(e.file)
		if err == nil {
			h.manifest, err = decodeJournalSegmentManifest(h.root.Manifest)
		}
		cutoff := 0
		if err == nil && h.manifest.checkpoint.valid() {
			cutoff, err = h.manifest.cutoff(h.manifest.checkpoint.sequence, h.manifest.checkpoint.end)
		}
		if !assert.NoError(t, err, "the root temp file decodes at its sync") { // the writer's goroutine: no FailNow
			return false
		}
		for _, extent := range h.manifest.extents[cutoff:] {
			h.replay = append(h.replay, extent.id)
		}
		roots.mu.RLock()
		defer roots.mu.RUnlock()
		return match(h)
	}
	rec.setBefore(func(e syncEvent) error {
		if !e.dir && strings.HasPrefix(e.path, processRootTempPrefix) && !holding.Load() && matches(e) {
			holding.Store(true)
			close(in)
			<-held
		}
		return nil
	})
	return in, release
}

func waitEntered(t *testing.T, entered <-chan struct{}) {
	t.Helper()
	select {
	case <-entered:
	case <-time.After(10 * time.Second):
		t.Fatal("no ticket reached its root temp file")
	}
}

// T-K2: between capture and adoption, every consumer of the root pins keeps
// what the ticket names and the published root does not: an extent and its
// replay (reclaim, punch), the index checkpoint (old-index removal) and the
// snapshot blob (retirement; T-K8 runs it through a retiring Group), and all
// of them in the artifact inventory (orphan sweep, quota). A power cut after
// adoption opens on another boot.
func TestInflightTicketPinsEveryConsumer(t *testing.T) {
	setCertifyVars(t, 0, 0, time.Hour)
	dir := t.TempDir()
	rec, hooks := newSyncRecorder(dir)
	p := newPinnedSurvivors(t, dir, hooks, 11)
	g := p.groups[0]
	p.publishSurvivor(g, false) // the power cut must read it back
	roots := p.storage.processRoots
	var extent uint64
	var replayed []uint64
	var index, blob string
	entered, release := holdTicket(t, rec, roots, func(ticket heldRoot) bool {
		published := func(id uint64) bool {
			return slices.ContainsFunc(roots.physicalManifest.extents, func(e journalSegmentExtent) bool { return e.id == id })
		}
		var newExtent bool
		for _, e := range ticket.manifest.extents {
			if !published(e.id) {
				extent, newExtent = e.id, true
			}
		}
		replayed = ticket.replay
		index, blob = "", ""
		if ticket.manifest.checkpoint.name != roots.physicalManifest.checkpoint.name {
			index = ticket.manifest.checkpoint.name
		}
		for name := range ticket.root.SnapshotGroups {
			if _, found := roots.physical.SnapshotGroups[name]; !found {
				blob = name
			}
		}
		return newExtent && index != "" && blob != ""
	})
	for done := false; !done; {
		require.Less(t, g.round, 96, "rolling must capture a ticket naming new files")
		p.roll(g)
		p.demand()
		select {
		case <-entered:
			done = true
		case <-time.After(20 * time.Millisecond):
		}
	}
	t.Run("reclaim and punch", func(t *testing.T) {
		require.True(t, roots.pinsExtent(extent), "an extent only the ticket names")
		for _, id := range replayed {
			require.True(t, roots.pinsReplay(id), "an extent the ticket replays whole")
		}
	})
	t.Run("old-index removal and snapshot retirement", func(t *testing.T) {
		require.True(t, roots.pinsName(index), "an index checkpoint only the ticket names")
		require.True(t, roots.pinsName(blob), "a snapshot only the ticket names")
	})
	t.Run("orphan sweep and quota inventory", func(t *testing.T) {
		artifacts := map[string]int64{filepath.Base(p.storage.path(extent)): 1, index: 1, blob: 1}
		roots.preserveArtifacts(artifacts)
		require.NotContains(t, artifacts, filepath.Base(p.storage.path(extent)), "the ticket's extent is not an orphan")
		require.NotContains(t, artifacts, index, "the ticket's index checkpoint is not an orphan")
	})
	release()
	require.Eventually(t, func() bool { return slices.Contains(p.readRoot().Snapshots, blob) }, 10*time.Second, time.Millisecond,
		"the ticket is adopted")
	p.requireHostReset(rec.disk.powerCut(t), true)
}

// T-K3: a strict fence that arrives with a ticket in flight waits for the
// helper, adopts the ticket, then roots; the published End never decreases.
func TestStrictFenceWaitsForTheTicket(t *testing.T) {
	setCertifyVars(t, 0, 0, time.Hour)
	dir := t.TempDir()
	rec, hooks := newSyncRecorder(dir)
	p := newPinnedSurvivors(t, dir, hooks, 11)
	g := p.groups[0]
	before := p.readRoot()
	entered, release := holdTicket(t, rec, p.storage.processRoots, func(heldRoot) bool { return true })
	p.churn(g)
	p.demand()
	waitEntered(t, entered)
	p.churn(g) // the fence's root is past the ticket's
	fenced := make(chan processRecoveryRoot, 1)
	go func() { fenced <- p.certify() }()
	select {
	case <-fenced:
		t.Fatal("a strict fence published with a ticket in flight")
	case <-time.After(300 * time.Millisecond):
	}
	require.Equal(t, before, p.readRoot(), "nothing is published while the helper is held")
	release()
	strict := <-fenced
	require.Equal(t, p.storage.completedEndForTest(), strict.End, "the fence roots its own cut")
	p.churn(g)
	p.demand() // the next pass may collect anything left over
	p.churn(g)
	require.GreaterOrEqual(t, p.readRoot().End, strict.End, "no root after the fence is older than it")
}

// T-K5: a tail left past the adopted ticket, with no new frame, is certified
// within the idle bound counted from the capture, not from the adoption.
// The bound running from the capture is TestRootDueFollowsTheSchedule's; here
// the bound is zero, so the tail is due the moment the ticket is adopted.
func TestTailAfterAdoptionIsCertifiedWithoutANewFrame(t *testing.T) {
	setCertifyVars(t, 0, 0, 0)
	dir := t.TempDir()
	rec, hooks := newSyncRecorder(dir)
	p := newPinnedSurvivors(t, dir, hooks, 11)
	g := p.groups[0]
	entered, release := holdTicket(t, rec, p.storage.processRoots, func(heldRoot) bool { return true })
	p.churn(g)
	p.demand()
	waitEntered(t, entered)
	p.churn(g) // the tail past the ticket
	end := p.storage.completedEndForTest()
	frames := p.node.writer.stats.frames.Load()
	release()
	require.Eventually(t, func() bool { return p.readRoot().End >= end }, 10*time.Second, time.Millisecond, "the tail is certified")
	require.Equal(t, frames, p.node.writer.stats.frames.Load(), "no new frame")
}

// heldPressureRoot checkpoints a blob on a process pin env that roots only
// under pressure, and holds pressure's root ticket for it at its temp file's
// sync. It wakes the writer until the ticket is held.
func heldPressureRoot(t *testing.T) (env *pinEnv, first journalSnapshotRef, release func()) {
	noRootSchedule(t)
	dir := t.TempDir()
	rec, hooks := newSyncRecorder(dir)
	hooks.processRoots, hooks.processBootID = true, "kernel-A"
	env = newPinEnvAt(t, dir, &hooks)
	first = env.checkpoint(3, pinTestRefsFor(t, env.node, env.firstSpan(), 100))
	entered, release := holdTicket(t, rec, env.node.pinStore().processRoots, func(ticket heldRoot) bool {
		_, named := ticket.root.SnapshotGroups[first.name]
		return named
	})
	for deadline := time.After(10 * time.Second); ; {
		select {
		case <-entered:
			return env, first, release
		case <-deadline:
			t.Fatal("no pressure ticket reached its root temp file")
		case <-time.After(5 * time.Millisecond):
			sealOutput(env).checkpointReady() // an idle writer runs no pressure pass
		}
	}
}

// retireBlob checkpoints a replacement for the env's blob: the Group retires
// the old one, which only a root reaps.
func (e *pinEnv) retireBlob() journalSnapshotRef {
	store := e.node.pinStore()
	extents := e.extents()
	return e.checkpoint(0, pinTestRefsFor(e.t, e.node, journalRetirementRange{
		start: extents[len(extents)-1].base, end: store.completedEndForTest(),
	}, 100))
}

// reaped requires the retired blob unpinned and unlinked, and the replacement
// pinned. heldPressureRoot spaces every other root by an hour, so only an
// unspaced pressure root reaps it inside the wait.
func (e *pinEnv) reaped(first, second journalSnapshotRef, message string) {
	t, store := e.t, e.node.pinStore()
	require.Eventually(t, func() bool {
		store.mu.RLock()
		defer store.mu.RUnlock()
		_, held := store.pins[journalPinOwner{group: e.groupID, name: first.name}]
		return !held
	}, 10*time.Second, time.Millisecond, message)
	require.NoFileExists(t, filepath.Join(e.dir, first.name))
	require.Contains(t, pinsSnapshot(store), journalPinOwner{group: e.groupID, name: second.name})
}

// T-K7: pressure raised while a ticket is in flight gets its own root within
// one round of the adoption, unspaced.
func TestPressureWithATicketInFlightIsUnspaced(t *testing.T) {
	setPressureVars(t, 0, 0, maxJournalSegmentCount/2)
	env, first, release := heldPressureRoot(t)
	second := env.retireBlob() // pressure again, in flight
	release()
	env.reaped(first, second, "pressure is never spaced")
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
