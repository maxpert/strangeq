package clusterraft

import (
	"fmt"
	"math/rand"
	"slices"
	"testing"

	"github.com/maxpert/amqp-go/internal/clusterqueue"
	"github.com/stretchr/testify/require"
	pb "go.etcd.io/raft/v3/raftpb"
)

// closureMemoModel is T-CL1's journal: a hand-built store, shadow index and
// writer output that every step changes through a production mutator or an
// assignment shaped like the writer's own (rotation, index install, reclaim).
type closureMemoModel struct {
	t       *testing.T
	seed    int64
	rng     *rand.Rand
	store   *journalSegmentStorage
	roots   *journalProcessRoots
	w       *journalSegmentOutput
	blobs   map[journalPinOwner]bool // registered blobs
	adopted map[uint64]uint64        // group -> last snapshot index
	next    int                      // next blob name
}

func newClosureMemoModel(t *testing.T, seed int64) *closureMemoModel {
	rng := rand.New(rand.NewSource(seed))
	n := 3 + rng.Intn(6)
	extents := make([]journalSegmentExtent, n)
	base := int64(0)
	for i := range extents {
		extents[i] = journalSegmentExtent{id: uint64(100 + i*3), firstSequence: uint64(1 + 10*i), base: base}
		if i < n-1 {
			extents[i].sealedBytes = 4096 + rng.Int63n(1<<20)
			base += extents[i].sealedBytes
		}
	}
	cutoff := 1 + rng.Intn(n-1)
	store := &journalSegmentStorage{
		pinsLoaded:       true,
		checkpointOwners: journalCheckpointOwnerSpans{},
		manifest: journalSegmentManifest{extentBytes: 1 << 21, extents: extents,
			checkpoint: closureTestCheckpoint(extents[cutoff].firstSequence-1, extents[cutoff].base)},
		end: base + 4096, completedEnd: base + 4096,
	}
	roots := &journalProcessRoots{boot: "boot", epoch: "epoch"}
	store.processRoots = roots
	index := &journalAppendIndex{shadow: journalGroupNode{groups: map[uint64]*journalGroupState{}}}
	for group := uint64(1); group <= 3; group++ {
		index.shadow.groups[group] = &journalGroupState{hard: &pb.HardState{}}
	}
	return &closureMemoModel{t: t, seed: seed, rng: rng, store: store, roots: roots,
		w:     &journalSegmentOutput{store: store, index: index, nextSequence: 1},
		blobs: map[journalPinOwner]bool{}, adopted: map[uint64]uint64{}}
}

// spans pins random ranges of the live extents.
func (m *closureMemoModel) spans() journalPinSet {
	extents := m.store.manifest.extents
	var pins journalPinSet
	for range 1 + m.rng.Intn(5) {
		e := extents[m.rng.Intn(len(extents))]
		size := e.sealedBytes
		if size == 0 {
			size = 4096
		}
		start := e.base + m.rng.Int63n(size)
		pins.spans = append(pins.spans, journalRetirementRange{start: start, end: start + 1 + m.rng.Int63n(e.base+size-start)})
	}
	slices.SortFunc(pins.spans, func(a, b journalRetirementRange) int {
		if a.start != b.start {
			return cmpInt64(a.start, b.start)
		}
		return cmpInt64(a.end, b.end)
	})
	pins.spans = slices.Compact(pins.spans)
	return pins
}

func (m *closureMemoModel) register(owner journalPinOwner) {
	require.NoError(m.t, m.store.registerPins(owner, m.spans()), "seed %d", m.seed)
	m.blobs[owner] = true
}

// adopt names a blob for a group through the shadow's append path: a Ready
// that carries a snapshot. Lemma A is broken on purpose: the blob may be one
// that was never registered, or one that was already released.
func (m *closureMemoModel) adopt() {
	group := uint64(1 + m.rng.Intn(3))
	owner := journalPinOwner{group: group, name: fmt.Sprint(journalSnapshotPrefix, m.next)}
	m.next++
	switch m.rng.Intn(3) {
	case 0: // registered before it is named (Lemma A)
		m.register(owner)
	case 1: // named first; a later step may register it
	default: // registered, released, then named
		m.register(owner)
		m.store.releasePins(owner)
		delete(m.blobs, owner)
	}
	m.adopted[group]++
	at := m.adopted[group]
	delta := journalGroupDelta{kind: journalGroupReady, hard: &pb.HardState{Term: new(uint64(1)), Commit: new(at)},
		snapshot: journalSnapshotRef{metadata: &pb.SnapshotMetadata{Index: new(at), Term: new(uint64(1)), ConfState: &pb.ConfState{Voters: []uint64{1}}}, name: owner.name}}
	require.NoError(m.t, m.w.index.append(group, delta), "seed %d", m.seed)
}

// unregisteredName returns a blob some group names that is not registered.
func (m *closureMemoModel) unregisteredName() (journalPinOwner, bool) {
	for id, group := range m.w.index.shadow.groups {
		owner := journalPinOwner{group: id, name: group.snapshot.name}
		if owner.name != "" && !m.blobs[owner] {
			return owner, true
		}
	}
	return journalPinOwner{}, false
}

// rotate seals the active extent and opens a new one, on a fresh slice as the
// writer does.
func (m *closureMemoModel) rotate() {
	extents := slices.Clone(m.store.manifest.extents)
	active := &extents[len(extents)-1]
	active.sealedBytes = 4096 + m.rng.Int63n(1<<20)
	extents = append(extents, journalSegmentExtent{id: active.id + 3, firstSequence: active.firstSequence + 10, base: active.base + active.sealedBytes})
	m.store.manifest.extents = extents
	m.store.end = extents[len(extents)-1].base + 4096
	m.store.completedEnd = m.store.end
}

// install moves the index forward to a later extent and gives it new owners.
func (m *closureMemoModel) install() {
	extents := m.store.manifest.extents
	cutoff, err := m.store.manifest.cutoff(m.store.manifest.checkpoint.sequence, m.store.manifest.checkpoint.end)
	require.NoError(m.t, err)
	if cutoff >= len(extents)-1 {
		m.rotate()
		extents = m.store.manifest.extents
	}
	cutoff += 1 + m.rng.Intn(len(extents)-1-cutoff)
	// An owner holds a retained entry of the checkpoint.
	owners := journalCheckpointOwnerSpans{}
	for _, e := range extents[:cutoff] {
		if m.rng.Intn(3) == 0 {
			owners[e.id] = []journalReadRange{{start: e.base, end: e.base + 1}}
		}
	}
	m.store.manifest.checkpoint = closureTestCheckpoint(extents[cutoff].firstSequence-1, extents[cutoff].base)
	m.store.checkpointOwners = owners
}

// reclaim drops the oldest covered extent when no owner and no registered
// blob holds it, as reclaim does.
func (m *closureMemoModel) reclaim() {
	extents := m.store.manifest.extents
	first := extents[0]
	if len(extents) < 2 || len(m.store.checkpointOwners[first.id]) != 0 || extents[1].base > m.store.manifest.checkpoint.end {
		return
	}
	for owner := range m.blobs {
		if bases := m.store.pins[owner].bases; len(bases) != 0 && bases[0] == first.base {
			return
		}
	}
	m.store.manifest.extents = slices.Clone(extents[1:])
}

func (m *closureMemoModel) capture() (journalSegmentManifest, processRecoveryRoot, map[uint64]struct{}, error) {
	return m.roots.selectPhysicalClosure(m.w)
}

// requireMatchesRecompute captures (memo hit or miss), then captures again
// with the memo cleared, and requires the same closure.
func (m *closureMemoModel) requireMatchesRecompute(step int, what string) {
	m.w.nextSequence++
	m.store.end++
	manifest, root, replay, err := m.capture()
	m.roots.closure = journalClosureMemo{}
	wantManifest, wantRoot, wantReplay, wantErr := m.capture()
	msg := fmt.Sprintf("seed %d step %d (%s)", m.seed, step, what)
	require.Equal(m.t, wantErr != nil, err != nil, "%s: error class: %v vs recompute %v", msg, err, wantErr)
	if wantErr != nil {
		require.ErrorIs(m.t, err, errJournalCorrupt, msg)
		return
	}
	require.Equal(m.t, wantManifest, manifest, "%s: closure manifest", msg)
	require.ElementsMatch(m.t, wantRoot.Snapshots, root.Snapshots, "%s: names", msg)
	require.Equal(m.t, wantRoot.SnapshotGroups, root.SnapshotGroups, "%s: groups", msg)
	require.Equal(m.t, wantReplay, replay, "%s: replay set", msg)
	require.Equal(m.t, m.store.end, root.End, "%s: End is the cut", msg)
	require.Equal(m.t, m.w.nextSequence, root.Next, "%s: Next is the cut", msg)
}

// T-CL1: the closure memo against a recompute. Each step runs one input
// change (a name, a register, a release, a rotation, an install, a reclaim) or
// nothing; after each, a capture equals a capture from a cleared memo. After
// nothing, the capture is a hit: no miss counted and no allocation. A warm
// memo never serves a capture taken before the pins load.
func TestProcessRootClosureMemoMatchesRecompute(t *testing.T) {
	for seed := int64(0); seed < 500; seed++ {
		m := newClosureMemoModel(t, seed)
		for step := range 24 {
			what := ""
			switch m.rng.Intn(7) {
			case 0, 1:
				what = "name"
				m.adopt()
			case 2:
				what = "register"
				if owner, ok := m.unregisteredName(); ok {
					m.register(owner)
				} else {
					m.register(journalPinOwner{group: uint64(1 + m.rng.Intn(3)), name: fmt.Sprint(journalSnapshotPrefix, m.next)})
					m.next++
				}
			case 3:
				what = "release"
				for owner := range m.blobs {
					m.store.releasePins(owner)
					delete(m.blobs, owner)
					break
				}
			case 4:
				what = "rotate"
				m.rotate()
			case 5:
				what = "install"
				m.install()
			default:
				what = "reclaim"
				m.reclaim()
			}
			m.requireMatchesRecompute(step, what)

			// Nothing changed: a hit.
			misses := m.roots.closureMisses.Load()
			m.requireMatchesRecompute(step, "nothing")
			misses = m.roots.closureMisses.Load() - misses
			if _, _, _, err := m.capture(); err == nil {
				require.EqualValues(t, 1, misses, "seed %d step %d: only the cleared memo's capture misses", seed, step)
				if !journalClosureVerify {
					require.Zero(t, testing.AllocsPerRun(5, func() { _, _, _, _ = m.capture() }), "seed %d step %d: a hit allocates nothing", seed, step)
				}
			}
		}
		_, _, _, err := m.capture()
		if err == nil {
			m.store.pinsLoaded = false
			_, _, _, err = m.capture()
			require.ErrorIs(t, err, errJournalCorrupt, "seed %d: a warm memo never serves a capture before the pins load", seed)
		}
	}
}

// liveManifest copies the store's live manifest.
func (p *pinnedSurvivors) liveManifest() journalSegmentManifest {
	p.storage.mu.RLock()
	defer p.storage.mu.RUnlock()
	manifest := p.storage.manifest
	manifest.extents = slices.Clone(manifest.extents)
	return manifest
}

// T-CL2: a checkpoint's fence captures while its blob is registered and not
// yet named; the Snap record names it after. The next certify, with the same
// live manifest, must name the new blob and sync it: after a power cut the
// other boot opens and reads the survivor back.
func TestProcessRootNamesBlobAdoptedAfterItsFence(t *testing.T) {
	dir := t.TempDir()
	capture, hooks := newRootCapture(t, dir)
	p := newPinnedSurvivors(t, dir, hooks, 11)
	g := p.groups[0]
	p.publishSurvivor(g, false)
	live := p.liveManifest()
	last := p.certify()
	require.Equal(t, live, p.liveManifest(), "premise: the live manifest is the fence capture's")
	var adopted string
	for _, group := range p.output.index.shadow.groups {
		adopted = group.snapshot.name
	}
	require.Contains(t, last.Snapshots, adopted, "the root names the blob the journal adopted before its End")
	p.requireHostReset(capture.disk.powerCut(t), true)
}

// T-CL3: two roots with the same index and covered prefix, a rotation between
// them. The second root replays the new active extent B: with no later root,
// B is sealed, covered by a newer live index and fully punched, and recovery
// at the second root still reads B's entries.
func TestProcessRootReplayFollowsRotationBetweenRoots(t *testing.T) {
	setPunchVars(t, 4096, 4096)
	punches := &punchLog{}
	p := newPinnedSurvivorsSized(t, t.TempDir(), punchableExtentBytes, journalSegmentHooks{punchFile: punches.punchFile}, 11, 12)
	roller, writer := p.groups[0], p.groups[1]
	for !p.liveManifest().checkpoint.valid() {
		require.Less(t, roller.round, 96, "rolling must install an index checkpoint")
		p.roll(roller)
	}
	first := p.certify()
	for a := p.activeExtentID(); p.activeExtentID() == a; {
		require.Less(t, writer.round, 96, "churn must rotate the active extent")
		p.churn(writer)
	}
	b := p.activeExtentID()
	// Entries with no body: only replay can restore them.
	p.apply(writer, clusterqueue.QueueCommand{Kind: clusterqueue.DeclareQueue, Queue: "b"})
	require.NoError(t, waitTestLocalWrites(p.ctx, writer.group))
	second := p.certify()
	m1, err := decodeJournalSegmentManifest(first.Manifest)
	require.NoError(t, err)
	m2, err := decodeJournalSegmentManifest(second.Manifest)
	require.NoError(t, err)
	require.Equal(t, m1.checkpoint, m2.checkpoint, "premise: both roots carry the same index")
	require.ElementsMatch(t, first.Snapshots, second.Snapshots, "premise: both roots name the same blobs")
	require.Contains(t, rootExtentIDs(t, second), b, "the second root replays the new active extent")

	for p.activeExtentID() == b {
		require.Less(t, writer.round, 192, "churn must seal B")
		p.churn(writer)
	}
	p.snapshot(writer)
	p.rollUntilCovered(nil, b)
	require.Equal(t, second, p.readRoot(), "no root moved since the second root")
	p.fullPunch()
	require.Empty(t, punches.of(p.storage.path(b)), "the root replays B whole")
	image := copyPrototypeImage(t, p.dir)
	restoredNode, err := openSegmentedGroupNode(image, false, false, p.extent, 1<<30, nil, journalSegmentHooks{processRoots: true, processBootID: "kernel-B"})
	require.NoError(t, err, "a host reset must open the second root")
	restoredNode.writer.durability = &journalDurability{}
	t.Cleanup(func() { _ = restoredNode.close() })
	restored := &survivorGroup{id: writer.id, group: openTestJournalGroup(t, restoredNode, survivorGroupConfig(image, writer.id))}
	require.NoError(t, restored.group.Campaign(p.ctx))
	p.apply(restored, clusterqueue.QueueCommand{Kind: clusterqueue.DescribeQueue, Queue: "b"})
}

// T-CL4 (perf, built in): on a rooted strict node, strict proposals that
// change neither the live manifest nor a name certify a root each, and no
// capture recomputes the closure.
func TestProcessRootClosureComputedOncePerChange(t *testing.T) {
	p, g, _ := coveredRootedSurvivor(t, journalSegmentHooks{})
	require.NoError(t, p.node.writer.requireFullDurability())
	warm := p.certify()
	live, misses := p.liveManifest(), p.storage.processRoots.closureMisses.Load()
	last := warm
	for i := range 8 {
		p.apply(g, clusterqueue.QueueCommand{Kind: clusterqueue.DeclareQueue, Queue: fmt.Sprint("strict-", i)})
		root := p.readRoot()
		require.Greater(t, root.End, last.End, "proposal %d: each strict proposal publishes a root that covers it", i)
		last = root
	}
	require.Equal(t, live, p.liveManifest(), "premise: the proposals stay inside the active extent")
	require.Equal(t, warm.Snapshots, last.Snapshots, "premise: no name changed")
	require.Equal(t, misses, p.storage.processRoots.closureMisses.Load(), "no capture recomputes an unchanged closure")
	require.Contains(t, rootExtentIDs(t, last), g.extent, "the last root still names the survivor's extent")
}
