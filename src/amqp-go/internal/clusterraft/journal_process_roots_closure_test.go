package clusterraft

import (
	"bytes"
	"context"
	"fmt"
	"maps"
	"math/rand"
	"os"
	"path/filepath"
	"slices"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/maxpert/amqp-go/internal/clusterqueue"
	"github.com/stretchr/testify/require"
)

// survivorGroup is a queue Group with one message ("held") that outlives every
// log entry near it, and a "work" queue that rolls disposable traffic.
type survivorGroup struct {
	id         uint64
	group      *Group
	held, work clusterqueue.QueueInfo
	survivor   []byte
	extent     uint64 // the extent that holds the survivor's body
	round      int
}

// pinnedSurvivors is the H-P harness (hp-arch section 3): a rooted process node
// whose Groups compact routinely, so a node index checkpoint covers the extent of
// a body that only a Group snapshot's pins hold.
type pinnedSurvivors struct {
	t       *testing.T
	ctx     context.Context
	dir     string
	node    *journalGroupNode
	output  *journalSegmentOutput
	storage *journalSegmentStorage
	groups  []*survivorGroup
	before  processRecoveryRoot // the root certified before any survivor
	extent  int64               // extent bytes
}

func survivorGroupConfig(dir string, id uint64) Config {
	return Config{ID: 1, GroupID: id, Dir: filepath.Join(dir, fmt.Sprint("group-", id)), Machine: &clusterqueue.Machine{}, TickInterval: -1, ProcessDurability: true}
}

func newPinnedSurvivors(t *testing.T, dir string, hooks journalSegmentHooks, ids ...uint64) *pinnedSurvivors {
	return newPinnedSurvivorsSized(t, dir, 64<<10, hooks, ids...)
}

// punchableExtentBytes leaves a sealed extent room for a dead run of at least
// journalPunchMinRun outside its held spans; 64 KiB extents never have one.
const punchableExtentBytes = 256 << 10

func newPinnedSurvivorsSized(t *testing.T, dir string, extentBytes int64, hooks journalSegmentHooks, ids ...uint64) *pinnedSurvivors {
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	t.Cleanup(cancel)
	hooks.processRoots, hooks.processBootID = true, "kernel-A"
	// The quota is far above the alarm band, so no pressure pass certifies.
	node, err := openSegmentedGroupNode(dir, true, false, extentBytes, 1<<30, nil, hooks)
	require.NoError(t, err)
	node.writer.durability = &journalDurability{}
	t.Cleanup(func() { _ = node.close() })
	p := &pinnedSurvivors{t: t, ctx: ctx, dir: dir, node: node, extent: extentBytes, output: node.writer.file.(*journalSegmentOutput),
		storage: node.reader.(*journalSegmentReader).store}
	for _, id := range ids {
		config := survivorGroupConfig(dir, id)
		config.Peers, config.DeferJournalCommit, config.SnapshotBytes = []uint64{1}, true, 1<<30
		g := &survivorGroup{id: id, group: openTestJournalGroup(t, node, config)}
		require.NoError(t, g.group.Campaign(ctx))
		g.held = p.apply(g, clusterqueue.QueueCommand{Kind: clusterqueue.DeclareQueue, Queue: "held"}).Queue
		g.work = p.apply(g, clusterqueue.QueueCommand{Kind: clusterqueue.DeclareQueue, Queue: "work"}).Queue
		p.apply(g, clusterqueue.QueueCommand{Kind: clusterqueue.OpenQueueSession, Queue: "work", Incarnation: g.work.Incarnation, Session: 1, Owner: "reader", Consumer: true, Prefetch: 1, Deadline: 100})
		require.NoError(t, waitTestLocalWrites(ctx, g.group))
		p.groups = append(p.groups, g)
	}
	p.before = p.certify()
	return p
}

func (p *pinnedSurvivors) apply(g *survivorGroup, command clusterqueue.QueueCommand) clusterqueue.QueueResponse {
	p.t.Helper()
	wire, err := clusterqueue.EncodeCommand(command)
	require.NoError(p.t, err)
	reply, err := g.group.Propose(p.ctx, wire)
	require.NoError(p.t, err)
	result, err := clusterqueue.DecodeResponse(reply)
	require.NoError(p.t, err)
	require.NoError(p.t, result.Err())
	return result
}

func (p *pinnedSurvivors) readRoot() processRecoveryRoot {
	p.t.Helper()
	root, err := readProcessRecoveryRoot(filepath.Join(p.dir, processPhysicalRoot))
	require.NoError(p.t, err)
	return root
}

func (p *pinnedSurvivors) certify() processRecoveryRoot {
	p.t.Helper()
	fence, err := p.node.writer.enqueueEncoded(1, 0, true, nil, func([]byte) error { return nil })
	require.NoError(p.t, err)
	require.NoError(p.t, (<-fence).err)
	return p.readRoot()
}

// snapshot compacts g. A process checkpoint's fence only asks for a root
// (C3), so no root follows unless the schedule or a strict fence publishes one.
func (p *pinnedSurvivors) snapshot(g *survivorGroup) {
	p.t.Helper()
	require.NoError(p.t, g.group.Snapshot(p.ctx))
	require.NoError(p.t, waitTestLocalWrites(p.ctx, g.group))
}

func (p *pinnedSurvivors) activeExtentID() uint64 {
	p.storage.mu.RLock()
	defer p.storage.mu.RUnlock()
	return p.storage.manifest.extents[len(p.storage.manifest.extents)-1].id
}

// pinnedExtents returns the extents that hold a span pinned by g's blobs.
func (p *pinnedSurvivors) pinnedExtents(g *survivorGroup) []uint64 {
	p.storage.mu.RLock()
	defer p.storage.mu.RUnlock()
	var ids []uint64
	extents := p.storage.manifest.extents
	for owner, pins := range p.storage.pins {
		if owner.group != g.id {
			continue
		}
		for _, span := range pins.spans {
			at := sort.Search(len(extents), func(i int) bool { return extents[i].base > span.start }) - 1
			if !slices.Contains(ids, extents[at].id) {
				ids = append(ids, extents[at].id)
			}
		}
	}
	slices.Sort(ids)
	return ids
}

// publishSurvivor publishes g's survivor and compacts g so that only its
// snapshot's pins hold the body. Fenced, a strict fence roots right after the
// checkpoint; unfenced, the checkpoint's own un-waited fence is the only one.
func (p *pinnedSurvivors) publishSurvivor(g *survivorGroup, unfenced bool) {
	p.t.Helper()
	g.survivor = bytes.Repeat([]byte{0xa0 + byte(g.id)}, 24<<10)
	before := p.readRoot()
	p.apply(g, clusterqueue.QueueCommand{Kind: clusterqueue.PublishMessage, Queue: "held", Incarnation: g.held.Incarnation, Body: g.survivor})
	p.snapshot(g)
	if unfenced {
		require.Equal(p.t, before, p.readRoot(), "an unfenced checkpoint publishes no root")
	} else {
		require.Greater(p.t, p.certify().End, before.End, "the fence after the survivor's checkpoint must certify")
	}
	extents := p.pinnedExtents(g)
	require.Len(p.t, extents, 1, "only the survivor's body is pinned")
	g.extent = extents[0]
}

// roll publishes, consumes and acks one disposable message on g, then compacts.
func (p *pinnedSurvivors) roll(g *survivorGroup) {
	p.t.Helper()
	p.churn(g)
	p.snapshot(g)
}

// churn publishes, consumes and acks one disposable message on g.
func (p *pinnedSurvivors) churn(g *survivorGroup) {
	p.t.Helper()
	body := bytes.Repeat([]byte{byte(g.round + 1)}, 24<<10)
	p.apply(g, clusterqueue.QueueCommand{Kind: clusterqueue.PublishMessage, Queue: "work", Incarnation: g.work.Incarnation, Body: body})
	op := clusterqueue.QueueCommand{Kind: clusterqueue.ClaimMessage, Queue: "work", Incarnation: g.work.Incarnation, Session: 1, Owner: "reader", Sequence: uint64(2*g.round + 1)}
	delivery := p.apply(g, op).Result.Delivery
	require.Equal(p.t, body, delivery.Body)
	op.Kind, op.Sequence, op.Attempt = clusterqueue.AckMessage, op.Sequence+1, delivery.Attempt
	p.apply(g, op)
	g.round++
}

// covered reports whether the installed index covers every extent and no log
// entry owns any of them.
func (p *pinnedSurvivors) covered(ids ...uint64) bool {
	p.storage.mu.RLock()
	defer p.storage.mu.RUnlock()
	manifest := p.storage.manifest
	if !manifest.checkpoint.valid() {
		return false
	}
	cutoff, err := manifest.cutoff(manifest.checkpoint.sequence, manifest.checkpoint.end)
	require.NoError(p.t, err)
	for _, id := range ids {
		if len(p.storage.checkpointOwners[id]) != 0 || !slices.ContainsFunc(manifest.extents[:cutoff], func(e journalSegmentExtent) bool { return e.id == id }) {
			return false
		}
	}
	return true
}

// rollUntilCovered rolls the first Group's traffic until the index covers ids,
// calling each after every round.
func (p *pinnedSurvivors) rollUntilCovered(each func(), ids ...uint64) {
	p.t.Helper()
	g := p.groups[0]
	for !p.covered(ids...) {
		require.Less(p.t, g.round, 96, "routine rolling must install an index checkpoint covering %v", ids)
		p.roll(g)
		if each != nil {
			each()
		}
	}
}

func rootExtentIDs(t *testing.T, root processRecoveryRoot) []uint64 {
	t.Helper()
	manifest, err := decodeJournalSegmentManifest(root.Manifest)
	require.NoError(t, err)
	var ids []uint64
	for _, e := range manifest.extents {
		ids = append(ids, e.id)
	}
	return ids
}

// requireFinalRoot checks that last is a later root with an index, and logs it.
func (p *pinnedSurvivors) requireFinalRoot(last processRecoveryRoot, certificates int) {
	p.t.Helper()
	require.Zero(p.t, p.output.pressurePasses.Load(), "the proof needs an unpressured quota")
	require.Greater(p.t, last.End, p.before.End, "later certificates must move the root")
	manifest, err := decodeJournalSegmentManifest(last.Manifest)
	require.NoError(p.t, err)
	require.True(p.t, manifest.checkpoint.valid(), "the final root must carry an index checkpoint")
	var survivors []uint64
	for _, g := range p.groups {
		survivors = append(survivors, g.extent)
	}
	p.t.Logf("certificates=%d rounds=%d survivor extents=%v root extents=%v", certificates, p.groups[0].round, survivors, rootExtentIDs(p.t, last))
}

// requireHostReset opens image as another kernel boot would and checks every
// Group's held queue: the survivor reads back when present, or the queue is
// empty when the image's root predates it.
func (p *pinnedSurvivors) requireHostReset(image string, present bool) {
	p.t.Helper()
	restoredNode, err := openSegmentedGroupNode(image, false, false, p.extent, 1<<30, nil, journalSegmentHooks{processRoots: true, processBootID: "kernel-B"})
	require.NoError(p.t, err, "a host reset must open the last certified closure")
	restoredNode.writer.durability = &journalDurability{}
	p.t.Cleanup(func() { _ = restoredNode.close() })
	for _, g := range p.groups {
		restored := openTestJournalGroup(p.t, restoredNode, survivorGroupConfig(image, g.id))
		require.NoError(p.t, restored.Campaign(p.ctx))
		r := &survivorGroup{id: g.id, group: restored}
		ready := p.apply(r, clusterqueue.QueueCommand{Kind: clusterqueue.DescribeQueue, Queue: "held"}).Queue.Ready
		if !present {
			require.Zero(p.t, ready, "group %d: the root predates the survivor", g.id)
			continue
		}
		require.EqualValues(p.t, 1, ready, "group %d", g.id)
		p.apply(r, clusterqueue.QueueCommand{Kind: clusterqueue.OpenQueueSession, Queue: "held", Incarnation: g.held.Incarnation, Session: 1, Owner: "survivor-reader", Consumer: true, Prefetch: 1, Deadline: 100})
		delivery := p.apply(r, clusterqueue.QueueCommand{Kind: clusterqueue.ClaimMessage, Queue: "held", Incarnation: g.held.Incarnation, Session: 1, Owner: "survivor-reader", Sequence: 1}).Result.Delivery
		require.Equal(p.t, g.survivor, delivery.Body, "group %d: the certified snapshot's pinned body must survive a host reset", g.id)
	}
}

// requirePinnedSurvivorAcrossHostReset is T-HP (fenced: a root at every
// checkpoint) and T-HP2 (unfenced: the first root after the survivor comes after
// its Snap record, a rotation and an index install that covers its extent).
func requirePinnedSurvivorAcrossHostReset(t *testing.T, unfenced bool) {
	noRootSchedule(t) // the roots are the test's own strict fences
	p := newPinnedSurvivors(t, t.TempDir(), journalSegmentHooks{}, 11)
	g := p.groups[0]
	p.publishSurvivor(g, unfenced)
	certificates := 0
	var last processRecoveryRoot
	if unfenced {
		p.rollUntilCovered(nil, g.extent)
		require.Equal(t, p.before, p.readRoot(), "no root may move between the Snap record and the index install")
		last, certificates = p.certify(), 1
	} else {
		p.rollUntilCovered(func() { last, certificates = p.certify(), certificates+1 }, g.extent)
		// Several more certificates after coverage, each with more rolling between.
		for range 3 {
			p.roll(g)
			last, certificates = p.certify(), certificates+1
		}
	}
	p.requireFinalRoot(last, certificates)
	p.requireHostReset(copyPrototypeImage(t, p.dir), true)
}

// rootCapture takes power-cut images at the two steps of a root's publication:
// after the temp root file is fsynced (before its rename) and after the
// directory fsync that follows the rename.
type rootCapture struct {
	t                     *testing.T
	disk                  *powerLossDisk
	armed, renamed        atomic.Bool
	atTempSync, atDirSync string
}

func newRootCapture(t *testing.T, dir string) (*rootCapture, journalSegmentHooks) {
	c := &rootCapture{t: t, disk: newPowerLossDisk(dir)}
	hooks := journalSegmentHooks{
		syncFile: func(file *os.File) error {
			if err := c.disk.syncFile(file); err != nil {
				return err
			}
			if c.armed.Load() && strings.HasPrefix(filepath.Base(file.Name()), processRootTempPrefix) {
				c.atTempSync = c.disk.powerCut(c.t)
				c.renamed.Store(true)
			}
			return nil
		},
		syncDir: func(path string) error {
			if err := c.disk.syncDir(path); err != nil {
				return err
			}
			if c.renamed.CompareAndSwap(true, false) {
				c.armed.Store(false)
				c.atDirSync = c.disk.powerCut(c.t)
			}
			return nil
		},
	}
	return c, hooks
}

// T-HP4 (hp-arch section 3): T-HP2's shape on a power-loss disk. The images
// before the rename open at the old root, without the survivor; the images
// after the root's directory fsync, and after the certify returns, read the
// survivor back. This is the test that sees a body extent named but not synced.
func TestProcessRootSyncsPinnedBodyExtentBeforePublication(t *testing.T) {
	for name, publish := range map[string]func(p *pinnedSurvivors){
		"certify":    func(p *pinnedSurvivors) { p.certify() },
		"activation": func(p *pinnedSurvivors) { require.NoError(t, p.node.writer.requireFullDurability()) },
	} {
		t.Run(name, func(t *testing.T) {
			dir := t.TempDir()
			capture, hooks := newRootCapture(t, dir)
			p := newPinnedSurvivors(t, dir, hooks, 11)
			g := p.groups[0]
			p.publishSurvivor(g, true)
			p.rollUntilCovered(nil, g.extent)
			require.Equal(t, p.before, p.readRoot(), "no root may move between the Snap record and the index install")
			capture.armed.Store(true)
			publish(p)
			afterReturn := capture.disk.powerCut(t)
			require.NotEmpty(t, capture.atTempSync, "the root's temp file was fsynced")
			require.NotEmpty(t, capture.atDirSync, "the root's rename was directory-fsynced")
			p.requireFinalRoot(p.readRoot(), 1)
			t.Run("at root temp sync", func(t *testing.T) { p.t = t; p.requireHostReset(capture.atTempSync, false) })
			t.Run("after root directory sync", func(t *testing.T) { p.t = t; p.requireHostReset(capture.atDirSync, true) })
			t.Run("after certify returns", func(t *testing.T) { p.t = t; p.requireHostReset(afterReturn, true) })
		})
	}
}

// T-HP5: two Groups, one survivor each in different extents, one root. A root
// names the extents of every blob it names, not only the first.
func TestProcessRootKeepsEveryNamedBlobsBodyExtents(t *testing.T) {
	p := newPinnedSurvivors(t, t.TempDir(), journalSegmentHooks{}, 11, 12)
	first, second := p.groups[0], p.groups[1]
	p.publishSurvivor(first, false)
	for p.activeExtentID() == first.extent {
		require.Less(t, first.round, 96, "rolling must rotate past the first survivor's extent")
		p.roll(first)
	}
	p.publishSurvivor(second, false)
	require.NotEqual(t, first.extent, second.extent)
	certificates := 0
	var last processRecoveryRoot
	p.rollUntilCovered(func() { last, certificates = p.certify(), certificates+1 }, first.extent, second.extent)
	p.roll(first)
	last, certificates = p.certify(), certificates+1
	p.requireFinalRoot(last, certificates)
	p.requireHostReset(copyPrototypeImage(t, p.dir), true)
}

// T-HP6 (hp-arch 2.7 variant b): a root names exactly the blobs it names, not
// every registered one. A drained backlog's extents leave with the blob that
// pinned them, in the first root after the drain.
func TestProcessRootReleasesBodyExtentsWithTheirBlob(t *testing.T) {
	p := newPinnedSurvivors(t, t.TempDir(), journalSegmentHooks{}, 11)
	g := p.groups[0]
	first := p.activeExtentID()
	var backlog int
	for p.activeExtentID() < first+6 {
		require.Less(t, backlog, 64)
		p.apply(g, clusterqueue.QueueCommand{Kind: clusterqueue.PublishMessage, Queue: "held", Incarnation: g.held.Incarnation, Body: bytes.Repeat([]byte{byte(backlog)}, 24<<10)})
		backlog++
	}
	p.snapshot(g)
	extents := p.pinnedExtents(g)
	require.GreaterOrEqual(t, len(extents), 6, "the backlog blob pins six extents")
	named := p.certify()
	require.Len(t, named.Snapshots, 1, "the root names the backlog blob")
	p.apply(g, clusterqueue.QueueCommand{Kind: clusterqueue.OpenQueueSession, Queue: "held", Incarnation: g.held.Incarnation, Session: 1, Owner: "drain", Consumer: true, Prefetch: 1, Deadline: 100})
	for i := range backlog {
		op := clusterqueue.QueueCommand{Kind: clusterqueue.ClaimMessage, Queue: "held", Incarnation: g.held.Incarnation, Session: 1, Owner: "drain", Sequence: uint64(2*i + 1)}
		delivery := p.apply(g, op).Result.Delivery
		op.Kind, op.Sequence, op.Attempt = clusterqueue.AckMessage, op.Sequence+1, delivery.Attempt
		p.apply(g, op)
	}
	// The drained checkpoint pins nothing, so neither it nor the rolling fences
	// certify: the next root is the first after the drain.
	p.snapshot(g)
	p.rollUntilCovered(nil, extents...)
	require.Equal(t, named, p.readRoot(), "no root moved since the backlog root")
	p.storage.mu.RLock()
	var charged int64
	for _, id := range extents {
		charged += p.storage.extentCharges[id]
	}
	p.storage.mu.RUnlock()
	used := p.storage.quota.usedBytes()
	last := p.certify()
	require.NotEqual(t, named.Snapshots, last.Snapshots)
	for _, id := range extents {
		require.NotContains(t, rootExtentIDs(t, last), id, "the root names no extent of the drained backlog")
		_, err := os.Stat(p.storage.path(id))
		require.ErrorIs(t, err, os.ErrNotExist, "extent %d is reclaimed with its blob", id)
	}
	require.Positive(t, charged)
	require.LessOrEqual(t, p.storage.quota.usedBytes(), used-charged, "the backlog's charge is released in the same certify")
}

// closureTestCheckpoint is an installed index checkpoint reference at a
// sealed extent boundary, valid() as the closure requires.
func closureTestCheckpoint(sequence uint64, end int64) journalSegmentCheckpointRef {
	return journalSegmentCheckpointRef{sequence: sequence, end: end, size: journalCheckpointHeader + journalCheckpointTrailer, name: journalCheckpointPrefix + "1"}
}

// T-HP7: the closure function against an independent model. For random
// manifests, owners, pins and named sets: the closure is the replay extents
// plus every covered extent that a named blob's span touches, a subset of the
// live manifest; a named base the manifest lost is an error; so is an index
// captured before the pins were loaded.
func TestProcessRootClosureIsReplayPlusNamedBodies(t *testing.T) {
	for seed := int64(0); seed < 500; seed++ {
		rng := rand.New(rand.NewSource(seed))
		n := 2 + rng.Intn(8)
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
			completedEnd: base + 4096,
		}
		require.True(t, store.manifest.checkpoint.valid(), "seed %d: the model needs an installed index", seed)
		roots := &journalProcessRoots{}
		store.processRoots = roots
		for _, e := range extents[:cutoff] {
			if rng.Intn(3) == 0 {
				store.checkpointOwners[e.id] = []journalReadRange{{start: e.base, end: e.base + 1}}
			}
		}
		want := map[uint64]bool{}
		for i, e := range extents {
			want[e.id] = i >= cutoff || len(store.checkpointOwners[e.id]) != 0
		}
		named := map[string]uint64{}
		for o := range 1 + rng.Intn(4) {
			name := fmt.Sprint(journalSnapshotPrefix, o)
			group := uint64(1 + rng.Intn(3))
			var pins journalPinSet
			for range rng.Intn(6) {
				i := rng.Intn(n)
				size := extents[i].sealedBytes
				if size == 0 {
					size = 4096
				}
				start := extents[i].base + rng.Int63n(size)
				pins.spans = append(pins.spans, journalRetirementRange{start: start, end: start + 1 + rng.Int63n(extents[i].base+size-start)})
			}
			slices.SortFunc(pins.spans, func(a, b journalRetirementRange) int {
				if a.start != b.start {
					return cmpInt64(a.start, b.start)
				}
				return cmpInt64(a.end, b.end)
			})
			pins.spans = slices.Compact(pins.spans)
			require.NoError(t, store.registerPins(journalPinOwner{group: group, name: name}, pins), "seed %d", seed)
			if rng.Intn(4) != 0 {
				named[name] = group
				for _, span := range pins.spans {
					for _, e := range extents {
						if span.start >= e.base && (e.sealedBytes == 0 || span.start < e.base+e.sealedBytes) {
							want[e.id] = true
						}
					}
				}
			}
		}
		closure, _, err := roots.minimalPhysicalManifest(store, named)
		require.NoError(t, err, "seed %d", seed)
		var got, expected []uint64
		for _, e := range closure.extents {
			require.Contains(t, extents, e, "seed %d: the closure is a subset of the live manifest", seed)
			got = append(got, e.id)
		}
		for _, e := range extents {
			if want[e.id] {
				expected = append(expected, e.id)
			}
		}
		require.Equal(t, expected, got, "seed %d: closure = replay + named bodies", seed)

		// A covered base a named blob pins that the manifest no longer holds is
		// corruption, not a smaller root.
		for name, group := range named {
			pins := store.pins[journalPinOwner{group: group, name: name}]
			if len(pins.bases) == 0 || pins.bases[0] >= extents[cutoff].base {
				continue
			}
			lost := store.manifest
			lost.extents = slices.DeleteFunc(slices.Clone(extents), func(e journalSegmentExtent) bool { return e.base == pins.bases[0] })
			saved := store.manifest
			store.manifest = lost
			_, _, err = roots.minimalPhysicalManifest(store, named)
			store.manifest = saved
			require.ErrorIs(t, err, errJournalCorrupt, "seed %d: a lost pinned extent fails the certify", seed)
			break
		}
		store.pinsLoaded = false
		_, _, err = roots.minimalPhysicalManifest(store, named)
		require.ErrorIs(t, err, errJournalCorrupt, "seed %d: an index before the pins load cannot be certified", seed)
	}
}

// punchLog is a zero-filling punchFile: portable, and a hole reads as zeros as
// it does on Linux. It records each range by file name and file offset.
type punchLog struct {
	mu     sync.Mutex
	ranges map[string][][2]int64
}

func (l *punchLog) punchFile(file *os.File, off, n int64) error {
	if _, err := file.WriteAt(make([]byte, n), off); err != nil {
		return err
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.ranges == nil {
		l.ranges = make(map[string][][2]int64)
	}
	name := filepath.Base(file.Name())
	l.ranges[name] = append(l.ranges[name], [2]int64{off, off + n})
	return nil
}

func (l *punchLog) of(path string) [][2]int64 {
	l.mu.Lock()
	defer l.mu.Unlock()
	return slices.Clone(l.ranges[filepath.Base(path)])
}

// fullPunch runs one full punch pass above the quarter-quota line and waits
// for it to finish.
func (p *pinnedSurvivors) fullPunch() {
	p.t.Helper()
	require.NoError(p.t, p.storage.quota.reserve(300<<20))
	defer p.storage.quota.release(300 << 20)
	// The pass swaps punchFull off under s.mu while it registers its ranges in
	// s.punching, so both clear only once the pass is planned and done.
	p.storage.requestFullPunch()
	require.Eventually(p.t, func() bool {
		p.storage.mu.RLock()
		defer p.storage.mu.RUnlock()
		return !p.storage.punchFull.Load() && len(p.storage.punching) == 0
	}, 5*time.Second, 2*time.Millisecond)
	require.False(p.t, p.storage.punchOff.Load(), "punch must not fail")
}

// survivorSpan returns the single span g's blobs pin.
func (p *pinnedSurvivors) survivorSpan(g *survivorGroup) journalRetirementRange {
	p.storage.mu.RLock()
	defer p.storage.mu.RUnlock()
	var spans []journalRetirementRange
	for owner, pins := range p.storage.pins {
		if owner.group == g.id {
			spans = append(spans, pins.spans...)
		}
	}
	require.Len(p.t, spans, 1)
	return spans[0]
}

func (p *pinnedSurvivors) extentBase(id uint64) int64 {
	p.storage.mu.RLock()
	defer p.storage.mu.RUnlock()
	for _, e := range p.storage.manifest.extents {
		if e.id == id {
			return e.base
		}
	}
	p.t.Fatalf("extent %d is not in the manifest", id)
	return 0
}

// coveredRootedSurvivor runs T-HP's fenced shape until the published root
// holds g's survivor extent as a body extent.
func coveredRootedSurvivor(t *testing.T, hooks journalSegmentHooks) (*pinnedSurvivors, *survivorGroup, processRecoveryRoot) {
	p := newPinnedSurvivorsSized(t, t.TempDir(), punchableExtentBytes, hooks, 11)
	g := p.groups[0]
	p.publishSurvivor(g, false)
	var last processRecoveryRoot
	p.rollUntilCovered(func() { last = p.certify() }, g.extent)
	p.roll(g)
	last = p.certify()
	require.Contains(t, rootExtentIDs(t, last), g.extent, "the root names the survivor's body extent")
	return p, g, last
}

// T-HP8 (HP-2): punch reaches a body extent of the published root, outside the
// held span, and recovery at that root still reads the survivor.
func TestProcessRootPunchesBodyExtentOutsideHeldSpans(t *testing.T) {
	setPunchVars(t, 4096, 4096)
	punches := &punchLog{}
	p, g, root := coveredRootedSurvivor(t, journalSegmentHooks{punchFile: punches.punchFile})
	span, base := p.survivorSpan(g), p.extentBase(g.extent)
	p.fullPunch()
	holes := punches.of(p.storage.path(g.extent))
	require.NotEmpty(t, holes, "punch must take holes in a body extent of the root")
	for _, hole := range holes {
		require.False(t, hole[0] < span.end-base && span.start-base < hole[1], "hole %v overlaps the held span [%d,%d)", hole, span.start-base, span.end-base)
	}
	require.Equal(t, root, p.readRoot())
	p.requireHostReset(copyPrototypeImage(t, p.dir), true)
}

// T-HP9 (HP-2): the root names B_old; the survivor is consumed and B_new
// replaces B_old with no new root. A full punch pass and reclaim must leave
// recovery at the old root able to read the message.
func TestProcessRootKeepsRetiredBlobBodiesUntilTheNextRoot(t *testing.T) {
	setPunchVars(t, 4096, 4096)
	punches := &punchLog{}
	p, g, root := coveredRootedSurvivor(t, journalSegmentHooks{punchFile: punches.punchFile})
	p.apply(g, clusterqueue.QueueCommand{Kind: clusterqueue.OpenQueueSession, Queue: "held", Incarnation: g.held.Incarnation, Session: 1, Owner: "consumer", Consumer: true, Prefetch: 1, Deadline: 100})
	op := clusterqueue.QueueCommand{Kind: clusterqueue.ClaimMessage, Queue: "held", Incarnation: g.held.Incarnation, Session: 1, Owner: "consumer", Sequence: 1}
	delivery := p.apply(g, op).Result.Delivery
	require.Equal(t, g.survivor, delivery.Body)
	op.Kind, op.Sequence, op.Attempt = clusterqueue.AckMessage, 2, delivery.Attempt
	p.apply(g, op)
	p.snapshot(g)
	p.fullPunch()
	require.NoError(t, reclaimSealedFilesNow(p.output))
	require.Equal(t, root, p.readRoot(), "no new root: recovery still selects the root that names B_old")
	p.requireHostReset(copyPrototypeImage(t, p.dir), true)
}

// T-HP10 (HP-2): the root's index makes extent X an owner. The owning Group
// compacts and a newer live index drops X's ownership, but the root still
// replays X, so punch must leave it whole.
func TestProcessRootReplayExtentStaysWholeAfterLiveOwnershipMoves(t *testing.T) {
	setPunchVars(t, 4096, 4096)
	punches := &punchLog{}
	p := newPinnedSurvivorsSized(t, t.TempDir(), punchableExtentBytes, journalSegmentHooks{punchFile: punches.punchFile}, 11, 12)
	roller, owner := p.groups[0], p.groups[1]
	// The roller's survivor gives the pass a body extent it may punch, so the
	// exemption of X is observed against a punch that happens. It goes past
	// the first extent, which the owner's opening entries make a replay extent.
	for first := p.activeExtentID(); p.activeExtentID() == first; {
		require.Less(t, roller.round, 96, "rolling must seal the first extent")
		p.roll(roller)
	}
	p.publishSurvivor(roller, false)
	for p.activeExtentID() == roller.extent {
		require.Less(t, roller.round, 96, "rolling must seal the survivor's extent")
		p.roll(roller)
	}
	x := p.activeExtentID()
	// Entries with no body: only replay can restore them.
	p.apply(owner, clusterqueue.QueueCommand{Kind: clusterqueue.DeclareQueue, Queue: "x"})
	require.NoError(t, waitTestLocalWrites(p.ctx, owner.group))
	ownedCovered := func() bool {
		p.storage.mu.RLock()
		defer p.storage.mu.RUnlock()
		manifest := p.storage.manifest
		if !manifest.checkpoint.valid() || len(p.storage.checkpointOwners[x]) == 0 {
			return false
		}
		cutoff, err := manifest.cutoff(manifest.checkpoint.sequence, manifest.checkpoint.end)
		require.NoError(t, err)
		return slices.ContainsFunc(manifest.extents[:cutoff], func(e journalSegmentExtent) bool { return e.id == x })
	}
	for !ownedCovered() {
		require.Less(t, roller.round, 96, "rolling must cover X while the owner Group retains its entries")
		p.roll(roller)
	}
	root := p.certify()
	require.Contains(t, rootExtentIDs(t, root), x)
	p.snapshot(owner)
	p.rollUntilCovered(nil, x)
	require.Equal(t, root, p.readRoot(), "no root moved since the root that replays X")
	p.fullPunch()
	require.NotEmpty(t, punches.of(p.storage.path(roller.extent)), "the pass punches the survivor's body extent")
	require.Empty(t, punches.of(p.storage.path(x)), "the root replays X whole")
	image := copyPrototypeImage(t, p.dir)
	restoredNode, err := openSegmentedGroupNode(image, false, false, p.extent, 1<<30, nil, journalSegmentHooks{processRoots: true, processBootID: "kernel-B"})
	require.NoError(t, err, "a host reset must open the root that replays X")
	restoredNode.writer.durability = &journalDurability{}
	t.Cleanup(func() { _ = restoredNode.close() })
	restored := &survivorGroup{id: owner.id, group: openTestJournalGroup(t, restoredNode, survivorGroupConfig(image, owner.id))}
	require.NoError(t, restored.group.Campaign(p.ctx))
	p.apply(restored, clusterqueue.QueueCommand{Kind: clusterqueue.DescribeQueue, Queue: "x"})
}

// T-HP11 (hp-arch 2.4, HP-3): a root whose closure omits a pinned body extent
// cannot open, and recovery deletes nothing before it knows that: the omitted
// extent's file is still on disk after the failed open.
func TestProcessRootRecoveryKeepsUnselectedExtentUntilPinsLoad(t *testing.T) {
	p := newPinnedSurvivors(t, t.TempDir(), journalSegmentHooks{}, 11)
	g := p.groups[0]
	p.publishSurvivor(g, false)
	p.rollUntilCovered(nil, g.extent)
	root := p.certify()
	require.Contains(t, rootExtentIDs(t, root), g.extent, "the root names the survivor's body extent")
	image := copyPrototypeImage(t, p.dir)
	manifest, err := decodeJournalSegmentManifest(root.Manifest)
	require.NoError(t, err)
	manifest.extents = slices.DeleteFunc(manifest.extents, func(e journalSegmentExtent) bool { return e.id == g.extent })
	root.Manifest, err = manifest.encode()
	require.NoError(t, err)
	codec := &journalProcessRoots{dir: image, strict: journalSegmentHooks{syncFile: syncJournalFile, syncDir: syncDirectory}}
	require.NoError(t, codec.writeRoot(processPhysicalRoot, root, true))
	_, err = openSegmentedGroupNode(image, false, false, p.extent, 1<<30, nil, journalSegmentHooks{processRoots: true, processBootID: "kernel-B"})
	require.ErrorIs(t, err, errJournalCorrupt, "a root that omits a pinned body extent cannot open")
	_, err = os.Stat(filepath.Join(image, filepath.Base(p.storage.path(g.extent))))
	require.NoError(t, err, "recovery unlinks no extent before the snapshot pins load")
}

// extentSyncs counts fsyncs of journal extents by file name.
type extentSyncs struct {
	mu     sync.Mutex
	counts map[uint64]int
}

func newExtentSyncs() (*extentSyncs, journalSegmentHooks) {
	c := &extentSyncs{counts: make(map[uint64]int)}
	return c, journalSegmentHooks{syncFile: func(file *os.File) error {
		if err := syncJournalFile(file); err != nil {
			return err
		}
		if id, ok := journalExtentID(filepath.Base(file.Name())); ok {
			c.mu.Lock()
			c.counts[id]++
			c.mu.Unlock()
		}
		return nil
	}}
}

func (c *extentSyncs) snapshot() map[uint64]int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return maps.Clone(c.counts)
}

// P-HP2 and P-HP3 (hp-arch section 3): naming body extents adds no fsync per
// root. An extent is fsynced when a root first takes it; every later root that
// keeps it carries that fence over, whether it keeps it for replay or for a
// pinned body.
func TestProcessRootSyncsEachCertifiedExtentOnce(t *testing.T) {
	for name, tc := range map[string]struct {
		backlog, certifies int
	}{
		"keeps-up": {backlog: 0, certifies: 16}, // P-HP2: one survivor, the consumer keeps up
		"backlog":  {backlog: 8, certifies: 8},  // P-HP3: K = 8 pinned extents
	} {
		t.Run(name, func(t *testing.T) {
			syncs, hooks := newExtentSyncs()
			p := newPinnedSurvivors(t, t.TempDir(), hooks, 11)
			g := p.groups[0]
			if tc.backlog == 0 {
				p.publishSurvivor(g, false)
			} else {
				first := p.activeExtentID()
				for i := 0; p.activeExtentID() < first+uint64(tc.backlog); i++ {
					require.Less(t, i, 96)
					p.apply(g, clusterqueue.QueueCommand{Kind: clusterqueue.PublishMessage, Queue: "held", Incarnation: g.held.Incarnation, Body: bytes.Repeat([]byte{byte(i)}, 24<<10)})
				}
				p.snapshot(g)
			}
			pinned := p.pinnedExtents(g)
			require.GreaterOrEqual(t, len(pinned), max(1, tc.backlog))
			// The first root after coverage names the pinned extents as bodies.
			p.rollUntilCovered(func() { p.certify() }, pinned...)
			total, misses := 0, []int64{}
			for range tc.certifies {
				sealed := p.activeExtentID()
				before := syncs.snapshot()
				missed := p.storage.processRoots.closureMisses.Load()
				p.roll(g)
				root := p.certify()
				misses = append(misses, p.storage.processRoots.closureMisses.Load()-missed) // P-CL2
				require.Subset(t, rootExtentIDs(t, root), pinned, "every root names the pinned extents")
				for id, n := range syncs.snapshot() {
					if id < sealed {
						require.Equal(t, before[id], n, "extent %d was certified before; a later root carries its fence over", id)
					}
					total += n - before[id]
				}
			}
			t.Logf("pinned=%d extent syncs over %d roots=%d closure misses per root=%v", len(pinned), tc.certifies, total, misses)
		})
	}
}

// P-CL1 (closure-arch section 5): one capture through selectPhysicalClosure
// for many named blobs that each pin many covered extents. 512 covered extents,
// none an index owner, and an active suffix extent; blob b pins one span in each
// of `extents` consecutive extents from b*extents. hit is served by the memo;
// miss clears the memo first and computes the closure in full.
func BenchmarkSelectPhysicalClosure(b *testing.B) {
	for _, shape := range []struct{ blobs, extents int }{{33, 256}, {1025, 4}} {
		for _, mode := range []string{"hit", "miss"} {
			b.Run(fmt.Sprintf("blobs=%d/extents=%d/%s", shape.blobs, shape.extents, mode), func(b *testing.B) {
				const covered, size = 512, 1 << 20
				extents := make([]journalSegmentExtent, covered+1)
				for i := range extents {
					extents[i] = journalSegmentExtent{id: uint64(1 + i), firstSequence: uint64(1 + 10*i), base: int64(i) * size, sealedBytes: size}
				}
				extents[covered].sealedBytes = 0
				store := &journalSegmentStorage{
					pinsLoaded:       true,
					pins:             make(map[journalPinOwner]journalPinSet),
					checkpointOwners: journalCheckpointOwnerSpans{},
					manifest: journalSegmentManifest{extentBytes: size, extents: extents,
						checkpoint: closureTestCheckpoint(extents[covered].firstSequence-1, extents[covered].base)},
					completedEnd: extents[covered].base + 4096,
				}
				roots := &journalProcessRoots{}
				store.processRoots = roots
				index := &journalAppendIndex{shadow: journalGroupNode{groups: make(map[uint64]*journalGroupState, shape.blobs)}}
				for blob := range shape.blobs {
					var pins journalPinSet
					for k := range shape.extents {
						at := int64((blob*shape.extents + k) % covered)
						pins.spans = append(pins.spans, journalRetirementRange{start: at*size + 64, end: at*size + 128})
					}
					slices.SortFunc(pins.spans, func(x, y journalRetirementRange) int { return cmpInt64(x.start, y.start) })
					name := fmt.Sprint(journalSnapshotPrefix, blob)
					require.NoError(b, store.registerPins(journalPinOwner{group: uint64(blob), name: name}, pins))
					index.shadow.groups[uint64(blob)] = &journalGroupState{snapshot: journalSnapshotRef{name: name}}
				}
				w := &journalSegmentOutput{store: store, index: index, nextSequence: 1}
				_, _, _, err := roots.selectPhysicalClosure(w)
				require.NoError(b, err)
				b.ReportAllocs()
				for b.Loop() {
					if mode == "miss" {
						roots.closure = journalClosureMemo{}
					}
					if _, _, _, err := roots.selectPhysicalClosure(w); err != nil {
						b.Fatal(err)
					}
				}
			})
		}
	}
}
