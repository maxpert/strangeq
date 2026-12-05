package clusterraft

import (
	"bytes"
	"errors"
	"hash/crc32"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/maxpert/amqp-go/internal/clusterproposal"
	"github.com/stretchr/testify/require"
	"go.etcd.io/raft/v3"
	pb "go.etcd.io/raft/v3/raftpb"
	"google.golang.org/protobuf/proto"
)

func pinFixtureStore(t *testing.T, hold bool) (*journalSegmentOutput, *journalSegmentReader, int64) {
	t.Helper()
	dir, first, _, _ := seedRetainedCheckpointFixture(t)
	extentBytes := int64(len(first))
	output, reader, _ := openTestRetainedJournalSegments(t, dir, false, extentBytes, 4096,
		journalSegmentHooks{holdReclaimForPins: hold}, nil)
	_, err := installJournalSegmentCheckpointFixture(output, reader, 1, extentBytes)
	require.NoError(t, err)
	return output, reader, extentBytes
}

func TestReclaimRefusedBeforePinsLoaded(t *testing.T) {
	output, reader, _ := pinFixtureStore(t, true)
	store := reader.store
	old := store.path(manifestExtents(store)[0].id)
	require.FileExists(t, old)
	require.False(t, store.pinsLoaded)

	require.NoError(t, reclaimSealedFilesNow(output))
	require.FileExists(t, old, "no extent may be removed before pins are loaded")

	store.mu.Lock()
	store.pinsLoaded = true
	store.mu.Unlock()
	require.NoError(t, reclaimSealedFilesNow(output))
	require.NoFileExists(t, old)
}

func TestReclaimSkipsPinnedExtents(t *testing.T) {
	output, reader, extentBytes := pinFixtureStore(t, false)
	store := reader.store
	old := store.path(manifestExtents(store)[0].id)
	owner := journalPinOwner{group: 11, name: "raft-snap-a"}
	require.NoError(t, store.registerPins(owner, journalPinSet{spans: []journalRetirementRange{{start: 10, end: 20}}}))
	require.Contains(t, store.retentionSummary(), "1 by snapshot pins")

	require.NoError(t, reclaimSealedFilesNow(output))
	require.FileExists(t, old, "a pinned span holds its extent")

	store.releasePins(owner)
	require.NotContains(t, store.retentionSummary(), "1 by snapshot pins")
	require.NoError(t, reclaimSealedFilesNow(output))
	require.NoFileExists(t, old)
	require.Equal(t, extentBytes, manifestExtents(store)[0].base)
}

func TestRetentionSummaryCountsProcessRoots(t *testing.T) {
	_, reader, _ := pinFixtureStore(t, false)
	store := reader.store
	require.Contains(t, store.retentionSummary(), "0 by process roots")
	store.processRoots = &journalProcessRoots{physicalManifest: journalSegmentManifest{extents: manifestExtents(store)[:1]}}
	require.Contains(t, store.retentionSummary(), "1 by process roots")
}

func TestRegisterPinsValidatesAndMerges(t *testing.T) {
	_, reader, extentBytes := pinFixtureStore(t, false)
	store := reader.store
	span := func(start, end int64) journalPinSet {
		return journalPinSet{spans: []journalRetirementRange{{start: start, end: end}}}
	}
	require.ErrorIs(t, store.registerPins(journalPinOwner{1, "raft-snap-x"}, span(0, 2*extentBytes+1)), errJournalCorrupt, "beyond completed journal")
	require.ErrorIs(t, store.registerPins(journalPinOwner{1, "raft-snap-x"}, span(5, 5)), errJournalCorrupt)
	require.ErrorIs(t, store.registerPins(journalPinOwner{1, "raft-snap-x"}, span(-1, 5)), errJournalCorrupt)
	require.Empty(t, pinsSnapshot(store), "a rejected registration leaves nothing behind")

	blob := journalPinOwner{1, "raft-snap-b"}
	require.NoError(t, store.registerPins(blob, span(0, 10)))
	require.NoError(t, store.registerPins(blob, span(0, 10)), "identical set is a no-op")
	require.ErrorIs(t, store.registerPins(blob, span(0, 11)), errJournalCorrupt, "a blob never changes its pins")
	require.Equal(t, span(0, 10), pinsSnapshot(store)[blob])

	xfer := journalPinOwner{1, "xfer:7"}
	require.NoError(t, store.registerPins(xfer, journalPinSet{spans: []journalRetirementRange{{start: 10, end: 20}}}))
	require.NoError(t, store.registerPins(xfer, journalPinSet{spans: []journalRetirementRange{{start: 0, end: 5}, {start: 10, end: 20}}}))
	require.Equal(t, journalPinSet{
		spans: []journalRetirementRange{{start: 0, end: 20}}, // the union, coalesced (I6)
	}, pinsSnapshot(store)[xfer])

	store.releasePins(journalPinOwner{9, "raft-snap-unknown"})
	require.Len(t, pinsSnapshot(store), 2)
	store.releasePins(blob)
	store.releasePins(xfer)
	require.Empty(t, pinsSnapshot(store))
}

func pinTestRefsFor(t *testing.T, node *journalGroupNode, span journalRetirementRange, offsets ...uint32) []clusterproposal.BodyRef {
	t.Helper()
	var refs []clusterproposal.BodyRef
	for _, offset := range offsets {
		raw := make([]byte, 256)
		require.NoError(t, readJournalAt(node.reader, raw, span.start+int64(offset)))
		refs = append(refs, clusterproposal.BodyRef{
			SpanStart: span.start, SpanEnd: span.end, Offset: offset, Size: uint32(len(raw)), CRC: crc32.Checksum(raw, journalChecksum),
		})
	}
	return refs
}

func requirePinnedRefsReadable(t *testing.T, node *journalGroupNode, refs []clusterproposal.BodyRef) {
	t.Helper()
	for _, ref := range refs {
		raw := make([]byte, ref.Size)
		require.NoError(t, readJournalAt(node.reader, raw, ref.SpanStart+int64(ref.Offset)), "pinned body %+v must still be on disk", ref)
		require.Equal(t, ref.CRC, crc32.Checksum(raw, journalChecksum))
	}
}

func TestUnlinkReleasesPins(t *testing.T) {
	env := newPinEnv(t, journalSegmentHooks{})
	refs := pinTestRefsFor(t, env.node, env.firstSpan(), 100, 700)
	ref := env.checkpoint(1, refs)
	store := env.node.pinStore()
	owner := journalPinOwner{group: env.groupID, name: ref.name}
	require.Contains(t, pinsSnapshot(store), owner)
	size := env.node.snapshotBytes.Load()

	// A failed remove changes neither accounting nor pins.
	path := filepath.Join(env.node.dir, ref.name)
	saved := path + ".saved"
	require.NoError(t, os.Rename(path, saved))
	require.NoError(t, os.Mkdir(path, 0700))
	require.NoError(t, os.WriteFile(filepath.Join(path, "child"), []byte("x"), 0600))
	require.Error(t, env.node.unlinkSnapshot(owner.group, owner.name))
	require.Contains(t, pinsSnapshot(store), owner)
	require.Equal(t, size, env.node.snapshotBytes.Load())
	require.NoError(t, os.RemoveAll(path))
	require.NoError(t, os.Rename(saved, path))

	require.NoError(t, env.node.unlinkSnapshot(owner.group, owner.name))
	require.NoFileExists(t, path)
	require.NotContains(t, pinsSnapshot(store), owner)
	require.Equal(t, size-int64(ref.size), env.node.snapshotBytes.Load())
	require.NoError(t, env.node.unlinkSnapshot(owner.group, owner.name), "an already-removed blob is not an error")
}

func TestRefCheckpointReplacementReleasesPreviousPins(t *testing.T) {
	env := newPinEnv(t, journalSegmentHooks{})
	first := env.checkpoint(2, pinTestRefsFor(t, env.node, env.firstSpan(), 100))
	second := env.checkpoint(1, pinTestRefsFor(t, env.node, env.firstSpan(), 900))
	store := env.node.pinStore()
	require.NotContains(t, pinsSnapshot(store), journalPinOwner{group: env.groupID, name: first.name}, "the replaced blob is unlinked and unpinned")
	require.Contains(t, pinsSnapshot(store), journalPinOwner{group: env.groupID, name: second.name})
	require.NoFileExists(t, filepath.Join(env.node.dir, first.name))
	require.Len(t, pinsSnapshot(store), 1)
	require.True(t, strings.HasPrefix(second.name, journalSnapshotPrefix))
}

// pinsSnapshot and manifestExtents copy store state under the lock, so a test
// can assert on it while the writer runs.
func pinsSnapshot(s *journalSegmentStorage) map[journalPinOwner]journalPinSet {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return maps.Clone(s.pins)
}

func manifestExtents(s *journalSegmentStorage) []journalSegmentExtent {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return slices.Clone(s.manifest.extents)
}

const pinTestExtentBytes = 128 << 10

// pinEnv is a segmented node with one running Raft group (11) that already
// has committed entries spread over at least two journal extents.
type pinEnv struct {
	t       *testing.T
	dir     string
	node    *journalGroupNode
	group   *Group
	groupID uint64
	process bool
}

func openPinNode(t *testing.T, dir string, create bool, hooks journalSegmentHooks) *journalGroupNode {
	t.Helper()
	node, err := openSegmentedGroupNode(dir, create, false, pinTestExtentBytes, 4<<20, nil, hooks)
	require.NoError(t, err)
	node.writer.durability = &journalDurability{}
	return node
}

func openPinGroup(t *testing.T, node *journalGroupNode, id uint64, process bool) *Group {
	t.Helper()
	group := openTestJournalGroup(t, node, Config{
		ID: 1, GroupID: id, Dir: filepath.Join(node.dir, "group"), Peers: []uint64{1},
		Machine: &testMachine{}, TickInterval: -1, ProcessDurability: process, DeferJournalCommit: process,
	})
	require.NoError(t, group.Campaign(t.Context()))
	return group
}

func newPinEnv(t *testing.T, hooks journalSegmentHooks) *pinEnv {
	t.Helper()
	return newPinEnvAt(t, t.TempDir(), &hooks)
}

// newPinEnvAt is newPinEnv in dir, for hooks that record dir's files.
func newPinEnvAt(t *testing.T, dir string, hooks *journalSegmentHooks) *pinEnv {
	t.Helper()
	node := openPinNode(t, dir, true, *hooks)
	t.Cleanup(func() { _ = node.close() })
	env := &pinEnv{t: t, dir: dir, node: node, groupID: 11, process: hooks.processRoots}
	env.group = openPinGroup(t, node, env.groupID, env.process)
	body := make([]byte, 16<<10)
	for len(env.extents()) < 3 {
		_, err := env.group.Propose(t.Context(), body)
		require.NoError(t, err)
	}
	require.NoError(t, waitTestLocalWrites(t.Context(), env.group))
	return env
}

func (e *pinEnv) extents() []journalSegmentExtent {
	store := e.node.pinStore()
	store.mu.RLock()
	defer store.mu.RUnlock()
	return append([]journalSegmentExtent(nil), store.manifest.extents...)
}

// firstSpan is a retirement span covering the whole first extent.
func (e *pinEnv) firstSpan() journalRetirementRange {
	extents := e.extents()
	return journalRetirementRange{start: extents[0].base, end: extents[1].base}
}

// checkpoint stages and journals a ref checkpoint at commit-back, as a
// caller holding g.mu would.
func (e *pinEnv) checkpoint(back uint64, refs []clusterproposal.BodyRef) journalSnapshotRef {
	e.t.Helper()
	e.group.mu.Lock()
	defer e.group.mu.Unlock()
	ref, err := e.stageCheckpointLocked(back, refs)
	require.NoError(e.t, err)
	require.NoError(e.t, e.group.store.persistCheckpoint(ref))
	return ref
}

func (e *pinEnv) stageCheckpointLocked(back uint64, refs []clusterproposal.BodyRef) (journalSnapshotRef, error) {
	s := e.group.store
	index := s.state.hard.GetCommit() - back
	term, err := s.checkpointTerm(index)
	require.NoError(e.t, err)
	return s.stageRefCheckpoint(index, term, s.state.snapshot.metadata.GetConfState(),
		journalSnapshotContainer{configIndex: 1, state: []byte("state"), refs: refs})
}

// churn drives another group until reclaim acts on the shared journal. It
// reports whether the first extent moved. A reclaim pass examines every
// covered extent, the first one included, and drops each it may; so once any
// other extent is gone while the first stays, a pass kept the first one.
func churn(t *testing.T, node *journalGroupNode, id uint64, process bool) bool {
	t.Helper()
	other := openPinGroup(t, node, id, process)
	store := node.pinStore()
	seen := map[uint64]bool{}
	body := make([]byte, 24<<10)
	for range 80 {
		for _, extent := range manifestExtents(store) {
			seen[extent.id] = true
		}
		_, err := other.Propose(t.Context(), body)
		require.NoError(t, err)
		require.NoError(t, other.Snapshot(t.Context()))
		extents := manifestExtents(store)
		if extents[0].base > 0 {
			return true
		}
		for kept := range seen {
			if !slices.ContainsFunc(extents, func(e journalSegmentExtent) bool { return e.id == kept }) {
				return false
			}
		}
	}
	t.Fatalf("reclaim never dropped an extent: %v", manifestExtents(store))
	return false
}

func TestPinsLoadedForUnopenedGroupsBeforeReclaim(t *testing.T) {
	// Control: with no container checkpoint the same workload reclaims extent 0.
	control := newPinEnv(t, journalSegmentHooks{})
	require.NoError(t, control.group.Snapshot(t.Context()))
	require.NoError(t, control.group.Close())
	require.NoError(t, control.node.close())
	reopened := openPinNode(t, control.dir, false, journalSegmentHooks{})
	t.Cleanup(func() { _ = reopened.close() })
	require.True(t, churn(t, reopened, 12, false), "the workload must be able to reclaim the first extent")

	env := newPinEnv(t, journalSegmentHooks{})
	refs := pinTestRefsFor(t, env.node, env.firstSpan(), 100, 700, 5000)
	env.checkpoint(0, refs)
	require.NoError(t, env.group.Close())
	require.NoError(t, env.node.close())

	// Group 11 is never opened on the reopened node.
	node := openPinNode(t, env.dir, false, journalSegmentHooks{})
	t.Cleanup(func() { _ = node.close() })
	require.True(t, node.pinStore().pinsLoaded)
	require.Contains(t, pinsSnapshot(node.pinStore()), journalPinOwner{group: env.groupID, name: node.groups[env.groupID].snapshot.name})
	require.False(t, churn(t, node, 12, false), "the pinned first extent must not be reclaimed")
	requirePinnedRefsReadable(t, node, refs)
	require.Zero(t, manifestExtents(node.pinStore())[0].base)

	// The snapshot of the unopened group still resolves to the same container.
	snapshot, err := node.readSnapshot(node.groups[env.groupID].snapshot)
	require.NoError(t, err)
	container, _, err := decodeJournalSnapshotContainer(snapshot.GetData())
	require.NoError(t, err)
	require.Equal(t, refs, container.refs)

	// Finally open G: its container restores and every pinned body reads back.
	machine := newRefTestMachine()
	machine.rawState = true
	group := openTestJournalGroup(t, node, refGroupConfig(node, env.groupID, machine))
	require.Len(t, machine.ids(), len(refs))
	machine.bodiesReadable(t, node)
	require.NoError(t, group.Close())
}

// tryCopyPinDir copies the files named by one listing and one manifest read
// into dst. It reports success only when a second listing and manifest read
// match the first and no file vanished mid-copy.
func tryCopyPinDir(src, dst string) (bool, error) {
	list := func() ([]string, error) {
		entries, err := os.ReadDir(src)
		if err != nil {
			return nil, err
		}
		var names []string
		for _, entry := range entries {
			if entry.Type().IsRegular() && entry.Name() != journalSegmentLockName {
				names = append(names, entry.Name())
			}
		}
		return names, nil
	}
	before, err := list()
	if err != nil {
		return false, err
	}
	manifest1, err := os.ReadFile(filepath.Join(src, journalSegmentManifestName))
	if err != nil {
		return false, nil
	}
	for _, name := range before {
		data := manifest1
		if name != journalSegmentManifestName {
			if data, err = os.ReadFile(filepath.Join(src, name)); err != nil {
				return false, nil
			}
		}
		if err := os.WriteFile(filepath.Join(dst, name), data, 0600); err != nil {
			return false, err
		}
	}
	after, err := list()
	if err != nil {
		return false, err
	}
	manifest2, err := os.ReadFile(filepath.Join(src, journalSegmentManifestName))
	return err == nil && slices.Equal(before, after) && bytes.Equal(manifest1, manifest2), nil
}

// copyPinDir returns a consistent image of a directory the journal writer may
// still be changing, retrying until two listings and manifest reads agree. A
// directory state that never repeats is a harness failure, not a journal image.
func copyPinDir(t *testing.T, src string) string {
	t.Helper()
	for range 100 {
		dst := t.TempDir()
		ok, err := tryCopyPinDir(src, dst)
		require.NoError(t, err)
		if ok {
			return dst
		}
	}
	t.Fatalf("no stable image of %s after 100 attempts", src)
	return ""
}

func snapshotBlobsOnDisk(t *testing.T, dir string) map[string]int64 {
	t.Helper()
	entries, err := os.ReadDir(dir)
	require.NoError(t, err)
	blobs := make(map[string]int64)
	for _, entry := range entries {
		if strings.Contains(entry.Name(), journalSnapshotPrefix) {
			info, err := entry.Info()
			require.NoError(t, err)
			blobs[entry.Name()] = info.Size()
		}
	}
	return blobs
}

// requireRecoveredPins reopens a crash image and checks the recovery
// invariants: only the selected blob survives, only it owns pins, its refs
// read back, and they keep reading back after rotations and reclaims.
func requireRecoveredPins(t *testing.T, image string, group uint64, wantName string, wantRefs []clusterproposal.BodyRef, hooks journalSegmentHooks) *journalGroupNode {
	t.Helper()
	node := openPinNode(t, image, false, hooks)
	t.Cleanup(func() { _ = node.close() })
	require.Equal(t, wantName, node.groups[group].snapshot.name)
	blobs := snapshotBlobsOnDisk(t, image)
	require.Len(t, blobs, 1, "only the recovery blob may remain: %v", blobs)
	require.Contains(t, blobs, wantName)
	require.Equal(t, blobs[wantName], node.snapshotBytes.Load())
	store := node.pinStore()
	require.Len(t, pinsSnapshot(store), 1)
	require.Contains(t, pinsSnapshot(store), journalPinOwner{group: group, name: wantName})
	snapshot, err := node.readSnapshot(node.groups[group].snapshot)
	require.NoError(t, err)
	container, _, err := decodeJournalSnapshotContainer(snapshot.GetData())
	require.NoError(t, err)
	require.Equal(t, wantRefs, container.refs)
	requirePinnedRefsReadable(t, node, container.refs)
	churn(t, node, 12, hooks.processRoots)
	requirePinnedRefsReadable(t, node, container.refs)
	store.mu.RLock()
	first := store.manifest.extents[0].base
	store.mu.RUnlock()
	require.Zero(t, first, "the pinned extent survives rotation and reclaim")
	return node
}

func TestRefCheckpointCrashOrdering(t *testing.T) {
	points := []struct {
		name      string
		afterStep int // 0: crash after the snap record, before reclaimSnapshot(previous)
		recovers2 bool
	}{
		{"after blob is linked", 2, false},
		{"after pins registered", 3, false},
		{"after journal is durable", 4, false},
		{"after snap record, before reclaiming previous", 0, true},
	}
	for _, point := range points {
		t.Run(point.name, func(t *testing.T) {
			env := newPinEnv(t, journalSegmentHooks{})
			span := env.firstSpan()
			refs1 := pinTestRefsFor(t, env.node, span, 100, 700)
			refs2 := pinTestRefsFor(t, env.node, span, 1500, 2500)
			first := env.checkpoint(3, refs1)

			var image string
			if point.afterStep != 0 {
				env.node.stageHook = func(step int) {
					if step == point.afterStep {
						image = copyPinDir(t, env.dir)
					}
				}
			}
			env.group.mu.Lock()
			s := env.group.store
			previous := s.state.snapshot
			second, err := env.stageCheckpointLocked(1, refs2)
			require.NoError(t, err)
			_, err = s.node.persist(s.group, journalGroupOp{kind: journalGroupSnap, snapshot: second})
			require.NoError(t, err)
			if point.afterStep == 0 {
				image = copyPinDir(t, env.dir)
			}
			require.NoError(t, s.state.publishCheckpoint(second))
			s.reclaimSnapshot(previous)
			env.group.mu.Unlock()
			require.NotEmpty(t, image)

			want, wantRefs := first.name, refs1
			if point.recovers2 {
				want, wantRefs = second.name, refs2
			}
			node := requireRecoveredPins(t, image, env.groupID, want, wantRefs, journalSegmentHooks{})
			if !point.recovers2 {
				require.NotContains(t, pinsSnapshot(node.pinStore()), journalPinOwner{group: env.groupID, name: second.name},
					"an orphan blob is swept without its pins ever loading")
			}

			// The uncrashed node completed the same sequence and holds only the new blob.
			store := env.node.pinStore()
			require.Len(t, pinsSnapshot(store), 1)
			require.Contains(t, pinsSnapshot(store), journalPinOwner{group: env.groupID, name: second.name})
		})
	}
}

// powerLossDisk records, through the journal's sync hooks, what a power cut
// would keep: each file's length at its last fsync and each directory's
// entries at its last directory fsync. Files are tracked by inode so a
// rename keeps its synced length. A file's length is read before its fsync
// starts, so bytes a concurrent writer appends during the fsync never count
// as kept. A synced root file's bytes are kept too, so a root replaced by a
// rename that no directory fsync has made durable is still the root a power
// cut leaves.
type powerLossDisk struct {
	mu       sync.Mutex
	dir      string
	lengths  map[uint64]int64
	entries  map[string]uint64
	contents map[uint64][]byte // synced root files, by inode
}

func newPowerLossDisk(dir string) *powerLossDisk {
	return &powerLossDisk{dir: dir, lengths: make(map[uint64]int64), entries: make(map[string]uint64), contents: make(map[uint64][]byte)}
}

func inodeOf(info os.FileInfo) uint64 { return info.Sys().(*syscall.Stat_t).Ino }

func (d *powerLossDisk) syncFile(file *os.File) error {
	info, err := file.Stat()
	if err != nil {
		return err
	}
	if err := syncJournalFile(file); err != nil {
		return err
	}
	var content []byte
	if strings.HasPrefix(filepath.Base(file.Name()), processRootTempPrefix) {
		if content, err = os.ReadFile(file.Name()); err != nil {
			return err
		}
		content = content[:min(int64(len(content)), info.Size())]
	}
	d.mu.Lock()
	ino := inodeOf(info)
	d.lengths[ino] = max(d.lengths[ino], info.Size())
	if content != nil {
		d.contents[ino] = content
	}
	d.mu.Unlock()
	return nil
}

func (d *powerLossDisk) syncDir(path string) error {
	if err := syncDirectory(path); err != nil {
		return err
	}
	if filepath.Clean(path) != filepath.Clean(d.dir) {
		return nil
	}
	files, err := os.ReadDir(path)
	if err != nil {
		return err
	}
	entries := make(map[string]uint64, len(files))
	for _, file := range files {
		if info, err := file.Info(); err == nil && info.Mode().IsRegular() {
			entries[file.Name()] = inodeOf(info)
		}
	}
	d.mu.Lock()
	d.entries = entries
	d.mu.Unlock()
	return nil
}

// powerCut copies the directory as the platter would hold it: entries that
// were never directory-synced vanish and every file keeps only the bytes it
// had at its last fsync. A root file replaced since the last directory fsync
// keeps the bytes it had then.
func (d *powerLossDisk) powerCut(t *testing.T) string {
	t.Helper()
	d.mu.Lock()
	defer d.mu.Unlock()
	image := t.TempDir()
	for name, ino := range d.entries {
		info, err := os.Stat(filepath.Join(d.dir, name))
		if err != nil || inodeOf(info) != ino {
			if kept, ok := d.contents[ino]; ok {
				require.NoError(t, os.WriteFile(filepath.Join(image, name), kept, 0600))
			}
			continue // replaced or removed after the last directory fsync
		}
		data, err := os.ReadFile(filepath.Join(d.dir, name))
		require.NoError(t, err)
		data = data[:min(int64(len(data)), d.lengths[ino])]
		require.NoError(t, os.WriteFile(filepath.Join(image, name), data, 0600))
	}
	return image
}

func fenceJournal(t *testing.T, env *pinEnv) {
	t.Helper()
	env.group.mu.Lock()
	defer env.group.mu.Unlock()
	s := env.group.store
	_, err := s.node.persist(s.group, journalGroupOp{kind: journalGroupReady, hard: proto.CloneOf(s.state.hard)})
	require.NoError(t, err)
}

func TestProcessModePowerLossKeepsPinnedSpans(t *testing.T) {
	disk := newPowerLossDisk("")
	dir := t.TempDir()
	disk.dir = dir
	hooks := journalSegmentHooks{processRoots: true, processBootID: "kernel-A", syncFile: disk.syncFile, syncDir: disk.syncDir}
	node := openPinNode(t, dir, true, hooks)
	t.Cleanup(func() { _ = node.close() })
	env := &pinEnv{t: t, dir: dir, node: node, groupID: 11, process: true}
	env.group = openPinGroup(t, node, env.groupID, true)
	body := make([]byte, 16<<10)
	for len(env.extents()) < 3 {
		_, err := env.group.Propose(t.Context(), body)
		require.NoError(t, err)
	}
	require.NoError(t, waitTestLocalWrites(t.Context(), env.group))
	store := node.pinStore()
	store.mu.RLock()
	durable, completed := store.durableEnd, store.completedEnd
	store.mu.RUnlock()
	require.Less(t, durable, completed, "the pinned journal bytes are still only in the kernel")

	refs := pinTestRefsFor(t, node, journalRetirementRange{start: env.extents()[1].base, end: env.extents()[2].base}, 100, 900)
	refs = append(refs, pinTestRefsFor(t, node, env.firstSpan(), 300)...)
	env.group.mu.Lock()
	ref, err := env.stageCheckpointLocked(1, refs)
	require.NoError(t, err)
	store.mu.RLock()
	staged := store.durableEnd
	store.mu.RUnlock()
	// C3: a process checkpoint's fence only asks for a root. Every image below
	// must still open to the old snapshot or to the container with readable refs.
	require.Less(t, staged, env.extents()[2].base, "staging asks for a root and does not fence")
	afterStage := disk.powerCut(t)
	require.NoError(t, env.group.store.persistCheckpoint(ref))
	env.group.mu.Unlock()
	afterRecord := disk.powerCut(t)
	fenceJournal(t, env)
	afterFence := disk.powerCut(t)

	for name, image := range map[string]string{"after staging": afterStage, "after unsynced record": afterRecord, "after fence": afterFence} {
		t.Run(name, func(t *testing.T) {
			reopened, err := openSegmentedGroupNode(image, false, false, pinTestExtentBytes, 4<<20, nil, journalSegmentHooks{processBootID: "kernel-B"})
			if err != nil {
				require.NotEqual(t, "after fence", name, "a fenced record must reopen")
				require.ErrorIs(t, err, errJournalCorrupt, "a power cut may fail the open, never mis-open it")
				t.Logf("open failed: %v", err)
				return
			}
			t.Cleanup(func() { _ = reopened.close() })
			state := reopened.groups[env.groupID]
			require.NotNil(t, state)
			snapshot, err := reopened.readSnapshot(state.snapshot)
			require.NoError(t, err)
			if !isJournalSnapshotContainer(snapshot.GetData()) {
				require.NotEqual(t, "after fence", name, "a fenced record must recover its container")
				require.Empty(t, pinsSnapshot(reopened.pinStore()))
				t.Log("recovered the previous raw snapshot")
				return
			}
			container, _, err := decodeJournalSnapshotContainer(snapshot.GetData())
			require.NoError(t, err)
			require.Equal(t, refs, container.refs)
			require.Contains(t, pinsSnapshot(reopened.pinStore()), journalPinOwner{group: env.groupID, name: state.snapshot.name})
			requirePinnedRefsReadable(t, reopened, container.refs)
			t.Log("recovered the container; every ref reads back")
		})
	}
}

func TestProcessRootRetainedBlobPinsLoaded(t *testing.T) {
	dir := t.TempDir()
	hooks := journalSegmentHooks{processRoots: true, processBootID: "kernel-A"}
	node := openPinNode(t, dir, true, hooks)
	t.Cleanup(func() { _ = node.close() })
	env := &pinEnv{t: t, dir: dir, node: node, groupID: 11, process: true}
	env.group = openPinGroup(t, node, env.groupID, true)
	body := make([]byte, 16<<10)
	for len(env.extents()) < 3 {
		_, err := env.group.Propose(t.Context(), body)
		require.NoError(t, err)
	}
	require.NoError(t, waitTestLocalWrites(t.Context(), env.group))

	refs1 := pinTestRefsFor(t, node, env.firstSpan(), 100, 700)
	refs2 := pinTestRefsFor(t, node, env.firstSpan(), 1500)
	first := env.checkpoint(3, refs1)
	fenceJournal(t, env) // certifies a physical root that pins the first blob
	second := env.checkpoint(1, refs2)
	require.FileExists(t, filepath.Join(dir, first.name), "the process root defers unlinking the replaced blob")
	store := node.pinStore()
	require.Contains(t, pinsSnapshot(store), journalPinOwner{group: env.groupID, name: first.name}, "pins stay while the file can be chosen")
	image := copyPinDir(t, dir)

	reopened, err := openSegmentedGroupNode(image, false, false, pinTestExtentBytes, 4<<20, nil, hooks)
	require.NoError(t, err)
	t.Cleanup(func() { _ = reopened.close() })
	require.Equal(t, second.name, reopened.groups[env.groupID].snapshot.name)
	blobs := snapshotBlobsOnDisk(t, image)
	require.Contains(t, blobs, first.name, "the root-retained blob survives inventory")
	pins := pinsSnapshot(reopened.pinStore())
	require.Contains(t, pins, journalPinOwner{group: env.groupID, name: first.name})
	require.Contains(t, pins, journalPinOwner{group: env.groupID, name: second.name})
	churn(t, reopened, 12, false)
	requirePinnedRefsReadable(t, reopened, refs1)
	requirePinnedRefsReadable(t, reopened, refs2)

	// Once a later certification drops the first blob from the root, the
	// reap unlinks it and only then releases its pins.
	fenceJournal(t, env)
	require.Eventually(t, func() bool {
		fenceJournal(t, env)
		_, err := os.Stat(filepath.Join(dir, first.name))
		return errors.Is(err, os.ErrNotExist)
	}, 5*time.Second, 10*time.Millisecond)
	require.NotContains(t, pinsSnapshot(store), journalPinOwner{group: env.groupID, name: first.name})
	require.Contains(t, pinsSnapshot(store), journalPinOwner{group: env.groupID, name: second.name})
}

func TestStageRefCheckpointFailureLeavesNoBlobOrPins(t *testing.T) {
	env := newPinEnv(t, journalSegmentHooks{})
	store := env.node.pinStore()
	before := env.node.snapshotBytes.Load()
	beyond := journalRetirementRange{start: 0, end: env.extents()[2].base + 1<<30}
	refs := []clusterproposal.BodyRef{{SpanStart: beyond.start, SpanEnd: beyond.end, Offset: 0, Size: 8, CRC: 1}}
	env.group.mu.Lock()
	_, err := env.stageCheckpointLocked(1, refs)
	env.group.mu.Unlock()
	require.ErrorIs(t, err, errJournalCorrupt, "a ref beyond the journal cannot be pinned")
	require.Empty(t, pinsSnapshot(store))
	require.Equal(t, before, env.node.snapshotBytes.Load())
	require.Len(t, snapshotBlobsOnDisk(t, env.dir), 1, "only the original raw snapshot remains")

	env.group.mu.Lock()
	s := env.group.store
	_, err = s.stageRefCheckpoint(s.state.hard.GetCommit()-1, 1, s.state.snapshot.metadata.GetConfState(),
		journalSnapshotContainer{configIndex: 1, state: make([]byte, maxJournalFrameBytes)})
	env.group.mu.Unlock()
	require.ErrorIs(t, err, errJournalTooLarge)
}

// A routine checkpoint stages its container off Group.mu, while the group's
// next append can already be in the writer and not yet published. Fencing the
// pinned spans must not journal the published hard state behind that append:
// the writer's index would see the commit move backwards and fail the journal.
func TestStageRefCheckpointFenceBehindUnpublishedAppend(t *testing.T) {
	noRootSchedule(t)
	env := newPinEnv(t, journalSegmentHooks{processRoots: true, processBootID: "kernel-A"})
	store := env.node.pinStore()
	refs := pinTestRefsFor(t, env.node, journalRetirementRange{start: env.extents()[1].base, end: env.extents()[2].base}, 100)
	env.group.mu.Lock()
	defer env.group.mu.Unlock()
	s := env.group.store
	store.mu.RLock()
	durable := store.durableEnd
	store.mu.RUnlock()
	require.Less(t, durable, refs[0].SpanEnd, "the pinned span is only in the kernel, so staging must fence")

	// A process-mode sole voter defers its commit-only frame (lever 7), so the
	// published commit can trail the log: the next append follows LastIndex.
	published := proto.CloneOf(s.state.hard)
	last, err := s.LastIndex()
	require.NoError(t, err)
	next := last + 1
	write, err := s.planReady(raft.Ready{
		Entries:   []*pb.Entry{{Term: new(published.GetTerm()), Index: new(next), Type: pb.EntryNormal.Enum(), Data: make([]byte, 64)}},
		HardState: &pb.HardState{Term: new(published.GetTerm()), Vote: new(published.GetVote()), Commit: new(next)},
	})
	require.NoError(t, err)
	require.True(t, s.processReadyEligible(write), "the append takes the process fast path")
	delta, err := s.persistReady(write)
	require.NoError(t, err)
	require.Equal(t, published.GetCommit(), s.state.hard.GetCommit(), "the append is in the writer but not published")
	// A process checkpoint's fence only asks for a root (C3); the fence still
	// runs once activation withdraws process durability, which can happen while
	// the append is in the writer. requireFullDurability's first two steps:
	env.node.writer.durability.strict.Store(true)
	store.processRoots.process.Store(false)

	_, err = env.stageCheckpointLocked(1, refs)
	require.NoError(t, err, "fencing pinned spans must not regress the journaled hard state")
	store.mu.RLock()
	require.GreaterOrEqual(t, store.durableEnd, refs[0].SpanEnd, "staging fenced the journal through the pinned span")
	store.mu.RUnlock()
	require.NoError(t, env.node.writer.failure(), "the shared journal writer is still healthy")
	s.publishReady(write, delta)
	require.Equal(t, next, s.state.hard.GetCommit())
}

func TestRegisterPinsRejectsSpanInReclaimedExtent(t *testing.T) {
	env := newPinEnv(t, journalSegmentHooks{})
	store := env.node.pinStore()
	before := env.extents()
	env.checkpoint(0, pinTestRefsFor(t, env.node, env.firstSpan(), 100))

	other := openPinGroup(t, env.node, 12, false)
	body := make([]byte, 24<<10)
	var hole journalSegmentExtent
	for range 80 {
		_, err := other.Propose(t.Context(), body)
		require.NoError(t, err)
		require.NoError(t, other.Snapshot(t.Context()))
		current := env.extents()
		if current[0].base == before[0].base && !slices.ContainsFunc(current, func(e journalSegmentExtent) bool { return e.base == before[1].base }) {
			hole = before[1]
			break
		}
	}
	require.NotZero(t, hole.base, "a middle extent must be reclaimed while extent 0 stays pinned: %v", env.extents())

	owner := journalPinOwner{group: env.groupID, name: journalPinTransferPrefix + "recv:hole"}
	err := store.registerPins(owner, journalPinSet{spans: []journalRetirementRange{{start: hole.base + 64, end: hole.base + 256}}})
	require.ErrorIs(t, err, errJournalCorrupt)
	require.NotContains(t, pinsSnapshot(store), owner)

	live := env.extents()
	require.NoError(t, store.registerPins(owner, journalPinSet{spans: []journalRetirementRange{{start: live[0].base + 64, end: live[0].base + 256}}}),
		"a span inside a live extent still registers")
	store.releasePins(owner)

	store.mu.Lock()
	store.retiring = live[:1]
	store.mu.Unlock()
	err = store.registerPins(owner, journalPinSet{spans: []journalRetirementRange{{start: live[0].base + 64, end: live[0].base + 256}}})
	store.mu.Lock()
	store.retiring = nil
	store.mu.Unlock()
	require.ErrorIs(t, err, errJournalBusy, "a span inside a retiring extent is refused")
}
