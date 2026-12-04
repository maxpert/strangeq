package clusterraft

// Process recovery roots distinguish the live kernel image from the last
// physically certified journal closure.
import (
	"cmp"
	"crypto/rand"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"maps"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

const processPhysicalRoot = "process-physical.root"
const processLiveRoot = "process-live.root"
const processRootLimit = 1 << 20
const processRootTempPrefix = ".process-root-"
const processRecoveryRootVersion = 2

type journalProcessRoots struct {
	dir, boot, epoch string
	strict           journalSegmentHooks
	process          atomic.Bool
	mu               sync.RWMutex
	physical         processRecoveryRoot
	physicalManifest journalSegmentManifest
	// physicalReplay holds the ids of the physical root's replay extents (index
	// owners and the suffix); its other extents only hold pinned bodies. Nil
	// means every extent is a replay extent: the state after an open.
	physicalReplay map[uint64]struct{}
	// inflight is the captured, unpublished root (C2b), nil for none. It pins
	// what it names exactly as the physical root does until adoption.
	inflight             *journalRootTicket
	pendingSnapshots     map[uint64][]string
	pendingSnapshotCount atomic.Int64
	retiredSnapshots     map[string]uint64
	snapshotBytes        *atomic.Int64
	unlinkSnapshot       func(group uint64, name string) error
	liveSealedEnd        int64 // Owner only; explicitly not a physical certificate.
	recoverEnd           int64 // -1 scans the selected same-kernel live suffix.
	closure              journalClosureMemo
	closureMisses        atomic.Int64 // Test-visible: captures computed in full.
	schedule             journalRootSchedule
	stats                *journalWriteCounters // The writer's; nil before it starts.
}

// journalClosureMemo is the last closure selectPhysicalClosure computed and the
// versions of everything it read: the live manifest by value, the shadow's
// snapshot-name version and the pin epoch. Only the writer touches it, and
// nothing mutates its outputs after construction, so roots may share them.
type journalClosureMemo struct {
	live        journalSegmentManifest // own copy of the extents
	index       *journalAppendIndex
	names, pins uint64
	manifest    journalSegmentManifest
	snapshots   []string
	groups      map[string]uint64
	replay      map[uint64]struct{}
}

func readProcessRecoveryRoot(path string) (processRecoveryRoot, error) {
	file, err := os.Open(path)
	if err != nil {
		return processRecoveryRoot{}, err
	}
	defer file.Close()
	data, err := io.ReadAll(io.LimitReader(file, processRootLimit+1))
	if err != nil {
		return processRecoveryRoot{}, err
	}
	if len(data) < 4 || len(data) > processRootLimit || binary.BigEndian.Uint32(data[len(data)-4:]) != crc32.Checksum(data[:len(data)-4], journalChecksum) {
		return processRecoveryRoot{}, fmt.Errorf("%w: invalid process recovery root checksum", errJournalCorrupt)
	}
	var root processRecoveryRoot
	if rest, err := root.UnmarshalMsg(data[:len(data)-4]); err != nil || len(rest) != 0 {
		return processRecoveryRoot{}, fmt.Errorf("%w: process root decode", errJournalCorrupt)
	}
	if root.Version != processRecoveryRootVersion {
		return root, fmt.Errorf("%w: unsupported process recovery root version %d", errJournalCorrupt, root.Version)
	}
	if root.Boot == "" || root.Epoch == "" || root.Next == 0 || root.End < 0 {
		return root, fmt.Errorf("%w: process root bounds", errJournalCorrupt)
	}
	if _, err := decodeJournalSegmentManifest(root.Manifest); err != nil {
		return root, err
	}
	for _, name := range root.Snapshots {
		if !strings.HasPrefix(name, journalSnapshotPrefix) || filepath.Base(name) != name {
			return root, errJournalCorrupt
		}
	}
	return root, nil
}

//nolint:gocritic // root is a value snapshot: encoding stamps the version on its own copy.
func encodeProcessRoot(root processRecoveryRoot) ([]byte, error) {
	root.Version = processRecoveryRootVersion
	data, err := root.MarshalMsg(make([]byte, 0, root.Msgsize()+4))
	if err != nil {
		return nil, err
	}
	data = binary.BigEndian.AppendUint32(data, crc32.Checksum(data, journalChecksum))
	if len(data) > processRootLimit {
		return nil, errJournalTooLarge
	}
	return data, nil
}

//nolint:gocritic // root is a value snapshot, as encodeProcessRoot takes it.
func (r *journalProcessRoots) writeRoot(name string, root processRecoveryRoot, physical bool) error {
	data, err := encodeProcessRoot(root)
	if err != nil {
		return err
	}
	temp, err := r.writeTemp(data, physical)
	if err != nil {
		return err
	}
	return r.installTemp(temp, name, physical)
}

// writeTemp writes data to a fresh root temp file, synced when physical. The
// unique temp name lets a ticket's helper write beside publishLive.
func (r *journalProcessRoots) writeTemp(data []byte, physical bool) (string, error) {
	file, err := os.CreateTemp(r.dir, processRootTempPrefix)
	if err != nil {
		return "", err
	}
	n, err := file.Write(data)
	if err == nil && n != len(data) {
		err = io.ErrShortWrite
	}
	if err == nil && physical {
		err = r.strict.syncFile(file)
	}
	if err = errors.Join(err, file.Close()); err != nil {
		return "", errors.Join(err, os.Remove(file.Name())) //nolint:gosec // G703: a temp file CreateTemp made in r.dir
	}
	return file.Name(), nil
}

// installTemp renames a temp file written by writeTemp into place.
func (r *journalProcessRoots) installTemp(temp, name string, physical bool) error {
	// temp is writeTemp's file and name one of the fixed root names, both in the journal's own dir.
	if err := os.Rename(temp, filepath.Join(r.dir, name)); err != nil { //nolint:gosec // G703: see above
		return errors.Join(err, os.Remove(temp)) //nolint:gosec // G703: see above
	}
	if physical {
		return r.strict.syncDir(r.dir)
	}
	return nil
}
func (r *journalProcessRoots) publishLive() error {
	data, err := os.ReadFile(filepath.Join(r.dir, journalSegmentManifestName))
	if err != nil {
		return err
	}
	if _, err = decodeJournalSegmentManifest(data); err != nil {
		return err
	}
	return r.writeRoot(processLiveRoot, processRecoveryRoot{Version: processRecoveryRootVersion, Boot: r.boot, Epoch: r.epoch, Manifest: data, End: 0, Next: 1}, false)
}

// Called only after the ordinary exclusive directory lock is acquired.
func prepareProcessRoots(dir string, create bool, hooks journalSegmentHooks) (*journalProcessRoots, journalSegmentHooks, error) {
	physical, err := readProcessRecoveryRoot(filepath.Join(dir, processPhysicalRoot))
	if errors.Is(err, os.ErrNotExist) {
		if _, liveErr := os.Stat(filepath.Join(dir, processLiveRoot)); liveErr == nil {
			return nil, hooks, fmt.Errorf("%w: orphan process live root", errJournalCorrupt)
		} else if !errors.Is(liveErr, os.ErrNotExist) {
			return nil, hooks, liveErr
		}
		if !hooks.processRoots {
			return nil, hooks, nil
		}
	}
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		return nil, hooks, err
	}
	if hooks.processBootID == "" {
		return nil, hooks, errors.New("process recovery requires explicit kernel boot identity")
	}
	var nonce [16]byte
	if _, e := rand.Read(nonce[:]); e != nil {
		return nil, hooks, e
	}
	r := &journalProcessRoots{dir: dir, boot: hooks.processBootID, epoch: hex.EncodeToString(nonce[:]), strict: hooks, recoverEnd: -1}
	r.schedule.lastRoot = time.Now()
	r.process.Store(hooks.processRoots)
	if err == nil {
		// The snapshot list defines reachability. Group IDs are optional
		// retirement hints and can be absent on a persisted root.
		groups := make(map[string]uint64, len(physical.Snapshots))
		for _, name := range physical.Snapshots {
			groups[name] = physical.SnapshotGroups[name]
		}
		physical.SnapshotGroups = groups
		r.physical = physical
		r.physicalManifest, err = decodeJournalSegmentManifest(physical.Manifest)
		if err != nil {
			return nil, hooks, err
		}
		selected := physical
		if physical.Boot == r.boot {
			selected, err = readProcessRecoveryRoot(filepath.Join(dir, processLiveRoot))
			if err != nil {
				return nil, hooks, fmt.Errorf("same-kernel live root required: %w", err)
			}
			if selected.Boot != r.boot || selected.Epoch != physical.Epoch {
				return nil, hooks, fmt.Errorf("%w: same-kernel root epoch", errJournalCorrupt)
			}
			r.epoch = physical.Epoch
		} else {
			r.recoverEnd = physical.End
		}
		temp, err := r.writeTemp(selected.Manifest, false)
		if err == nil {
			err = r.installTemp(temp, journalSegmentManifestName, false)
		}
		if err != nil {
			return nil, hooks, err
		}

	} else {
		if !create {
			return nil, hooks, errors.New("process recovery roots cannot convert an existing journal")
		}
		if _, e := os.Stat(filepath.Join(dir, journalSegmentManifestName)); !errors.Is(e, os.ErrNotExist) {
			return nil, hooks, errors.New("process recovery roots require a fresh journal directory")
		}
	}
	working := hooks
	working.syncFile = func(file *os.File) error {
		if r.process.Load() {
			return nil
		}
		return r.strict.syncFile(file)
	}
	working.syncDir = func(dir string) error {
		if r.process.Load() {
			return nil
		}
		return r.strict.syncDir(dir)
	}
	working.publishManifest = func(install func() error) error {
		if err := r.strict.publishManifest(install); err != nil {
			return err
		}
		return r.publishLive()
	}
	return r, working, nil
}

// Every pin below holds for the physical root and for a ticket in flight.
func (r *journalProcessRoots) pinsExtent(id uint64) bool {
	r.mu.RLock()
	defer r.mu.RUnlock()
	names := func(m journalSegmentManifest) bool {
		_, found := slices.BinarySearchFunc(m.extents, id, func(e journalSegmentExtent, id uint64) int { return cmp.Compare(e.id, id) })
		return found
	}
	return names(r.physicalManifest) || r.inflight != nil && names(r.inflight.manifest)
}

// pinsReplay reports whether recovery at the physical root or the ticket reads
// the extent whole. Punch may take holes in their other extents outside held
// spans.
func (r *journalProcessRoots) pinsReplay(id uint64) bool {
	r.mu.RLock()
	replay, ticket := r.physicalReplay, r.inflight
	r.mu.RUnlock()
	if ticket != nil {
		if _, found := ticket.replay[id]; found {
			return true
		}
	}
	if replay == nil {
		return r.pinsExtent(id)
	}
	_, found := replay[id]
	return found
}
func (r *journalProcessRoots) pinsName(name string) bool {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return r.pinsSnapshotLocked(name) || name == r.physicalManifest.checkpoint.name ||
		r.inflight != nil && name == r.inflight.manifest.checkpoint.name
}
func (r *journalProcessRoots) pinsSnapshotLocked(name string) bool {
	_, pinned := r.physical.SnapshotGroups[name]
	if r.inflight != nil && !pinned {
		_, pinned = r.inflight.root.SnapshotGroups[name]
	}
	return pinned
}
func (r *journalProcessRoots) preserveArtifacts(artifacts map[string]int64) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	manifests := []journalSegmentManifest{r.physicalManifest}
	if r.inflight != nil {
		manifests = append(manifests, r.inflight.manifest)
	}
	for _, m := range manifests {
		for _, e := range m.extents {
			delete(artifacts, fmt.Sprintf("extent-%016x.raft-journal", e.id))
		}
		delete(artifacts, m.checkpoint.name)
	}
}

// selectPhysicalClosure captures a root at the writer's cut. The closure is
// served from the memo while its key stands: the live manifest by value, the
// shadow's snapshot names (compactions moves with every name change) and the
// pin epoch, all read before the pins-loaded guard is trusted.
func (r *journalProcessRoots) selectPhysicalClosure(w *journalSegmentOutput) (journalSegmentManifest, processRecoveryRoot, map[uint64]struct{}, error) {
	s, m := w.store, &r.closure
	root := processRecoveryRoot{Version: processRecoveryRootVersion, Boot: r.boot, Epoch: r.epoch, End: s.end, Next: w.nextSequence}
	var names uint64
	if w.index != nil {
		names = w.index.compactions
	}
	s.mu.RLock()
	pins, loaded := s.pinEpoch, s.pinsLoaded
	s.mu.RUnlock()
	if loaded && m.replay != nil && m.index == w.index && m.names == names && m.pins == pins &&
		m.live.extentBytes == s.manifest.extentBytes && m.live.checkpoint == s.manifest.checkpoint &&
		slices.Equal(m.live.extents, s.manifest.extents) {
		if journalClosureVerify {
			r.verifyClosureMemo(w)
		}
		root.Snapshots, root.SnapshotGroups = m.snapshots, m.groups
		return m.manifest, root, m.replay, nil
	}
	manifest, snapshots, groups, replay, err := r.computeClosure(w)
	if err != nil {
		return manifest, processRecoveryRoot{}, nil, err
	}
	if loaded {
		live := s.manifest
		live.extents = slices.Clone(live.extents)
		*m = journalClosureMemo{live: live, index: w.index, names: names, pins: pins,
			manifest: manifest, snapshots: snapshots, groups: groups, replay: replay}
		r.closureMisses.Add(1)
	}
	root.Snapshots, root.SnapshotGroups = snapshots, groups
	return manifest, root, replay, nil
}

// computeClosure is the closure in full: the shadow's named blobs and their
// minimal physical manifest.
func (r *journalProcessRoots) computeClosure(w *journalSegmentOutput) (journalSegmentManifest, []string, map[string]uint64, map[uint64]struct{}, error) {
	var snapshots []string
	groups := make(map[string]uint64)
	if w.index != nil {
		for id, group := range w.index.shadow.groups {
			if name := group.snapshot.name; name != "" {
				snapshots = append(snapshots, name)
				groups[name] = id
			}
		}
	}
	manifest, replay, err := r.minimalPhysicalManifest(w.store, groups)
	return manifest, snapshots, groups, replay, err
}

// verifyClosureMemo recomputes a memo hit in full and panics when they differ.
// Race builds call it on every hit (journalClosureVerify).
func (r *journalProcessRoots) verifyClosureMemo(w *journalSegmentOutput) {
	m := &r.closure
	manifest, snapshots, groups, replay, err := r.computeClosure(w)
	if err != nil || manifest.extentBytes != m.manifest.extentBytes || manifest.checkpoint != m.manifest.checkpoint ||
		!slices.Equal(manifest.extents, m.manifest.extents) || len(snapshots) != len(m.snapshots) ||
		!maps.Equal(groups, m.groups) || !maps.Equal(replay, m.replay) {
		panic(fmt.Sprintf("clusterraft: closure memo is stale (recompute error %v)", err))
	}
}

func (r *journalProcessRoots) syncClosure(w *journalSegmentOutput, manifest journalSegmentManifest, snapshots []string) error {
	files, directory := r.closureFiles(w.store, &manifest, snapshots)
	for _, path := range files {
		if err := r.syncClosureFile(path); err != nil {
			return err
		}
	}
	if err := r.strict.syncFile(w.file); err != nil {
		return err
	}
	if directory {
		return r.strict.syncDir(r.dir)
	}
	return nil
}

// closureFiles lists the closure files the published root has not synced, the
// active extent aside, and whether the directory needs a fence. The writer owns
// both manifests. The previous physical root pins its immutable files until
// publication succeeds, so their fences carry over. Its active extent can
// have gained bytes before being sealed.
func (r *journalProcessRoots) closureFiles(
	s *journalSegmentStorage, manifest *journalSegmentManifest, snapshots []string,
) ([]string, bool) {
	var files []string
	previous := r.physicalManifest.extents
	active := manifest.extents[len(manifest.extents)-1]
	directory := len(previous) == 0 || previous[len(previous)-1] != active
	for _, extent := range manifest.extents[:len(manifest.extents)-1] {
		for len(previous) > 0 && previous[0].id < extent.id {
			previous = previous[1:]
		}
		if len(previous) == 0 || previous[0] != extent {
			files = append(files, s.path(extent.id))
		}
	}
	if ckpt := manifest.checkpoint; ckpt.name != "" && ckpt != r.physicalManifest.checkpoint {
		files = append(files, filepath.Join(r.dir, ckpt.name))
	}
	for _, name := range snapshots {
		if _, certified := r.physical.SnapshotGroups[name]; !certified {
			files = append(files, filepath.Join(r.dir, name))
		}
	}
	return files, directory || len(files) != 0
}

func (r *journalProcessRoots) syncClosureFile(path string) error {
	file, err := os.OpenFile(path, os.O_RDWR, 0)
	if err != nil {
		return err
	}
	return errors.Join(r.strict.syncFile(file), file.Close())
}

// certifyWouldRelease reports whether a certify would free something: the
// certified manifest names an older index than the live one, or retired blobs
// wait for a reap. Only the writer, which owns s.manifest, calls it.
func (r *journalProcessRoots) certifyWouldRelease(s *journalSegmentStorage) bool {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return len(r.retiredSnapshots) != 0 || r.physicalManifest.checkpoint != s.manifest.checkpoint || r.physicalReplay == nil
}

// certify publishes a physical root on the writer: capture, sync check and
// publication in one step. A ticket in flight is adopted first, so its error
// fails the journal before any root could hide it and roots stay monotone.
func (r *journalProcessRoots) certify(w *journalSegmentOutput) error {
	if _, err := r.collectPresync(w, true); err != nil {
		return err
	}
	start := time.Now()
	manifest, root, replay, err := r.selectPhysicalClosure(w)
	if err != nil {
		return err
	}
	if err = r.syncClosure(w, manifest, root.Snapshots); err != nil {
		return err
	}
	root.Manifest, err = manifest.encode()
	if err != nil {
		return err
	}
	// Manifest installation already published the corresponding live root.
	// Appending to the active extent leaves the live manifest unchanged.
	if err = r.writeRoot(processPhysicalRoot, root, true); err != nil {
		return err
	}
	return r.published(w, manifest, root, replay, start, r.schedule.pressure, start)
}

// pendDroppedSnapshotsLocked files each snapshot of the previous root that the new root
// no longer retains under its owning group, to be collected once that Group proves it
// unreachable. A snapshot whose Group already proved it is not filed. The caller holds r.mu.
func (r *journalProcessRoots) pendDroppedSnapshotsLocked(previous []string, previousGroups, retained nameGroupMap) {
	for _, name := range previous {
		if _, kept := retained[name]; kept {
			continue
		}
		// Only an owning Group's post-publication proof permits immediate GC.
		if _, proven := r.retiredSnapshots[name]; proven {
			continue
		}
		if id := previousGroups[name]; id != 0 {
			if r.pendingSnapshots == nil {
				r.pendingSnapshots = make(map[uint64][]string)
			}
			r.pendingSnapshots[id] = append(r.pendingSnapshots[id], name)
			r.pendingSnapshotCount.Add(1)
		}
	}
}

// published runs the steps after a physical root's rename: it swaps the pins
// from the previous root (and the ticket, if this is its root) to root, frees
// what only the previous root held, and advances durableEnd to root.End. Bytes
// past root.End stay dirty; captured is when root's cut was taken.
//
//nolint:gocritic // manifest and root are value snapshots this call installs as the physical ones.
func (r *journalProcessRoots) published(
	w *journalSegmentOutput, manifest journalSegmentManifest, root processRecoveryRoot, replay map[uint64]struct{},
	captured time.Time, pressure uint64, start time.Time,
) error {
	s := w.store
	r.mu.Lock()
	previousManifest := r.physicalManifest
	r.pendDroppedSnapshotsLocked(r.physical.Snapshots, r.physical.SnapshotGroups, root.SnapshotGroups)
	r.physical = root
	r.physicalManifest = manifest
	r.physicalReplay = replay
	r.inflight = nil
	r.mu.Unlock()
	r.reapRetiredSnapshots()
	if previousManifest.checkpoint.name != "" && previousManifest.checkpoint.name != manifest.checkpoint.name && previousManifest.checkpoint.name != s.manifest.checkpoint.name {
		path := filepath.Join(s.dir, previousManifest.checkpoint.name)
		info, err := os.Stat(path)
		if err != nil {
			return err
		}
		if err = os.Remove(path); err != nil {
			return err
		}
		if err = s.hooks.syncDir(s.dir); err != nil {
			return err
		}
		s.quota.release(info.Size())
	}
	if manifest.checkpoint.valid() {
		if err := w.reclaimSealedFiles(); err != nil {
			return err
		}
	}
	s.mu.Lock()
	s.durableEnd = max(s.durableEnd, root.End)
	tail := s.end > root.End
	s.mu.Unlock()
	if tail {
		r.schedule.rootPublished(time.Now(), captured, pressure)
	} else {
		w.dirty = false
		r.schedule.rootPublished(time.Now(), time.Time{}, pressure)
	}
	if r.stats != nil {
		r.stats.certifies.Add(1)
		r.stats.certifyNanos.Add(uint64(time.Since(start)))
	}
	return nil
}

func (r *journalProcessRoots) finishPhysicalRecovery() error {
	physical := r.physical
	physical.Boot, physical.Epoch = r.boot, r.epoch
	if err := r.publishLive(); err != nil {
		return err
	}
	if err := r.writeRoot(processPhysicalRoot, physical, true); err != nil {
		return err
	}
	r.mu.Lock()
	r.physical = physical
	r.mu.Unlock()
	return nil
}

// Existing roots are always discovered, including strict restart after peer
// activation. New process roots use the normal isolated-owner durability option
// on Linux; other platforms retain their existing unrooted journal behavior.
func processRootServingOptions(dir string, create bool, options JournalOptions) (journalSegmentHooks, int64, error) {
	return processRootServingOptionsForPlatform(dir, create, options, runtime.GOOS, os.ReadFile)
}

func processRootServingOptionsForPlatform(dir string, create bool, options JournalOptions, platform string, readBoot func(string) ([]byte, error)) (journalSegmentHooks, int64, error) {
	hooks := journalSegmentHooks{}
	extent := int64(journalServingExtentBytes)
	physical, err := readProcessRecoveryRoot(filepath.Join(dir, processPhysicalRoot))
	exists := err == nil
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		return hooks, extent, err
	}
	requested := options.ProcessDurability && platform == "linux"
	if !exists {
		if _, liveErr := os.Stat(filepath.Join(dir, processLiveRoot)); liveErr == nil {
			return hooks, extent, fmt.Errorf("%w: orphan process live root", errJournalCorrupt)
		} else if !errors.Is(liveErr, os.ErrNotExist) {
			return hooks, extent, liveErr
		}
	}
	if !requested && !exists {
		return hooks, extent, nil
	}
	if platform != "linux" {
		return hooks, extent, errors.New("process recovery roots require Linux kernel boot identity")
	}
	if exists {
		manifest, err := decodeJournalSegmentManifest(physical.Manifest)
		if err != nil {
			return hooks, extent, err
		}
		extent = manifest.extentBytes
	} else if create {
		extent = 32 << 20
	} else {
		return hooks, extent, errors.New("process recovery root missing on reopen")
	}
	boot, err := readBoot("/proc/sys/kernel/random/boot_id")
	if err != nil {
		return hooks, extent, fmt.Errorf("process recovery requires Linux kernel boot identity: %w", err)
	}
	hooks.processBootID = strings.TrimSpace(string(boot))
	if hooks.processBootID == "" {
		return hooks, extent, errors.New("process recovery requires nonempty Linux kernel boot identity")
	}
	hooks.processRoots = options.ProcessDurability
	return hooks, extent, nil
}

// minimalPhysicalManifest is the closure of a root that names the snapshots:
// the extents recovery replays (index owners and the suffix), returned also as
// a set of ids, and, below the cutoff, every extent that holds a span pinned by
// one of those snapshots. Only the writer, which owns s.manifest and
// s.checkpointOwners, calls it.
func (r *journalProcessRoots) minimalPhysicalManifest(s *journalSegmentStorage, snapshots map[string]uint64) (journalSegmentManifest, map[uint64]struct{}, error) {
	manifest := s.manifest
	replay := make(map[uint64]struct{}, len(manifest.extents))
	if !manifest.checkpoint.valid() {
		for _, extent := range manifest.extents {
			replay[extent.id] = struct{}{}
		}
		return manifest, replay, nil
	}
	cutoff, err := manifest.cutoff(manifest.checkpoint.sequence, manifest.checkpoint.end)
	if err != nil {
		return manifest, nil, err
	}
	keep := make([]bool, cutoff)
	for i, extent := range manifest.extents {
		if i >= cutoff {
			replay[extent.id] = struct{}{}
		} else if len(s.checkpointOwners[extent.id]) != 0 {
			replay[extent.id] = struct{}{}
			keep[i] = true
		}
	}
	s.mu.RLock()
	if !s.pinsLoaded {
		s.mu.RUnlock()
		return manifest, nil, fmt.Errorf("%w: process root captured before snapshot pins were loaded", errJournalCorrupt)
	}
	for name, group := range snapshots {
		for _, base := range s.pins[journalPinOwner{group: group, name: name}].bases {
			i, found := slices.BinarySearchFunc(manifest.extents, base, func(e journalSegmentExtent, base int64) int { return cmp.Compare(e.base, base) })
			if !found {
				s.mu.RUnlock()
				return manifest, nil, fmt.Errorf("%w: snapshot %s pins an extent the journal no longer holds", errJournalCorrupt, name)
			}
			if i < cutoff {
				keep[i] = true
			}
		}
	}
	s.mu.RUnlock()
	extents := make([]journalSegmentExtent, 0, len(manifest.extents))
	for i, extent := range manifest.extents[:cutoff] {
		if keep[i] {
			extents = append(extents, extent)
		}
	}
	manifest.extents = append(extents, manifest.extents[cutoff:]...)
	return manifest, replay, manifest.validate()
}

// Only the owning Group drains its names after publication or while closing.
// The append writer never waits for Group.mu and never removes an unpublished
// Group snapshot, preventing a writer/Group lock inversion.
func (s *journalGroupStore) sweepProcessSnapshots() {
	reader, ok := s.node.reader.(*journalSegmentReader)
	if !ok || reader.store.processRoots == nil {
		return
	}
	roots := reader.store.processRoots
	if roots.pendingSnapshotCount.Load() == 0 {
		return
	}
	roots.mu.Lock()
	names := roots.pendingSnapshots[s.group]
	delete(roots.pendingSnapshots, s.group)
	roots.pendingSnapshotCount.Add(-int64(len(names)))
	roots.mu.Unlock()
	var pending []string
	for _, name := range names {
		if name == s.state.snapshot.name || roots.pinsName(name) {
			pending = append(pending, name)
			continue
		}
		if err := s.node.unlinkSnapshot(s.group, name); err != nil {
			pending = append(pending, name)
		}
	}
	if len(pending) != 0 {
		roots.mu.Lock()
		roots.pendingSnapshots[s.group] = append(roots.pendingSnapshots[s.group], pending...)
		roots.pendingSnapshotCount.Add(int64(len(pending)))
		roots.mu.Unlock()
	}
}

// Called only by reclaimSnapshot after its owning Group has published a
// replacement (or discarded an unpublished blob). This is stronger evidence
// than a writer index that can run ahead of Group publication.
func (r *journalProcessRoots) deferRetiredSnapshot(group uint64, name string) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	if !r.pinsSnapshotLocked(name) {
		// Certification may have inferred this retirement just before the
		// owning Group arrived at its publication proof. Cancel that retry now.
		queued := r.pendingSnapshots[group]
		kept := queued[:0]
		for _, pending := range queued {
			if pending != name {
				kept = append(kept, pending)
			}
		}
		if len(kept) != len(queued) {
			r.pendingSnapshotCount.Add(int64(len(kept) - len(queued)))
			if len(kept) == 0 {
				delete(r.pendingSnapshots, group)
			} else {
				r.pendingSnapshots[group] = kept
			}
		}
		return false
	}
	if r.retiredSnapshots == nil {
		r.retiredSnapshots = make(map[string]uint64)
	}
	r.retiredSnapshots[name] = group
	return true
}

// Certification can reclaim these proven-retired names even when the owning
// Group is idle. Inferred old names continue through that Group's publication
// barrier. File removal/accounting never occurs while holding the root mutex.
func (r *journalProcessRoots) reapRetiredSnapshots() {
	r.mu.Lock()
	groups := make(map[string]uint64)
	for name, group := range r.retiredSnapshots {
		if !r.pinsSnapshotLocked(name) {
			groups[name] = group
			delete(r.retiredSnapshots, name)
		}
	}
	r.mu.Unlock()
	retry := make(map[string]uint64)
	for name, group := range groups {
		if r.unlinkSnapshot != nil {
			if err := r.unlinkSnapshot(group, name); err != nil {
				retry[name] = group
			}
			continue
		}
		path := filepath.Join(r.dir, name)
		info, err := os.Stat(path)
		if err != nil {
			if !errors.Is(err, os.ErrNotExist) {
				retry[name] = group
			}
			continue
		}
		if err = os.Remove(path); err != nil {
			if !errors.Is(err, os.ErrNotExist) {
				retry[name] = group
			}
			continue
		}
		if r.snapshotBytes != nil {
			r.snapshotBytes.Add(-info.Size())
		}
	}
	if len(retry) != 0 {
		r.mu.Lock()
		for name, group := range retry {
			r.retiredSnapshots[name] = group
		}
		r.mu.Unlock()
	}
}
