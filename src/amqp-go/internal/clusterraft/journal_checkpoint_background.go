package clusterraft

import (
	"fmt"
	"sync"
	"time"

	pb "go.etcd.io/raft/v3/raftpb"
	"google.golang.org/protobuf/proto"
)

// Only one group owns a routine checkpoint at a time. During that work,
// remember one other due group and give it a brief opportunity to retry.
// An idle or closed nominee cannot hold the slot indefinitely.
type journalCheckpointAdmission struct {
	mu         sync.Mutex
	active     bool
	next       uint64
	yieldUntil time.Time
}

func (a *journalCheckpointAdmission) tryAcquire(group uint64) bool {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.active {
		if a.next == 0 {
			a.next = group
		}
		return false
	}
	if a.next != 0 && a.next != group && time.Now().Before(a.yieldUntil) {
		return false
	}
	a.active = true
	a.next = 0
	return true
}

func (a *journalCheckpointAdmission) release() {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.active = false
	if a.next != 0 {
		a.yieldUntil = time.Now().Add(25 * time.Millisecond)
	}
}

// Group.mu protects the job and reference. A nonempty ref means staging has
// finished and publication is waiting for a safe append boundary.
type routineJournalCheckpoint struct {
	index, term, configIndex uint64
	ref                      journalSnapshotRef
	releaseMark              uint64
}

func (g *Group) checkpointDue() bool {
	return g.applied-g.snapshotIndex >= g.cfg.SnapshotEntries || g.logBytes >= g.cfg.SnapshotBytes
}

func (g *Group) maintainCheckpoint(synchronous bool) error {
	store := g.store
	background := g.cfg.BackgroundJournalCheckpoints && !synchronous
	wanted := store.checkpointWanted
	configDue := g.configIndex > g.snapshotIndex
	if configDue && !wanted && g.skipConfigCheckpoint != nil && g.skipConfigCheckpoint() {
		configDue = false
	}
	// A checkpoint journals group state and trims entries that a job in
	// flight was planned against. Drain the pipeline first: submitParked
	// refuses while checkpointDrain is set, and the publish that leaves no
	// job in flight runs this again.
	g.checkpointDrain = g.appending != nil && (configDue || wanted)
	if configDue || wanted {
		if g.checkpointDrain {
			return nil
		}
		store.checkpointWanted = false
		g.obsoleteHoldsBelow(g.configIndex)
		return g.checkpoint()
	}
	if background {
		if err := g.publishRoutineCheckpoint(store); err != nil {
			return err
		}
	}
	if g.checkpointsHeld() {
		return nil
	}
	pressure := g.pressureCheckpoint && !(g.cfg.BackgroundJournalCheckpoints && synchronous)
	if pressure && g.applied == g.snapshotIndex {
		g.pressureCheckpoint, pressure = false, false
	}
	due, force := g.checkpointPressure()
	due = due || pressure
	if force || (!background && due) {
		if g.appending != nil {
			g.checkpointDrain = true
			return nil
		}
		err := g.checkpoint()
		if err == nil && pressure {
			g.pressureCheckpoint, g.lastPressureCheckpoint = false, time.Now()
		}
		return err
	}
	if !background || !due || g.routineCheckpoint != nil || g.applied == g.snapshotIndex {
		return nil
	}
	err := g.startRoutineCheckpoint(store)
	if pressure && g.routineCheckpoint != nil {
		g.pressureCheckpoint, g.lastPressureCheckpoint = false, time.Now()
	}
	return err
}

func (g *Group) startRoutineCheckpoint(store *journalGroupStore) error {
	if !store.node.routineSnapshots.tryAcquire(store.group) {
		return nil
	}
	started := false
	defer func() {
		if !started {
			store.node.routineSnapshots.release()
		}
	}()
	index := g.applied
	releaseMark := g.groupSpanReleases()
	term, err := store.checkpointTerm(index)
	if err != nil {
		return err
	}
	snapshot := &pb.Snapshot{
		Metadata: &pb.SnapshotMetadata{Index: new(index), Term: new(term), ConfState: proto.CloneOf(g.conf)},
	}
	var encode func() ([]byte, error)
	var stageRef func() (journalSnapshotRef, error)
	if machine, ok := g.cfg.Machine.(RefSnapshotMachine); ok {
		unpin, err := g.pinJournalCapture()
		if err != nil {
			return err
		}
		captured, configIndex := machine.CaptureRefSnapshot(), g.configIndex
		stageRef = func() (journalSnapshotRef, error) {
			// The capture stays pinned until registerPins has run, so an ACK
			// during encoding cannot let reclaim take a span the blob needs.
			defer unpin()
			return store.stageCaptured(captured, index, term, snapshot.GetMetadata().GetConfState(), configIndex)
		}
	} else if machine, ok := g.cfg.Machine.(interface {
		CaptureSnapshot() func([]byte) ([]byte, error)
	}); ok {
		unpin, err := g.pinJournalCapture()
		if err != nil {
			return err
		}
		captured := machine.CaptureSnapshot()
		prefix := encodeSnapshot(g.configIndex, nil)
		encode = func() ([]byte, error) {
			defer unpin()
			return captured(prefix)
		}
	} else {
		snapshot.Data, err = g.checkpointData()
		if err != nil {
			return err
		}
	}
	g.routineCheckpoint = &routineJournalCheckpoint{index: index, term: term, configIndex: g.configIndex, releaseMark: releaseMark}
	g.checkpointWorkers.Go(func() { g.stageRoutineCheckpoint(store, snapshot, encode, stageRef) })
	started = true
	return nil
}

func (g *Group) stageRoutineCheckpoint(store *journalGroupStore, snapshot *pb.Snapshot, encode func() ([]byte, error),
	stageRef func() (journalSnapshotRef, error)) {
	var ref journalSnapshotRef
	var err error
	if stageRef != nil {
		ref, err = stageRef()
	} else {
		if encode != nil {
			snapshot.Data, err = encode()
		}
		if err == nil {
			ref, err = store.node.stageSnapshot(snapshot)
		}
	}
	snapshot.Data = nil
	g.mu.Lock()
	defer g.mu.Unlock()
	stopped := g.stopped()
	g.routineCheckpoint.ref = ref
	if stopped != nil || g.routineCheckpointObsolete() {
		g.releaseRoutineCheckpoint(true)
		return
	}
	if err != nil {
		g.releaseRoutineCheckpoint(true)
		g.stop(fmt.Errorf("stage routine raft checkpoint: %w", err))
		return
	}
	if err := g.publishRoutineCheckpoint(store); err != nil {
		g.stop(err)
	}
}

func (g *Group) routineCheckpointObsolete() bool {
	work := g.routineCheckpoint
	return work.index <= g.snapshotIndex || work.index > g.applied || work.configIndex != g.configIndex
}

func (g *Group) discardObsoleteRoutineCheckpoint() {
	if work := g.routineCheckpoint; work != nil && work.ref.name != "" && g.routineCheckpointObsolete() {
		g.releaseRoutineCheckpoint(true)
	}
}

func (g *Group) releaseRoutineCheckpoint(discard bool) {
	store := g.store
	work := g.routineCheckpoint
	g.routineCheckpoint = nil
	if discard {
		store.reclaimSnapshot(work.ref)
	}
	store.node.routineSnapshots.release()
}

func (g *Group) publishRoutineCheckpoint(store *journalGroupStore) error {
	work := g.routineCheckpoint
	if work == nil || work.ref.name == "" || g.appending != nil {
		return nil
	}
	if g.routineCheckpointObsolete() || g.checkpointsHeld() {
		g.releaseRoutineCheckpoint(true)
		return nil
	}
	term, err := store.checkpointTerm(work.index)
	if err != nil || term != work.term {
		g.releaseRoutineCheckpoint(true)
		return err
	}
	if err := store.syncCommit(); err != nil {
		g.releaseRoutineCheckpoint(true)
		return err
	}
	err = store.persistCheckpoint(work.ref)
	// Once a checkpoint record may have reached disk, replay can select its
	// blob even if the write or sync reported an error.
	g.releaseRoutineCheckpoint(false)
	if err != nil {
		return err
	}
	g.recordCheckpoint(work.index)
	g.checkpointReleaseMark = work.releaseMark
	return nil
}
