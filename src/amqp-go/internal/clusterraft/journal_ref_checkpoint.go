package clusterraft

import (
	"errors"
	"fmt"
	"io"
	"time"

	"github.com/maxpert/amqp-go/internal/clusterproposal"
	"go.etcd.io/raft/v3"
	pb "go.etcd.io/raft/v3/raftpb"
	"google.golang.org/protobuf/proto"
)

// refSnapshotMachine snapshots a machine whose message bodies live in the
// local journal. Its snapshot is a small state plus body references, so a
// checkpoint is possible at any index regardless of how many bodies are live.
type refSnapshotMachine interface {
	// CaptureRefSnapshot runs under Group.mu. The encoder runs off-lock and
	// reads no journal bodies unless it reports legacy (Version 0 state, which
	// may read cold bodies).
	CaptureRefSnapshot() func() (state []byte, refs []clusterproposal.BodyRef, legacy bool, err error)
	// RestoreRefs re-pins one span per retain call. The reader it returns has
	// offset 0 equal to the span start.
	RestoreRefs(state []byte, refs []clusterproposal.BodyRef,
		retain func(start, end int64) (io.ReaderAt, func(), error)) error
}

// forwardJournalSpan lets a command-source wrapper expose the span of the
// source it wraps. A wrapped source without a span reports an invalid one, which
// the machine treats as a storage error rather than guessing.
func forwardJournalSpan(inner any) (spanStart, spanEnd, base int64) {
	if source, ok := inner.(interface{ JournalSpan() (int64, int64, int64) }); ok {
		return source.JournalSpan()
	}
	return 0, 0, 0
}

// retainBodySpan takes a local lease on one span for a restored machine. Its
// reader starts at the span start.
func (s *journalGroupStore) retainBodySpan(start, end int64) (io.ReaderAt, func(), error) {
	store := s.node.pinStore()
	if store == nil {
		return nil, nil, errors.New("body references need a segmented journal")
	}
	lease, err := store.retainSource(journalRetirementRange{group: s.group, start: start, end: end}, nil, false)
	if err != nil {
		return nil, nil, err
	}
	return lease, lease.retire, nil
}

// stageCaptured runs a captured encoder off-lock and stages its result. A
// legacy encoder takes today's raw-blob path unchanged. The caller keeps its
// capture pinned until this returns, which is after registerPins succeeded
// inside stageRefCheckpoint or the staged blob was discarded.
func (s *journalGroupStore) stageCaptured(encode func() ([]byte, []clusterproposal.BodyRef, bool, error),
	index, term uint64, conf *pb.ConfState, configIndex uint64) (journalSnapshotRef, error) {
	state, refs, legacy, err := encode()
	if err != nil {
		return journalSnapshotRef{}, err
	}
	if legacy {
		return s.node.stageSnapshot(&pb.Snapshot{
			Metadata: &pb.SnapshotMetadata{Index: new(index), Term: new(term), ConfState: conf},
			Data:     encodeSnapshot(configIndex, state),
		})
	}
	return s.stageRefCheckpoint(index, term, conf, journalSnapshotContainer{configIndex: configIndex, state: state, refs: refs})
}

// refCheckpoint is the synchronous checkpoint of a refSnapshotMachine, inline
// under g.mu. It starts no background work.
func (g *Group) refCheckpoint(machine refSnapshotMachine) error {
	store := g.store
	index := g.applied
	term, err := store.checkpointTerm(index)
	if err != nil {
		return err
	}
	unpin, err := g.pinJournalCapture()
	if err != nil {
		return err
	}
	defer unpin()
	ref, err := store.stageCaptured(machine.CaptureRefSnapshot(), index, term, g.conf, g.configIndex)
	if err != nil {
		return err
	}
	if again, err := store.checkpointTerm(index); err != nil || again != term {
		store.reclaimSnapshot(ref)
		if err == nil {
			err = fmt.Errorf("raft checkpoint term changed from %d to %d", term, again)
		}
		return err
	}
	if err := store.syncCommit(); err != nil {
		store.reclaimSnapshot(ref)
		return err
	}
	if err := store.persistCheckpoint(ref); err != nil {
		return err
	}
	g.recordCheckpoint(index)
	return nil
}

// loadSnapshotContainer reports whether a stored snapshot is a body-reference
// container and decodes it if so.
func (s *journalGroupStore) loadSnapshotContainer(sn *pb.Snapshot) (journalSnapshotContainer, bool, error) {
	if isLocalSnapshotDescriptor(sn.GetData()) {
		resolved, err := s.resolveLocalSnapshot(sn)
		if err != nil {
			return journalSnapshotContainer{}, true, err
		}
		sn = resolved
	}
	if !isJournalSnapshotContainer(sn.GetData()) {
		return journalSnapshotContainer{}, false, nil
	}
	container, _, err := decodeJournalSnapshotContainer(sn.GetData())
	if err != nil {
		return journalSnapshotContainer{}, true, err
	}
	if container.configIndex == 0 || container.configIndex > sn.GetMetadata().GetIndex() {
		return journalSnapshotContainer{}, true, fmt.Errorf("%w: snapshot container configuration index %d", errJournalCorrupt, container.configIndex)
	}
	return container, true, nil
}

// restoreSnapshot loads a snapshot into the machine and returns the
// configuration index it carries.
func (g *Group) restoreSnapshot(snapshot *pb.Snapshot) (uint64, error) {
	container, isContainer, err := g.store.loadSnapshotContainer(snapshot)
	if err != nil {
		return 0, err
	}
	if isContainer {
		machine, ok := g.cfg.Machine.(refSnapshotMachine)
		if !ok {
			return 0, errors.New("raft snapshot holds body references but the machine cannot restore them")
		}
		return container.configIndex, machine.RestoreRefs(container.state, container.refs, g.store.retainBodySpan)
	}
	confIndex, data, err := decodeSnapshot(snapshot)
	if err != nil {
		return 0, err
	}
	return confIndex, g.cfg.Machine.Restore(data)
}

// checkpointHoldTTL is how long a hold survives without a refresh.
var checkpointHoldTTL = 30 * time.Second

// A checkpointHold keeps the log tail after one snapshot index alive while
// that snapshot streams to a peer. Group.mu is not needed to use it.
type checkpointHold struct {
	g        *Group
	index    uint64
	deadline time.Time
	obsolete bool
	released bool
}

func (g *Group) newCheckpointHold(index uint64) *checkpointHold {
	hold := &checkpointHold{g: g, index: index, deadline: time.Now().Add(checkpointHoldTTL)}
	g.holdMu.Lock()
	defer g.holdMu.Unlock()
	if g.holds == nil {
		g.holds = make(map[*checkpointHold]struct{})
	}
	g.holds[hold] = struct{}{}
	return hold
}

// holdCheckpoints skips routine and forced checkpoints until release is called
// or the hold goes 30 s without a refresh. A config-change checkpoint still
// runs and marks every hold below the new configuration index obsolete.
func (g *Group) holdCheckpoints(index uint64) (release func()) {
	return g.newCheckpointHold(index).release
}

// refresh extends the hold. It reports false once the hold has expired, been
// released or gone obsolete, and the transfer must then abort.
func (h *checkpointHold) refresh() bool {
	h.g.holdMu.Lock()
	defer h.g.holdMu.Unlock()
	if h.released || h.obsolete || !time.Now().Before(h.deadline) {
		return false
	}
	h.deadline = time.Now().Add(checkpointHoldTTL)
	return true
}

func (h *checkpointHold) release() {
	h.g.holdMu.Lock()
	defer h.g.holdMu.Unlock()
	h.released = true
	delete(h.g.holds, h)
}

func (g *Group) checkpointsHeld() bool {
	g.holdMu.Lock()
	defer g.holdMu.Unlock()
	now := time.Now()
	held := false
	for hold := range g.holds {
		switch {
		case !now.Before(hold.deadline):
			delete(g.holds, hold)
		case !hold.obsolete:
			held = true
		}
	}
	return held
}

func (g *Group) obsoleteHoldsBelow(configIndex uint64) {
	g.holdMu.Lock()
	defer g.holdMu.Unlock()
	for hold := range g.holds {
		if hold.index < configIndex {
			hold.obsolete = true
		}
	}
}

// snapshotGuard serves Raft's Snapshot() request from the stored checkpoint.
// A checkpoint below the configuration index would be dropped by Group.send, so
// ask for a fresh one instead of reading the blob.
func (s *journalGroupStore) snapshotGuard() error {
	if s.configIndex == nil || s.state.snapshot.metadata == nil || s.state.snapshot.metadata.GetIndex() >= s.configIndex() {
		return nil
	}
	s.checkpointWanted = true
	s.snapshotGuardRefusals.Add(1)
	return raft.ErrSnapshotTemporarilyUnavailable
}

// snapshotToken describes the stored checkpoint for out-of-band streaming.
func (s *journalGroupStore) snapshotTokenSnapshot(senderID uint64) *pb.Snapshot {
	ref := s.state.snapshot
	return &pb.Snapshot{
		Metadata: proto.CloneOf(ref.metadata),
		Data: encodeSnapshotToken(snapshotToken{
			group: s.group, sender: senderID, index: ref.metadata.GetIndex(), term: ref.metadata.GetTerm(),
			blob: ref.name, size: ref.size, checksum: ref.checksum,
		}),
	}
}
