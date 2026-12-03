package clusterraft

import (
	"bytes"
	"crypto/rand"
	"errors"
	"fmt"
	"time"

	pb "go.etcd.io/raft/v3/raftpb"
	"google.golang.org/protobuf/proto"
)

const (
	snapshotLocalMagic      = "SQLOCAL1"
	snapshotLocalNonceBytes = 16
)

// A snapshotInstall is a container blob built from a fully staged stream. It
// belongs to the journal only once persistReady adopts it.
type snapshotInstall struct {
	nonce    string
	ref      journalSnapshotRef
	index    uint64
	created  time.Time
	timer    *time.Timer
	adopting bool
}

func isLocalSnapshotDescriptor(data []byte) bool {
	return bytes.HasPrefix(data, []byte(snapshotLocalMagic))
}

func localSnapshotDescriptor(nonce string) []byte {
	return append([]byte(snapshotLocalMagic), nonce...)
}

// PrepareSnapshotInstall builds the container for a completely staged stream
// and returns the message to step: the same MsgSnap with a local descriptor in
// place of the token. It returns ErrSnapshotPending until the whole stream is in.
func (g *Group) PrepareSnapshotInstall(msg *pb.Message) (*pb.Message, error) {
	snap := msg.GetSnapshot()
	token, err := decodeSnapshotToken(snap.GetData())
	if msg.GetType() != pb.MsgSnap || err != nil {
		return nil, errors.Join(errInvalidSnapshotToken, err)
	}
	meta := snap.GetMetadata()
	if token.group != g.cfg.GroupID || token.sender != msg.GetFrom() || token.index != meta.GetIndex() ||
		token.term != meta.GetTerm() || meta.GetConfState() == nil {
		return nil, fmt.Errorf("%w: token does not match its message", errInvalidSnapshotToken)
	}
	if _, ok := g.cfg.Machine.(RefSnapshotMachine); !ok {
		return nil, errors.New("machine cannot restore a streamed snapshot")
	}
	return g.store.prepareInstall(msg, token)
}

func (s *journalGroupStore) prepareInstall(msg *pb.Message, token snapshotToken) (*pb.Message, error) {
	x := &s.xfer
	x.mu.Lock()
	defer x.mu.Unlock()
	if x.closed {
		return nil, ErrStopped
	}
	key := snapshotKey{from: msg.GetFrom(), index: token.index, term: msg.GetTerm(), checksum: token.checksum}
	st := x.staging
	if st == nil || st.key != key || !st.complete {
		return nil, ErrSnapshotPending
	}
	if in := st.install; in != nil {
		if x.installs[in.nonce] == in {
			return localInstallMessage(msg, in.nonce), nil
		}
		s.dropStaging(st)
		return nil, ErrSnapshotPending
	}
	var end int64
	for _, ref := range st.refs {
		end = max(end, ref.SpanEnd)
	}
	if err := s.fenceJournal(end); err != nil {
		return nil, err
	}
	ref, err := s.stageRefCheckpoint(token.index, token.term, msg.GetSnapshot().GetMetadata().GetConfState(),
		journalSnapshotContainer{configIndex: st.configIndex, state: st.state, refs: st.refs})
	if err != nil {
		return nil, err
	}
	nonce := make([]byte, snapshotLocalNonceBytes)
	_, _ = rand.Read(nonce) // Never fails since Go 1.24.
	in := &snapshotInstall{nonce: string(nonce), ref: ref, index: token.index, created: time.Now()}
	in.timer = time.AfterFunc(snapshotInstallTTL, func() { s.expireInstall(in) })
	if x.installs == nil {
		x.installs = make(map[string]*snapshotInstall)
	}
	x.installs[in.nonce] = in
	if store := s.node.pinStore(); store != nil {
		store.releasePins(st.owner)
	}
	st.install, st.state, st.refs = in, nil, nil
	return localInstallMessage(msg, in.nonce), nil
}

func localInstallMessage(msg *pb.Message, nonce string) *pb.Message {
	out := proto.CloneOf(msg)
	out.Snapshot.Data = localSnapshotDescriptor(nonce)
	return out
}

// fenceJournal makes the journal durable through end. It runs before the
// container that references the bodies is written, in every
// durability mode.
func (s *journalGroupStore) fenceJournal(end int64) error {
	store := s.node.pinStore()
	if store == nil || end == 0 || store.durableThrough(end) {
		return nil
	}
	result, err := s.node.writer.enqueueEncoded(s.group, 0, true, nil, func([]byte) error { return nil })
	if err != nil {
		return err
	}
	if s.node.fenceHook != nil {
		s.node.fenceHook()
	}
	if completion := <-result; completion.err != nil {
		return completion.err
	}
	if !store.durableThrough(end) {
		return fmt.Errorf("%w: journal not durable through bodies at %d", errJournalCorrupt, end)
	}
	return nil
}

// installFor resolves a descriptor against the registered installs. The
// caller holds x.mu.
func (x *transferState) installFor(data []byte, meta *pb.SnapshotMetadata) (*snapshotInstall, error) {
	nonce := data[len(snapshotLocalMagic):]
	in := x.installs[string(nonce)]
	if len(nonce) != snapshotLocalNonceBytes || in == nil || in.index != meta.GetIndex() ||
		in.ref.metadata.GetTerm() != meta.GetTerm() {
		return nil, errUnknownLocalInstall
	}
	return in, nil
}

// checkInboundSnapshot runs before a message reaches Raft. A peer cannot
// supply an install descriptor or a container, because both name local
// journal bytes, and a token must be prepared first.
func (g *Group) checkInboundSnapshot(m *pb.Message) error {
	if m.GetType() != pb.MsgSnap {
		return nil
	}
	data := m.GetSnapshot().GetData()
	if isLocalSnapshotDescriptor(data) {
		x := &g.store.xfer
		x.mu.Lock()
		defer x.mu.Unlock()
		_, err := x.installFor(data, m.GetSnapshot().GetMetadata())
		return err
	}
	if !bytes.HasPrefix(data, []byte(snapshotVersion)) {
		return errUnpreparedSnapshot
	}
	return nil
}

// beginAdopt claims the install a descriptor names so no sweep unlinks its
// blob while persistReady journals it.
func (s *journalGroupStore) beginAdopt(snapshot *pb.Snapshot) (*snapshotInstall, error) {
	x := &s.xfer
	x.mu.Lock()
	defer x.mu.Unlock()
	in, err := x.installFor(snapshot.GetData(), snapshot.GetMetadata())
	if err != nil {
		return nil, err
	}
	in.adopting = true
	return in, nil
}

func (s *journalGroupStore) finishAdopt(in *snapshotInstall) {
	x := &s.xfer
	x.mu.Lock()
	defer x.mu.Unlock()
	in.timer.Stop()
	delete(x.installs, in.nonce)
}

// resolveLocalSnapshot reads the adopted blob a descriptor stands for.
func (s *journalGroupStore) resolveLocalSnapshot(sn *pb.Snapshot) (*pb.Snapshot, error) {
	stored := s.state.snapshot
	if stored.metadata == nil || stored.metadata.GetIndex() != sn.GetMetadata().GetIndex() ||
		stored.metadata.GetTerm() != sn.GetMetadata().GetTerm() {
		return nil, fmt.Errorf("%w: local snapshot descriptor does not match the stored checkpoint", errJournalCorrupt)
	}
	resolved, err := s.node.readSnapshot(stored)
	if err != nil {
		return nil, err
	}
	if !isJournalSnapshotContainer(resolved.GetData()) {
		return nil, fmt.Errorf("%w: local snapshot is not a container", errJournalCorrupt)
	}
	return resolved, nil
}

// sweepInstalls unlinks installs that Raft ignored: those at or below the
// committed index and those older than the install TTL.
func (s *journalGroupStore) sweepInstalls(committed uint64) {
	x := &s.xfer
	x.mu.Lock()
	defer x.mu.Unlock()
	s.sweepInstallsLocked(committed)
}

func (s *journalGroupStore) sweepInstallsLocked(committed uint64) {
	for nonce, in := range s.xfer.installs {
		if in.adopting || (in.index > committed && time.Since(in.created) <= snapshotInstallTTL) {
			continue
		}
		if s.node.unlinkSnapshot(s.group, in.ref.name) == nil {
			in.timer.Stop()
			delete(s.xfer.installs, nonce)
		}
	}
}

func (s *journalGroupStore) expireInstall(in *snapshotInstall) {
	x := &s.xfer
	x.mu.Lock()
	defer x.mu.Unlock()
	if x.closed || x.installs[in.nonce] != in || in.adopting {
		return
	}
	if s.node.unlinkSnapshot(s.group, in.ref.name) == nil {
		delete(x.installs, in.nonce)
	}
}
