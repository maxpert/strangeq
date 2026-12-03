package clusterraft

import (
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"os"
	"path/filepath"
	"strings"

	pb "go.etcd.io/raft/v3/raftpb"
	"google.golang.org/protobuf/proto"
)

const journalSnapshotPrefix = "raft-snap-"

func validJournalSnapshot(ref journalSnapshotRef) bool {
	return ref.metadata.GetIndex() != 0 && ref.metadata.GetTerm() != 0 && ref.metadata.GetConfState() != nil &&
		ref.size > 0 && ref.size <= maxJournalFrameBytes && strings.HasPrefix(ref.name, journalSnapshotPrefix) &&
		len(ref.name) > len(journalSnapshotPrefix) && !strings.ContainsAny(ref.name, "/\\\x00")
}

func (n *journalGroupNode) stageSnapshot(snapshot *pb.Snapshot) (journalSnapshotRef, error) {
	data := snapshot.GetData()
	if len(data) == 0 || len(data) > maxJournalFrameBytes || snapshot.GetMetadata().GetIndex() == 0 ||
		snapshot.GetMetadata().GetTerm() == 0 || snapshot.GetMetadata().GetConfState() == nil {
		return journalSnapshotRef{}, fmt.Errorf("invalid raft journal snapshot")
	}
	if bytes := n.snapshotBytes.Add(int64(len(data))); bytes > journalGroupMaxSnapshotBytes {
		n.snapshotBytes.Add(-int64(len(data)))
		return journalSnapshotRef{}, fmt.Errorf("raft journal snapshot directory capacity: %w", errJournalTooLarge)
	}
	published := false
	defer func() {
		if !published {
			n.snapshotBytes.Add(-int64(len(data)))
		}
	}()

	// Limit copying and syncing snapshot blobs to one at a time. The shared
	// append writer holds no mutex or admission while a snapshot is staged.
	n.snapshotMu.Lock()
	defer n.snapshotMu.Unlock()
	file, err := os.CreateTemp(n.dir, "."+journalSnapshotPrefix+"*")
	if err != nil {
		return journalSnapshotRef{}, err
	}
	defer os.Remove(file.Name())
	if _, err := file.Write(data); err != nil {
		_ = file.Close()
		return journalSnapshotRef{}, err
	}
	if err := n.syncFile(file); err != nil {
		_ = file.Close()
		return journalSnapshotRef{}, err
	}
	if err := file.Close(); err != nil {
		return journalSnapshotRef{}, err
	}
	name := strings.TrimPrefix(filepath.Base(file.Name()), ".")
	if err := os.Link(file.Name(), filepath.Join(n.dir, name)); err != nil {
		return journalSnapshotRef{}, err
	}
	published = true
	if err := n.syncDir(n.dir); err != nil {
		return journalSnapshotRef{}, err
	}
	return journalSnapshotRef{
		metadata: proto.CloneOf(snapshot.GetMetadata()), name: name,
		size: uint32(len(data)), checksum: crc32.Checksum(data, journalChecksum),
	}, nil
}

func (n *journalGroupNode) readSnapshot(ref journalSnapshotRef) (*pb.Snapshot, error) {
	if ref.metadata == nil {
		return &pb.Snapshot{}, nil
	}
	if !validJournalSnapshot(ref) {
		return nil, fmt.Errorf("%w: invalid raft journal snapshot reference", errJournalCorrupt)
	}
	path := filepath.Join(n.dir, ref.name)
	info, err := os.Lstat(path)
	if err != nil {
		return nil, err
	}
	if !info.Mode().IsRegular() || info.Size() != int64(ref.size) {
		return nil, fmt.Errorf("%w: wrong size or type for snapshot %s", errJournalCorrupt, ref.name)
	}
	file, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer file.Close()
	info, err = file.Stat()
	if err != nil {
		return nil, err
	}
	if !info.Mode().IsRegular() || info.Size() != int64(ref.size) {
		return nil, fmt.Errorf("%w: wrong size for snapshot %s", errJournalCorrupt, ref.name)
	}
	data := make([]byte, ref.size)
	if _, err := io.ReadFull(file, data); err != nil {
		return nil, err
	}
	if crc32.Checksum(data, journalChecksum) != ref.checksum {
		return nil, fmt.Errorf("%w: invalid snapshot checksum for %s", errJournalCorrupt, ref.name)
	}
	return &pb.Snapshot{Data: data, Metadata: proto.CloneOf(ref.metadata)}, nil
}

// pinStore returns the segment store that owns the pin registry, or nil when
// the node has no segmented journal.
func (n *journalGroupNode) pinStore() *journalSegmentStorage {
	if reader, ok := n.reader.(*journalSegmentReader); ok {
		return reader.store
	}
	return nil
}

// unlinkSnapshot removes a blob that has been counted in snapshotBytes and
// releases its pins only after the file is gone. A failed remove changes
// neither the accounting nor the pins; the startup sweep retries.
func (n *journalGroupNode) unlinkSnapshot(group uint64, name string) error {
	path := filepath.Join(n.dir, name)
	info, err := os.Stat(path)
	if err == nil {
		err = os.Remove(path)
	}
	switch {
	case err == nil:
		n.snapshotBytes.Add(-info.Size())
	case !errors.Is(err, os.ErrNotExist):
		return err
	}
	if store := n.pinStore(); store != nil {
		store.releasePins(journalPinOwner{group: group, name: name})
	}
	return nil
}

// loadSnapshotPins registers the pins of every blob inventorySnapshots kept,
// then lets reclaim run. It runs before the writer exists, so no reclaim can
// have removed a pinned extent. Groups that are never opened still pin.
func (n *journalGroupNode) loadSnapshotPins() error {
	store := n.pinStore()
	if store == nil {
		return nil
	}
	kept := make(map[string]journalSnapshotRef)
	groups := make(map[string]uint64)
	for group, state := range n.groups {
		if state.snapshot.metadata != nil {
			kept[state.snapshot.name] = state.snapshot
			groups[state.snapshot.name] = group
		}
	}
	if roots := store.processRoots; roots != nil {
		roots.mu.RLock()
		for name, group := range roots.physical.SnapshotGroups {
			if _, live := kept[name]; !live && strings.HasPrefix(name, journalSnapshotPrefix) {
				kept[name] = journalSnapshotRef{name: name}
				groups[name] = group
			}
		}
		roots.mu.RUnlock()
	}
	for name, ref := range kept {
		path := filepath.Join(n.dir, name)
		head := make([]byte, len(journalSnapshotContainerMagic))
		file, err := os.Open(path)
		if errors.Is(err, os.ErrNotExist) && ref.metadata == nil {
			continue // A root-pinned name whose file is already gone.
		}
		if err != nil {
			return err
		}
		size := ref.size
		if ref.metadata == nil {
			info, statErr := file.Stat()
			if statErr != nil {
				_ = file.Close()
				return statErr
			}
			size = uint32(info.Size())
		}
		_, err = io.ReadFull(file, head)
		_ = file.Close()
		if err != nil && !errors.Is(err, io.EOF) && !errors.Is(err, io.ErrUnexpectedEOF) {
			return err
		}
		if !isJournalSnapshotContainer(head) {
			continue // Legacy raw blobs carry no body refs.
		}
		ref.size = size
		pins, err := readJournalSnapshotPins(path, ref)
		if err != nil {
			return fmt.Errorf("load pins of snapshot %s: %w", name, err)
		}
		if err := store.registerPins(journalPinOwner{group: groups[name], name: name}, pins); err != nil {
			return fmt.Errorf("register pins of snapshot %s: %w", name, err)
		}
	}
	// Every pinned span lies in a recovered extent, so no unselected one holds
	// a body.
	if err := store.removeUnselectedExtents(); err != nil {
		return err
	}
	store.mu.Lock()
	store.pinsLoaded = true
	store.mu.Unlock()
	store.requestFullPunch()
	return nil
}

// stageRefCheckpoint publishes a container blob in the exact order that keeps
// every pinned body reachable: the blob is durable, then its pins are
// registered, then the journal is durable through every pinned span. Only
// after that may the caller journal a record that references the blob.
func (s *journalGroupStore) stageRefCheckpoint(index, term uint64, conf *pb.ConfState, c journalSnapshotContainer) (journalSnapshotRef, error) {
	store := s.node.pinStore()
	data, pins, err := encodeJournalSnapshotContainer(c)
	if err != nil {
		return journalSnapshotRef{}, err
	}
	ref, err := s.node.stageSnapshot(&pb.Snapshot{
		Metadata: &pb.SnapshotMetadata{Index: new(index), Term: new(term), ConfState: conf}, Data: data,
	})
	if err != nil {
		return journalSnapshotRef{}, err
	}
	s.node.stageStep(2)
	if store == nil {
		return ref, nil
	}
	owner := journalPinOwner{group: s.group, name: ref.name}
	abandon := func(cause error) (journalSnapshotRef, error) {
		store.releasePins(owner)
		if err := os.Remove(filepath.Join(s.node.dir, ref.name)); err == nil {
			s.node.snapshotBytes.Add(-int64(ref.size))
		}
		return journalSnapshotRef{}, cause
	}
	if err := store.registerPins(owner, pins); err != nil {
		return abandon(err)
	}
	s.node.stageStep(3)
	if err := s.syncPinnedSpans(store, pins); err != nil {
		return abandon(err)
	}
	s.node.stageStep(4)
	return ref, nil
}

func (s *journalGroupStore) syncPinnedSpans(store *journalSegmentStorage, pins journalPinSet) error {
	var end int64
	for _, span := range pins.spans {
		end = max(end, span.end)
	}
	if end == 0 || store.durableThrough(end) {
		return nil
	}
	// A process root names this blob only together with the extents its pins
	// hold, synced before the root is published, so a process checkpoint asks
	// for a root and does not wait. Eligibility is read now, never cached: once
	// activation withdraws process durability the fence waits again.
	if s.processDurability && s.node.writer.preparedProcessAllowed() {
		s.node.writer.demandCertify(end)
		return nil
	}
	if err := s.fenceJournal(end); err != nil {
		return fmt.Errorf("sync journal through pinned bodies: %w", err)
	}
	return nil
}

func (n *journalGroupNode) stageStep(step int) {
	if n.stageHook != nil {
		n.stageHook(step)
	}
}
