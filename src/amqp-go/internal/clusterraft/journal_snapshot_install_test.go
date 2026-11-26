package clusterraft

import (
	"encoding/binary"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	pb "go.etcd.io/raft/v3/raftpb"
)

func TestResolveLocalSnapshotRefusals(t *testing.T) {
	node := openPinNode(t, t.TempDir(), true, journalSegmentHooks{})
	t.Cleanup(func() { _ = node.close() })
	meta := &pb.SnapshotMetadata{Index: new(uint64(10)), Term: new(uint64(2)), ConfState: &pb.ConfState{Voters: []uint64{1}}}
	raw, err := node.stageSnapshot(&pb.Snapshot{Data: encodeSnapshot(1, []byte("raw")), Metadata: meta})
	require.NoError(t, err)
	store := &journalGroupStore{node: node, state: &journalGroupState{}}
	desc := &pb.Snapshot{Data: localSnapshotDescriptor("0123456789abcdef"), Metadata: meta}

	_, err = store.resolveLocalSnapshot(desc)
	require.ErrorIs(t, err, errJournalCorrupt, "no stored checkpoint")
	store.state.snapshot = raw
	_, err = store.resolveLocalSnapshot(&pb.Snapshot{Data: desc.Data, Metadata: &pb.SnapshotMetadata{Index: new(uint64(11)), Term: new(uint64(2))}})
	require.ErrorIs(t, err, errJournalCorrupt, "another index")
	_, err = store.resolveLocalSnapshot(&pb.Snapshot{Data: desc.Data, Metadata: &pb.SnapshotMetadata{Index: new(uint64(10)), Term: new(uint64(3))}})
	require.ErrorIs(t, err, errJournalCorrupt, "another term")
	_, err = store.resolveLocalSnapshot(desc)
	require.ErrorIs(t, err, errJournalCorrupt, "a raw blob is not an install")
	_, _, err = store.loadSnapshotContainer(desc)
	require.ErrorIs(t, err, errJournalCorrupt)

	require.NoError(t, os.Remove(filepath.Join(node.dir, raw.name)))
	_, err = store.resolveLocalSnapshot(desc)
	require.ErrorIs(t, err, os.ErrNotExist)
}

func TestReadPinsFromFileRefusals(t *testing.T) {
	dir := t.TempDir()
	write := func(name string, data []byte) *os.File {
		path := filepath.Join(dir, name)
		require.NoError(t, os.WriteFile(path, data, 0o600))
		file, err := os.Open(path)
		require.NoError(t, err)
		t.Cleanup(func() { _ = file.Close() })
		return file
	}
	_, isContainer, err := readPinsFromFile(write("raw", encodeSnapshot(1, []byte("raw"))), 12)
	require.NoError(t, err)
	require.False(t, isContainer)
	_, isContainer, err = readPinsFromFile(write("short", []byte("SQSNAP03xx")), 10)
	require.ErrorIs(t, err, errJournalCorrupt)
	require.True(t, isContainer)

	data, _, err := encodeJournalSnapshotContainer(journalSnapshotContainer{configIndex: 1, state: []byte("state")}, nil)
	require.NoError(t, err)
	pins, isContainer, err := readPinsFromFile(write("good", data), int64(len(data)))
	require.NoError(t, err)
	require.True(t, isContainer)
	require.Empty(t, pins.spans)
	_, _, err = readPinsFromFile(write("sizes", data), int64(len(data))+1)
	require.ErrorIs(t, err, errJournalCorrupt, "the header's lengths must account for the file")
	// A header that promises more pin bytes than the file has.
	head := append([]byte(nil), data[:journalSnapshotHeaderSize]...)
	binary.BigEndian.PutUint64(head[20:], 1<<20)
	_, _, err = readPinsFromFile(write("pins", head), int64(journalSnapshotHeaderSize))
	require.ErrorIs(t, err, errJournalCorrupt)

	closed := write("closed", data)
	require.NoError(t, closed.Close())
	_, _, err = readPinsFromFile(closed, int64(len(data)))
	require.ErrorIs(t, err, os.ErrClosed)
}

func TestFenceJournalFailureStopsPrepare(t *testing.T) {
	e := newXferEnv(t, journalServingExtentBytes, journalServingExtentBytes)
	e.seedRecords(xferSizes(4))
	msg := e.snapshotMessage()
	tr := e.open(msg)
	xferPump(t, tr, e.follower, 1<<20, nil)
	before := e.fnode.snapshotBytes.Load()
	// The received records are not yet durable; the fence's sync fails.
	e.fnode.pinStore().hooks.syncFile = func(*os.File) error { return errors.New("injected journal sync failure") }
	_, err := e.follower.PrepareSnapshotInstall(msg)
	require.ErrorContains(t, err, "injected journal sync failure")
	require.Equal(t, before, e.fnode.snapshotBytes.Load(), "no blob is written when the journal cannot be fenced")
	require.NoError(t, e.follower.store.fenceJournal(0), "nothing to fence")
}

func TestExpireStagingKeepsLiveStaging(t *testing.T) {
	e := newXferEnv(t, journalServingExtentBytes, journalServingExtentBytes)
	e.seedRecords(xferSizes(3))
	tr := e.open(e.snapshotMessage())
	_, err := xferSend(tr, e.follower, 1, 0, 1000)
	require.NoError(t, err)
	store := e.follower.store
	x := &store.xfer
	x.mu.Lock()
	st := x.staging
	x.mu.Unlock()
	store.expireStaging(st) // Touched a moment ago: stays.
	x.mu.Lock()
	require.Same(t, st, x.staging)
	st.last = time.Now().Add(-time.Hour)
	x.mu.Unlock()
	store.expireStaging(&snapshotStaging{timer: time.NewTimer(time.Hour)}) // Not the current staging: ignored.
	x.mu.Lock()
	require.Same(t, st, x.staging)
	x.mu.Unlock()
	store.expireStaging(st)
	x.mu.Lock()
	require.Nil(t, x.staging)
	x.mu.Unlock()
	store.closeTransfers()
	store.closeTransfers() // Idempotent.
	_, err = xferSend(tr, e.follower, 1, 0, 1000)
	require.ErrorIs(t, err, ErrStopped)
}
