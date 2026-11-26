package clusterraft

import (
	"bytes"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestBodyRecordsSkippedOnReplay(t *testing.T) {
	dir := t.TempDir()
	node := openPinNode(t, dir, true, journalSegmentHooks{})
	machine := newRefTestMachine()
	group := openRefGroup(t, node, refGroupConfig(node, 51, machine))
	type written struct {
		span journalRetirementRange
		data []byte
	}
	var records []written
	appendBody := func(group uint64, seed uint64, size int) {
		data := xferBody(seed, size)
		span, err := node.appendBodyRecord(group, data)
		require.NoError(t, err)
		require.EqualValues(t, size, span.end-span.start)
		records = append(records, written{span, data})
	}
	// Body records for the live group, for a group that never existed, and for
	// a group id between them, interleaved with ordinary Raft entries and
	// enough of them to roll the journal over several extents.
	for i := range 36 {
		proposeRef(t, group, refTestBody(2000, byte('a'+i%20)))
		appendBody(51, uint64(i), 20<<10)
		appendBody(777, uint64(1000+i), 9<<10)
		appendBody(52, uint64(2000+i), 100)
	}
	require.Greater(t, len(node.pinStore().manifest.extents), 2, "records span several extents")
	require.NoError(t, group.Snapshot(t.Context()))
	for _, r := range records {
		raw := make([]byte, len(r.data))
		require.NoError(t, readJournalAt(node.reader, raw, r.span.start))
		require.True(t, bytes.Equal(r.data, raw), "a body record's span reads back its data")
	}
	hard := node.groups[51].hard.GetCommit()
	entries := len(node.groups[51].entries)
	snapshot := node.groups[51].snapshot.name
	require.Contains(t, []string{"", snapshot}, snapshot)

	require.NoError(t, group.Close())
	require.NoError(t, node.close())
	node = openPinNode(t, dir, false, journalSegmentHooks{})
	t.Cleanup(func() { _ = node.close() })
	require.Nil(t, node.groups[777], "a body record never creates a group")
	require.Nil(t, node.groups[52])
	require.Equal(t, hard, node.groups[51].hard.GetCommit())
	require.Equal(t, entries, len(node.groups[51].entries))
	// Checkpoints and reopening keep working around them.
	reopened := newRefTestMachine()
	g := openRefGroup(t, node, refGroupConfig(node, 51, reopened))
	require.NotZero(t, proposeRef(t, g, refTestBody(2000, 'z')))
	for range 10 {
		proposeRef(t, g, refTestBody(20<<10, 'y'))
		require.NoError(t, g.Snapshot(t.Context()))
		appendBodyOn(t, node, 777)
	}
	require.NoError(t, g.Close())
	require.NoError(t, node.close())
	node = openPinNode(t, dir, false, journalSegmentHooks{})
	t.Cleanup(func() { _ = node.close() })
	require.Nil(t, node.groups[777])
}

func appendBodyOn(t *testing.T, node *journalGroupNode, group uint64) {
	t.Helper()
	_, err := node.appendBodyRecord(group, xferBody(group, 8<<10))
	require.NoError(t, err)
}

func TestBodyRecordHelpers(t *testing.T) {
	node := openPinNode(t, t.TempDir(), true, journalSegmentHooks{})
	t.Cleanup(func() { _ = node.close() })
	_, err := node.appendBodyRecord(5, nil)
	require.ErrorIs(t, err, errJournalTooLarge)
	_, err = node.appendBodyRecord(5, make([]byte, maxJournalBodyRecordBytes+1))
	require.ErrorIs(t, err, errJournalTooLarge)
	_, err = node.appendBodyRecord(5, make([]byte, 1<<20))
	require.ErrorIs(t, err, errJournalTooLarge, "the writer admits nothing larger than its extent")
	_, err = node.appendBodyRecord(0, []byte("x"))
	require.Error(t, err)

	record := []byte{journalGroupVersion, journalGroupBody, 1, 2, 3}
	require.True(t, isJournalBodyRecord(record))
	require.False(t, isJournalBodyRecord(record[:1]))
	require.False(t, isJournalBodyRecord([]byte{journalGroupVersion + 1, journalGroupBody}))
	require.False(t, isJournalBodyRecord([]byte{journalGroupVersion, journalGroupReady}))
	delta, err := decodeJournalGroupOp(journalRecord{group: 9, body: record})
	require.NoError(t, err)
	require.EqualValues(t, journalGroupBody, delta.kind)
	require.NoError(t, node.replayDelta(9, delta), "no group 9 exists and none is needed")
	require.Nil(t, node.groups[9])

	// The append index shadow takes no state from it either.
	index, err := newJournalAppendIndex(node.groups)
	require.NoError(t, err)
	before := index.bytes
	require.NoError(t, index.append(9, delta))
	require.Equal(t, before, index.bytes)
	require.Nil(t, index.shadow.groups[9])
}

func TestReplayDeltaRefusals(t *testing.T) {
	node := openPinNode(t, t.TempDir(), true, journalSegmentHooks{})
	t.Cleanup(func() { _ = node.close() })
	group := openPinGroup(t, node, 61, false)
	require.NoError(t, group.stopped())
	require.ErrorIs(t, node.replayDelta(404, journalGroupDelta{kind: journalGroupReady}), errJournalCorrupt, "an operation for a group that was never created")
	require.ErrorIs(t, node.replayDelta(61, journalGroupDelta{kind: journalGroupReady, identity: []byte{1}}), errJournalCorrupt, "a create-only identity on an update")
	require.ErrorIs(t, node.replayDelta(61, journalGroupDelta{kind: 99}), errJournalCorrupt, "an unknown kind")
}
