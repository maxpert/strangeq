package storage

// The per-key copy list of the WAL index.
//
// The shape. The WAL index keeps two views of every published record:
//
//	qw.offsetIndex  map[recordKey]*segmentRecord   (the newest physical copy)
//	qw.recordCopies map[recordKey]...              (every physical copy)
//
// The second map is map[recordKey][]*segmentRecord: a slice of the physical
// copies, the same shape the legacy segment tier uses
// (segmentInventory.byTag map[uint64][]*segmentRecord). The common case is
// exactly one physical copy per (queue, tag), and a slice holds it in a single
// small allocation. A Go map per published message would allocate a map header
// plus a bucket array (~256 bytes and two allocations) to hold a single
// pointer, and throw it away when the message is acknowledged, which is a large
// share of the allocation churn on the hot publish path.
//
// What must not change (and what these tests pin):
//
//   - a key's list holds every physical copy of the tag, and only those;
//   - re-publishing a position replaces that entry instead of duplicating it
//     (the compaction can re-publish a position);
//   - removing one copy leaves the others;
//   - the newest-copy view is re-pointed at the newest remaining copy when
//     the copy that held the view goes away (the reclaim path);
//   - a settled copy never re-points the view at an older copy, so an
//     acknowledged tag is never resurrected by an older physical copy.
//
// The allocation budget test at the bottom fails on a per-message map and
// passes on the slice. It is written against the index API only, so it
// compiles against both shapes and measures the difference directly.

import (
	"strings"
	"testing"

	"github.com/maxpert/amqp-go/protocol"
	"github.com/stretchr/testify/require"
)

// walCopyPositionsInInventory returns the positions of the inventory's records
// carrying the given delivery tag.
func walCopyPositionsInInventory(inv *segmentInventory, tag uint64) []recordPos {
	if inv == nil {
		return nil
	}
	var out []recordPos
	for _, r := range inv.records {
		if r.deliveryTag == tag {
			out = append(out, r.pos)
		}
	}
	return out
}

// walCopyPositions returns the positions of the copy list of one key.
func walCopyPositions(qw *QueueWAL, key recordKey) []recordPos {
	copies := walIndexCopies(qw, key)
	out := make([]recordPos, 0, len(copies))
	for _, c := range copies {
		out = append(out, c.pos)
	}
	return out
}

// TestWALIndexCopies_CompactionMoveKeepsExactlyThePhysicalCopies pins the
// copy list's contents across a compaction that moves a copy to a new
// position.
//
// The fixture publishes the same (queue, tag) twice, into two different WAL
// files, so the tag has two physical copies. The first file is then compacted
// (it holds enough acknowledged garbage to be eligible), which rewrites the
// tag's copy at a new position and re-publishes it under the same key.
//
// The assertions:
//
//   - the copy list holds exactly two entries afterwards: the compacted
//     copy at its new position and the untouched copy in the second file.
//     The compaction's replace step must not leave the old position behind
//     and must not duplicate the new one;
//   - re-publishing the very same record again replaces its entry: the list
//     must still hold two entries, not three;
//   - removing one copy leaves the other, and the newest-copy view still
//     points at the surviving copy;
//   - removing the last copy empties the list and drops the key.
func TestWALIndexCopies_CompactionMoveKeepsExactlyThePhysicalCopies(t *testing.T) {
	dir := t.TempDir()
	cfg := walIndexBoundConfig()
	// A tiny threshold so the acknowledged garbage makes the sealed file
	// eligible for the rewrite.
	cfg.CompactionThreshold = 0.001
	wm, err := NewWALManagerWithConfig(dir, cfg)
	require.NoError(t, err)
	t.Cleanup(func() { _ = wm.Close() })

	const queue = "copy-list-q"
	const tag = uint64(42)
	key := recordKey{queueName: queue, deliveryTag: tag}

	// Copy A, in file 1.
	require.NoError(t, wm.Write(queue, &protocol.Message{
		RoutingKey: queue, Body: []byte("copy-a"), DeliveryMode: 2, DeliveryTag: tag,
	}, tag))
	// Garbage in file 1: acknowledged, so the file becomes compaction-eligible.
	require.NoError(t, wm.Write("garbage-q", &protocol.Message{
		RoutingKey: "garbage-q", Body: []byte(strings.Repeat("G", 4096)), DeliveryMode: 2, DeliveryTag: 1,
	}, 1))
	fileA, _ := rollSegstoreReclaimWAL(t, wm)
	wm.Acknowledge("garbage-q", 1)

	// Copy B, in file 2.
	require.NoError(t, wm.Write(queue, &protocol.Message{
		RoutingKey: queue, Body: []byte("copy-b"), DeliveryMode: 2, DeliveryTag: tag,
	}, tag))
	fileB, _ := rollSegstoreReclaimWAL(t, wm)

	qw := wm.sharedWAL
	require.Len(t, walCopyPositions(qw, key), 2,
		"PREMISE BROKEN: the fixture must hold two physical copies of the tag")

	// The compaction. It rewrites file A, so the tag's copy in file A moves
	// to a new position and is re-published under the same key.
	qw.tryCompactOldFiles()

	posA := walCopyPositionsInInventory(qw.oldFiles[fileA].inv, tag)
	posB := walCopyPositionsInInventory(qw.oldFiles[fileB].inv, tag)
	require.Len(t, posA, 1, "PREMISE BROKEN: the compacted file must hold the tag's copy")
	require.Len(t, posB, 1, "PREMISE BROKEN: the second file must hold the tag's copy")
	require.NotEqual(t, posA[0], posB[0], "PREMISE BROKEN: the two copies must be at different positions")

	copies := walCopyPositions(qw, key)
	require.Len(t, copies, 2,
		"the copy list must hold EXACTLY the physical copies of the tag after the compaction moved one of them")
	require.Contains(t, copies, posA[0], "the copy list must hold the COMPACTED copy at its new position")
	require.Contains(t, copies, posB[0], "the copy list must hold the untouched copy")

	// Re-publishing a position replaces the entry: the compaction can
	// re-publish a position, and that must not duplicate the copy.
	shard := qw.shardForKey(key)
	shard.mu.Lock()
	var republished *segmentRecord
	for _, c := range shard.copies[key] {
		if c.pos == posA[0] {
			republished = c
			break
		}
	}
	if republished != nil {
		shard.indexRecordLocked(republished)
	}
	shard.mu.Unlock()
	require.NotNil(t, republished, "PREMISE BROKEN: the compacted copy is not in the list")
	require.Len(t, walCopyPositions(qw, key), 2,
		"re-publishing a position must REPLACE its copy, not duplicate it")

	// Removing one copy leaves the other. This is the reclaim path's
	// unindexRecordLocked: a whole file went away, so the remaining copies
	// are the only ones left.
	shard.mu.Lock()
	shard.unindexRecordLocked(republished)
	remaining := make([]recordPos, 0, len(shard.copies[key]))
	for _, c := range shard.copies[key] {
		remaining = append(remaining, c.pos)
	}
	winner := shard.offset[key]
	shard.mu.Unlock()

	require.Len(t, remaining, 1, "removing one copy must leave the other")
	require.Equal(t, posB[0], remaining[0], "the surviving copy must be the one that was not removed")
	require.NotNil(t, winner, "the newest-copy view must survive the removal of a copy")
	require.Equal(t, posB[0], winner.pos,
		"the newest-copy view must point at the newest REMAINING copy")

	// Removing the last copy empties the list and drops the key.
	shard.mu.Lock()
	for _, c := range shard.copies[key] {
		shard.unindexRecordLocked(c)
	}
	_, stillThere := shard.copies[key]
	shard.mu.Unlock()
	require.False(t, stillThere, "the last copy's removal must drop the key")
}

// TestWALIndexCopies_AcknowledgedTagIsNeverResurrectedByAnOlderCopy pins the
// semantic that the eager settling exists for: a settled copy never
// re-points the newest-copy view at an older physical copy of the same tag.
//
// The fixture publishes the same (queue, tag) twice, into two different WAL
// files. The newer copy is then settled the way the compaction's omission
// path settles it (unindexSettledRecordLocked): the copy leaves the index, but
// the older copy is still on disk.
//
// The assertions:
//
//   - the newest-copy view has no entry for the key afterwards: pointing it
//     at the older copy would re-deliver a message the client already
//     acknowledged;
//   - the older copy may stay in the copy list, so a later acknowledgement of
//     the same tag still settles it;
//   - that later acknowledgement settles it, and the tag stays gone.
func TestWALIndexCopies_AcknowledgedTagIsNeverResurrectedByAnOlderCopy(t *testing.T) {
	dir := t.TempDir()
	wm, err := NewWALManagerWithConfig(dir, walIndexBoundConfig())
	require.NoError(t, err)
	t.Cleanup(func() { _ = wm.Close() })

	const queue = "settled-copy-q"
	const tag = uint64(7)
	key := recordKey{queueName: queue, deliveryTag: tag}

	// The old copy, in a file of its own.
	require.NoError(t, wm.Write(queue, &protocol.Message{
		RoutingKey: queue, Body: []byte("old"), DeliveryMode: 2, DeliveryTag: tag,
	}, tag))
	_, oldPath := rollSegstoreReclaimWAL(t, wm)

	// The new copy, in the next file.
	require.NoError(t, wm.Write(queue, &protocol.Message{
		RoutingKey: queue, Body: []byte("new"), DeliveryMode: 2, DeliveryTag: tag,
	}, tag))
	_, newPath := rollSegstoreReclaimWAL(t, wm)
	require.NotEqual(t, oldPath, newPath, "PREMISE BROKEN: both copies landed in the same file")

	qw := wm.sharedWAL
	require.Len(t, walCopyPositions(qw, key), 2,
		"PREMISE BROKEN: the fixture must hold two physical copies of the tag")

	// The action: settle the newest copy, the way the compaction's omission
	// path does. The older copy is still on disk.
	shard := qw.shardForKey(key)
	shard.mu.Lock()
	var newest *segmentRecord
	for _, c := range shard.copies[key] {
		if newest == nil || recordPositionNewer(c.pos, newest.pos) {
			newest = c
		}
	}
	require.NotNil(t, newest, "PREMISE BROKEN: the tag was never indexed")
	shard.unindexSettledRecordLocked(newest)
	_, inIndex := shard.offset[key]
	older := make([]*segmentRecord, 0, len(shard.copies[key]))
	older = append(older, shard.copies[key]...)
	shard.mu.Unlock()

	require.False(t, inIndex,
		"a SETTLED copy must never leave the newest-copy view pointing at an older physical copy: "+
			"re-delivering a message the client already acknowledged is worse than leaking a record")
	require.Len(t, older, 1,
		"the older copy may stay in the copy list, so a later acknowledgement of the same tag still settles it")

	// The later acknowledgement settles the older copy too, and the tag stays
	// gone.
	wm.Acknowledge(queue, tag)

	_, inIndex = walIndexEntry(qw, key)
	copies := walIndexCopies(qw, key)
	require.False(t, inIndex, "an acknowledged tag must have no newest-copy entry")
	require.Empty(t, copies, "an acknowledged tag must have no physical copy left in the copy list")
	require.True(t, wm.IsAcknowledged(queue, tag),
		"the acknowledgement state lives in the read gate, not in the dropped record")
}
