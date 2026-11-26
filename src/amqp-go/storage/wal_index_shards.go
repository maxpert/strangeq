package storage

import (
	"sync"
	"sync/atomic"
)

// The sharded WAL index.
//
// Why the index is sharded.
//
// The WAL's physical index is a pair of maps:
//
//
//	qw.offsetIndex  map[recordKey]*segmentRecord    (the newest copy per key)
//	qw.recordCopies map[recordKey][]*segmentRecord   (every physical copy)
//
// An acknowledgement mutates that index: a settled record leaves it eagerly, so
// the index holds only the records that are not yet acknowledged and stays
// bounded by the in-flight set (see wal_index_bound_test.go). That is the
// memory bound, and it is not negotiable: without it the index would grow
// without bound (peak RSS was 2,236 MB).
//
// But "the acknowledgement path mutates the index" means the acknowledgement
// path needs the write lock, and in the 1 KiB / 10 producer benchmark (1 KiB
// bodies, 10 producers, 10 consumers, prefetch 100, publisher confirms) the
// broker acknowledges about 100,000 messages per second. One global exclusive
// lock cannot carry that:
//
//
//	mutex profile with one global lock:
//	  total contention                                     391.66 s
//	  WALManager.Acknowledge -> RWMutex.Unlock            337.24 s  (96.06%)
//	  commitBatch -> RWMutex.Unlock (waiting)               13.62 s  ( 3.88%)
//	  hotCache.Get / Put / Delete (their own mutex)          ~6.1 s  ( 1.6%)
//
// The committer queues behind the acknowledgers for the same lock, so the
// group-commit cycle stretched from 5.9 ms to 9.9 ms even though the batch
// itself was healthy (970 messages per fsync) and the fsync took only 3.93 ms.
//
// The index is split into shards and the exclusive section of the
// acknowledgement path is per shard, so the contention is spread over the
// shards instead of concentrated on one lock.
//
// The shard is chosen by the delivery tag alone.
//
// Not by the queue name: every physical copy of one (queue, tag) must land in
// the same shard, because a key's copy list is one slice and a list that
// spanned two shards could not be updated under one lock. The broker's tags are
// globally unique (see broker.PackTag), so the tag alone identifies the key's
// shard.
//
// The lock order.
//
//
//	fileMutex -> (one shard lock at a time) -> oldFilesMutex -> oldFileCacheMutex
//
// bitmapMutex stays a leaf-only lock: it is never held while a shard lock is
// held. oldFileCacheMutex stays a leaf too.
//
// The committer and the acknowledgement path take one shard lock at a time
// (lock, work, release, next shard), so they can never hold two shards at once
// and therefore can never deadlock against each other or against the cold paths
// that take every shard. The cold paths (the reclaim sweep and the compaction's
// install) take every shard's write lock in ascending shard order, which is the
// sharded equivalent of one global write lock: they must exclude every reader
// and every writer at once (the reclaim unlinks a file, so no reader may be
// inside a ReadAt of it; the compaction renames a file over its original, so
// the index must not change under it).

// walIndexShardCount is the number of shards the WAL's physical index is
// split into. It is a power of two so the shard is a mask, not a modulo.
const walIndexShardCount = 64

// walIndexShard is one shard of the physical index: the newest-copy map, the
// complete-copy map, and the lock that guards them.
//
// The lock is per shard, and it is the only lock the acknowledgement path
// takes. That is the whole point of the shard: an acknowledgement of tag T
// excludes the acknowledgements of the tags in the other 63 shards, and
// nothing else.
type walIndexShard struct {
	mu     sync.RWMutex
	offset map[recordKey]*segmentRecord
	copies map[recordKey][]*segmentRecord

	// settledPending is the queue of records this shard's ack path has
	// settled but whose per-file inventory entry has not yet been deleted.
	//
	// The ACK path may not delete the inventory entry itself: a file's
	// inventory is shared by every shard, so two acknowledgements of two tags
	// in the same file would mutate the same map under two different shard
	// locks (a data race, and a map corruption). It only queues the record,
	// under the shard lock it already holds. The committer then drains the
	// queue under fileMutex, taking one shard at a time, and deletes each
	// entry from the active file's inventory (see drainSettledInventoryLocked).
	//
	// Guarded by mu.
	settledPending []*segmentRecord

	// pending is a lock-free flag: true while settledPending is non-empty.
	// The committer reads it without taking the shard lock (64 atomic loads
	// per batch), so an idle shard costs no lock; the drain re-checks the
	// queue under the lock and clears the flag only when it is empty, so a
	// concurrent settle can never be lost.
	pending atomic.Bool

	// highWater is the largest len(copies)+len(offset) this shard has held
	// since its maps were last rebuilt. A Go map never returns bucket memory
	// on delete, so this is the proxy for the map's retained bucket capacity:
	// after the unacked set's ramp-up peak, the maps keep the peak's buckets
	// even though the live count is tiny. settleRecordLocked rebuilds the
	// maps when the live count falls below a quarter of this, and the
	// rebuild resets it.
	//
	// Guarded by mu.
	highWater int

	// insertsSinceRebuild counts the new keys indexed since the maps were
	// last (re)built, and churnRebuilds how many times the churn rule below
	// has rebuilt them (observability for the tests). See
	// walIndexChurnRebuildFactor.
	//
	// Guarded by mu.
	insertsSinceRebuild int
	churnRebuilds       int
}

// walIndexChurnRebuildFactor bounds the bucket memory a shard's maps retain
// under steady-state churn.
//
// The shrink rule (shrinkMapsIfIdleLocked) rebuilds the maps when the live count
// falls below a quarter of its high-water mark, i.e. when the backlog drains.
// It never fires at a constant backlog, and a constant backlog is exactly
// the fsync:off benchmark shape: the depth gate pins the queue at ~52k
// unacknowledged messages while ~100k+ keys per second enter the index
// (commit) and leave it (ack). A Go map under insert/delete churn at a
// constant live count keeps growing: a delete leaves a tombstone, an insert
// that finds no free slot grows the table, and the table is never returned.
// Measured in isolation (64 shards, 53,000 live keys, FIFO churn): the two
// maps grow from 6.8 MB after the fill to 25.7 MB after ~1.4 M inserts.
//
// So a shard also rebuilds its maps once it has indexed this many times its
// live count (plus walIndexChurnRebuildFloor) of new keys since the last
// rebuild. The rebuild is the shrink one (same lock, same copy) and its cost
// is amortised: copying L live keys once per factor*L inserts is O(1/factor)
// map writes per insert. With the rule the same churn settles at ~13 MB
// (~2x the compact size: one doubling to make room for tombstones).
const walIndexChurnRebuildFactor = 4

// walIndexChurnRebuildFloor keeps a nearly empty shard from rebuilding every
// few inserts: the trigger is factor * (live + floor) inserts.
const walIndexChurnRebuildFloor = 64

// walIndexShardOf returns the shard a delivery tag belongs to.
//
// The hash is the splitmix64 finalizer. The broker packs a delivery tag as
// (queue ordinal << 44) | per-queue sequence, so the tags of one queue are
// dense and the tags of different queues differ only in the high bits. A raw
// tag % N would therefore crowd most of the traffic into a narrow band of
// shards; the finalizer spreads any input evenly over the shards.
func walIndexShardOf(tag uint64) int {
	x := tag + 0x9E3779B97F4A7C15
	x = (x ^ (x >> 30)) * 0xBF58476D1CE4E5B9
	x = (x ^ (x >> 27)) * 0x94D049BB133111EB
	x ^= x >> 31
	return int(x & uint64(walIndexShardCount-1))
}

// shardForTag returns the shard that holds the given delivery tag.
func (qw *QueueWAL) shardForTag(tag uint64) *walIndexShard {
	return &qw.indexShards[walIndexShardOf(tag)]
}

// shardForKey returns the shard that holds the given key.
func (qw *QueueWAL) shardForKey(key recordKey) *walIndexShard {
	return &qw.indexShards[walIndexShardOf(key.deliveryTag)]
}

// initIndexShards prepares every shard's maps. It is called once, when the
// WAL is built; the maps are lazily created as well, so a QueueWAL that is
// assembled by hand (the tests do) still works.
func (qw *QueueWAL) initIndexShards() {
	for i := range qw.indexShards {
		sh := &qw.indexShards[i]
		if sh.offset == nil {
			sh.offset = make(map[recordKey]*segmentRecord)
		}
		if sh.copies == nil {
			sh.copies = make(map[recordKey][]*segmentRecord)
		}
	}
}

// lockAllIndexShards takes every shard's write lock, in ascending shard
// order. unlockAllIndexShards releases them in the reverse order.
//
// This is the sharded equivalent of the old single global index lock, and it
// is used only by the two cold paths that must exclude every reader and every
// writer at once:
//
//   - the reclaim sweep, which unlinks a sealed file: no reader may be inside
//     a ReadAt of that file, and no acknowledgement may be settling a copy
//     out of it;
//   - the compaction's install, which renames the rewritten file over the
//     original: the index must not change while the bytes are being swapped.
//
// The order is fixed. A path that takes one shard at a time never holds two
// shards at once, so it cannot deadlock against this one; and two paths that
// take every shard take them in the same ascending order.
func (qw *QueueWAL) lockAllIndexShards() {
	for i := range qw.indexShards {
		qw.indexShards[i].mu.Lock()
	}
}

func (qw *QueueWAL) unlockAllIndexShards() {
	for i := len(qw.indexShards) - 1; i >= 0; i-- {
		qw.indexShards[i].mu.Unlock()
	}
}

// indexRecord publishes r into the shard its delivery tag belongs to,
// taking that shard's write lock.
//
// It is the committer's per-record step: the committer holds fileMutex (so
// the commits are serialized with each other) and it takes one shard at a
// time, so it never holds two shards at once.
func (qw *QueueWAL) indexRecord(r *segmentRecord) {
	if r == nil {
		return
	}
	sh := qw.shardForTag(r.deliveryTag)
	sh.mu.Lock()
	sh.indexRecordLocked(r)
	sh.mu.Unlock()
}

// The copy list is map[recordKey][]*segmentRecord: a slice of the physical
// copies, the same shape the legacy segment tier uses (segmentInventory.byTag
// map[uint64][]*segmentRecord). The common case is exactly one physical copy
// per (queue, tag), so a slice costs one allocation for the one-element list. A
// Go map per published message (map[recordKey]map[recordPos]*segmentRecord)
// would allocate a whole map header plus a bucket array (~256 bytes and two
// allocations) to hold a single pointer, and throw it away when the message was
// acknowledged, which is a large share of the allocation churn on the hot
// publish path.
//
// The semantics:
//
//   - the list holds every physical copy of the key;
//   - a position is published at most once: re-publishing a position (the
//     compaction can move a copy onto a position the key already holds)
//     replaces that entry instead of duplicating it;
//   - the newest-copy view still points at the newest copy.
func (s *walIndexShard) indexRecordLocked(r *segmentRecord) {
	if r == nil {
		return
	}
	key := recordKey{queueName: r.queueName, deliveryTag: r.deliveryTag}
	if s.copies == nil {
		s.copies = make(map[recordKey][]*segmentRecord)
	}
	copies := s.copies[key]
	replaced := false
	for i := range copies {
		if copies[i].pos == r.pos {
			copies[i] = r
			replaced = true
			break
		}
	}
	newKey := len(copies) == 0
	if !replaced {
		copies = append(copies, r)
	}
	s.copies[key] = copies
	if s.offset == nil {
		s.offset = make(map[recordKey]*segmentRecord)
	}
	if current := s.offset[key]; current == nil || recordPositionNewer(r.pos, current.pos) {
		s.offset[key] = r
	}
	if n := len(s.copies) + len(s.offset); n > s.highWater {
		s.highWater = n
	}
	if newKey {
		s.noteInsertLocked()
	}
}

// noteInsertLocked counts one new key and rebuilds the maps once the shard has
// absorbed walIndexChurnRebuildFactor times its live count of new keys since
// the last rebuild (see walIndexChurnRebuildFactor). Caller holds the shard's
// write lock.
//
// A pure fill never triggers it: while the shard is growing toward its live
// set, the live count grows with the inserts, so inserts can only exceed
// factor*(live+floor) once keys have also left the maps, i.e. under churn,
// which is the only case in which the maps hold tombstones worth dropping.
//
// It is called only from the insert path (indexRecordLocked), never from a
// loop that ranges over this shard's maps, so swapping the maps here cannot
// change a map under an iterator.
func (s *walIndexShard) noteInsertLocked() {
	s.insertsSinceRebuild++
	if s.insertsSinceRebuild > walIndexChurnRebuildFactor*(len(s.offset)+walIndexChurnRebuildFloor) {
		s.rebuildMapsLocked()
		s.churnRebuilds++
	}
}

// removeRecordCopyLocked removes the copy at the given position from a copy
// list and returns the shortened list.
//
// The list is the key's own backing array, so the removal is in place: the
// survivors above the removed entry move down into it, and the returned slice
// is the same array with a shorter length. A position that is not in the
// list leaves it untouched.
//
// It is the exact inverse of indexRecordLocked's "a position is published at
// most once" rule, and it is the same in-place removal the legacy segment
// tier's dropFromByTag already does.
func removeRecordCopyLocked(copies []*segmentRecord, pos recordPos) []*segmentRecord {
	for i := range copies {
		if copies[i].pos == pos {
			return append(copies[:i], copies[i+1:]...)
		}
	}
	return copies
}

// unindexRecordLocked removes one physical copy and recomputes the newest view
// only when that copy was the published winner. Caller holds the shard's write
// lock.
//
// It re-points the key at the newest remaining copy, and that is correct
// here: a whole file went away, so the remaining copies are the only ones
// left and the newest of them is the right answer. The settled removal (see
// unindexSettledRecordLocked) does not do this, and must not.
func (s *walIndexShard) unindexRecordLocked(r *segmentRecord) {
	if r == nil {
		return
	}
	key := recordKey{queueName: r.queueName, deliveryTag: r.deliveryTag}
	copies := s.copies[key]
	if copies != nil {
		copies = removeRecordCopyLocked(copies, r.pos)
		if len(copies) == 0 {
			delete(s.copies, key)
		} else {
			s.copies[key] = copies
		}
	}
	if s.offset[key] != r {
		return
	}
	delete(s.offset, key)
	var newest *segmentRecord
	for _, candidate := range copies {
		if newest == nil || recordPositionNewer(candidate.pos, newest.pos) {
			newest = candidate
		}
	}
	if newest != nil {
		s.offset[key] = newest
	}
}

// replaceRecordLocked swaps a compacted physical copy under the same lock
// protocol as index creation and removal. Caller holds the shard's write
// lock.
//
// The old and the new copy carry the same delivery tag (the compaction
// moves a record, it does not re-tag it), so they are in the same shard.
func (s *walIndexShard) replaceRecordLocked(old, new *segmentRecord) {
	s.unindexRecordLocked(old)
	s.indexRecordLocked(new)
}

// ---------------------------------------------------------------------------
// the eager settling.
//
// If a record left the index only when its whole WAL file was reclaimed, the
// index would hold a record for every message ever published: the reclaim
// sweep runs every five minutes while a 64 MiB WAL file rolls about 28 times
// per second. The maps would grow without bound (861,000 live records, ~260 MB,
// after a 30 s window, all of them already acknowledged), and Go's GC (which
// targets twice the live heap) would turn that into ~520 MB of extra RSS.
//
// So a settled record is dropped eagerly: the index holds the records that are
// not yet acknowledged and is therefore bounded by the in-flight set.
//
// What this does not touch:
//
//   - the acknowledgement state lives in the queue-scoped roaring64 bitmap
//     (ackBitmaps), not in the dropped record, so it survives;
//   - the durable bytes are not deleted: the file still holds them until the
//     reclaim sweep unlinks it or the compaction rewrites it;
//   - the durability contract is untouched: a publisher confirm is still
//     sent only after the record's fdatasync.
// ---------------------------------------------------------------------------

// unindexSettledRecordLocked removes one settled physical copy from the
// shard's index. Caller holds the shard's write lock.
//
// It never re-points the key at an older copy.
//
// unindexRecordLocked does re-point it, and that is correct there: a whole
// file went away, so the remaining copies are the only ones left and the
// newest of them is the right answer. It is wrong here: the copy was
// settled, so the client acknowledged the tag, and re-pointing the key at an
// older physical copy of the same tag would revive a message the client
// already acknowledged (the delivery path would hand it back).
//
// The older copy may stay in the copy list (so a later acknowledgement of the
// same tag still settles it), but it must never become the newest-copy
// winner.
func (s *walIndexShard) unindexSettledRecordLocked(r *segmentRecord) {
	if r == nil {
		return
	}
	key := recordKey{queueName: r.queueName, deliveryTag: r.deliveryTag}
	copies := s.copies[key]
	if copies != nil {
		copies = removeRecordCopyLocked(copies, r.pos)
		if len(copies) == 0 {
			delete(s.copies, key)
		} else {
			s.copies[key] = copies
		}
	}
	if s.offset[key] == r {
		delete(s.offset, key)
	}
}

// settleRecordLocked settles one physical copy and removes it from the
// shard's index. Caller holds the shard's write lock.
//
// It reports whether this call settled the copy (i.e. whether it won the
// compare-and-swap). Only the winner removes anything, so acknowledging the
// same copy twice is a no-op the second time.
//
// The inventory entry is queued, not deleted, here.
//
// The record's per-file inventory entry (inv.records) cannot be deleted on
// this path: a file's inventory is per file and shared by every shard (a
// file's records carry tags of many different shards), so two acknowledgements
// of two tags in the same file would mutate the same map under two different
// shard locks (a data race, and a map corruption at the same time). So the
// settled record is appended to this shard's settledPending queue, under the
// shard lock already held, and the committer drains the queue later under
// fileMutex, one shard at a time (see drainSettledInventoryLocked).
//
// The accounting does not depend on the deletion: inv.unacked and inv.deadBytes
// are updated by markAckDetailed above and are atomic, and they are what the
// reclaim predicate (unacked == 0) and the compaction ratio
// (deadBytes / durableBytes) are computed from. The committer's delete is
// gated on the record being acknowledged, so a record can never leave the
// inventory unacked.
//
// The compaction already skips a record whose acked flag is set, so a settled
// record that has not yet been drained is still handled correctly.
func (s *walIndexShard) settleRecordLocked(r *segmentRecord) bool {
	if r == nil {
		return false
	}
	settled, _ := r.markAckDetailed()
	if !settled {
		return false
	}
	s.unindexSettledRecordLocked(r)
	// A Go map never returns bucket memory on delete, so once the
	// unacked set has drained the maps still hold the ramp-up's buckets.
	// Rebuild them when the live count falls well below the peak.
	s.shrinkMapsIfIdleLocked()
	// Queue the settled record for the inventory drain. The append happens
	// under the shard lock this call already holds, so no new lock and no new
	// atomic on the ack path; pending is a plain flag the committer polls.
	s.settledPending = append(s.settledPending, r)
	s.pending.Store(true)
	return true
}

// shrinkMapsIfIdleLocked rebuilds the shard's two maps when the live count has
// fallen below a quarter of the high-water mark, dropping the bucket arrays
// the deleted keys left behind. Caller holds the shard's write lock.
//
// The rebuild is amortised. The threshold is a quarter, so a rebuild can only
// fire again after the maps have grown back to four times the post-rebuild
// size; the aggregate cost is O(1) per settled record. A small floor keeps a
// tiny shard from reallocating for no reason.
func (s *walIndexShard) shrinkMapsIfIdleLocked() {
	if s.highWater < 64 {
		return
	}
	if len(s.copies)+len(s.offset) < s.highWater/4 {
		s.rebuildMapsLocked()
	}
}

// rebuildMapsLocked reallocates the shard's two maps at their current size and
// copies the live entries across. Caller holds the shard's write lock.
//
// The swap is safe because every access is under that lock: the ack path, the
// committer's index step, the reclaim sweep and the compaction's install all
// take this shard's write lock (the last two take every shard), and the read
// path takes the read lock. No caller holds a reference to the map itself
// across the lock (they index it by key), so replacing it is invisible to
// them. highWater is reset to the new live count, so the next rebuild is a
// further four-fold drop.
func (s *walIndexShard) rebuildMapsLocked() {
	copies := make(map[recordKey][]*segmentRecord, len(s.copies))
	for k, v := range s.copies {
		copies[k] = v
	}
	s.copies = copies
	offset := make(map[recordKey]*segmentRecord, len(s.offset))
	for k, v := range s.offset {
		offset[k] = v
	}
	s.offset = offset
	s.highWater = len(s.copies) + len(s.offset)
	s.insertsSinceRebuild = 0
}

// indexShardHighWaterForTest sums every shard's retained-capacity high-water
// mark (see walIndexShard.highWater). Test-only: the shrink test uses it to prove
// the shard maps are rebuilt once the unacked set has drained.
func (qw *QueueWAL) indexShardHighWaterForTest() (total int) {
	for i := range qw.indexShards {
		sh := &qw.indexShards[i]
		sh.mu.RLock()
		total += sh.highWater
		sh.mu.RUnlock()
	}
	return total
}

// drainSettledInventory runs the inventory drain under fileMutex. It is the
// cleanup loop's own acquisition: fileMutex -> one shard at a time, sequential
// and released before tryReclaimOldFiles takes its shard -> oldFilesMutex
// order, so it can never deadlock against the reclaim or the compaction.
func (qw *QueueWAL) drainSettledInventory() {
	qw.fileMutex.Lock()
	qw.drainSettledInventoryLocked()
	qw.fileMutex.Unlock()
}

// drainSettledInventoryLocked deletes the settled records the ack path has
// queued from the active file's inventory. Caller holds fileMutex.
//
// The lock order is fileMutex -> (one shard lock at a time). It never holds
// two shard locks at once, so it cannot deadlock against the paths that take
// every shard (the reclaim sweep, the compaction's install), which take them
// in ascending order.
//
// Only the active file's inventory is touched. A sealed file's inventory is
// read without a lock by the compaction (which snapshots its two maps), so
// mutating it here would be a data race. A settled record whose file has
// since rolled is skipped: its inventory is dropped whole by the reclaim or
// rewritten by the compaction.
//
// The delete is gated on the record being acknowledged, so a record can never
// leave the inventory unacked even if a future caller queues it early.
func (qw *QueueWAL) drainSettledInventoryLocked() {
	inv := qw.currentInv
	if inv == nil {
		return
	}
	for i := range qw.indexShards {
		sh := &qw.indexShards[i]
		if !sh.pending.Load() {
			continue
		}
		sh.mu.Lock()
		pending := sh.settledPending
		if len(pending) > 0 {
			// The drain holds one shard lock at this instant; the hook reports
			// it so a test can prove the "one shard at a time" rule.
			held := qw.drainHeldShards.Add(1)
			walInventoryDrainFire(int(held))
			for _, r := range pending {
				if r == nil || r.inv != inv || !r.acked.Load() {
					continue
				}
				if cur := inv.records[r.pos.position]; cur == r {
					delete(inv.records, r.pos.position)
					qw.inventoryDrains.Add(1)
				}
			}
			qw.drainHeldShards.Add(-1)
			// Drop the record pointers so the queue's backing array does not
			// keep the drained records alive; keep the array for reuse.
			for j := range pending {
				pending[j] = nil
			}
			sh.settledPending = pending[:0]
		}
		sh.pending.Store(false)
		sh.mu.Unlock()
	}
}
