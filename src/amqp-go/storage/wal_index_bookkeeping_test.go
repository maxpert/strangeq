package storage

// The WAL-tier record bookkeeping must be bounded by the in-flight set, not by
// the WAL file.
//
// The per-file inventory (`inv.records`) is deliberately never settled by the
// ack path: a file's records carry tags of many different shards, so two
// acknowledgements of two tags in the same file would mutate the same map under
// two different shard locks (see wal_index_shards.go). It is dropped only when
// the whole file is reclaimed. Left alone, a 512 MiB WAL file would hold every
// committed record of the file (~0.5 M records in the fsync:off benchmark,
// ~19.8 MB of map plus 61.7 MB of pinned per-batch descriptor arrays) even
// though every one of those records was already acknowledged.
//
// So the ack path, which already holds the settled record, queues it on its own
// shard. The committer then deletes the queued records from the current file's
// inventory under fileMutex, taking one shard's write lock at a time (the lock
// order the committer already uses), gated on the record being acknowledged.
// The inventory's live count therefore oscillates around the unacknowledged
// set, and the map's bucket arrays stop growing with the file.
//
// What must hold (the guards below):
//
//   - an unacknowledged record is never deleted;
//   - recovery serves exactly the unacknowledged tags;
//   - the reclaim predicate still fires on unacked == 0;
//   - the lock order fileMutex -> one shard at a time is preserved.

import (
	"errors"
	"io/fs"
	"os"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/maxpert/amqp-go/protocol"
	"github.com/stretchr/testify/require"
)

// memoryCutConfig is the fixture's config: nothing removes a record from the
// index behind the test's back, and no fsync makes 4000 synchronous writes
// slow. The bookkeeping under test is in memory, not on disk.
func memoryCutConfig() WALConfig {
	cfg := walIndexBoundConfig()
	cfg.SyncDisabled = true
	return cfg
}

func memoryCutMessage(queue string, tag uint64) *protocol.Message {
	return &protocol.Message{
		RoutingKey:   queue,
		Body:         []byte("payload"),
		DeliveryMode: 2,
		DeliveryTag:  tag,
	}
}

// TestWALBookkeeping_InventoryBoundedByInFlightSet checks the headline property:
// the inventory is bounded by the in-flight set, not by the file size.
//
// 4000 records are written and all 4000 tags acknowledged; one more (small)
// batch is then written. The inventory must hold at most that last batch's
// records, not the ~4000 settled ones the file still holds on disk.
//
// The "before" half is what makes the "after" half evidence: the inventory
// really does hold all 4000 while they are unacknowledged, so the bound is a
// property of the drain and not of a fixture that never filled the map.
func TestWALBookkeeping_InventoryBoundedByInFlightSet(t *testing.T) {
	wm, err := NewWALManagerWithConfig(t.TempDir(), memoryCutConfig())
	require.NoError(t, err)
	t.Cleanup(func() { _ = wm.Close() })

	const queue = "memcut-q"
	const total = 4000
	for i := uint64(1); i <= total; i++ {
		require.NoError(t, wm.Write(queue, memoryCutMessage(queue, i), i))
	}

	qw := wm.sharedWAL
	current, _ := qw.inventorySizesForTest()
	require.Equal(t, total, current,
		"PREMISE BROKEN: the inventory must hold every written record while they are unacknowledged")

	for i := uint64(1); i <= total; i++ {
		wm.Acknowledge(queue, i)
	}

	// One more small batch: the committer drains the settled records.
	require.NoError(t, wm.Write(queue, memoryCutMessage(queue, total+1), total+1))

	current, _ = qw.inventorySizesForTest()
	require.LessOrEqual(t, current, 1,
		"the inventory must be bounded by the IN-FLIGHT set, not by the file: %d records are "+
			"still in the active inventory after all %d were acknowledged", current, total)
	require.GreaterOrEqual(t, current, 1,
		"the one unacknowledged record just written must stay in the inventory")
	require.EqualValues(t, total, qw.inventoryDrains.Load(),
		"the drain must have removed exactly the acknowledged records")
}

// TestWALBookkeeping_UnackedRecordIsNeverDeleted pins the acked gate: a record
// that was written and not acknowledged must survive the drain even when its
// neighbours were acknowledged.
func TestWALBookkeeping_UnackedRecordIsNeverDeleted(t *testing.T) {
	wm, err := NewWALManagerWithConfig(t.TempDir(), memoryCutConfig())
	require.NoError(t, err)
	t.Cleanup(func() { _ = wm.Close() })

	const queue = "memcut-unacked-q"
	const total = 200
	for i := uint64(1); i <= total; i++ {
		require.NoError(t, wm.Write(queue, memoryCutMessage(queue, i), i))
	}
	// Acknowledge all but the last one.
	for i := uint64(1); i < total; i++ {
		wm.Acknowledge(queue, i)
	}
	// One more write drives the drain.
	require.NoError(t, wm.Write(queue, memoryCutMessage(queue, total+1), total+1))

	qw := wm.sharedWAL
	current, _ := qw.inventorySizesForTest()
	require.Equal(t, 2, current,
		"only the acknowledged records may leave the inventory; the unacknowledged record and "+
			"the newly written one must both stay")

	// The unacknowledged record is still readable and still in the inventory.
	msg, rerr := wm.Read(queue, total)
	require.NoError(t, rerr, "an unacknowledged record must still be readable")
	require.Equal(t, "payload", string(msg.Body))

	qw.fileMutex.Lock()
	held := false
	for _, r := range qw.currentInv.records {
		if r.queueName == queue && r.deliveryTag == total {
			held = true
			break
		}
	}
	qw.fileMutex.Unlock()
	require.True(t, held, "the unacknowledged record must still be in the active inventory")
}

// TestWALBookkeeping_RecoveryServesExactlyTheUnacknowledgedTags checks that
// recovery is unaffected by the eager inventory deletes.
//
// The delete touches the inventory only; recovery reads the files plus the
// index, so it must serve exactly the unacknowledged tags: no duplicates, no
// losses. This guards that the inventory mutation does not reach the boot scan.
func TestWALBookkeeping_RecoveryServesExactlyTheUnacknowledgedTags(t *testing.T) {
	wm, err := NewWALManagerWithConfig(t.TempDir(), memoryCutConfig())
	require.NoError(t, err)
	t.Cleanup(func() { _ = wm.Close() })

	const queue = "memcut-recover-q"
	// Three "batches" of three tags; batch 1 is acknowledged.
	for i := uint64(1); i <= 9; i++ {
		require.NoError(t, wm.Write(queue, memoryCutMessage(queue, i), i))
	}
	for i := uint64(1); i <= 3; i++ {
		wm.Acknowledge(queue, i)
	}
	// A later write drives the drain; recovery must be unaffected by it.
	require.NoError(t, wm.Write(queue, memoryCutMessage(queue, 10), 10))

	recovered, rerr := wm.RecoverFromWAL()
	require.NoError(t, rerr)
	got := map[uint64]bool{}
	for _, rm := range recovered {
		require.False(t, got[rm.Offset], "recovery returned tag %d twice", rm.Offset)
		got[rm.Offset] = true
	}
	want := []uint64{4, 5, 6, 7, 8, 9, 10}
	require.Len(t, got, len(want),
		"recovery must serve exactly the unacknowledged tags; got %v", got)
	for _, tag := range want {
		require.True(t, got[tag], "recovery must serve unacknowledged tag %d", tag)
	}
	for _, tag := range []uint64{1, 2, 3} {
		require.False(t, got[tag], "recovery must NOT serve acknowledged tag %d", tag)
	}
}

// TestWALBookkeeping_ReclaimPredicateStillFires checks that a fully acknowledged
// sealed file is still reclaimed.
//
// A sealed file whose every record is acknowledged must still be unlinked by
// the reclaim sweep, with the deletes active: the unacked/deadBytes
// accounting is atomic and independent of the map, so unacked == 0 must still
// authorize the reclaim.
func TestWALBookkeeping_ReclaimPredicateStillFires(t *testing.T) {
	wm, err := NewWALManagerWithConfig(t.TempDir(), memoryCutConfig())
	require.NoError(t, err)
	t.Cleanup(func() { _ = wm.Close() })

	const queue = "memcut-reclaim-q"
	writeSegstoreReclaimRecord(t, wm, queue, 1, "one")
	writeSegstoreReclaimRecord(t, wm, queue, 2, "two")
	fileNum, path := rollSegstoreReclaimWAL(t, wm)

	wm.Acknowledge(queue, 1)
	wm.Acknowledge(queue, 2)

	qw := wm.sharedWAL
	qw.tryReclaimOldFiles()

	_, statErr := os.Stat(path)
	require.True(t, errors.Is(statErr, fs.ErrNotExist),
		"a fully acknowledged sealed file must still be reclaimed: %v", statErr)
	qw.oldFilesMutex.RLock()
	_, registered := qw.oldFiles[fileNum]
	qw.oldFilesMutex.RUnlock()
	require.False(t, registered, "the reclaimed file must leave the old-files registry")
}

// TestWALBookkeeping_DrainHoldsOneShardLockAtATime checks the drain lock order.
//
// The drain must take one shard lock at a time, and it must not race the
// reclaim, the ack path or the writer. The reclaim runs at a 1 ms interval and
// the batch seal is shrunk to 4 KiB, so files roll and reclaim while the drain
// is active. Run under -race, this is the lock-order guard; the hook records
// the number of shard locks the drain held at each step and it must never
// exceed 1.
func TestWALBookkeeping_DrainHoldsOneShardLockAtATime(t *testing.T) {
	prevSeal := walBatchSealBytes
	walBatchSealBytes = 4 << 10
	t.Cleanup(func() { walBatchSealBytes = prevSeal })

	var maxHeld atomic.Int32
	var bad atomic.Bool
	restore := SetWALInventoryDrainHookForTest(func(held int) {
		if held > 1 {
			bad.Store(true)
		}
		for {
			m := maxHeld.Load()
			if int32(held) <= m || maxHeld.CompareAndSwap(m, int32(held)) {
				break
			}
		}
	})
	defer restore()

	cfg := DefaultWALConfig()
	cfg.SyncDisabled = true
	cfg.CleanupInterval = time.Millisecond
	cfg.CompactionInterval = time.Hour
	cfg.FileSize = 1 << 20
	wm, err := NewWALManagerWithConfig(t.TempDir(), cfg)
	require.NoError(t, err)
	t.Cleanup(func() { _ = wm.Close() })

	const queue = "memcut-t2-q"
	const span = 20000

	var wg sync.WaitGroup
	stop := make(chan struct{})
	for w := 0; w < 4; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := uint64(0); ; i++ {
				select {
				case <-stop:
					return
				default:
				}
				tag := 1 + i%span
				wm.WriteAsync(queue, memoryCutMessage(queue, tag), tag, func(error) {})
			}
		}()
	}
	for a := 0; a < 4; a++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := uint64(0); ; i++ {
				select {
				case <-stop:
					return
				default:
				}
				wm.Acknowledge(queue, 1+i%span)
			}
		}()
	}

	time.Sleep(500 * time.Millisecond)
	close(stop)
	wg.Wait()

	require.False(t, bad.Load(), "the drain held more than one shard lock at once")
	require.Positive(t, maxHeld.Load(), "the drain must actually have run")
}

// TestWALBookkeeping_IndexShardMapsShrinkWhenSettled checks that the shard maps
// shrink once settled.
//
// Even with eager settling, the shard maps measured 18.88 MB in the fsync:off
// benchmark against a ~52k standing backlog that explains only ~3 MB. A Go map
// never returns bucket memory on delete, so the maps would keep the ramp-up
// peak's buckets long after the unacked set has drained. So a shard's maps are
// rebuilt when its live count falls below a quarter of its high-water mark.
//
// The high-water mark is the capacity proxy (Go maps expose no capacity), so
// the assertion is that it is released once the shards drain, which only
// happens if the maps were actually rebuilt.
func TestWALBookkeeping_IndexShardMapsShrinkWhenSettled(t *testing.T) {
	wm, err := NewWALManagerWithConfig(t.TempDir(), memoryCutConfig())
	require.NoError(t, err)
	t.Cleanup(func() { _ = wm.Close() })

	const queue = "memcut-s1c-q"
	const total = 20000

	var durable atomic.Int64
	for i := uint64(1); i <= total; i++ {
		wm.WriteAsync(queue, memoryCutMessage(queue, i), i, func(err error) {
			if err == nil {
				durable.Add(1)
			}
		})
	}
	require.Eventually(t, func() bool { return durable.Load() == total },
		120*time.Second, 10*time.Millisecond, "every publish must become durable and indexed")

	qw := wm.sharedWAL
	peak := qw.indexShardHighWaterForTest()
	require.GreaterOrEqual(t, peak, 2*total,
		"PREMISE BROKEN: the shard maps must have grown to hold every unacknowledged key")

	for i := uint64(1); i <= total; i++ {
		wm.Acknowledge(queue, i)
	}
	// One more write drives the committer drain.
	require.NoError(t, wm.Write(queue, memoryCutMessage(queue, total+1), total+1))

	after := qw.indexShardHighWaterForTest()
	require.Less(t, after, peak/2,
		"the shard maps must be REBUILT once the unacked set drains: the retained high-water "+
			"stayed at %d (peak %d), so the maps still hold the ramp-up's buckets", after, peak)
}

// TestWALBookkeeping_DrainDoesNotTouchSealedInventories pins the boundary the
// compaction relies on: a sealed file's inventory is immutable (the compaction
// snapshots it with no lock), so the drain must delete only from the active
// file's inventory even when the settled records belong to a rolled file.
func TestWALBookkeeping_DrainDoesNotTouchSealedInventories(t *testing.T) {
	wm, err := NewWALManagerWithConfig(t.TempDir(), memoryCutConfig())
	require.NoError(t, err)
	t.Cleanup(func() { _ = wm.Close() })

	const queue = "memcut-sealed-q"
	writeSegstoreReclaimRecord(t, wm, queue, 1, "sealed-one")
	fileNum, _ := rollSegstoreReclaimWAL(t, wm)
	wm.Acknowledge(queue, 1)

	// A write in the new file drives the drain; the settled record belongs to
	// the sealed file and must stay in that file's inventory.
	require.NoError(t, wm.Write(queue, memoryCutMessage(queue, 2), 2))

	qw := wm.sharedWAL
	qw.oldFilesMutex.RLock()
	sealed := qw.oldFiles[fileNum].inv
	qw.oldFilesMutex.RUnlock()
	require.NotNil(t, sealed)
	require.Len(t, sealed.records, 1,
		"a sealed file's inventory must not be mutated by the drain: the compaction snapshots it "+
			"without a lock")
}
