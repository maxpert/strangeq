package clusterraft

import (
	"context"
	"maps"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// chargeOf reads one extent's charge. The tests never assert under s.mu: a
// failed require would run the cleanup that closes the store while it is held.
func chargeOf(store *journalSegmentStorage, id uint64) int64 {
	store.mu.RLock()
	defer store.mu.RUnlock()
	return store.extentChargeLocked(id)
}

func firstExtentID(store *journalSegmentStorage) uint64 {
	store.mu.RLock()
	defer store.mu.RUnlock()
	return store.manifest.extents[0].id
}

// requireQuotaMatchesCharges checks used = sealed extent charges + the active
// extent's bytes + the selected checkpoint file on a store nothing else moves:
// no writer goroutine and no running punch worker. A live node goes through
// requireNodeQuotaMatchesCharges.
func requireQuotaMatchesCharges(t *testing.T, store *journalSegmentStorage) {
	t.Helper()
	if store.punchStop != nil {
		select {
		case <-store.punchDone:
		default:
			require.FailNow(t, "a running punch worker releases quota after it leaves the store lock")
		}
	}
	used, charged := quotaAndCharges(store)
	require.Equal(t, used, charged, "used must equal extent charges plus checkpoint files")
}

// requireNodeQuotaMatchesCharges is requireQuotaMatchesCharges on a live node.
// Its punch worker releases what a pass frees only after it leaves the store
// lock, and stopping the worker waits for that pass. Its writer reserves a
// frame before s.end moves, its checkpoint build reserves the file before the
// writer installs it, and the housekeeper releases a retired file only after
// the publication that drops it and its unlink are durable, so both sides are
// read with the writer held at rest.
func requireNodeQuotaMatchesCharges(t *testing.T, node *journalGroupNode) {
	t.Helper()
	store := node.pinStore()
	store.stopPunchWorker()
	var used, charged int64
	holdWriterAtRest(t, node, func() { used, charged = quotaAndCharges(store) })
	require.Equal(t, used, charged, "used must equal extent charges plus checkpoint files")
}

// writerAtRestLocked reports, with w.mu held, that the writer waits with no
// request, no wake, no checkpoint build and no retirement outstanding, so no
// reservation of its own is.
func writerAtRestLocked(w *journalWriter) bool {
	out := w.file.(*journalSegmentOutput)
	return w.parked && !w.maintenanceReady && len(w.queue) == 0 && out.checkpointBuild == nil && housekeeperIdle(out)
}

// housekeeperIdle reports that no retirement the writer handed off is still
// deleting files: their quota is released. The writer is parked, so its
// housekeeper field is settled.
func housekeeperIdle(out *journalSegmentOutput) bool {
	h := out.housekeeper
	if h == nil {
		return true
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.retiring == 0
}

// holdWriterAtRest runs read with w.mu held and the writer at rest; the writer
// cannot leave its wait without w.mu. A strict writer installs a build that
// finished after its last append only when it wakes again, so it is woken, as
// the group tick's pressure kick wakes an idle writer, until it rests.
func holdWriterAtRest(t *testing.T, node *journalGroupNode, read func()) {
	t.Helper()
	w := node.writer
	out := w.file.(*journalSegmentOutput)
	require.Eventually(t, func() bool {
		w.mu.Lock()
		idle := writerAtRestLocked(w)
		if idle {
			read()
		}
		w.mu.Unlock()
		if !idle {
			out.checkpointReady()
		}
		return idle
	}, 10*time.Second, 5*time.Millisecond, "the writer never came to rest")
}

// quotaAndCharges reads the quota's used bytes and what the store's extents
// and selected checkpoint charge.
func quotaAndCharges(store *journalSegmentStorage) (used, charged int64) {
	store.mu.RLock()
	for i, extent := range store.manifest.extents {
		if i == len(store.manifest.extents)-1 {
			charged += store.end - extent.base // the active extent charges what it holds
		} else {
			charged += store.extentChargeLocked(extent.id)
		}
	}
	if store.manifest.checkpoint.valid() {
		charged += store.manifest.checkpoint.size
	}
	store.mu.RUnlock()
	store.quota.mu.Lock()
	used = store.quota.used
	store.quota.mu.Unlock()
	return used, charged
}

// A live node charges a checkpoint file to the quota before the manifest
// selects it, and keeps charging the file it replaces until that unlink is
// durable. The hooks hold the node at each point. A read of the quota there
// is off by exactly that file; the node check refuses to read until the
// writer rests, and then the two sides agree.
func TestNodeQuotaCheckWaitsOutCheckpointCharges(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	var holdBuild atomic.Bool
	var holdUnlink atomic.Pointer[string]
	var builtSize atomic.Int64
	held, release := make(chan struct{}, 1), make(chan struct{})
	hold := func() {
		select {
		case held <- struct{}{}:
		default:
		}
		<-release
	}
	hooks := journalSegmentHooks{
		syncFile: func(file *os.File) error {
			if strings.HasPrefix(filepath.Base(file.Name()), journalCheckpointPrefix) && holdBuild.CompareAndSwap(true, false) {
				info, err := file.Stat()
				if err != nil {
					return err
				}
				builtSize.Store(info.Size())
				hold()
			}
			return syncJournalFile(file)
		},
		removeFile: func(path string) error {
			// Only the housekeeper unlinks, and it releases the quota after
			// the unlink and its directory sync, so a hold here is inside
			// the retirement.
			if old := holdUnlink.Load(); old != nil && filepath.Base(path) == *old && holdUnlink.CompareAndSwap(old, nil) {
				hold()
			}
			return os.Remove(path)
		},
	}
	node, err := openSegmentedGroupNode(t.TempDir(), true, false, 1<<20, 128*mib, nil, hooks)
	require.NoError(t, err)
	node.writer.durability = &journalDurability{}
	t.Cleanup(func() { _ = node.close() })
	store := node.pinStore()
	group := openPinGroup(t, node, 99, false)
	t.Cleanup(func() { _ = group.Close() })
	t.Cleanup(func() { close(release) }) // a failed test never leaves a hook holding the node
	// drive writes until a hook holds the node, and returns the unfinished
	// round, which may wait on the held writer.
	drive := func() <-chan error {
		t.Helper()
		for range 200 {
			done := make(chan error, 1)
			go func() {
				_, err := group.Propose(ctx, make([]byte, 100<<10))
				if err == nil {
					err = group.Snapshot(ctx)
				}
				done <- err
			}()
			select {
			case <-held:
				return done
			case err := <-done:
				require.NoError(t, err)
			}
		}
		require.FailNow(t, "no hook ever held the node")
		return nil
	}
	selected := func() journalSegmentCheckpointRef {
		store.mu.RLock()
		defer store.mu.RUnlock()
		return store.manifest.checkpoint
	}

	// A build holds its reservation before the writer installs it.
	holdBuild.Store(true)
	require.NoError(t, <-drive())
	size := builtSize.Load()
	var atRest bool
	require.Eventually(t, func() bool {
		w := node.writer
		w.mu.Lock()
		defer w.mu.Unlock()
		atRest = writerAtRestLocked(w)
		return w.parked && !w.maintenanceReady && len(w.queue) == 0
	}, 10*time.Second, 5*time.Millisecond, "the writer never waited behind the held build")
	require.False(t, atRest, "a parked writer whose build holds a reservation is not at rest")
	used, charged := quotaAndCharges(store)
	require.Equal(t, size, used-charged, "the held build's file is the whole difference")
	release <- struct{}{}
	requireNodeQuotaMatchesCharges(t, node)
	require.Equal(t, size, selected().size, "the released build is the selected checkpoint")

	// The replaced checkpoint stays charged until its unlink is durable, and
	// so do the extents the publication that replaced it dropped: one
	// retirement deletes them all and releases their quota after one
	// directory sync.
	old := selected()
	store.mu.RLock()
	sealedCharges := maps.Clone(store.extentCharges) // the punch is stopped: a sealed extent's charge stays put
	store.mu.RUnlock()
	holdUnlink.Store(&old.name)
	pending := drive()
	node.writer.mu.Lock()
	atRest = writerAtRestLocked(node.writer)
	node.writer.mu.Unlock()
	require.False(t, atRest, "a writer finishing a checkpoint is not at rest")
	used, charged = quotaAndCharges(store)
	require.NotEqual(t, old.name, selected().name)
	retired := old.size
	store.mu.RLock()
	for _, extent := range store.retiring {
		charge, ok := sealedCharges[extent.id]
		if !ok {
			charge = extent.sealedBytes // sealed during the drive, charged whole
		}
		retired += charge
	}
	store.mu.RUnlock()
	require.Equal(t, retired, used-charged, "the replaced checkpoint and the extents retired with it are the whole difference")
	release <- struct{}{}
	require.NoError(t, <-pending)
	requireNodeQuotaMatchesCharges(t, node)
}

func TestReduceExtentChargeNeverRaisesTheCharge(t *testing.T) {
	store := &journalSegmentStorage{extentCharges: map[uint64]int64{7: 1000}}
	require.Equal(t, int64(400), store.reduceExtentChargeLocked(7, 600))
	require.Equal(t, int64(600), store.extentChargeLocked(7))
	require.Zero(t, store.reduceExtentChargeLocked(7, 900), "a larger allocation does not raise the charge")
	require.Equal(t, int64(600), store.extentChargeLocked(7))
	require.Equal(t, int64(600), store.reduceExtentChargeLocked(7, 0))
	require.Zero(t, store.reduceExtentChargeLocked(8, 0), "an unknown extent has nothing to reduce")
}

func TestRotateChargesSealedBytesAndCountsExtents(t *testing.T) {
	dir := t.TempDir()
	first := journalFrameFixture(t, 1, journalRecord{group: 11, body: []byte("selected")})
	second := journalFrameFixture(t, 2, journalRecord{group: 22, body: []byte("nextdata")})
	extentBytes := int64(len(first))
	output, reader, _ := openTestRetainedJournalSegments(t, dir, true, extentBytes, 4096, journalSegmentHooks{}, nil)
	writeRetainedJournalFixtureFrame(t, output, first, 0)
	writeRetainedJournalFixtureFrame(t, output, second, extentBytes)
	store := reader.store
	require.Equal(t, extentBytes, chargeOf(store, firstExtentID(store)), "a sealed extent charges its sealed bytes")
	store.quota.mu.Lock()
	count := store.quota.extentCounts[store]
	store.quota.mu.Unlock()
	require.Equal(t, 2, count)
	requireQuotaMatchesCharges(t, store)
}

func TestRotatingToTheExtentCountLimitRaisesQuotaPressure(t *testing.T) {
	dir := t.TempDir()
	frame := func(sequence uint64) []byte {
		return journalFrameFixture(t, sequence, journalRecord{group: 11, body: []byte("selected")})
	}
	extentBytes := int64(len(frame(1)))
	noSync := journalSegmentHooks{
		syncFile: func(*os.File) error { return nil },
		syncDir:  func(string) error { return nil },
	}
	output, reader, _ := openTestRetainedJournalSegments(t, dir, true, extentBytes, 1<<30, noSync, nil)
	store := reader.store
	for i := 1; i < journalExtentPressureCount; i++ {
		_, err := output.WriteAt(frame(uint64(i)), int64(i-1)*extentBytes)
		require.NoError(t, err)
	}
	require.False(t, store.quota.underPressure(), "extent %d is the last below the limit", journalExtentPressureCount-1)
	_, err := output.WriteAt(frame(journalExtentPressureCount), int64(journalExtentPressureCount-1)*extentBytes)
	require.NoError(t, err)
	require.True(t, store.quota.underPressure(), "the %dth extent raises pressure", journalExtentPressureCount)
	requireQuotaMatchesCharges(t, store)
}

func TestExtentCountRaisesPressure(t *testing.T) {
	q := &journalSegmentQuota{limit: 1 << 30, streams: 1}
	a, b := &journalSegmentStorage{}, &journalSegmentStorage{}
	now := time.Now()
	quiet := func(at time.Time) {
		require.False(t, q.underPressure())
		require.Positive(t, q.publishRoom())
		used, set, clear := q.alarmBand()
		require.Zero(t, used)
		require.Less(t, clear, set)
		require.False(t, q.maintenanceDue(at))
		require.True(t, q.chargeBelowPressure(1))
		q.releaseBounded(1)
	}
	quiet(now)
	q.setExtentCount(a, journalExtentPressureCount-1)
	q.setExtentCount(b, 3)
	quiet(now)

	q.setExtentCount(a, journalExtentPressureCount)
	require.True(t, q.underPressure(), "768 extents put the quota under pressure")
	require.False(t, q.chargeBelowPressure(1), "publishes are refused")
	require.LessOrEqual(t, q.publishRoom(), int64(0))
	pressured, room := q.pressureRoom()
	require.True(t, pressured)
	require.Positive(t, room, "bounded moves that free space are still admitted")
	used, set, _ := q.alarmBand()
	require.GreaterOrEqual(t, used, set, "the alarm raises on the extent count alone")
	require.True(t, q.maintenanceDue(now), "maintenance runs while the count is high")

	q.setExtentCount(b, journalExtentPressureCount+5)
	q.setExtentCount(a, 10)
	require.True(t, q.underPressure(), "another owner at the limit keeps the pressure")
	q.setExtentCount(b, 10)
	quiet(now.Add(2 * pressureEpisodeGrace))
}
