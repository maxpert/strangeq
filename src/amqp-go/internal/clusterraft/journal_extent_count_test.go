package clusterraft

import (
	"os"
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
// extent's bytes + the selected checkpoint file, with no reservations outstanding.
func requireQuotaMatchesCharges(t *testing.T, store *journalSegmentStorage) {
	t.Helper()
	used, charged := quotaAndCharges(store)
	require.Equal(t, used, charged, "used must equal extent charges plus checkpoint files")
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
