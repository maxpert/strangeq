package clusterraft

import (
	"os"
	"strconv"
	"strings"
)

// journalExtentPressureCount is the extent count at which the quota reports
// pressure and the alarm, well before maxJournalSegmentCount refuses rotation.
const journalExtentPressureCount = maxJournalSegmentCount * 3 / 4

// journalExtentID parses an extent file name.
func journalExtentID(name string) (uint64, bool) {
	suffix, ok := strings.CutPrefix(name, "extent-")
	if !ok {
		return 0, false
	}
	hex, ok := strings.CutSuffix(suffix, ".raft-journal")
	if !ok {
		return 0, false
	}
	id, err := strconv.ParseUint(hex, 16, 64)
	return id, err == nil
}

// journalExtentCharges picks the extent files out of an artifact inventory,
// keyed by extent id.
func journalExtentCharges(artifacts map[string]int64) map[uint64]int64 {
	charges := make(map[uint64]int64)
	for name, charge := range artifacts {
		if id, ok := journalExtentID(name); ok {
			charges[id] = charge
		}
	}
	return charges
}

// allocatedExtentBytes is what the quota charges for the extent file at path.
func allocatedExtentBytes(path string) (int64, error) {
	file, err := os.Open(path)
	if err != nil {
		return 0, err
	}
	defer file.Close()
	return journalAllocatedBytes(file)
}

// extentChargeLocked is the bytes the quota charges for the extent. The caller
// holds s.mu.
func (s *journalSegmentStorage) extentChargeLocked(id uint64) int64 {
	return s.extentCharges[id]
}

// reduceExtentChargeLocked lowers the extent's charge to the bytes still
// allocated and returns the drop. The caller holds s.mu and releases the drop
// from the quota once the punched file is synced. A charge never rises.
func (s *journalSegmentStorage) reduceExtentChargeLocked(id uint64, allocated int64) int64 {
	charge, ok := s.extentCharges[id]
	if !ok || allocated >= charge {
		return 0
	}
	s.extentCharges[id] = max(allocated, 0)
	return charge - max(allocated, 0)
}

// takeExtentChargeLocked removes the extent's charge and returns it, for the
// caller to release once the file is gone. The caller holds s.mu.
func (s *journalSegmentStorage) takeExtentChargeLocked(id uint64) int64 {
	charge := s.extentCharges[id]
	delete(s.extentCharges, id)
	return charge
}

// setExtentCount records how many extents the owner's manifest holds. The
// quota reports pressure while any owner of a shared quota is at
// journalExtentPressureCount, because maxJournalSegmentCount caps each owner.
func (q *journalSegmentQuota) setExtentCount(owner *journalSegmentStorage, n int) {
	q.mu.Lock()
	defer q.mu.Unlock()
	if q.extentCounts == nil {
		q.extentCounts = make(map[*journalSegmentStorage]int)
	}
	q.extentCounts[owner] = n
	q.extentsHigh = false
	for _, count := range q.extentCounts {
		q.extentsHigh = q.extentsHigh || count >= journalExtentPressureCount
	}
}

// alarmBand is the used-bytes reading and the thresholds at which the usage
// alarm raises and clears. A high extent count reads as at least the raise
// threshold, and returns to the real usage once the count drops.
func (q *journalSegmentQuota) alarmBand() (used, set, clear int64) {
	q.mu.Lock()
	defer q.mu.Unlock()
	set, clear = journalAlarmThresholds(q.limit, q.streams)
	used = q.used
	if q.extentsHigh {
		used = max(used, set)
	}
	return used, set, clear
}
