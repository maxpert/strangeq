package clusterraft

import "time"

var (
	pressureMaintenanceInterval = 100 * time.Millisecond // writer pressure pass and kick
	pressureSealInterval        = time.Second            // forced-seal dry run and certify
	pressureCheckpointInterval  = time.Second            // per-group pressure checkpoint
	pressureEpisodeGrace        = 3 * time.Second        // maintenance after usage leaves the alarm band
	forcedSealExtentLimit       = maxJournalSegmentCount / 2
)

// activeExtentBase returns the base of the last extent, the one still being
// written.
func (s *journalSegmentStorage) activeExtentBase() int64 {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if len(s.manifest.extents) == 0 {
		return 0
	}
	return s.manifest.extents[len(s.manifest.extents)-1].base
}

// groupSpanReleases counts the spans of the group whose last lease dropped.
func (s *journalSegmentStorage) groupSpanReleases(group uint64) uint64 {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.groupReleases[group]
}

// pinsBelow reports whether the owner is held and its first span starts below end.
func (s *journalSegmentStorage) pinsBelow(owner journalPinOwner, end int64) bool {
	s.mu.RLock()
	defer s.mu.RUnlock()
	pins, held := s.pins[owner]
	return held && len(pins.spans) != 0 && pins.spans[0].start < end
}

// kickPressureMaintenance wakes an idle writer so it runs a pressure pass,
// at most once per pressureMaintenanceInterval per node. Both writer.file and
// checkpointReady are set before the writer goroutine starts.
func (n *journalGroupNode) kickPressureMaintenance() {
	if n.writer == nil {
		return
	}
	out, ok := n.writer.file.(*journalSegmentOutput)
	if !ok || out.checkpointReady == nil {
		return
	}
	now := time.Now().UnixNano()
	last := n.lastPressureKick.Load()
	if now-last < int64(pressureMaintenanceInterval) || !n.lastPressureKick.CompareAndSwap(last, now) {
		return
	}
	out.store.wakePunch()
	out.checkpointReady()
}
