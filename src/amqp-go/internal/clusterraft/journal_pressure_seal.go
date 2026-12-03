package clusterraft

import (
	"slices"
	"time"
)

// pressurePassDue gates the pass on time first, so an unpressured writer pays
// one clock read per batch and takes the quota lock at most once per interval.
// A probe that finds no pressure still spends the interval.
func (w *journalSegmentOutput) pressurePassDue(now time.Time) bool {
	if now.Sub(w.lastPressurePass) < pressureMaintenanceInterval {
		return false
	}
	w.lastPressurePass = now
	return w.store.quota.maintenanceDue(now)
}

// pressureMaintenance asks for a process root and seals the active extent
// early when a fresh index would free space. It runs on the writer goroutine
// only, at most once per pressureSealInterval. The root is unspaced; the
// writer's root schedule publishes it.
func (w *journalSegmentOutput) pressureMaintenance(now time.Time) error {
	if now.Sub(w.lastSealCheck) < pressureSealInterval {
		return nil
	}
	w.lastSealCheck = now
	s := w.store
	if roots := s.processRoots; roots != nil && roots.process.Load() && roots.certifyWouldRelease(s) {
		roots.schedule.release = true
	}
	if w.sealedIndex != nil || w.checkpointBuild != nil {
		return nil
	}
	s.mu.RLock()
	epoch := s.releaseEpoch
	extents := len(s.manifest.extents)
	activeBase := s.manifest.extents[extents-1].base
	s.mu.RUnlock()
	epoch += w.index.compactions
	if epoch == w.lastSealEpoch || s.end-activeBase < minJournalSegmentFrameBytes {
		return nil
	}
	w.lastSealEpoch = epoch
	if extents >= forcedSealExtentLimit ||
		w.forcedSealFreedBytes() < max(int64(minJournalSegmentFrameBytes), s.manifest.extentBytes/16) {
		return nil
	}
	if err := w.rotate(s.end); err != nil {
		w.failed = err
		s.failStorage(err)
		return err
	}
	w.forcedSeals.Add(1)
	return nil
}

// forcedSealFreedBytes is a dry run: the sealed bytes a fresh index would let
// reclaim free if the active extent were sealed at s.end now.
func (w *journalSegmentOutput) forcedSealFreedBytes() int64 {
	s := w.store
	all := slices.Clone(s.manifest.extents)
	last := &all[len(all)-1]
	last.sealedBytes = s.end - last.base
	owners := journalCheckpointOwners(all, w.index.shadow.groups)
	s.mu.RLock()
	defer s.mu.RUnlock()
	if !s.pinsLoaded {
		return 0
	}
	protected := s.protectedExtentsLocked(all, owners, false)
	var freed int64
	for i, extent := range all {
		if protected[i] {
			continue
		}
		// A punched extent frees only what it still charges. The extent being
		// sealed has no charge yet and frees the bytes it holds.
		charge, charged := s.extentCharges[extent.id]
		if !charged {
			charge = extent.sealedBytes
		}
		freed += charge
	}
	return freed
}

// checkpointLagExtents is how many extents behind the active one a group may
// keep entries: 4 at the default quota, fewer when the quota holds fewer extents.
func checkpointLagExtents(q *journalSegmentQuota, extentBytes int64) int64 {
	return min(4, max(1, q.limit/max(1, q.streams)/extentBytes/4))
}
