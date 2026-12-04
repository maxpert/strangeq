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
		roots.schedule.pressure++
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
// reclaim and the punch free if the active extent were sealed at s.end now.
// Reclaim frees an unprotected extent whole. An extent a pin or a live body
// keeps, whose retained entries the installed checkpoint still owns but the
// fresh index does not, frees all but what the pins and bodies hold: those
// entries are what keeps the punch from it.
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
		// A punched extent frees only what it still charges. The extent being
		// sealed has no charge yet and frees the bytes it holds.
		charge, charged := s.extentCharges[extent.id]
		if !charged {
			charge = extent.sealedBytes
		}
		switch {
		case !protected[i]:
			freed += charge
		case len(owners[extent.id]) == 0 && len(s.checkpointOwners[extent.id]) != 0:
			freed += max(0, charge-s.pinnedOrHeldBytesLocked(extent))
		}
	}
	return freed
}

// pinnedOrHeldBytesLocked is the extent's bytes a snapshot pin or a live body
// holds, each byte counted once. The caller holds s.mu.
func (s *journalSegmentStorage) pinnedOrHeldBytesLocked(extent journalSegmentExtent) int64 {
	b := punchBucket{extent: extent}
	for _, pins := range s.pins {
		for _, span := range pins.spans {
			b.hold(span.start, span.end)
		}
	}
	s.eachHeldRangeLocked(extent.base, func(_ uint64, r journalHeldRange) { b.hold(r.start, r.end) })
	slices.SortFunc(b.held, func(x, y journalReadRange) int { return cmpInt64(x.start, y.start) })
	var held int64
	cursor := extent.base
	for _, r := range b.held {
		if r.end > cursor {
			held += r.end - max(r.start, cursor)
			cursor = r.end
		}
	}
	return held
}

// checkpointLagExtents is how many extents behind the active one a group may
// keep entries: 4 at the default quota, fewer when the quota holds fewer extents.
func checkpointLagExtents(q *journalSegmentQuota, extentBytes int64) int64 {
	return min(4, max(1, q.limit/max(1, q.streams)/extentBytes/4))
}
