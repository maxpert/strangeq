package clusterraft

import (
	"fmt"
	"slices"
	"sort"
)

// Only the writer calls reclaimSealedFiles, between durable append batches.
// The selected checkpoint and current suffix must be sufficient for replay.
// The writer publishes the manifest without the retired extents; the
// housekeeper deletes them afterwards and only then releases their quota.
func (w *journalSegmentOutput) reclaimSealedFiles() error {
	s := w.store
	s.mu.Lock()
	manifest := s.manifest
	removed, release, err := s.reserveReclaimLocked(&manifest, s.checkpointOwners)
	s.mu.Unlock()
	if err != nil || len(removed) == 0 {
		return err
	}
	if err := manifest.publish(s.dir, s.hooks); err != nil {
		// Even if rename succeeded, the directory fence may have failed.
		// Both possible recovery authorities must retain their files.
		release()
		w.failed = err
		s.failStorage(err)
		return err
	}
	return w.adoptPublished(&manifest, nil, journalRetirement{extents: removed, release: release})
}

// adoptPublished makes a durable manifest the writer's view and hands the
// files it dropped to the housekeeper. owners, when not nil, are the owners of
// the checkpoint the manifest newly selects. A journal with process recovery
// roots waits for the deletion here: its certification releases a drained
// blob's extents and their quota in the same pass.
func (w *journalSegmentOutput) adoptPublished(
	manifest *journalSegmentManifest, owners journalCheckpointOwnerSpans, retired journalRetirement,
) error {
	s := w.store
	s.mu.Lock()
	s.manifest = *manifest
	if owners != nil {
		// The punch examined the extents the old checkpoint owned while its
		// entries held them, and dropped their dirty marks. The ranges the new
		// one no longer owns are dead bytes no release will mark.
		for _, extent := range manifest.extents {
			if len(s.checkpointOwners[extent.id]) != 0 {
				s.markExtentDirtyLocked(extent.base)
			}
		}
		s.checkpointOwners = owners
	}
	for _, extent := range retired.extents {
		delete(s.punched, extent.id)
		delete(s.dirtyExtents, extent.base)
		retired.bytes += s.takeExtentChargeLocked(extent.id)
	}
	s.mu.Unlock()
	s.quota.setExtentCount(s, len(manifest.extents))
	if owners != nil {
		s.wakePunch() // extents the checkpoint newly covers keep the marks their releases set
	}
	if len(retired.extents) == 0 && retired.checkpoint == "" {
		return nil
	}
	w.housekeeping().submit(retired)
	if s.processRoots != nil {
		return w.awaitRetired()
	}
	return nil
}

// reserveReclaimLocked selects the sealed files of manifest that hold no
// replay root of its checkpoint (owners), live message or issued read, drops
// them from manifest and returns them. The caller holds s.mu, which makes selection
// and read admission atomic. A retirement still being deleted holds its read
// exclusion; the next pass selects again once it is done.
func (s *journalSegmentStorage) reserveReclaimLocked(manifest *journalSegmentManifest, owners journalCheckpointOwnerSpans) (
	[]journalSegmentExtent, func(), error,
) {
	if s.closed || s.writerClosed {
		return nil, nil, errJournalClosed
	}
	if s.recoveryErr != nil {
		return nil, nil, s.recoveryErr
	}
	if len(s.retiring) != 0 || !s.pinsLoaded {
		return nil, nil, nil
	}
	covered, err := manifest.cutoff(manifest.checkpoint.sequence, manifest.checkpoint.end)
	if err != nil {
		return nil, nil, err
	}
	candidates := manifest.extents[:covered]
	protected := s.protectedExtentsLocked(candidates, owners, true)
	kept := make([]journalSegmentExtent, 0, len(manifest.extents))
	var removed []journalSegmentExtent
	for i, extent := range candidates {
		if protected[i] {
			kept = append(kept, extent)
		} else {
			removed = append(removed, extent)
		}
	}
	if len(removed) == 0 {
		return nil, nil, nil
	}
	manifest.extents = append(kept, manifest.extents[covered:]...)
	s.retiring = removed
	s.reads.Add(1)
	return removed, func() {
		s.mu.Lock()
		s.retiring = nil
		s.mu.Unlock()
		s.reads.Done()
	}, nil
}

// protectedExtentsLocked marks the candidates that hold a replay root, a live
// message or a snapshot pin. A transient pass also honors root pins and issued
// reads, which clear by themselves; the forced-seal dry run ignores them.
func (s *journalSegmentStorage) protectedExtentsLocked(candidates []journalSegmentExtent,
	owners journalCheckpointOwnerSpans, transient bool,
) []bool {
	protected := make([]bool, len(candidates))
	protect := func(start, end int64) {
		for i := firstJournalExtentOverlap(candidates, start); i < len(candidates) && candidates[i].base < end; i++ {
			protected[i] = true
		}
	}
	for i, extent := range candidates {
		protected[i] = len(owners[extent.id]) != 0 || len(s.retainedByExtent[extent.base]) != 0 ||
			(transient && s.processRoots != nil && s.processRoots.pinsExtent(extent.id))
	}
	if transient {
		for span := range s.readRanges {
			protect(span.start, span.end)
		}
		for _, r := range s.punching {
			protect(r.start, r.end)
		}
	}
	s.protectPinsLocked(protect)
	return protected
}

func firstJournalExtentOverlap(extents []journalSegmentExtent, start int64) int {
	return sort.Search(len(extents), func(i int) bool {
		return extents[i].base+extents[i].sealedBytes > start
	})
}

func journalExtentOverlaps(extents []journalSegmentExtent, start, end int64) bool {
	i := firstJournalExtentOverlap(extents, start)
	return i < len(extents) && extents[i].base < end
}

// Report the independently held extents on disk exhaustion. The same
// extent can have both a recovery reference and a live body owner.
func (s *journalSegmentStorage) retentionSummary() string {
	s.mu.RLock()
	defer s.mu.RUnlock()
	var recovery, live, reads, pinned, roots int
	for _, extent := range s.manifest.extents {
		if len(s.checkpointOwners[extent.id]) != 0 {
			recovery++
		}
		end := extent.base + extent.sealedBytes
		if len(s.retainedByExtent[extent.base]) != 0 {
			live++
		}
		for span := range s.readRanges {
			if span.start < end && span.end > extent.base {
				reads++
				break
			}
		}
		for _, pins := range s.pins {
			if slices.ContainsFunc(pins.spans, func(span journalRetirementRange) bool {
				return span.start < end && span.end > extent.base
			}) {
				pinned++
				break
			}
		}
		if s.processRoots != nil && s.processRoots.pinsExtent(extent.id) {
			roots++
		}
	}
	return fmt.Sprintf("%d segments, %d held by checkpoint entries, %d by live bodies, %d by issued reads, %d by snapshot pins, %d by process roots",
		len(s.manifest.extents), recovery, live, reads, pinned, roots)
}
