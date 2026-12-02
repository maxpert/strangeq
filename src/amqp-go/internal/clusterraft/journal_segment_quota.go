package clusterraft

import (
	"fmt"
	"io"
	"math"
	"os"
	"path/filepath"
	"strings"
	"sync"
)

// The quota charges the allocated bytes of owned extent files and the lengths
// of checkpoint artifacts, including unselected files, plus outstanding
// reservations. It excludes snapshots, manifests, lock files and filesystem
// allocation overhead.
type journalSegmentQuota struct {
	mu            sync.Mutex
	limit, used   int64
	streams       int64
	maintainUntil int64 // unix ns, under mu
	// extentCounts is each owner's manifest extent count, and extentsHigh
	// whether any owner is at journalExtentPressureCount. Both are under mu.
	extentCounts map[*journalSegmentStorage]int
	extentsHigh  bool
	// bounded is what admitted commands may still add to the journal:
	// charged at admission, released once their append returned.
	bounded int64
	// inbound is what admitted peer appends may still add, charged and
	// released the same way. It counts against local admissions. Leaders
	// already debited their appends from this node's reported room.
	inbound int64
	// catchupReserved is what admitted catch-up snapshot streams may still
	// stage, and catchupDebt what they staged and reclaim has not yet given
	// back. Together they stay within journalCatchupBudget.
	catchupReserved, catchupDebt int64
	// boundedTrace is a test seam. It sees each decision with the state it
	// was made on: 'g' grant, 'x' refusal, 'f' release.
	boundedTrace func(kind byte, used, bounded, n int64)
}

func inventoryJournalSegmentArtifacts(dir string, quota *journalSegmentQuota) (map[string]int64, error) {
	file, err := os.Open(dir)
	if err != nil {
		return nil, err
	}
	defer file.Close()
	artifacts := make(map[string]int64)
	for {
		files, readErr := file.ReadDir(128)
		for _, file := range files {
			name := file.Name()
			owned, err := journalSegmentArtifact(name)
			if err != nil {
				return nil, err
			}
			manifestTemp := strings.HasPrefix(name, journalSegmentManifestTempPrefix)
			rootTemp := strings.HasPrefix(name, processRootTempPrefix)
			if !owned && !manifestTemp && !rootTemp {
				continue
			}
			info, err := file.Info()
			if err != nil {
				return nil, err
			}
			if !info.Mode().IsRegular() || info.Size() < 0 || info.Size() > math.MaxInt64-quota.used {
				return nil, fmt.Errorf("%w: invalid retained journal artifact %s", errJournalCorrupt, name)
			}
			charge := info.Size()
			if _, isExtent := journalExtentID(name); isExtent {
				// A punched extent keeps its length but not its blocks.
				if charge, err = allocatedExtentBytes(filepath.Join(dir, name)); err != nil {
					return nil, err
				}
			}
			if owned {
				quota.used += charge
				artifacts[name] = charge
			} else {
				// Temporary authority publications are collected but uncharged.
				artifacts[name] = 0
			}
		}
		if readErr == io.EOF {
			return artifacts, nil
		}
		if readErr != nil {
			return nil, readErr
		}
	}
}

// Recovery calls this only after syncing the selected manifest's directory.
// Files absent from that manifest cannot be needed by future replay or live
// readers: the opener still holds exclusive ownership. An extent can still hold
// a body that a snapshot pins when the root's closure is incomplete, so while
// reclaim waits for the pins (holdReclaimForPins) its unlink waits for
// removeUnselectedExtents. If the pins do not load, the open fails and the file
// is still there. The quota stops charging it now either way.
func (s *journalSegmentStorage) collectUnselected(manifest journalSegmentManifest, artifacts map[string]int64) error {
	if s.processRoots != nil {
		s.processRoots.preserveArtifacts(artifacts)
	}
	delete(artifacts, manifest.checkpoint.name)
	for _, extent := range manifest.extents {
		delete(artifacts, filepath.Base(s.path(extent.id)))
	}
	var reclaimed int64
	remove := make([]string, 0, len(artifacts))
	for name, size := range artifacts {
		reclaimed += size
		if id, ok := journalExtentID(name); ok {
			delete(s.extentCharges, id)
			if !s.pinsLoaded {
				s.unselectedExtents = append(s.unselectedExtents, name)
				continue
			}
		}
		remove = append(remove, name)
	}
	if err := s.removeJournalFiles(remove); err != nil {
		return err
	}
	s.quota.release(reclaimed)
	return nil
}

// removeUnselectedExtents unlinks the extents recovery left out, once every
// snapshot's pins registered against the recovered manifest.
func (s *journalSegmentStorage) removeUnselectedExtents() error {
	names := s.unselectedExtents
	s.unselectedExtents = nil
	return s.removeJournalFiles(names)
}

func (s *journalSegmentStorage) removeJournalFiles(names []string) error {
	if len(names) == 0 {
		return nil
	}
	for _, name := range names {
		if err := os.Remove(filepath.Join(s.dir, name)); err != nil {
			return fmt.Errorf("remove unselected journal file %s: %w", name, err)
		}
	}
	return s.hooks.syncDir(s.dir)
}

func journalSegmentArtifact(name string) (bool, error) {
	if suffix, ok := strings.CutPrefix(name, "extent-"); ok {
		id, valid := strings.CutSuffix(suffix, ".raft-journal")
		valid = valid && len(id) == 16
		for _, char := range id {
			valid = valid && (char >= '0' && char <= '9' || char >= 'a' && char <= 'f')
		}
		if valid {
			return true, nil
		}
		return false, fmt.Errorf("%w: invalid retained journal extent name %s", errJournalCorrupt, name)
	}
	if suffix, ok := strings.CutPrefix(name, journalCheckpointPrefix); ok {
		valid := suffix != "" && len(name) <= maxJournalCheckpointName
		for _, char := range suffix {
			valid = valid && char >= '0' && char <= '9'
		}
		if valid {
			return true, nil
		}
		return false, fmt.Errorf("%w: invalid retained journal checkpoint name %s", errJournalCorrupt, name)
	}
	return false, nil
}

func (q *journalSegmentQuota) reserve(size int64) error {
	return q.reserveWithHeadroom(size, 0)
}

func (q *journalSegmentQuota) reserveWithHeadroom(size, headroom int64) error {
	q.mu.Lock()
	defer q.mu.Unlock()
	if size < 0 || size > q.limit-q.used-headroom {
		return fmt.Errorf("%w: retained journal byte capacity", errJournalTooLarge)
	}
	q.used += size
	return nil
}

// Release only when no file was created, or deletion or truncation is durable.
// What reclaim gives back repays the catch-up debt first.
func (q *journalSegmentQuota) release(size int64) {
	q.mu.Lock()
	defer q.mu.Unlock()
	if size < 0 || size > q.used {
		panic("invalid retained journal byte release")
	}
	q.used -= size
	q.catchupDebt -= min(q.catchupDebt, size)
}
