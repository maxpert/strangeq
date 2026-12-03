package clusterraft

import (
	"errors"
	"os"
	"path/filepath"
	"sync/atomic"
	"time"
)

// Process-mode roots (c2-plan ruling, step 1). A process checkpoint asks for a
// root and does not wait for one: a root names a blob only together with the
// extents its pins hold, all synced before the root is published (hp-arch 2.5),
// so recovery never needs a root that the checkpoint did not wait for. The
// writer publishes a root when one is due:
//   - process demand, at most once per spacing: processRootSpacing after the
//     last root and processRootSpacingBytes written past it;
//   - an uncertified tail older than processRootIdleBound, demanded or not;
//   - pressure that a root would relieve, at once.
//
// Strict fences, the quota emergency and close certify inline, unspaced.
//
// A due root is certified in two phases. A helper goroutine first syncs the
// files the root's closure would sync and flushes the active extent (phase 1).
// The writer then runs certify unchanged (phase 2): it captures the closure
// again, skips every file the helper synced in the state the capture names, and
// syncs, writes and publishes the root, so capture, sync check and publication
// stay one step on the writer.
var (
	processRootSpacing            = time.Second
	processRootSpacingBytes int64 = 64 << 20
	processRootIdleBound          = 5 * time.Second
)

// journalRootSchedule is the writer's root schedule. Only the writer touches
// it, except demand, which checkpoints raise.
type journalRootSchedule struct {
	demand    atomic.Int64 // the highest end a process checkpoint asked a root for
	lastRoot  time.Time    // the last publication
	tailSince time.Time    // the first step that saw bytes past the root; zero for none
	release   bool         // pressure asked for a root that frees space
	pinsReady bool         // snapshot pins are loaded, so a closure can be captured

	wake   *time.Timer
	wakeAt time.Time

	presync   chan journalPresyncResult // phase 1 in flight; nil for none
	ready     bool                      // phase 1 finished since the last root
	presynced journalPresynced
}

// journalPresyncFile is one file of a root's closure. An extent is sealed, so
// it holds its bytes for good; a blob or index is named and never changes.
type journalPresyncFile struct {
	path   string
	extent journalSegmentExtent // the sealed extent; zero for a named file
	name   string               // the blob or index name; empty for an extent
}

type journalPresyncJob struct {
	files  []journalPresyncFile
	active string // the active extent, flushed last and never reported
}

// journalPresynced is what phase 1 synced: sealed extents in the exact state
// it synced them, and named files.
type journalPresynced struct {
	extents map[uint64]journalSegmentExtent
	names   map[string]struct{}
}

type journalPresyncResult struct {
	done journalPresynced
	err  error
}

// demandCertify asks for a root through end without waiting for it.
func (w *journalWriter) demandCertify(end int64) {
	out := w.file.(*journalSegmentOutput)
	demand := &out.store.processRoots.schedule.demand
	for old := demand.Load(); end > old && !demand.CompareAndSwap(old, end); old = demand.Load() {
	}
	out.checkpointReady()
}

// scheduleRoot runs on the writer after every batch and maintenance pass of a
// process-rooted journal: it collects a finished phase 1, starts one when a
// root is due, or certifies once phase 1 has finished.
func (w *journalWriter) scheduleRoot(out *journalSegmentOutput) error {
	r := out.store.processRoots
	if r == nil || !r.process.Load() {
		return nil
	}
	c, s := &r.schedule, out.store
	if !c.pinsReady {
		s.mu.RLock()
		c.pinsReady = s.pinsLoaded
		s.mu.RUnlock()
		if !c.pinsReady {
			return nil
		}
	}
	if err := r.collectPresync(false); err != nil {
		return err
	}
	now := time.Now()
	written := s.end - r.physical.End
	w.stats.uncertifiedBytes.Store(uint64(max(written, 0)))
	if written > 0 {
		if c.tailSince.IsZero() {
			c.tailSince = now
		}
		// Re-armed every pass: a wake left over from before the last root may
		// fire first and find the tail not yet due.
		c.wakeBy(c.tailSince.Add(processRootIdleBound), out.checkpointReady)
	}
	if !r.rootDue(out, now) || c.presync != nil {
		return nil // phase 1's end wakes the writer
	}
	if !c.ready {
		return r.startPresync(out)
	}
	start := time.Now()
	err := r.certify(out)
	w.stats.syncNanos.Add(uint64(time.Since(start)))
	if err != nil {
		return err
	}
	w.dirty = false
	w.stats.syncs.Add(1)
	w.stats.uncertifiedBytes.Store(0)
	return nil
}

// rootDue applies the schedule. Pressure is unspaced; process demand waits
// for both the spacing time and bytes; an old tail needs no demand.
func (r *journalProcessRoots) rootDue(out *journalSegmentOutput, now time.Time) bool {
	c := &r.schedule
	if c.release {
		return true
	}
	written := out.store.end - r.physical.End
	if written <= 0 {
		return false
	}
	if !c.tailSince.IsZero() && now.Sub(c.tailSince) >= processRootIdleBound {
		return true
	}
	if c.demand.Load() <= r.physical.End {
		return false
	}
	if at := c.lastRoot.Add(processRootSpacing); now.Before(at) {
		c.wakeBy(at, out.checkpointReady)
		return false
	}
	return written >= processRootSpacingBytes
}

// wakeBy makes sure the writer looks again by at. A deadline already passed
// needs no wake: the caller's pass is acting on it.
func (c *journalRootSchedule) wakeBy(at time.Time, wake func()) {
	now := time.Now()
	if !at.After(now) || c.wakeAt.After(now) && !at.Before(c.wakeAt) {
		return // due now, or an earlier wake is pending
	}
	if c.wake == nil {
		c.wake = time.AfterFunc(time.Until(at), wake)
	} else {
		c.wake.Reset(time.Until(at))
	}
	c.wakeAt = at
}

// startPresync captures the closure as certify would and hands phase 1 the
// files certify would sync that no earlier root or phase 1 has synced.
func (r *journalProcessRoots) startPresync(out *journalSegmentOutput) error {
	manifest, root, _, err := r.selectPhysicalClosure(out)
	if err != nil {
		return err
	}
	c := &r.schedule
	last := len(manifest.extents) - 1
	job := journalPresyncJob{active: out.store.path(manifest.extents[last].id)}
	previous := r.physicalManifest.extents
	for _, extent := range manifest.extents[:last] {
		for len(previous) > 0 && previous[0].id < extent.id {
			previous = previous[1:]
		}
		if (len(previous) > 0 && previous[0] == extent) || c.presynced.extents[extent.id] == extent {
			continue
		}
		job.files = append(job.files, journalPresyncFile{path: out.store.path(extent.id), extent: extent})
	}
	named := func(name string) {
		if _, done := c.presynced.names[name]; !done {
			job.files = append(job.files, journalPresyncFile{path: filepath.Join(r.dir, name), name: name})
		}
	}
	if ckpt := manifest.checkpoint; ckpt.name != "" && ckpt != r.physicalManifest.checkpoint {
		named(ckpt.name)
	}
	for _, name := range root.Snapshots {
		if _, certified := r.physical.SnapshotGroups[name]; !certified {
			named(name)
		}
	}
	result := make(chan journalPresyncResult, 1)
	c.presync = result
	stats, wake := r.stats, out.checkpointReady
	go func() {
		start := time.Now()
		done, err := r.presync(job)
		if stats != nil {
			stats.presyncNanos.Add(uint64(time.Since(start)))
		}
		result <- journalPresyncResult{done: done, err: err}
		wake()
	}()
	return nil
}

// presync is phase 1. A file reclaimed since the capture is skipped: a later
// capture no longer names it, and phase 2 syncs whatever it names that phase 1
// did not report. Any other error fails the journal, since a later fsync of
// the file may report success for pages the failed one lost.
func (r *journalProcessRoots) presync(job journalPresyncJob) (journalPresynced, error) {
	done := journalPresynced{extents: make(map[uint64]journalSegmentExtent), names: make(map[string]struct{})}
	for _, file := range job.files {
		if err := r.syncClosureFile(file.path); errors.Is(err, os.ErrNotExist) {
			continue
		} else if err != nil {
			return done, err
		}
		if file.name != "" {
			done.names[file.name] = struct{}{}
		} else {
			done.extents[file.extent.id] = file.extent
		}
	}
	if job.active != "" {
		if err := r.syncClosureFile(job.active); err != nil && !errors.Is(err, os.ErrNotExist) {
			return done, err
		}
	}
	return done, nil
}

// collectPresync takes phase 1's result, waiting for it when wait is set.
func (r *journalProcessRoots) collectPresync(wait bool) error {
	c := &r.schedule
	if c.presync == nil {
		return nil
	}
	var result journalPresyncResult
	if wait {
		result = <-c.presync
	} else {
		select {
		case result = <-c.presync:
		default:
			return nil
		}
	}
	c.presync = nil
	if result.err != nil {
		return result.err
	}
	if c.presynced.extents == nil {
		c.presynced = result.done
	} else {
		for id, extent := range result.done.extents {
			c.presynced.extents[id] = extent
		}
		for name := range result.done.names {
			c.presynced.names[name] = struct{}{}
		}
	}
	c.ready = true
	return nil
}

// presyncedExtent reports whether phase 1 synced extent in this exact state.
func (r *journalProcessRoots) presyncedExtent(extent journalSegmentExtent) bool {
	synced, ok := r.schedule.presynced.extents[extent.id]
	return ok && synced == extent
}

func (r *journalProcessRoots) presyncedName(name string) bool {
	_, ok := r.schedule.presynced.names[name]
	return ok
}

// rootPublished resets the schedule after any root.
func (c *journalRootSchedule) rootPublished(now time.Time) {
	c.lastRoot, c.tailSince, c.release, c.ready = now, time.Time{}, false, false
	c.presynced = journalPresynced{}
}

// stopWake stops the schedule's timer when the writer exits.
func (c *journalRootSchedule) stopWake() {
	if c.wake != nil {
		c.wake.Stop()
	}
}
