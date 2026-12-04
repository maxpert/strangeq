package clusterraft

import (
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
// A due root is a ticket (C2b): the writer captures the closure at its cut and
// pins everything the capture names (in-flight pins) in the same step. A
// helper goroutine syncs the capture's new files and its active extent, fences
// the directory and writes and syncs the root's temp file. The writer then
// adopts the ticket: it renames the root into place and runs the publication
// steps, with no data sync, so appends never wait on one.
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
	// pressure counts the pressure asks for a root that frees space; answered
	// is the latest ask a published root was captured after.
	pressure, answered uint64
	pinsReady          bool // snapshot pins are loaded, so a closure can be captured

	wake   *time.Timer
	wakeAt time.Time

	presync chan journalPresyncResult // a ticket's helper in flight; nil for none
}

// journalRootTicket is a captured root waiting for adoption. While it is in
// flight it pins what it names, as the published root does.
type journalRootTicket struct {
	manifest journalSegmentManifest
	root     processRecoveryRoot
	replay   map[uint64]struct{}
	captured time.Time
	pressure uint64 // the schedule's pressure at the capture
}

type journalPresyncJob struct {
	files     []string // closure files no published root has synced
	active    string   // the capture's active extent, flushed after them
	directory bool     // a closure file is new to the root
	root      []byte   // the encoded root, written to a synced temp file last
}

type journalPresyncResult struct {
	temp string // the synced root temp file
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
// process-rooted journal: it adopts a ticket whose helper finished and starts
// one when a root is due.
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
	start := time.Now()
	if adopted, err := r.collectPresync(out, false); err != nil {
		return err
	} else if adopted {
		w.stats.syncNanos.Add(uint64(time.Since(start))) //nolint:gosec // monotonic elapsed time is never negative
		w.stats.syncs.Add(1)
		w.dirty = w.dirty && out.dirty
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
	if c.presync != nil || !r.rootDue(out, now) {
		return nil // the helper's end wakes the writer
	}
	return r.startPresync(out)
}

// rootDue applies the schedule. Pressure is unspaced; process demand waits
// for both the spacing time and bytes; an old tail needs no demand.
func (r *journalProcessRoots) rootDue(out *journalSegmentOutput, now time.Time) bool {
	c := &r.schedule
	if c.pressure > c.answered {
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

// startPresync captures a root at the writer's cut as a ticket, pins it, and
// hands the helper the files certify would sync. The pins are set in this
// writer step, before the next batch or maintenance pass can retire, reclaim
// or punch anything the capture names.
func (r *journalProcessRoots) startPresync(out *journalSegmentOutput) error {
	manifest, root, replay, err := r.selectPhysicalClosure(out)
	if err != nil {
		return err
	}
	if root.Manifest, err = manifest.encode(); err != nil {
		return err
	}
	data, err := encodeProcessRoot(root)
	if err != nil {
		return err
	}
	files, directory := r.closureFiles(out.store, &manifest, root.Snapshots)
	job := journalPresyncJob{
		files:     files,
		active:    out.store.path(manifest.extents[len(manifest.extents)-1].id),
		directory: directory,
		root:      data,
	}
	r.mu.Lock()
	r.inflight = &journalRootTicket{manifest: manifest, root: root, replay: replay, captured: time.Now(), pressure: r.schedule.pressure}
	r.mu.Unlock()
	result := make(chan journalPresyncResult, 1)
	r.schedule.presync = result
	stats, wake := r.stats, out.checkpointReady
	go func() {
		start := time.Now()
		temp, err := r.presync(job)
		if stats != nil {
			stats.presyncNanos.Add(uint64(time.Since(start)))
		}
		result <- journalPresyncResult{temp: temp, err: err}
		wake()
	}()
	return nil
}

// presync is the ticket's helper. The in-flight pins keep every file it names,
// so any error, a missing file included, fails the journal: a later fsync of
// the file may report success for pages the failed one lost.
func (r *journalProcessRoots) presync(job journalPresyncJob) (string, error) {
	for _, path := range append(job.files, job.active) {
		if err := r.syncClosureFile(path); err != nil {
			return "", err
		}
	}
	if job.directory {
		if err := r.strict.syncDir(r.dir); err != nil {
			return "", err
		}
	}
	return r.writeTemp(job.root, true)
}

// collectPresync adopts the ticket once its helper has finished, waiting for
// it when wait is set. Adoption syncs no data: the helper synced everything
// the ticket names.
func (r *journalProcessRoots) collectPresync(w *journalSegmentOutput, wait bool) (bool, error) {
	c := &r.schedule
	if c.presync == nil {
		return false, nil
	}
	var result journalPresyncResult
	if wait {
		result = <-c.presync
	} else {
		select {
		case result = <-c.presync:
		default:
			return false, nil
		}
	}
	c.presync = nil
	if result.err != nil {
		return false, result.err
	}
	start := time.Now()
	if err := r.installTemp(result.temp, processPhysicalRoot, true); err != nil {
		return false, err
	}
	ticket := r.inflight
	return true, r.published(w, ticket.manifest, ticket.root, ticket.replay, ticket.captured, ticket.pressure, start)
}

// rootPublished resets the schedule after any root. tailSince is the first
// moment bytes past the root existed, zero for none; pressure is the schedule's
// at the root's capture, so pressure raised after it still asks for a root.
func (c *journalRootSchedule) rootPublished(now, tailSince time.Time, pressure uint64) {
	c.lastRoot, c.tailSince, c.answered = now, tailSince, max(c.answered, pressure)
}

// stopWake stops the schedule's timer when the writer exits.
func (c *journalRootSchedule) stopWake() {
	if c.wake != nil {
		c.wake.Stop()
	}
}
