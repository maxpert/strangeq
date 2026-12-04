package clusterraft

import (
	"fmt"
	"os"
	"time"
)

// journalDefaultSyncDepth is the number of fdatasync calls a strict segmented
// writer keeps in flight. On a filesystem shared with other writers, a call
// issued at any moment joins the next log commit instead of waiting one out
// (sync-ring ruling, section 4). One is the default: two added 10% per op in
// the group benches for a 3% gain on the 1k cluster cell; four or more
// measured slower and may provoke a slow device state.
const journalDefaultSyncDepth = 1

// journalFanoutMaintainFrames forces a drained maintenance pass under
// continuous load, which may never leave the fan-out idle by itself.
const journalFanoutMaintainFrames = 32

// journalFanoutJob is one written frame awaiting its covering sync. The
// writer goroutine pushes and publishes these in append order.
type journalFanoutJob struct {
	batch []journalRequest
	end   int64 // Store end after this frame's write returned.
	slot  int   // Syncer slot, or -1 when the batch needs no sync.
}

// journalFanoutSlot is one sync in flight. Each slot owns its own open file
// description: a writeback error is reported once per description, so two
// callers sharing one could see one of them return success for lost data
// (ruling I3). The writer sets file and sync before handing the slot to a
// syncer; the syncer sets done and err under w.mu.
type journalFanoutSlot struct {
	file *os.File
	sync func(*os.File) error
	done bool
	err  error
}

// journalFanout keeps up to K syncs in flight on K long-lived syncer
// goroutines. The slots, free list, issue channel and job ring are sized at
// open, so writing a frame allocates nothing.
type journalFanout struct {
	slots  []journalFanoutSlot
	open   bool   // The slot files are open on extent.
	extent uint64 // Extent the slot files are open on.
	free   []int
	issue  chan int // Slots to sync; nil once the syncers are stopped.
	// The writer drains at journalFanoutMaintainFrames frames, so the ring
	// never holds more jobs than it has room for.
	ring       [journalFanoutMaintainFrames]journalFanoutJob
	head, n    int
	frames     int   // Frames written since the last drained maintenance pass.
	drainedEnd int64 // Store end at the last drained maintenance pass.
	maxBytes   int64 // Bytes written that force a drained maintenance pass.
}

// fanoutOutput returns the output when this writer overlaps syncs. Rooted
// certify, range-sync and flat files keep depth 1.
func (w *journalWriter) fanoutOutput() *journalSegmentOutput {
	if w.fanout == nil {
		return nil
	}
	return w.file.(*journalSegmentOutput)
}

// syncDepth is the number of syncs this writer keeps in flight, and so the
// appends a group may keep in flight on it.
func (w *journalWriter) syncDepth() int {
	if w.fanout == nil {
		return 1
	}
	return len(w.fanout.slots)
}

func newJournalFanout(file journalFile) *journalFanout {
	out, ok := file.(*journalSegmentOutput)
	if !ok || out.store.processRoots != nil || out.rangeSync || out.syncDepth < 2 {
		return nil
	}
	return &journalFanout{
		slots: make([]journalFanoutSlot, out.syncDepth), free: make([]int, 0, out.syncDepth),
		issue: make(chan int, out.syncDepth), drainedEnd: out.store.end,
		maxBytes: journalFanoutMaintainBytes(out.store.quota.limit),
	}
}

// journalFanoutMaintainBytes bounds what the writer appends between drained
// maintenance passes, so the fan-out postpones a pressure pass by at most
// the narrowest band between two quota lines (R/8: bounded to free, and free
// to the top of the lines) plus the frame that crossed it.
func journalFanoutMaintainBytes(limit int64) int64 {
	return journalQuotaReserve(limit) / 8
}

// startSyncers runs the K syncer goroutines; stopSyncers ends them.
func (w *journalWriter) startSyncers() {
	f := w.fanout
	w.syncers.Add(len(f.slots))
	for range f.slots {
		go w.runSyncer(f.issue)
	}
}

func (w *journalWriter) runSyncer(issue <-chan int) {
	defer w.syncers.Done()
	f := w.fanout
	for slot := range issue {
		s := &f.slots[slot]
		start := time.Now()
		err := s.sync(s.file)
		w.stats.syncNanos.Add(uint64(time.Since(start))) //nolint:gosec // monotonic elapsed time is never negative
		w.mu.Lock()
		s.done, s.err = true, err
		w.syncReturned = true
		w.ready.Signal()
		w.mu.Unlock()
	}
}

// stopSyncers waits for every issued sync to return and ends the syncers.
func (w *journalWriter) stopSyncers() {
	f := w.fanout
	if f.issue == nil {
		return
	}
	close(f.issue)
	f.issue = nil
	w.syncers.Wait()
}

// writeFanout writes the batch now and issues its covering sync on a free
// slot. Completion waits for publishFanout.
func (w *journalWriter) writeFanout(out *journalSegmentOutput, batch []journalRequest) error {
	f := w.fanout
	syncRequired, err := w.writeFrames(batch, func(size int64) error {
		if out.rotationDue(size) {
			// Syncer files point at the extent being sealed.
			return w.drainFanout()
		}
		return nil
	})
	if err != nil {
		return err
	}
	job := &f.ring[(f.head+f.n)%len(f.ring)]
	*job = journalFanoutJob{batch: batch, end: out.store.end, slot: -1}
	f.n++
	f.frames++
	if syncRequired && w.dirty {
		if err := f.reopen(out); err != nil {
			return err
		}
		job.slot = f.free[len(f.free)-1]
		f.free = f.free[:len(f.free)-1]
		s := &f.slots[job.slot]
		s.sync, s.done, s.err = out.store.hooks.syncFile, false, nil
		f.issue <- job.slot
	}
	return nil
}

// reopen points every slot file at the active extent. Only a drained
// fan-out rotates, so no slot is in use when the extent changes.
func (f *journalFanout) reopen(out *journalSegmentOutput) error {
	s := out.store
	extent := s.manifest.extents[len(s.manifest.extents)-1].id
	if f.open && f.extent == extent {
		return nil
	}
	f.closeFiles()
	for slot := range f.slots {
		file, err := os.OpenFile(s.path(extent), os.O_RDWR, 0)
		if err != nil {
			f.closeFiles()
			return fmt.Errorf("open raft journal syncer: %w", err)
		}
		f.slots[slot].file = file
	}
	f.open, f.extent = true, extent
	f.free = f.free[:0]
	for slot := range f.slots {
		f.free = append(f.free, slot)
	}
	return nil
}

func (f *journalFanout) closeFiles() {
	for slot := range f.slots {
		if file := f.slots[slot].file; file != nil {
			_ = file.Close()
			f.slots[slot].file = nil
		}
	}
	f.open = false
}

func (f *journalFanout) full() bool { return f != nil && f.open && len(f.free) == 0 }

// doneLocked reports whether the job's sync, if any, has returned.
func (f *journalFanout) doneLocked(job *journalFanoutJob) bool {
	return job.slot < 0 || f.slots[job.slot].done
}

// publishFanout completes the done prefix in append order. A request is
// durable only when its own sync, which began after its write returned, and
// every earlier one succeeded (ruling I1, I2). A failed sync fails the
// journal before any later completion is published (I3).
func (w *journalWriter) publishFanout() error {
	f := w.fanout
	w.mu.Lock()
	w.syncReturned = false
	ready := 0
	for ready < f.n && f.doneLocked(&f.ring[(f.head+ready)%len(f.ring)]) {
		ready++
	}
	w.mu.Unlock()
	out := w.fanoutOutput()
	for ; ready != 0; ready-- {
		job := &f.ring[f.head]
		if job.slot >= 0 {
			if err := f.slots[job.slot].err; err != nil {
				err = fmt.Errorf("sync raft journal at offset %d: %w", job.end, err)
				out.failed = err
				out.store.failStorage(err)
				return err
			}
			w.stats.syncs.Add(1)
			f.free = append(f.free, job.slot)
			out.store.mu.Lock()
			out.store.durableEnd = max(out.store.durableEnd, job.end)
			out.store.mu.Unlock()
			if job.end == out.store.end {
				w.dirty, out.dirty = false, false
			}
		}
		batch := job.batch
		if job.slot >= 0 {
			stampSynced(batch)
		}
		if err := w.finishBatch(batch, false); err != nil {
			return err
		}
		*job = journalFanoutJob{}
		f.head = (f.head + 1) % len(f.ring)
		f.n--
		w.complete(batch)
	}
	return nil
}

// drainFanout waits for every sync in flight and publishes them.
func (w *journalWriter) drainFanout() error {
	f := w.fanout
	for f.n != 0 {
		w.mu.Lock()
		for !w.syncReturned && !f.doneLocked(&f.ring[f.head]) {
			w.ready.Wait()
		}
		w.mu.Unlock()
		if err := w.publishFanout(); err != nil {
			return err
		}
	}
	f.frames, f.drainedEnd = 0, w.fanoutOutput().store.end
	return nil
}

// failFanout returns every written batch still awaiting publication, after
// the syncers have returned.
func (w *journalWriter) failFanout() []journalRequest {
	f := w.fanout
	if f == nil {
		return nil
	}
	w.stopSyncers()
	var failed []journalRequest
	for ; f.n != 0; f.n-- {
		failed = append(failed, f.ring[f.head].batch...)
		f.ring[f.head] = journalFanoutJob{}
		f.head = (f.head + 1) % len(f.ring)
	}
	return failed
}

// fanoutMaintenanceDue reports whether the writer must drain its syncs now
// to run maintenance: a checkpoint finished, or continuous load has kept
// syncs in flight for journalFanoutMaintainFrames frames or
// journalFanoutMaintainBytes bytes. Otherwise maintenance waits for the fan-out to
// go idle by itself. A pressure pass does not force a drain: probing it here
// would spend its interval before the drained maintenance pass could run it,
// and the frame and byte bounds already reach that pass under continuous load.
func (w *journalWriter) fanoutMaintenanceDue(maintain bool) bool {
	f := w.fanout
	return maintain || f.frames >= journalFanoutMaintainFrames ||
		w.fanoutOutput().store.end-f.drainedEnd >= f.maxBytes
}
