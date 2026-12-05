package clusterraft

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"
)

// journalSegmentHousekeeper does a segmented journal's file work that needs no
// decision and changes no recovery authority, off the writer goroutine: it
// creates the next extent before a roll needs it, and it deletes the files a
// durable manifest no longer names. The writer still decides every manifest
// and publishes it inline, so the order of durable manifests is unchanged.
//
// Retirements run in submission order on one goroutine. Staging runs on its
// own goroutine, so a roll never waits behind an unlink. After any failure the
// housekeeper refuses all later work (no unlink, no quota release) and the
// failure reaches the writer: a stage failure through the staged slot, every
// failure through failStorage, the writer's wake and awaitRetired.
type journalSegmentHousekeeper struct {
	store  *journalSegmentStorage
	wake   func() // Wakes the writer after a failure; nil without a writer.
	staged chan journalStagedExtent

	mu       sync.Mutex
	cond     *sync.Cond
	jobs     []journalRetirement
	retiring int // retirements submitted and not yet finished
	closing  bool
	err      error
	done     chan struct{}
}

type journalStagedExtent struct {
	file *os.File
	id   uint64
	err  error
}

// journalRetirement is the file work a published manifest authorized: the
// extents and the superseded checkpoint it dropped, and the quota they charge.
type journalRetirement struct {
	extents    []journalSegmentExtent
	checkpoint string // superseded checkpoint file name, or ""
	bytes      int64
	release    func() // ends the retirement's read exclusion; nil when no extent retires
}

func newJournalSegmentHousekeeper(s *journalSegmentStorage, wake func()) *journalSegmentHousekeeper {
	h := &journalSegmentHousekeeper{store: s, wake: wake, staged: make(chan journalStagedExtent, 1), done: make(chan struct{})}
	h.cond = sync.NewCond(&h.mu)
	go h.run()
	return h
}

func (h *journalSegmentHousekeeper) submit(r journalRetirement) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.retiring++
	h.jobs = append(h.jobs, r)
	h.cond.Broadcast()
}

// stage creates the extent after previousID on a goroutine of its own and
// delivers it, or the failure, to the staged slot.
func (h *journalSegmentHousekeeper) stage(previousID uint64) {
	go func() {
		if failed := h.failure(); failed != nil {
			h.staged <- journalStagedExtent{err: failed}
			return
		}
		file, id, err := h.store.stageExtent(previousID)
		if err != nil {
			err = fmt.Errorf("stage next journal extent: %w", err)
			h.fail(err)
		}
		h.staged <- journalStagedExtent{file: file, id: id, err: err}
	}()
}

// awaitRetired returns once every submitted retirement finished, with the
// housekeeper's failure if it has one.
func (h *journalSegmentHousekeeper) awaitRetired() error {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.retiring != 0 && h.store.hooks.retirementWait != nil {
		h.store.hooks.retirementWait()
	}
	for h.retiring != 0 {
		h.cond.Wait()
	}
	return h.err
}

// fail records the first failure, fences the storage and wakes the writer.
func (h *journalSegmentHousekeeper) fail(err error) {
	h.mu.Lock()
	first := h.err == nil
	if first {
		h.err = err
	}
	h.mu.Unlock()
	if !first {
		return
	}
	h.store.failStorage(err)
	if h.wake != nil {
		h.wake()
	}
}

func (h *journalSegmentHousekeeper) failure() error {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.err
}

// close runs the queued retirements and joins their goroutine.
func (h *journalSegmentHousekeeper) close() {
	h.mu.Lock()
	h.closing = true
	h.cond.Broadcast()
	h.mu.Unlock()
	<-h.done
}

func (h *journalSegmentHousekeeper) run() {
	defer close(h.done)
	for {
		h.mu.Lock()
		for len(h.jobs) == 0 && !h.closing {
			h.cond.Wait()
		}
		if len(h.jobs) == 0 {
			h.mu.Unlock()
			return
		}
		job := h.jobs[0]
		h.jobs[0] = journalRetirement{}
		h.jobs = h.jobs[1:]
		failed := h.err
		h.mu.Unlock()

		if err := h.retire(job, failed); err != nil {
			h.fail(err)
		}
		h.mu.Lock()
		h.retiring--
		h.cond.Broadcast()
		h.mu.Unlock()
	}
}

// retire deletes the files and only then releases their quota. The read
// exclusion always ends, so reader.Close never waits on a failed retirement.
func (h *journalSegmentHousekeeper) retire(r journalRetirement, failed error) error {
	if r.release != nil {
		defer r.release()
	}
	if failed != nil {
		return nil // An earlier failure stopped all deletion; recovery collects the files.
	}
	s := h.store
	for _, extent := range r.extents {
		if err := s.closeReadFile(extent.id); err != nil {
			return fmt.Errorf("close retired journal extent %d: %w", extent.id, err)
		}
		if err := s.hooks.removeFile(s.path(extent.id)); err != nil {
			return fmt.Errorf("remove retired journal extent %d: %w", extent.id, err)
		}
	}
	if r.checkpoint != "" {
		if err := s.hooks.removeFile(filepath.Join(s.dir, r.checkpoint)); err != nil {
			return fmt.Errorf("remove superseded journal checkpoint: %w", err)
		}
	}
	if err := s.hooks.syncDir(s.dir); err != nil {
		return fmt.Errorf("sync retired journal files: %w", err)
	}
	s.quota.release(r.bytes)
	return nil
}

// housekeeping returns the output's housekeeper, starting it on first use.
// Only the writer goroutine (or the goroutine that owns an output without a
// writer) calls it.
func (w *journalSegmentOutput) housekeeping() *journalSegmentHousekeeper {
	if w.housekeeper == nil {
		w.housekeeper = newJournalSegmentHousekeeper(w.store, w.checkpointReady)
	}
	return w.housekeeper
}

// prestage creates the extent after the active one ahead of the next roll.
// A journal with process recovery roots never prestages: its sync hooks skip
// while it is in process mode, so an extent staged then would lack the fences
// a later strict roll relies on. It stages at the roll, under the roll's mode.
func (w *journalSegmentOutput) prestage() {
	s := w.store
	if w.stagePending || s.processRoots != nil {
		return
	}
	w.housekeeping().stage(s.manifest.extents[len(s.manifest.extents)-1].id)
	w.stagePending = true
}

// takeStagedExtent returns the next extent: created, file-synced and with its
// directory entry durable, named by no manifest. A roll after the first finds
// it already staged; the first stages it on demand.
func (w *journalSegmentOutput) takeStagedExtent() (*os.File, uint64, error) {
	s := w.store
	if s.processRoots != nil {
		return s.stageExtent(s.manifest.extents[len(s.manifest.extents)-1].id)
	}
	w.prestage()
	w.stagePending = false
	staged := <-w.housekeeper.staged
	return staged.file, staged.id, staged.err
}

// awaitRetired waits for the deletions already handed off and reports a
// housekeeping failure.
func (w *journalSegmentOutput) awaitRetired() error {
	if w.housekeeper == nil {
		return nil
	}
	return w.housekeeper.awaitRetired()
}

func (w *journalSegmentOutput) housekeepingFailure() error {
	if w.housekeeper == nil {
		return nil
	}
	return w.housekeeper.failure()
}

// closeHousekeeper finishes the handed-off deletions and joins both
// goroutines before the owner lock can be released. An unused prestaged extent is named by
// no manifest; it is removed here, and a crash before that leaves it for the
// next open to collect.
func (w *journalSegmentOutput) closeHousekeeper() error {
	h := w.housekeeper
	if h == nil {
		return nil
	}
	h.close()
	w.housekeeper = nil
	var err error
	if w.stagePending {
		w.stagePending = false
		if staged := <-h.staged; staged.file != nil {
			// G703: the store's own extent name, from the id it staged.
			err = errors.Join(staged.file.Close(), os.Remove(w.store.path(staged.id))) //nolint:gosec // G703: see above
		}
	}
	return errors.Join(err, h.failure())
}
