package clusterraft

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"math"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/maxpert/amqp-go/internal/stagetrace"
)

var (
	errJournalBusy   = errors.New("raft journal admission full")
	errJournalClosed = errors.New("raft journal closed")
)

// An idle writer keeps its frame buffer for reuse only up to this size, so a
// rare 32 MiB frame does not stay resident.
const journalFrameRetainBytes = 8 << 20

// A pair shares this one-way latch. Nil always means full durability.
type journalDurability struct{ strict atomic.Bool }

func (d *journalDurability) processAllowed() bool { return d != nil && !d.strict.Load() }

type journalFile interface {
	io.WriterAt
	Sync() error
	Close() error
}

type journalLimits struct {
	pendingBytes, pendingRequests int // Includes the active batch's queued copies.
	batchBytes, batchRequests     int // Bounds the encoded bytes and record count per batch.
	maxFileBytes                  int64
}

type journalCompletion struct {
	location journalLocation
	err      error
	times    journalTimes
}

type journalRequest struct {
	record          journalRecord
	delta           *journalGroupDelta
	staging         journalScratchLoan
	syncRequired    bool
	processEligible bool
	charge          int
	result          chan journalCompletion
	times           journalTimes
}

type journalWriter struct {
	durability *journalDurability
	file       journalFile
	limits     journalLimits
	budget     *journalBudget
	staging    journalScratchPool
	done       chan struct{}
	failed     chan struct{}

	localMu          sync.Mutex
	mu               *sync.Mutex
	ready            *sync.Cond
	space            *sync.Cond
	queue            []journalRequest
	pendingBytes     int
	pendingRequests  int
	admissionWaiters int
	maintenanceReady bool
	parked           bool // the writer waits for a request or a wake; a test's quiescence signal
	syncReturned     bool // A fan-out syncer returned since the last publish.
	closing          bool
	err              error

	// Only the writer goroutine accesses these fields.
	offset       int64
	nextSequence uint64
	dirty        bool
	frameBuffer  []byte
	fanout       *journalFanout // Nil keeps one sync at a time.
	syncers      sync.WaitGroup

	stats journalWriteCounters
}

// The caller supplies the validated, durable end and next sequence of this
// active segment. The writer owns file on success. Opening and repairing the
// file belong to the store owning it.
func newJournalWriterWithBudget(file journalFile, end int64, nextSequence uint64, limits journalLimits, budget *journalBudget) (*journalWriter, error) {
	if file == nil || end < 0 || nextSequence == 0 || nextSequence == math.MaxUint64 ||
		limits.pendingBytes <= 0 || limits.pendingRequests <= 0 || limits.batchBytes <= 0 ||
		limits.batchBytes > maxJournalFrameBytes || limits.batchRequests <= 0 ||
		limits.batchRequests > maxJournalFrameRecords || limits.maxFileBytes < 0 ||
		(limits.maxFileBytes != 0 && end > limits.maxFileBytes) {
		return nil, errors.New("invalid raft journal writer configuration")
	}
	w := &journalWriter{
		file: file, limits: limits, budget: budget, done: make(chan struct{}), failed: make(chan struct{}),
		offset: end, nextSequence: nextSequence, fanout: newJournalFanout(file),
	}
	if budget == nil {
		w.mu = &w.localMu
		w.space = sync.NewCond(w.mu)
		w.staging = newJournalScratchPool(min(limits.pendingRequests, 8), journalScratchMaxBytes)
	} else {
		if limits.pendingBytes > budget.maxPendingBytes || limits.pendingRequests > budget.maxPendingRequests {
			return nil, errors.New("raft journal writer exceeds node admission budget")
		}
		if _, segmented := file.(*journalSegmentOutput); !segmented {
			if err := budget.reserveFile(end); err != nil {
				return nil, err
			}
		}
		w.mu, w.space, w.staging = &budget.mu, budget.space, budget.staging
	}
	w.ready = sync.NewCond(w.mu)
	if segmented, ok := file.(*journalSegmentOutput); ok {
		segmented.checkpointReady = func() {
			w.mu.Lock()
			w.maintenanceReady = true
			w.ready.Signal()
			w.mu.Unlock()
		}
		segmented.store.startPunchWorker()
		if roots := segmented.store.processRoots; roots != nil {
			roots.stats = &w.stats
		}
	}
	go w.run()
	return w, nil
}

// enqueueEncoded reserves before allocating a body. This is for a local
// append job that Raft has already accepted and cannot cancel or drop. Each
// group has one ordered append job, so encoding outside the lock cannot
// reorder two requests for the same group.
func (w *journalWriter) enqueueEncoded(group uint64, size int, syncRequired bool, delta *journalGroupDelta, encode func([]byte) error) (<-chan journalCompletion, error) {
	return w.enqueueEncodedMode(group, size, syncRequired, false, delta, encode)
}

func (w *journalWriter) enqueueEncodedMode(group uint64, size int, syncRequired, processEligible bool, delta *journalGroupDelta, encode func([]byte) error) (<-chan journalCompletion, error) {
	return w.enqueueRecordMode(group, size, syncRequired, processEligible, delta, func() (journalRecord, journalScratchLoan, error) {
		staging := w.staging.acquire(size)
		body := staging.buffer[:size:size]
		err := encode(body)
		return journalRecord{group: group, body: body}, staging, err
	})
}

// The same full-byte admission charge is held before preparation, through the
// OS write/index publication, and until ordinary completion/failure cleanup.
func (w *journalWriter) enqueueRecordMode(group uint64, size int, syncRequired, processEligible bool, delta *journalGroupDelta,
	construct func() (journalRecord, journalScratchLoan, error),
) (<-chan journalCompletion, error) {
	if group == 0 || size < 0 || size > maxJournalFrameBytes-journalRecordHeaderSize ||
		size > w.limits.pendingBytes-journalRecordHeaderSize {
		return nil, errJournalTooLarge
	}
	charge := journalRecordHeaderSize + size
	w.mu.Lock()
	for !w.closing && w.admissionFullLocked(charge) {
		w.admissionWaiters++
		w.space.Wait()
		w.admissionWaiters--
	}
	if w.closing {
		err := w.err
		w.mu.Unlock()
		if err != nil {
			return nil, err
		}
		return nil, errJournalClosed
	}
	w.reserveAdmissionLocked(charge)
	w.mu.Unlock()

	record, staging, err := construct()
	w.mu.Lock()
	defer w.mu.Unlock()
	if err != nil || w.closing {
		w.staging.release(staging)
		w.releaseAdmissionLocked(charge)
		w.space.Broadcast()
		if w.err != nil {
			return nil, w.err
		}
		if err != nil {
			return nil, err
		}
		return nil, errJournalClosed
	}
	result := make(chan journalCompletion, 1)
	w.queue = append(w.queue, journalRequest{
		record: record, syncRequired: syncRequired, processEligible: processEligible,
		delta: delta, staging: staging, charge: charge, result: result,
		times: journalTimes{queued: stagetrace.Clock()},
	})
	w.ready.Signal()
	return result, nil
}

// enqueue copies the body after admission. An empty body is a fence-only
// request. A request requiring durability completes only after the write and
// all preceding writes have been synced. Completion without a sync requirement
// confirms write progress and carries no standalone durability guarantee.
func (w *journalWriter) enqueue(group uint64, body []byte, syncRequired bool) (<-chan journalCompletion, error) {
	if group == 0 {
		return nil, errors.New("invalid raft journal group")
	}
	if len(body) > maxJournalFrameBytes-journalRecordHeaderSize {
		return nil, errJournalTooLarge
	}
	charge := journalRecordHeaderSize + len(body)
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.err != nil {
		return nil, w.err
	}
	if w.closing {
		return nil, errJournalClosed
	}
	if charge > w.limits.pendingBytes {
		return nil, errJournalTooLarge
	}
	if w.admissionFullLocked(charge) {
		return nil, errJournalBusy
	}
	result := make(chan journalCompletion, 1)
	w.queue = append(w.queue, journalRequest{
		record: journalRecord{group: group, body: bytes.Clone(body)}, syncRequired: syncRequired,
		charge: charge, result: result,
	})
	w.reserveAdmissionLocked(charge)
	w.ready.Signal()
	return result, nil
}

// waited reports whether the call blocked on an empty queue.
func (w *journalWriter) takeBatch() (batch []journalRequest, running, waited, maintain bool) {
	w.mu.Lock()
	defer w.mu.Unlock()
	for (len(w.queue) == 0 || w.fanout.full()) && !w.maintenanceReady && !w.closing && !w.syncReturned {
		waited = true
		w.parked = true
		w.ready.Wait()
		w.parked = false
	}
	maintain = w.maintenanceReady
	w.maintenanceReady = false
	if len(w.queue) == 0 || w.fanout.full() {
		return nil, !w.closing, waited, maintain
	}
	// A single admitted record above the ordinary batch target still fits
	// the format and is written alone. Other groups keep their FIFO order.
	count, size := 1, w.queue[0].charge
	for count < len(w.queue) && count < w.limits.batchRequests && w.queue[count].charge <= w.limits.batchBytes-size {
		size += w.queue[count].charge
		count++
	}
	batch = slices.Clone(w.queue[:count])
	left := copy(w.queue, w.queue[count:])
	clear(w.queue[left:])
	w.queue = w.queue[:left]
	return batch, true, waited, maintain
}

func (w *journalWriter) run() {
	defer func() {
		if segment, ok := w.file.(*journalSegmentOutput); ok && segment.store.processRoots != nil {
			segment.store.processRoots.schedule.stopWake()
		}
		w.frameBuffer = nil
		if w.fanout != nil {
			w.stopSyncers()
			w.fanout.closeFiles()
		}
		closeErr := w.file.Close()
		w.mu.Lock()
		w.err = errors.Join(w.err, closeErr)
		w.mu.Unlock()
		close(w.done)
	}()
	if w.fanout != nil {
		w.startSyncers()
	}
	busyUntil := time.Now()
	for {
		batch, running, waited, maintain := w.takeBatch()
		busySince := time.Now()
		if picked := stagetrace.Clock(); picked != 0 {
			for i := range batch {
				batch[i].times.picked, batch[i].times.requests = picked, int64(len(batch))
			}
		}
		if waited {
			w.stats.idleNanos.Add(uint64(busySince.Sub(busyUntil)))
		}
		if !running {
			break
		}
		if out := w.fanoutOutput(); out != nil {
			if err := w.publishFanout(); err != nil {
				w.fail(batch, err)
				return
			}
			if len(batch) != 0 {
				if err := w.writeFanout(out, batch); err != nil {
					w.fail(batch, err)
					return
				}
				// A batch that needs no sync is done at once, and no syncer
				// will wake the writer to publish it.
				if err := w.publishFanout(); err != nil {
					w.fail(nil, err)
					return
				}
			}
			if w.fanout.n != 0 && !w.fanoutMaintenanceDue(maintain) {
				busyUntil = time.Now()
				w.stats.busyNanos.Add(uint64(busyUntil.Sub(busySince))) //nolint:gosec // monotonic elapsed time is never negative
				continue
			}
			if err := w.drainFanout(); err != nil {
				w.fail(nil, err)
				return
			}
		} else if len(batch) != 0 {
			if err := w.writeBatch(batch); err != nil {
				w.fail(batch, err)
				return
			}
			w.complete(batch)
		}
		if segmented, ok := w.file.(*journalSegmentOutput); ok {
			// A strict writer leaves body records unsynced, and maintenance
			// skips a dirty journal. With no batch to sync them, do it here.
			if len(batch) == 0 && segmented.dirty && !w.durability.processAllowed() {
				if err := w.sync(); err != nil {
					w.fail(nil, err)
					return
				}
			}
			if err := segmented.maintainSealed(false, w.durability.processAllowed()); err != nil && !errors.Is(err, errJournalBusy) {
				w.fail(nil, err)
				return
			}
			if err := w.scheduleRoot(segmented); err != nil {
				w.fail(nil, err)
				return
			}
		}
		busyUntil = time.Now()
		w.stats.busyNanos.Add(uint64(busyUntil.Sub(busySince))) //nolint:gosec // monotonic elapsed time is never negative
	}
	if w.fanout != nil {
		if err := w.drainFanout(); err != nil {
			w.fail(nil, err)
			return
		}
	}
	if err := w.sync(); err != nil {
		w.fail(nil, err)
		return
	}
	if segment, ok := w.file.(*journalSegmentOutput); ok && segment.store.processRoots != nil {
		if err := segment.store.processRoots.certify(segment); err != nil {
			w.fail(nil, err)
		}
	}
}

func (w *journalWriter) writeBatch(batch []journalRequest) error {
	syncRequired, err := w.writeFrames(batch, nil)
	if err != nil {
		return err
	}
	segment, rooted := w.file.(*journalSegmentOutput)
	rooted = rooted && segment.store.processRoots != nil
	if syncRequired && !rooted {
		if err := w.sync(); err != nil {
			return err
		}
		stampSynced(batch)
	}
	return w.finishBatch(batch, syncRequired)
}

// writeFrames encodes and writes the batch's frame, without its sync.
// beforeWrite, when set, sees the frame size before the write.
//
//nolint:gocyclo // Journal writer hot path: encode, CRC reuse and write stay in one pass over the batch.
func (w *journalWriter) writeFrames(batch []journalRequest, beforeWrite func(int64) error) (bool, error) {
	records := make([]journalRecord, 0, len(batch))
	var syncRequired bool
	var entries int
	for _, request := range batch {
		if request.record.bodySize() != 0 {
			record := request.record
			if request.delta != nil {
				entries += len(request.delta.entries)
				for _, entry := range request.delta.entries {
					if entry.size >= journalFrameCRCReuseMinBytes {
						record.entryChecksums = request.delta.entries
						break
					}
				}
			}
			records = append(records, record)
		}
		// Eligibility is rechecked at execution, after any activation latch.
		syncRequired = syncRequired || request.syncRequired || (request.processEligible && !w.durability.processAllowed())
	}
	if len(records) != 0 {
		frame, locations, err := encodeJournalFrame(w.frameBuffer, w.nextSequence, records)
		if err != nil {
			return false, err
		}
		framed := stagetrace.Clock()
		if len(frame) <= min(w.limits.batchBytes+journalFrameHeaderSize+journalFrameTrailerSize, journalFrameRetainBytes) {
			w.frameBuffer = frame
		}
		if int64(len(frame)) > math.MaxInt64-w.offset ||
			(w.limits.maxFileBytes != 0 && int64(len(frame)) > w.limits.maxFileBytes-w.offset) {
			return false, fmt.Errorf("raft journal file limit at offset %d: %w", w.offset, errJournalTooLarge)
		}
		// A single writer already owns the full cap through its local offset.
		if _, segmented := w.file.(*journalSegmentOutput); w.budget != nil && !segmented {
			if err := w.budget.reserveFile(int64(len(frame))); err != nil {
				return false, err
			}
		}
		if beforeWrite != nil {
			if err := beforeWrite(int64(len(frame))); err != nil {
				return false, err
			}
		}
		// A synchronous range write cannot fence earlier dirty frames. Only
		// select it when this entire batch starts from a durable prefix.
		syncStart := time.Now()
		n, synced, err := writeJournalFrame(w.file, frame, w.offset, syncRequired && !w.dirty)
		if synced {
			w.stats.syncNanos.Add(uint64(time.Since(syncStart)))
		}
		if err != nil {
			return false, fmt.Errorf("write raft journal at offset %d: %w", w.offset, err)
		}
		if n != len(frame) {
			return false, fmt.Errorf("write raft journal at offset %d: %w", w.offset, io.ErrShortWrite)
		}
		if framed != 0 {
			written := stagetrace.Clock()
			for j := range batch {
				times := &batch[j].times
				times.framed, times.written, times.bytes = framed, written, int64(len(frame))
				if synced {
					times.synced = written
				}
			}
		}
		i := 0
		for j := range batch {
			if batch[j].record.bodySize() == 0 {
				continue
			}
			location := locations[i]
			location.offset += w.offset
			batch[j].record.location = location
			i++
		}
		w.offset += int64(len(frame))
		w.nextSequence++
		w.dirty = !synced
		w.stats.frames.Add(1)
		w.stats.records.Add(uint64(len(records)))
		w.stats.entries.Add(uint64(entries))
		w.stats.bytes.Add(uint64(len(frame)))
		if synced {
			w.stats.syncs.Add(1)
		}
	}
	return syncRequired, nil
}

// finishBatch publishes the batch's index entries and process-readable bytes
// once its frame is durable, or certifies a rooted frame.
func (w *journalWriter) finishBatch(batch []journalRequest, syncRequired bool) error {
	for _, request := range batch {
		if request.delta == nil {
			continue
		}
		for i := range request.delta.entries {
			request.delta.entries[i].offset += request.record.location.offset
		}
		if segment, ok := w.file.(*journalSegmentOutput); ok && segment.index != nil {
			if err := segment.index.append(request.record.group, *request.delta); err != nil {
				return err
			}
		}
	}
	if segment, ok := w.file.(*journalSegmentOutput); ok && segment.store.processRoots != nil && syncRequired {
		certifyStart := time.Now()
		err := segment.store.processRoots.certify(segment)
		w.stats.syncNanos.Add(uint64(time.Since(certifyStart)))
		if err != nil {
			return err
		}
		w.dirty = false
		w.stats.syncs.Add(1) // Certification syncs the closure that rooted writes skip.
	}
	// Publish process-readable bytes only after frame checking and append-index
	// publication both succeeded. Strict reads retain their sync-first boundary.
	if segment, ok := w.file.(*journalSegmentOutput); ok {
		segment.store.mu.Lock()
		segment.store.completedEnd = segment.store.end
		segment.store.mu.Unlock()
	}
	return nil
}

// stampSynced stamps the batch's sync for the stage traces of its requests.
func stampSynced(batch []journalRequest) {
	if synced := stagetrace.Clock(); synced != 0 {
		for i := range batch {
			batch[i].times.synced = synced
		}
	}
}

func (w *journalWriter) sync() error {
	if !w.dirty {
		return nil
	}
	syncStart := time.Now()
	err := w.file.Sync()
	w.stats.syncNanos.Add(uint64(time.Since(syncStart)))
	if err != nil {
		return fmt.Errorf("sync raft journal at offset %d: %w", w.offset, err)
	}
	w.stats.syncs.Add(1)
	w.dirty = false
	return nil
}

func (w *journalWriter) complete(batch []journalRequest) {
	w.mu.Lock()
	w.releaseRequestsLocked(batch)
	w.space.Broadcast()
	w.mu.Unlock()
	for _, request := range batch {
		request.result <- journalCompletion{location: request.record.location, times: request.times}
	}
}

func (w *journalWriter) fail(active []journalRequest, err error) {
	active = append(w.failFanout(), active...)
	w.mu.Lock()
	w.err, w.closing = err, true
	close(w.failed)
	queued := w.queue
	w.queue = nil
	// Encoding jobs still own their reservations and staging buffers until
	// they return. Release only this writer's active and queued copies here;
	// neither peer-writer reservations nor unfinished encoders are reusable.
	w.releaseRequestsLocked(active)
	w.releaseRequestsLocked(queued)
	w.space.Broadcast()
	w.mu.Unlock()
	for _, batch := range [][]journalRequest{active, queued} {
		for _, request := range batch {
			request.result <- journalCompletion{err: err}
		}
	}
}

func (w *journalWriter) failure() error {
	select {
	case <-w.failed:
		w.mu.Lock()
		defer w.mu.Unlock()
		return w.err
	default:
		return nil
	}
}

func (w *journalWriter) close() error {
	w.mu.Lock()
	w.closing = true
	w.ready.Signal()
	w.space.Broadcast()
	w.mu.Unlock()
	<-w.done
	return w.err // The writer publishes its final error before closing done.
}

// requireFullDurability closes the fast path before ordering a strict fence.
// Admission waits rather than allowing a full queue to bypass activation.
func (w *journalWriter) requireFullDurability() error {
	if segment, ok := w.file.(*journalSegmentOutput); ok && segment.store.processRoots != nil {
		segment.store.processRoots.process.Store(false)
	}
	if w.durability != nil {
		w.durability.strict.Store(true)
	}
	result, err := w.enqueueEncoded(1, 0, true, nil, func([]byte) error { return nil })
	if err != nil {
		return err
	}
	return (<-result).err
}
