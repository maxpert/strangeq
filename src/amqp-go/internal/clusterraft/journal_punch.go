package clusterraft

import (
	"errors"
	"log/slog"
	"os"
	"slices"
	"time"
)

// The punch worker deallocates dead ranges of sealed extents off the writer
// goroutine. It only touches bytes the planner found dead and fenced in
// s.punching, and the quota is released only after the punched file is synced.
// The worker runs once used reaches limit/4, or the alarm clear line where a
// small quota puts it lower: usage between the two keeps the alarm raised.
const punchUsedDivisor = 4

var (
	punchPassInterval = 250 * time.Millisecond
	punchBusyInterval = 100 * time.Millisecond // while the quota is in its alarm band
	punchMinDeadBytes = int64(16 << 20)        // dead bytes that make a pass worth its planning
	punchSyncBytes    = int64(16 << 20)        // punched bytes of one extent that make a sync worth it
)

// wakePunch asks the worker for a pass. Wakes coalesce and never block.
func (s *journalSegmentStorage) wakePunch() {
	select {
	case s.punchWake <- struct{}{}:
	default:
	}
}

// requestFullPunch asks for a pass over every covered extent, not just the dirty ones.
func (s *journalSegmentStorage) requestFullPunch() {
	s.punchFull.Store(true)
	s.wakePunch()
}

func (s *journalSegmentStorage) startPunchWorker() {
	s.punchStop, s.punchDone = make(chan struct{}), make(chan struct{})
	go s.punchLoop()
}

// stopPunchWorker returns once the worker has exited. It must run before the
// reader's Close waits on s.reads, which a pass in flight holds.
func (s *journalSegmentStorage) stopPunchWorker() {
	s.punchStopOnce.Do(func() {
		if s.punchStop != nil {
			close(s.punchStop)
			<-s.punchDone
		}
	})
}

func (s *journalSegmentStorage) punchLoop() {
	defer close(s.punchDone)
	var last time.Time
	for {
		select {
		case <-s.punchStop:
			return
		case <-s.punchWake:
		}
		interval := punchPassInterval
		if s.quota.maintenanceDue(time.Now()) {
			interval = punchBusyInterval
		}
		if wait := interval - time.Since(last); wait > 0 {
			timer := time.NewTimer(wait)
			select {
			case <-s.punchStop:
				timer.Stop()
				return
			case <-timer.C:
			}
		}
		last = time.Now()
		s.punchPass()
	}
}

type punchWork struct {
	extent uint64
	ranges []journalPunchRange
}

type punchResult struct {
	extent    uint64
	punched   []journalReadRange
	allocated int64
	synced    bool
}

// punchPass runs one pass: plan under s.mu and fence the ranges, punch and sync
// with no lock held, then merge the result back and release the quota the
// synced extents no longer charge. Bytes punched but not yet covered by a sync
// stay charged until a later pass syncs their extent. Only the worker (or a
// test, with the worker stopped) calls it.
func (s *journalSegmentStorage) punchPass() {
	if s.punchOff.Load() {
		return
	}
	q := s.quota
	q.mu.Lock()
	used, limit, streams := q.used, q.limit, q.streams
	q.mu.Unlock()
	if _, clearLine := journalAlarmThresholds(limit, streams); used < min(limit/punchUsedDivisor, clearLine) {
		return
	}
	force := q.maintenanceDue(time.Now()) // under pressure even a small free is worth a sync
	if s.punchUnsynced == nil {
		s.punchUnsynced = make(map[uint64]int64)
	}

	s.mu.Lock()
	if s.closed || s.writerClosed || s.recoveryErr != nil || !s.pinsLoaded {
		s.mu.Unlock()
		return
	}
	plan := s.planPunchLocked(s.punchFull.Swap(false))
	var dead int64
	for _, r := range plan {
		dead += r.end - r.start
	}
	if dead < punchMinDeadBytes {
		// Too little to pay for a pass. The extents stay dirty without waking
		// the worker, so their dead bytes keep adding up until a release does.
		for _, r := range plan {
			s.redirtyExtentLocked(r.base)
		}
		plan = nil
	}
	var work []punchWork
	for _, r := range plan {
		if n := len(work); n != 0 && work[n-1].extent == r.extent {
			work[n-1].ranges = append(work[n-1].ranges, r)
		} else {
			work = append(work, punchWork{extent: r.extent, ranges: []journalPunchRange{r}})
		}
	}
	var flush []uint64
	for id, pending := range s.punchUnsynced {
		if _, live := s.extentCharges[id]; !live {
			delete(s.punchUnsynced, id) // reclaimed since
		} else if pending >= punchSyncBytes || force {
			flush = append(flush, id)
		}
	}
	slices.Sort(flush)
	for _, id := range flush {
		if !slices.ContainsFunc(work, func(w punchWork) bool { return w.extent == id }) {
			work = append(work, punchWork{extent: id})
		}
	}
	if len(work) == 0 {
		s.mu.Unlock()
		return
	}
	fenced := make(map[journalReadRange]struct{}, len(plan))
	for _, r := range plan {
		fence := journalReadRange{start: r.start, end: r.end}
		s.punching = append(s.punching, fence)
		fenced[fence] = struct{}{}
	}
	s.reads.Add(1)
	s.mu.Unlock()

	s.punch.passes.Add(1)
	results := make([]punchResult, 0, len(work))
	for _, w := range work {
		result, ok := s.punchExtent(w, force)
		results = append(results, result)
		if !ok {
			break
		}
	}

	s.mu.Lock()
	s.punching = slices.DeleteFunc(s.punching, func(r journalReadRange) bool {
		_, mine := fenced[r]
		return mine
	})
	var drop int64
	for _, result := range results {
		if len(result.punched) != 0 {
			if s.punched == nil {
				s.punched = make(map[uint64][]journalReadRange)
			}
			s.punched[result.extent] = mergeJournalReadRanges(slices.Concat(s.punched[result.extent], result.punched))
		}
		if result.synced {
			drop += s.reduceExtentChargeLocked(result.extent, result.allocated)
		}
	}
	s.mu.Unlock()
	q.release(drop)
	s.reads.Done()
}

// redirtyExtentLocked keeps an extent in the dirty set without waking the worker.
func (s *journalSegmentStorage) redirtyExtentLocked(base int64) {
	if s.dirtyExtents == nil {
		s.dirtyExtents = make(map[int64]struct{})
	}
	s.dirtyExtents[base] = struct{}{}
}

// punchExtent punches the ranges of one extent and syncs it when enough is
// pending or the quota is under pressure. It reports whether the pass may go on.
func (s *journalSegmentStorage) punchExtent(w punchWork, force bool) (punchResult, bool) {
	result := punchResult{extent: w.extent}
	file, err := os.OpenFile(s.path(w.extent), os.O_WRONLY, 0)
	if errors.Is(err, os.ErrNotExist) && len(w.ranges) == 0 {
		return result, true // reclaimed after its charge was last read
	}
	if err != nil {
		s.punchError(err)
		return result, false
	}
	defer file.Close()
	for _, r := range w.ranges {
		if err := s.hooks.punchFile(file, r.start-r.base, r.end-r.start); err != nil {
			s.punchError(err)
			return result, false
		}
		result.punched = append(result.punched, journalReadRange{start: r.start, end: r.end})
		s.punch.bytes.Add(uint64(r.end - r.start))
		s.punchUnsynced[w.extent] += r.end - r.start
	}
	if pending := s.punchUnsynced[w.extent]; pending <= 0 || (pending < punchSyncBytes && !force) {
		return result, true
	}
	if err := s.hooks.syncPunched(file); err != nil {
		s.punch.failures.Add(1)
		s.punchOff.Store(true)
		s.failStorage(err)
		return result, false
	}
	s.punch.syncs.Add(1)
	if result.allocated, err = journalAllocatedBytes(file); err != nil {
		s.punchError(err)
		return result, false
	}
	delete(s.punchUnsynced, w.extent)
	result.synced = true
	return result, true
}

// punchError turns the worker off. Only dead bytes were involved, so the
// journal keeps serving; an unsupported filesystem is not counted as a failure.
func (s *journalSegmentStorage) punchError(err error) {
	s.punchOff.Store(true)
	if !errors.Is(err, errJournalPunchUnsupported) {
		s.punch.failures.Add(1)
	}
	s.punchLogOnce.Do(func() {
		slog.Warn("journal hole punching disabled; retained bytes shrink only by whole extents", "dir", s.dir, "error", err)
	})
}

// mergeJournalReadRanges sorts the ranges and joins those that touch or overlap.
func mergeJournalReadRanges(ranges []journalReadRange) []journalReadRange {
	slices.SortFunc(ranges, func(a, b journalReadRange) int { return cmpInt64(a.start, b.start) })
	merged := ranges[:0]
	for _, r := range ranges {
		if n := len(merged); n != 0 && r.start <= merged[n-1].end {
			merged[n-1].end = max(merged[n-1].end, r.end)
			continue
		}
		merged = append(merged, r)
	}
	return merged
}
