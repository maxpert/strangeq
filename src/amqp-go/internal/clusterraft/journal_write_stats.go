package clusterraft

import (
	"sync/atomic"
	"time"
)

// JournalWriteStats counts the physical work of a node's journal writer since
// it opened. It is a plain snapshot; add fields here and in Add to extend it.
//
// Frames, Records, Entries and Bytes cover frames the writer wrote. Syncs
// counts every physical sync (range, batch, idle and final). BusyNanos is the
// writer goroutine's time between taking work and asking for more.
// IdleWithQueueEmptyNanos is the time it waited with nothing queued.
// BusyRefusals counts proposals refused as busy before entering the log.
// SyncNanos is the writer's time inside its syncs (a range write that syncs
// counts its write too). DirSyncs and DirSyncNanos count directory syncs for
// the whole process, not for one journal, so a journal pair reports them once.
// On a process-rooted journal, Certifies counts published physical roots and
// CertifyNanos the writer's time publishing them (the closure syncs it still
// does, the root file and the directory fences); SyncNanos includes it.
// PresyncNanos is the helper's time syncing a root's sealed closure before the
// writer captures it. UncertifiedBytes is the journal written past the last
// published root, a gauge: Add sums it across a pair's streams.
// ProposeSend is the leader-side wait of each proposal, from RawNode accepting
// it to the Ready that hands its entry to the followers; the node's groups
// record it here because they share this writer.
type JournalWriteStats struct {
	Frames, Syncs, Records, Entries, Bytes uint64
	BusyNanos, IdleWithQueueEmptyNanos     uint64
	BusyRefusals                           uint64
	SyncNanos, DirSyncs, DirSyncNanos      uint64
	Certifies, CertifyNanos, PresyncNanos  uint64
	UncertifiedBytes                       uint64
	ProposeSend                            LatencyHistogram
}

// Add sums two snapshots. A journal pair reports the sum of its streams.
func (s JournalWriteStats) Add(o JournalWriteStats) JournalWriteStats {
	return JournalWriteStats{
		Frames: s.Frames + o.Frames, Syncs: s.Syncs + o.Syncs, Records: s.Records + o.Records,
		Entries: s.Entries + o.Entries, Bytes: s.Bytes + o.Bytes,
		BusyNanos: s.BusyNanos + o.BusyNanos, IdleWithQueueEmptyNanos: s.IdleWithQueueEmptyNanos + o.IdleWithQueueEmptyNanos,
		BusyRefusals: s.BusyRefusals + o.BusyRefusals,
		SyncNanos:    s.SyncNanos + o.SyncNanos, DirSyncs: s.DirSyncs + o.DirSyncs, DirSyncNanos: s.DirSyncNanos + o.DirSyncNanos,
		Certifies: s.Certifies + o.Certifies, CertifyNanos: s.CertifyNanos + o.CertifyNanos, PresyncNanos: s.PresyncNanos + o.PresyncNanos,
		UncertifiedBytes: s.UncertifiedBytes + o.UncertifiedBytes,
		ProposeSend:      s.ProposeSend.Add(o.ProposeSend),
	}
}

// LatencyBounds are the inclusive upper bounds of LatencyHistogram's buckets.
// The fine steps up to 1 ms resolve the wait behind one journal sync.
var LatencyBounds = [...]time.Duration{
	25 * time.Microsecond, 50 * time.Microsecond, 100 * time.Microsecond, 200 * time.Microsecond,
	300 * time.Microsecond, 400 * time.Microsecond, 500 * time.Microsecond, 600 * time.Microsecond,
	800 * time.Microsecond, time.Millisecond, 1250 * time.Microsecond, 1500 * time.Microsecond,
	2 * time.Millisecond, 3 * time.Millisecond, 5 * time.Millisecond, 10 * time.Millisecond,
	25 * time.Millisecond, 50 * time.Millisecond, 100 * time.Millisecond,
}

// LatencyHistogram counts durations by LatencyBounds. Counts[i] holds those
// above bound i-1 and at most bound i; the last slot holds those above every
// bound. Counts are per bucket, not cumulative.
type LatencyHistogram struct {
	Counts   [len(LatencyBounds) + 1]uint64
	SumNanos uint64
}

// Add sums two histograms.
func (h LatencyHistogram) Add(o LatencyHistogram) LatencyHistogram {
	for i := range h.Counts {
		h.Counts[i] += o.Counts[i]
	}
	h.SumNanos += o.SumNanos
	return h
}

// Count is the number of durations observed.
func (h LatencyHistogram) Count() uint64 {
	var n uint64
	for _, c := range h.Counts {
		n += c
	}
	return n
}

// latencyBucket is the Counts slot that holds d.
func latencyBucket(d time.Duration) int {
	for i, bound := range LatencyBounds {
		if d <= bound {
			return i
		}
	}
	return len(LatencyBounds)
}

type latencyCounters struct {
	counts   [len(LatencyBounds) + 1]atomic.Uint64
	sumNanos atomic.Uint64
}

func (c *latencyCounters) observe(d time.Duration) {
	c.counts[latencyBucket(d)].Add(1)
	c.sumNanos.Add(uint64(max(d, 0)))
}

func (c *latencyCounters) snapshot() LatencyHistogram {
	var h LatencyHistogram
	for i := range c.counts {
		h.Counts[i] = c.counts[i].Load()
	}
	h.SumNanos = c.sumNanos.Load()
	return h
}

// The writer goroutine is the only one that adds to every counter except
// busyRefusals, which proposers add to, proposeSend, which the groups add to
// under their own locks, and presyncNanos, which the presync helper adds to. Atomics let any goroutine snapshot.
type journalWriteCounters struct {
	frames, syncs, records, entries, bytes atomic.Uint64
	busyNanos, idleNanos                   atomic.Uint64
	busyRefusals                           atomic.Uint64
	syncNanos                              atomic.Uint64
	certifies, certifyNanos, presyncNanos  atomic.Uint64
	uncertifiedBytes                       atomic.Uint64
	proposeSend                            latencyCounters
}

func (c *journalWriteCounters) snapshot() JournalWriteStats {
	return JournalWriteStats{
		Frames: c.frames.Load(), Syncs: c.syncs.Load(), Records: c.records.Load(), Entries: c.entries.Load(),
		Bytes: c.bytes.Load(), BusyNanos: c.busyNanos.Load(), IdleWithQueueEmptyNanos: c.idleNanos.Load(),
		BusyRefusals: c.busyRefusals.Load(), SyncNanos: c.syncNanos.Load(),
		DirSyncs: dirSyncCount.Load(), DirSyncNanos: dirSyncNanos.Load(),
		Certifies: c.certifies.Load(), CertifyNanos: c.certifyNanos.Load(), PresyncNanos: c.presyncNanos.Load(),
		UncertifiedBytes: c.uncertifiedBytes.Load(),
		ProposeSend:      c.proposeSend.snapshot(),
	}
}

// WriteStats reports the writer's counters.
func (n *NodeJournal) WriteStats() JournalWriteStats { return n.store.writer.stats.snapshot() }

// NoteBusyRefusal records one proposal refused as busy.
func (n *NodeJournal) NoteBusyRefusal() { n.store.writer.stats.busyRefusals.Add(1) }

// WriteStats reports both streams' counters summed.
func (n *NodeJournalPair) WriteStats() JournalWriteStats {
	second := n.streams[1].WriteStats()
	second.DirSyncs, second.DirSyncNanos = 0, 0 // process-wide counters, already in the first stream's snapshot
	return n.streams[0].WriteStats().Add(second)
}

// NoteBusyRefusal records one proposal refused as busy.
func (n *NodeJournalPair) NoteBusyRefusal() { n.streams[0].NoteBusyRefusal() }
