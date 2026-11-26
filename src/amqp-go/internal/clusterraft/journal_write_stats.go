package clusterraft

import "sync/atomic"

// JournalWriteStats counts the physical work of a node's journal writer since
// it opened. It is a plain snapshot; add fields here and in Add to extend it.
//
// Frames, Records, Entries and Bytes cover frames the writer wrote. Syncs
// counts every physical sync (range, batch, idle and final). BusyNanos is the
// writer goroutine's time between taking work and asking for more.
// IdleWithQueueEmptyNanos is the time it waited with nothing queued.
// BusyRefusals counts proposals refused as busy before entering the log.
type JournalWriteStats struct {
	Frames, Syncs, Records, Entries, Bytes uint64
	BusyNanos, IdleWithQueueEmptyNanos     uint64
	BusyRefusals                           uint64
}

// Add sums two snapshots. A journal pair reports the sum of its streams.
func (s JournalWriteStats) Add(o JournalWriteStats) JournalWriteStats {
	return JournalWriteStats{
		Frames: s.Frames + o.Frames, Syncs: s.Syncs + o.Syncs, Records: s.Records + o.Records,
		Entries: s.Entries + o.Entries, Bytes: s.Bytes + o.Bytes,
		BusyNanos: s.BusyNanos + o.BusyNanos, IdleWithQueueEmptyNanos: s.IdleWithQueueEmptyNanos + o.IdleWithQueueEmptyNanos,
		BusyRefusals: s.BusyRefusals + o.BusyRefusals,
	}
}

// The writer goroutine is the only one that adds to every counter except
// busyRefusals, which proposers add to. Atomics let any goroutine snapshot.
type journalWriteCounters struct {
	frames, syncs, records, entries, bytes atomic.Uint64
	busyNanos, idleNanos                   atomic.Uint64
	busyRefusals                           atomic.Uint64
}

func (c *journalWriteCounters) snapshot() JournalWriteStats {
	return JournalWriteStats{
		Frames: c.frames.Load(), Syncs: c.syncs.Load(), Records: c.records.Load(), Entries: c.entries.Load(),
		Bytes: c.bytes.Load(), BusyNanos: c.busyNanos.Load(), IdleWithQueueEmptyNanos: c.idleNanos.Load(),
		BusyRefusals: c.busyRefusals.Load(),
	}
}

// WriteStats reports the writer's counters.
func (n *NodeJournal) WriteStats() JournalWriteStats { return n.store.writer.stats.snapshot() }

// NoteBusyRefusal records one proposal refused as busy.
func (n *NodeJournal) NoteBusyRefusal() { n.store.writer.stats.busyRefusals.Add(1) }

// WriteStats reports both streams' counters summed.
func (n *NodeJournalPair) WriteStats() JournalWriteStats {
	return n.streams[0].WriteStats().Add(n.streams[1].WriteStats())
}

// NoteBusyRefusal records one proposal refused as busy.
func (n *NodeJournalPair) NoteBusyRefusal() { n.streams[0].NoteBusyRefusal() }
