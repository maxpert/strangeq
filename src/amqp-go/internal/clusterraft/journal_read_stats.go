package clusterraft

import "sync/atomic"

// JournalReadStats counts how the raft log's entry reads were served. A hit
// came from the recent-entry cache. A miss went to disk and read MissBytes
// across all misses.
type JournalReadStats struct {
	RecentHits, RecentMisses, MissBytes uint64
}

// Add sums two snapshots. A journal pair reports the sum of its streams.
func (s JournalReadStats) Add(o JournalReadStats) JournalReadStats {
	return JournalReadStats{
		RecentHits: s.RecentHits + o.RecentHits, RecentMisses: s.RecentMisses + o.RecentMisses,
		MissBytes: s.MissBytes + o.MissBytes,
	}
}

type journalReadCounters struct{ hits, misses, missBytes atomic.Uint64 }

func (c *journalReadCounters) snapshot() JournalReadStats {
	return JournalReadStats{RecentHits: c.hits.Load(), RecentMisses: c.misses.Load(), MissBytes: c.missBytes.Load()}
}

// ReadStats reports the node's entry-read counters.
func (n *NodeJournal) ReadStats() JournalReadStats { return n.store.readStats.snapshot() }

// ReadStats reports both streams' counters summed.
func (n *NodeJournalPair) ReadStats() JournalReadStats {
	return n.streams[0].ReadStats().Add(n.streams[1].ReadStats())
}
