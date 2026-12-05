package clusterraft

import (
	"io"

	"github.com/maxpert/amqp-go/internal/clusterproposal"
)

// immutableJournalCommandSource certifies allocation provenance only. It must
// never retain entry.Data: cache eviction must be able to drop the entire array
// while cold bodies and captured encoders still retain this physical reader.
//
// Audited dependencies: raft v3.7.0 appendEntry proto.Clone owns local proposal
// Data; protobuf v1.36.11 mergeBytes copies bytes. journalGroupStore.Entries
// decodes with proto.Unmarshal, whose consumeBytes also copies out of pooled
// readScratch. A follower's entries arrive through clusterwire decodeMessages,
// whose proto.Unmarshal copies out of the receive buffer the same way. Raft's
// log/Ready/storage paths retain/drop these immutable bytes and never recycle or
// mutate them. Existing recentEntries relies on this same ownership.
//
// None of this depends on the durability mode, so every mode certifies: apply
// sees only committed entries, and in barrier mode commit already waited for a
// quorum of synced journals. Delivering those bytes from memory, as a RabbitMQ
// quorum queue delivers from its Ra memtable, weakens no guarantee. A raft or
// protobuf upgrade must re-audit this ownership.
type immutableJournalCommandSource struct {
	journalCommandReader
	prefix, capacity int
}

func (s *immutableJournalCommandSource) ImmutableJournalCommandBacking() (prefix, capacity int) {
	return s.prefix, s.capacity
}

func (s *immutableJournalCommandSource) JournalSpan() (spanStart, spanEnd, base int64) {
	return forwardJournalSpan(s.journalCommandReader)
}

func (s *immutableJournalCommandSource) JournalRangeReader() io.ReaderAt {
	return forwardJournalRangeReader(s.journalCommandReader)
}

func (s *immutableJournalCommandSource) SpanHolds() clusterproposal.SpanHolds {
	return forwardSpanHolds(s.journalCommandReader)
}

func (g *Group) immutableCommandSource(source journalCommandReader, backingCapacity int) journalCommandReader {
	machine, ok := g.cfg.Machine.(interface{ AcceptsImmutableJournalCommands() bool })
	if !ok || !machine.AcceptsImmutableJournalCommands() {
		return source
	}
	return &immutableJournalCommandSource{
		journalCommandReader: source,
		prefix:               len(key{}), capacity: backingCapacity,
	}
}
