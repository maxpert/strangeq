package clusterqueue

import "sync/atomic"

// QueueKindSlots bounds QueueStats' per-kind arrays. A command kind indexes
// them directly, and slot 0 stays empty because no command has kind 0.
const QueueKindSlots = 34

// ReadCount is the bodies one kind of read appended to a frame and their bytes.
type ReadCount struct{ Bodies, Bytes uint64 }

// QueueStats is a snapshot of one machine's counters. They are local telemetry:
// no replicated state reads them, and a restored snapshot does not carry them.
//
// AppliedEntries and AppliedBytes count the commands that decoded, by kind, and
// the bytes of their entries. DeliveryInline, DeliveryHot and DeliveryCold split
// the bodies that claim and assignment replies appended by where they came from:
// a body held in memory by the queue, one copied from the hot payload cache, and
// one read back from the journal. DeadLetterReadBytes and BorrowedReadBytes are
// the body bytes of dead-letter pages and lent-body replies. DictBatches counts the publish batches
// that carried a header dictionary, and DictHeadedRecords the records they stored without their own
// header. BodyChecksumsReused and BodyChecksumsComputed split the bodies of at least
// minJournalBodyBytes that apply stored cold by where their CRC32C came from: the checksum the
// journal append computed over the bytes it wrote, or a fresh pass over the body.
type QueueStats struct {
	AppliedEntries, AppliedBytes               [QueueKindSlots]uint64
	DeliveryInline, DeliveryHot, DeliveryCold  ReadCount
	DeadLetterReadBytes, BorrowedReadBytes     uint64
	DictBatches, DictHeadedRecords             uint64
	BodyChecksumsReused, BodyChecksumsComputed uint64
}

// Add sums two snapshots, as a node does over its shards.
func (s QueueStats) Add(o QueueStats) QueueStats {
	for i := range s.AppliedEntries {
		s.AppliedEntries[i] += o.AppliedEntries[i]
		s.AppliedBytes[i] += o.AppliedBytes[i]
	}
	s.DeliveryInline = s.DeliveryInline.add(o.DeliveryInline)
	s.DeliveryHot = s.DeliveryHot.add(o.DeliveryHot)
	s.DeliveryCold = s.DeliveryCold.add(o.DeliveryCold)
	s.DeadLetterReadBytes += o.DeadLetterReadBytes
	s.BorrowedReadBytes += o.BorrowedReadBytes
	s.DictBatches += o.DictBatches
	s.DictHeadedRecords += o.DictHeadedRecords
	s.BodyChecksumsReused += o.BodyChecksumsReused
	s.BodyChecksumsComputed += o.BodyChecksumsComputed
	return s
}

func (c ReadCount) add(o ReadCount) ReadCount {
	return ReadCount{Bodies: c.Bodies + o.Bodies, Bytes: c.Bytes + o.Bytes}
}

type readCounter struct{ bodies, bytes atomic.Uint64 }

func (c *readCounter) add(n int) {
	c.bodies.Add(1)
	c.bytes.Add(uint64(n))
}

func (c *readCounter) load() ReadCount {
	return ReadCount{Bodies: c.bodies.Load(), Bytes: c.bytes.Load()}
}

// readStats counts the bodies one purpose appends to frames, by source. Its
// methods accept a nil receiver, so a caller that wants no counting passes nil.
type readStats struct{ inline, hot, cold readCounter }

func (s *readStats) inlineRead(n int) {
	if s != nil {
		s.inline.add(n)
	}
}

func (s *readStats) hotRead(n int) {
	if s != nil {
		s.hot.add(n)
	}
}

func (s *readStats) coldRead(n int) {
	if s != nil {
		s.cold.add(n)
	}
}

func (s *readStats) totalBytes() uint64 {
	return s.inline.bytes.Load() + s.hot.bytes.Load() + s.cold.bytes.Load()
}

// machineStats lives behind machineState.stats, so copying a Machine for a snapshot
// copies a pointer and never the counters. Apply is the only writer of the
// applied counters. Encoders run off the group lock, on other goroutines, so
// each purpose's read counters sit apart on their own cache lines.
type machineStats struct {
	appliedEntries, appliedBytes [QueueKindSlots]atomic.Uint64
	dictBatches, dictHeaded      atomic.Uint64
	checksumsReused              atomic.Uint64
	checksumsComputed            atomic.Uint64
	_                            [128]byte
	delivery                     readStats
	_                            [128]byte
	deadLetter                   readStats
	_                            [128]byte
	borrowed                     readStats
	_                            [128]byte
}

func (s *machineStats) noteApplied(kind QueueCommandKind, size int) {
	if s == nil || int(kind) >= QueueKindSlots {
		return
	}
	s.appliedEntries[kind].Add(1)
	s.appliedBytes[kind].Add(uint64(size))
}

func (s *machineStats) noteDictBatch() {
	if s != nil {
		s.dictBatches.Add(1)
	}
}

func (s *machineStats) noteDictHeaded() {
	if s != nil {
		s.dictHeaded.Add(1)
	}
}

func (s *machineStats) noteBodyChecksum(reused bool) {
	switch {
	case s == nil:
	case reused:
		s.checksumsReused.Add(1)
	default:
		s.checksumsComputed.Add(1)
	}
}

func (s *machineStats) deliveryReads() *readStats {
	if s == nil {
		return nil
	}
	return &s.delivery
}

func (s *machineStats) deadLetterReads() *readStats {
	if s == nil {
		return nil
	}
	return &s.deadLetter
}

func (s *machineStats) borrowedReads() *readStats {
	if s == nil {
		return nil
	}
	return &s.borrowed
}

func (s *machineStats) snapshot() QueueStats {
	var out QueueStats
	for i := range out.AppliedEntries {
		out.AppliedEntries[i] = s.appliedEntries[i].Load()
		out.AppliedBytes[i] = s.appliedBytes[i].Load()
	}
	out.DeliveryInline, out.DeliveryHot, out.DeliveryCold = s.delivery.inline.load(), s.delivery.hot.load(), s.delivery.cold.load()
	out.DeadLetterReadBytes, out.BorrowedReadBytes = s.deadLetter.totalBytes(), s.borrowed.totalBytes()
	out.DictBatches, out.DictHeadedRecords = s.dictBatches.Load(), s.dictHeaded.Load()
	out.BodyChecksumsReused, out.BodyChecksumsComputed = s.checksumsReused.Load(), s.checksumsComputed.Load()
	return out
}

// QueueStats reports the machine's counters. The caller serializes it with
// apply, as Group.ObserveMachine does. A machine that has applied nothing and
// was built without a constructor reports zeros.
func (m *Machine) QueueStats() QueueStats {
	if m.state.stats == nil {
		return QueueStats{}
	}
	return m.state.stats.snapshot()
}

// ensureStats allocates the counters on first apply. Constructors set them, so
// only a zero-value Machine takes this path.
func (m *Machine) ensureStats() *machineStats {
	if m.state.stats == nil {
		m.state.stats = new(machineStats)
	}
	return m.state.stats
}
