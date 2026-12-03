package clusterqueue

import (
	"io"
	"sort"

	"github.com/maxpert/amqp-go/internal/clusterproposal"
)

const (
	// tailChunkRecords is how many ready messages one tail chunk holds, and the most a refill
	// moves into the head at once.
	tailChunkRecords = 4096
	// tailRouteDepth is the head depth at which plain publishes start going to the tail.
	tailRouteDepth = 16384
	// tailHeadSearch is how many of a chunk's latest heads a headed record looks through
	// for its own before it adds it again.
	tailHeadSearch = 8
	// refillSlab is how many cold bodies a refill allocates at once. A message that stays
	// referenced (a flight) keeps its slab alive, so it bounds what one held message pins.
	refillSlab = 128
)

const (
	tailGeneral uint16 = 1 << iota
	tailHeaded
	tailHeadShift = iota
)

// readyTail holds the ready messages after the head (queueState.Ready), in ID order, as
// pointer-free records. Invariants: every tail ID is greater than every head ID (I1), and the
// head is empty only when the tail is (I3). Refill moves whole chunks, so chunks[0] starts at
// the tail's first message. A packed record owns one journal hold on its run's
// span when the run is held and, when headed, one reference on its head, exactly as the journalBody it was made from did.
type readyTail struct {
	chunks []*tailChunk
	n      int
}

// tailRecord is one ready message. A packed record's ID is its run's firstID plus its distance
// from the run's first record. A general record (flag tailGeneral) is general[off].
type tailRecord struct {
	off, size, crc uint32
	run            uint16
	flags          uint16
}

// tailRun is what consecutive packed records with consecutive IDs share.
type tailRun struct {
	key     [2]int64
	reader  io.ReaderAt
	adj     int64
	hot     *HotPayloadCache
	firstID MessageID
	// expires is the expiry base of the run's records (Unix ms, 0 for none). A record whose
	// expiry differs has it in the queue's expirations map, which overrides the base.
	expires int64
	first   uint16
	reserve uint16
	held    bool // every record of the run owns one journal hold on key
}

// tailChunk is append-only: a record, run, head or general message is never rewritten once
// added, so a capture shares the chunk and reads the prefix it saw.
type tailChunk struct {
	rec     *[tailChunkRecords]tailRecord
	n       int
	runs    []tailRun
	heads   []*journalHead
	logical []uint32
	general []messageState
}

func (t *readyTail) last() *tailChunk {
	if len(t.chunks) == 0 || t.chunks[len(t.chunks)-1].n == tailChunkRecords {
		t.chunks = append(t.chunks, &tailChunk{rec: new([tailChunkRecords]tailRecord)})
	}
	return t.chunks[len(t.chunks)-1]
}

// pushGeneral appends a message that is not a packed record.
func (t *readyTail) pushGeneral(message messageState) {
	c := t.last()
	c.rec[c.n] = tailRecord{off: uint32(len(c.general)), flags: tailGeneral}
	c.general = append(c.general, message)
	c.n++
	t.n++
}

// packable reports whether a message restore decoded can be a packed record. The decoder gives
// a cold body a span lease and never a Body, inline copy, borrow, assignment digest or hot cache,
// and a splice only with Spliced, so what is left to refuse is what a record has no room for.
// DeadLetterCopyUsed must stay in the message: validation rejects it on a ready message.
func (m messageState) packable() bool {
	return m.cold != nil && !m.Redelivered && !m.DeadLetterCopyUsed && m.Spliced == 0
}

// ownCold returns message with its cold body, if any, copied to the heap.
func (m messageState) ownCold() messageState {
	if m.cold != nil {
		cold := *m.cold
		m.cold = &cold
	}
	return m
}

// pushCold appends the message id made of cold, taking over cold's lease and head references,
// and returns its expiry base. With override the record may join a run whose base differs from
// expires, when neither is 0; the caller then keeps expires in the expirations map. A run without
// a base takes no override, so records with an expiry after one without start their own run.
func (t *readyTail) pushCold(id MessageID, cold *journalBody, reserve uint16, logical int, expires int64, override bool) int64 {
	c := t.last()
	adj := cold.offset - int64(cold.ref.Offset)
	key := [2]int64{cold.ref.SpanStart, cold.ref.SpanEnd}
	r := len(c.runs) - 1
	if r < 0 || c.n == 0 || c.rec[c.n-1].flags&tailGeneral != 0 || int(c.rec[c.n-1].run) != r ||
		!c.runs[r].holds(id, c.n, cold, key, adj, reserve) || c.runs[r].expires != expires && (!override || expires == 0 || c.runs[r].expires == 0) {
		c.runs = append(c.runs, tailRun{held: cold.held, key: key, reader: cold.source, adj: adj,
			hot: cold.hotPayloads, firstID: id, expires: expires, first: uint16(c.n), reserve: reserve})
		r++
	}
	rec := tailRecord{off: cold.ref.Offset, size: cold.ref.Size, crc: cold.checksum, run: uint16(r)}
	if cold.head != nil {
		rec.flags |= tailHeaded | c.head(cold.head)<<tailHeadShift
	}
	if logical != 0 {
		if c.logical == nil {
			c.logical = make([]uint32, tailChunkRecords)
		}
		c.logical[c.n] = uint32(logical)
	}
	c.rec[c.n] = rec
	c.n++
	t.n++
	return c.runs[r].expires
}

func (run *tailRun) holds(id MessageID, next int, cold *journalBody, key [2]int64, adj int64, reserve uint16) bool {
	return run.held == cold.held && run.key == key && run.reader == cold.source && run.adj == adj &&
		run.hot == cold.hotPayloads && run.reserve == reserve && id == run.firstID+MessageID(next-int(run.first))
}

// head returns head's index in c.heads, adding it when it is not among the latest few.
func (c *tailChunk) head(head *journalHead) uint16 {
	for i := len(c.heads) - 1; i >= max(0, len(c.heads)-tailHeadSearch); i-- {
		if c.heads[i] == head {
			return uint16(i)
		}
	}
	c.heads = append(c.heads, head)
	return uint16(len(c.heads) - 1)
}

// message is record i as a message whose cold body is scratch. The message owns no reference:
// the record keeps its own until the tail hands it over.
func (c *tailChunk) message(i int, scratch *journalBody) messageState {
	rec := c.rec[i]
	if rec.flags&tailGeneral != 0 {
		return c.general[rec.off]
	}
	run := &c.runs[rec.run]
	*scratch = journalBody{
		journalBodyOrigin: journalBodyOrigin{source: run.reader, offset: int64(rec.off) + run.adj, hotPayloads: run.hot},
		size:              int(rec.size),
		checksum:          rec.crc,
		ref:               clusterproposal.BodyRef{SpanStart: run.key[0], SpanEnd: run.key[1], Offset: rec.off, Size: rec.size, CRC: rec.crc},
		held:              run.held,
	}
	message := messageState{ID: run.firstID + MessageID(i-int(run.first)), cold: scratch, DeadLetterReserve: run.reserve}
	if rec.flags&tailHeaded != 0 {
		scratch.head = c.heads[rec.flags>>tailHeadShift]
		scratch.size += int(scratch.head.size)
		message.Head = scratch.head.size
	}
	if c.logical != nil {
		message.LogicalSize = int(c.logical[i])
	}
	return message
}

// refill appends the tail's first chunk to dst and returns it. Each moved message gets its own
// cold body, from slabs of refillSlab bodies, and takes over the record's references. A slab
// stays live while any of its bodies is referenced (by the head or a flight).
func (t *readyTail) refill(dst []messageState) []messageState {
	c := t.chunks[0]
	packed := c.n - len(c.general)
	var slab []journalBody
	for i := range c.n {
		if c.rec[i].flags&tailGeneral != 0 {
			dst = append(dst, c.general[c.rec[i].off])
			continue
		}
		if len(slab) == 0 {
			slab = make([]journalBody, min(packed, refillSlab))
			packed -= len(slab)
		}
		dst = append(dst, c.message(i, &slab[0]))
		slab = slab[1:]
	}
	t.n -= c.n
	t.chunks[0] = nil
	t.chunks = t.chunks[1:]
	if t.n == 0 {
		t.chunks = nil
	}
	return dst
}

// firstID is the ID of the tail's first message. The tail is not empty.
func (t *readyTail) firstID() MessageID { return t.chunks[0].id(0) }

// id is the ID of record i of c.
func (c *tailChunk) id(i int) MessageID {
	rec := c.rec[i]
	if rec.flags&tailGeneral != 0 {
		return c.general[rec.off].ID
	}
	run := &c.runs[rec.run]
	return run.firstID + MessageID(i-int(run.first))
}

// has reports whether a tail message has ID id.
func (t *readyTail) has(id MessageID) bool {
	if t.n == 0 {
		return false
	}
	// The last chunk whose first record is at most id.
	k := sort.Search(len(t.chunks), func(k int) bool { return t.chunks[k].id(0) > id }) - 1
	if k < 0 {
		return false
	}
	c := t.chunks[k]
	i := sort.Search(c.n, func(i int) bool { return c.id(i) >= id })
	return i < c.n && c.id(i) == id
}

// pending is how many records refill moves next.
func (t *readyTail) pending() int { return t.chunks[0].n }

// base is record i's expiry base: its run's, or 0 for a general record.
func (c *tailChunk) base(i int) int64 {
	if c.rec[i].flags&tailGeneral != 0 {
		return 0
	}
	return c.runs[c.rec[i].run].expires
}

// each calls fn with every tail message in ID order. A packed message's cold body is one scratch
// value that the next call overwrites, and it owns no reference.
func (t *readyTail) each(fn func(messageState) error) error {
	return t.eachBase(func(message messageState, _ int64) error { return fn(message) })
}

// eachBase is each that also passes every message's expiry base.
func (t *readyTail) eachBase(fn func(messageState, int64) error) error {
	var scratch journalBody
	for _, c := range t.chunks {
		for i := range c.n {
			if err := fn(c.message(i, &scratch), c.base(i)); err != nil {
				return err
			}
		}
	}
	return nil
}

// expiring reports whether a packed record has an expiry base.
func (t *readyTail) expiring() bool {
	for _, c := range t.chunks {
		for _, run := range c.runs {
			if run.expires != 0 {
				return true
			}
		}
	}
	return false
}

// filter keeps the tail messages whose discard bit is false, in order, and calls drop with each
// other one. discard has one bit per tail message.
func (t *readyTail) filter(discard []bool, drop func(messageState)) {
	var kept readyTail
	var scratch journalBody
	k := 0
	for _, c := range t.chunks {
		for i := range c.n {
			message := c.message(i, &scratch)
			switch {
			case discard[k]:
				drop(message)
			case c.rec[i].flags&tailGeneral != 0:
				kept.pushGeneral(message)
			default:
				// The base stays the record's, so an override in the map still overrides it.
				kept.pushCold(message.ID, &scratch, message.DeadLetterReserve, message.LogicalSize, c.base(i), false)
			}
			k++
		}
	}
	*t = kept
}

// capture is a copy of the tail that shares every chunk's records and reads only the prefix the
// tail holds now.
func (t *readyTail) capture() readyTail {
	captured := readyTail{n: t.n}
	if len(t.chunks) != 0 {
		captured.chunks = make([]*tailChunk, len(t.chunks))
		for i, c := range t.chunks {
			view := *c
			captured.chunks[i] = &view
		}
	}
	return captured
}
