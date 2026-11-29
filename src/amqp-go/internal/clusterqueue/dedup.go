package clusterqueue

import (
	"fmt"
	"math"
	"math/bits"
	"slices"
)

// Publish deduplication. An enqueuer is one AMQP channel. Per shard the machine
// keeps a window of what each enqueuer stored: dedupWindow sequences. A fence
// answers which sequences of an uncertain publish were stored and stops the
// rest from ever being stored by a late copy.
const (
	dedupWindow  = 1024
	dedupWords   = dedupWindow / 64
	maxEnqueuers = 16384
	// fenceSlack lets fences create records above maxEnqueuers.
	fenceSlack = 1024
	// Expiry counts applied ExpireSessions commands, never wall-clock time, so a
	// fast or stepped clock cannot expire a record inside a late copy's window.
	// A late copy can land up to 15 s of peer auth freshness (clusterwire/auth.go)
	// + 1 s + the 7 s handler (clusterwire/server.go) + clock skew, about 38 s
	// after it was signed. Each of up to 4 voters proposes a tick every 5 s, so
	// ticks commit at up to 4 per 5 s and 38 s holds 4 * (38/5 + 1) = 32 of them.
	// The TTLs add slack for restarts on top of that.
	enqueuerTTLTicks          = 48
	enqueuerTTLTicksPressured = 36
	pressuredEnqueuers        = maxEnqueuers / 4 * 3
	// MaxFencePublishes bounds the sequences one fence covers.
	MaxFencePublishes = 64
	maxCopyKeys       = 16384

	// enqueuerRecordBytes bounds one EnqueuerRecord in the CBOR snapshot header.
	enqueuerRecordBytes = 416
)

func (t PublishTag) Tracked() bool { return t.ID != EnqueuerID{} }

// IsZero is what msgp's omitzero asks, so an untagged command carries no tag.
func (t PublishTag) IsZero() bool { return t == PublishTag{} }

// EnqueuerRecord is one enqueuer in the snapshot header.
type EnqueuerRecord struct {
	ID           EnqueuerID
	Floor, High  uint64
	Seen, Stored [dedupWords]uint64
	LastT        int64
	Touched      uint64
	Horizon      int64
}

// CopyKey remembers a cross-shard dead-letter copy by its source.
type CopyKey struct {
	Source, DeadLetter uint64
	Queue              QueueID
	Touched            uint64
}

type copyKey struct {
	source, deadLetter uint64
	queue              QueueID
}

// enqueuerState is what the machine remembers about one enqueuer. Bit i of
// Seen and Stored stands for sequence High-i, i < dedupWindow. Seen is stored
// or fenced. Floor is the first sequence the record covers. Touched is the
// DedupTick at last use. Horizon is DedupHorizon when the record was created:
// an attempt with T at or below it may have been stored before the record
// existed (untracked, or in a record that expired), so the record vouches for
// its unmarked sequences only above it.
type enqueuerState struct {
	Floor, High  uint64
	Seen, Stored [dedupWords]uint64
	LastT        int64
	Touched      uint64
	Horizon      int64
}

func newEnqueuer(seq uint64, horizon int64) enqueuerState {
	return enqueuerState{Floor: seq, High: seq - 1, Horizon: horizon}
}

type seqClass uint8

const (
	seqNew seqClass = iota
	seqOpen
	seqStored
	seqFenced
	seqStale
)

func (e *enqueuerState) classify(s, window uint64) seqClass {
	if s < e.Floor || s <= e.High && e.High-s >= window {
		return seqStale
	}
	if s > e.High {
		return seqNew
	}
	i := e.High - s
	bit := uint64(1) << (i & 63)
	switch {
	case e.Stored[i>>6]&bit != 0:
		return seqStored
	case e.Seen[i>>6]&bit != 0:
		return seqFenced
	}
	return seqOpen
}

// mark records s as seen, and as stored when stored is set. The caller has
// classified s as new or open.
func (e *enqueuerState) mark(s uint64, stored bool, window uint64) {
	e.advance(s, window)
	i := e.High - s
	bit := uint64(1) << (i & 63)
	e.Seen[i>>6] |= bit
	if stored {
		e.Stored[i>>6] |= bit
	}
}

// advance moves High up to s, if s is above it, and the bitmaps with it.
func (e *enqueuerState) advance(s, window uint64) {
	if s <= e.High {
		return
	}
	// No bit lies above the span Floor..s, so shifting only the words that
	// span can reach moves the same bits as shifting the whole window.
	words := int(min(window/64, (s-e.Floor)>>6+1))
	shiftWindow(&e.Seen, &e.Stored, s-e.High, words)
	e.High = s
}

// shiftWindow moves every bit of both bitmaps k places toward older sequences
// within the first words words, dropping what leaves them.
func shiftWindow(seen, stored *[dedupWords]uint64, k uint64, words int) {
	if k >= uint64(words)*64 {
		*seen, *stored = [dedupWords]uint64{}, [dedupWords]uint64{}
		return
	}
	skip, shift := int(k>>6), k&63
	for i := words - 1; i >= skip; i-- {
		a, b := seen[i-skip]<<shift, stored[i-skip]<<shift
		if shift != 0 && i > skip {
			a |= seen[i-skip-1] >> (64 - shift)
			b |= stored[i-skip-1] >> (64 - shift)
		}
		seen[i], stored[i] = a, b
	}
	clear(seen[:skip])
	clear(stored[:skip])
}

// publishGate applies the enqueuer rules to the records of one tagged publish.
// It is a value on the caller's stack. An untracked gate lets every record through.
type publishGate struct {
	m      *Machine
	tag    PublishTag
	e      enqueuerState
	window uint64
	// pending holds the indexes of the records stored by this command. They are
	// marked together by flush: the records are distinct sequences, so no check
	// in between can see the difference, and one shift replaces one per record.
	pending uint64
	tracked bool
	touched bool
}

// beginPublish raises DedupHorizon when the publish applies untracked (at the
// enqueuer cap), so that a later fence for it says unknown.
func (m *Machine) beginPublish(tag PublishTag) publishGate {
	g := publishGate{m: m, tag: tag}
	if !tag.Tracked() {
		return g
	}
	s := &m.state
	e, known := s.enqueuers[tag.ID]
	if !known {
		if len(s.enqueuers) >= maxEnqueuers {
			s.DedupHorizon = max(s.DedupHorizon, tag.T)
			return g
		}
		e = newEnqueuer(tag.Seq, s.DedupHorizon)
	}
	g.e, g.tracked, g.window = e, true, dedupWindow
	return g
}

// check classifies record i. Without tracking every record is new.
func (g *publishGate) check(i int) seqClass {
	if !g.tracked {
		return seqNew
	}
	return g.e.classify(g.tag.Seq+uint64(i), g.window)
}

// ordered reports whether the publish's predecessor (tag.P) allows it. The
// predecessor must be stored, or older than the window. A sequence below the
// record's floor, including every sequence on an enqueuer the shard has not
// seen, was never recorded here and does not count: its publish may have been
// lost, and storing this one first would reorder the queue. An untracked
// publish has no record to consult and is let through.
func (g *publishGate) ordered() bool {
	if !g.tracked || g.tag.P == 0 {
		return true
	}
	switch g.e.classify(g.tag.P, g.window) {
	case seqStored:
		return true
	case seqStale:
		return g.tag.P >= g.e.Floor
	}
	return false
}

func (g *publishGate) stored(i int) {
	if g.tracked {
		g.pending |= 1 << i
		g.touched = true
	}
}

// flush marks every pending record. The result is the one a mark per record,
// in order, gives, since a command spans at most 64 sequences and the window
// is at least 128.
func (g *publishGate) flush() {
	if g.pending == 0 {
		return
	}
	g.e.advance(g.tag.Seq+uint64(bits.Len64(g.pending)-1), g.window)
	for p := g.pending; p != 0; p &= p - 1 {
		i := g.e.High - (g.tag.Seq + uint64(bits.TrailingZeros64(p)))
		bit := uint64(1) << (i & 63)
		g.e.Seen[i>>6] |= bit
		g.e.Stored[i>>6] |= bit
	}
	g.pending = 0
}

// duplicate notes an accepted late copy of a stored record.
func (g *publishGate) duplicate() { g.touched = true }

// end saves the record when the command stored or accepted anything.
func (g *publishGate) end() {
	if !g.tracked || !g.touched {
		return
	}
	g.flush()
	s := &g.m.state
	g.e.LastT = max(g.e.LastT, g.tag.T)
	g.e.Touched = s.DedupTick
	if s.enqueuers == nil {
		s.enqueuers = make(map[EnqueuerID]enqueuerState)
	}
	s.enqueuers[g.tag.ID] = g.e
}

// publishTagged applies one tagged sessionless publish (kind 9).
func (m *Machine) publishTagged(q *queueState, tag PublishTag, body []byte, logical int, origin journalBodyOrigin, nowUnixNS, msgExpiresAtMS int64) QueueResponse {
	g := m.beginPublish(tag)
	if !g.ordered() {
		return failure(ErrPublishOrder)
	}
	switch g.check(0) {
	case seqStale, seqFenced:
		return failure(ErrStaleSequence)
	case seqStored:
		g.duplicate()
		g.end()
		return QueueResponse{Count: 1}
	}
	reply := m.publishAt(q, body, origin, logical, deadLetterPublishCredit{}, nowUnixNS, msgExpiresAtMS)
	if reply.storageErr == nil && reply.Code == "" {
		g.stored(0)
		g.end()
	}
	return reply
}

// fencePublishes answers which of N sequences were stored and fences the rest.
// An unmarked sequence is answered only when no record covering T can have
// been dropped: DedupHorizon proves it for an absent record, and the horizon
// the record was created at for a present one.
func (m *Machine) fencePublishes(tag PublishTag) QueueResponse {
	s := &m.state
	e, known := s.enqueuers[tag.ID]
	if !known {
		if tag.T <= s.DedupHorizon || len(s.enqueuers) >= maxEnqueuers+fenceSlack {
			return failure(ErrStaleSequence)
		}
		e = newEnqueuer(tag.Seq, s.DedupHorizon)
	}
	n := int(tag.N)
	const window = dedupWindow
	var classes [MaxFencePublishes]seqClass
	for i := range n {
		classes[i] = e.classify(tag.Seq+uint64(i), window)
		if classes[i] == seqStale || tag.T <= e.Horizon && (classes[i] == seqNew || classes[i] == seqOpen) {
			return failure(ErrStaleSequence)
		}
	}
	var stored uint64
	for i := range n {
		switch classes[i] {
		case seqStored:
			stored |= 1 << i
		case seqNew, seqOpen:
			e.mark(tag.Seq+uint64(i), false, window)
		}
	}
	e.LastT = max(e.LastT, tag.T)
	e.Touched = s.DedupTick
	if s.enqueuers == nil {
		s.enqueuers = make(map[EnqueuerID]enqueuerState)
	}
	s.enqueuers[tag.ID] = e
	return QueueResponse{Stored: stored}
}

// sweepEnqueuers counts one ExpireSessions tick and drops records unused for
// the TTL, raising DedupHorizon to what each held. Deletion and max are
// order-free, so map order cannot differ between replicas.
func (s *machineState) sweepEnqueuers() {
	s.DedupTick++
	ttl := uint64(enqueuerTTLTicks)
	if len(s.enqueuers) >= pressuredEnqueuers {
		ttl = enqueuerTTLTicksPressured
	}
	for id, e := range s.enqueuers {
		if s.DedupTick-e.Touched >= ttl {
			s.DedupHorizon = max(s.DedupHorizon, e.LastT)
			delete(s.enqueuers, id)
		}
	}
}

// validPublisherFields is the stateless gate for the tag and copy-source
// fields. It runs before every kind-specific rule, so the early-returning
// kinds cannot skip it. A tag on a batch is also checked against the record
// count by validPublishBatchCommand.
func validPublisherFields(c *QueueCommand) bool {
	d := c.CommandDedup
	if d == nil {
		return c.Kind != FencePublishes
	}
	if d.CopySource != 0 && c.Kind != PublishDeadLetter && c.Kind != PublishDeadLetterBatch {
		return false
	}
	t := d.Publisher
	if t.IsZero() {
		return c.Kind != FencePublishes
	}
	if !t.Tracked() || t.Seq == 0 || t.P >= t.Seq {
		return false
	}
	switch c.Kind {
	case PublishMessage:
		return c.Session == 0 && t.N == 0
	case PublishBatch:
		return t.N == 0
	case FencePublishes:
		return t.P == 0 && t.N >= 1 && t.N <= MaxFencePublishes && t.Seq <= math.MaxUint64-uint64(t.N-1)
	}
	return false
}

// validBatchTag checks that a tagged batch's sequences do not overflow.
func validBatchTag(t PublishTag, records int) bool {
	return t.IsZero() || t.Seq <= math.MaxUint64-uint64(records-1)
}

func validFencePublishes(c QueueCommand) bool {
	return validQueueName(c.Queue) && c.Incarnation == 0 && c.copySource() == 0 &&
		len(c.Body) == 0 && c.DeadLetterMove == 0 && c.DeadLetterUpdates == nil && onlyDeadLetterMetadata(c)
}

// dedupFor wraps tag for a command. The zero tag needs no wrapper.
func dedupFor(tag PublishTag) *CommandDedup {
	if tag.IsZero() {
		return nil
	}
	return &CommandDedup{Publisher: tag}
}

// EncodeTaggedPublishCommand is EncodePublishCommand for a channel's enqueuer.
func EncodeTaggedPublishCommand(queue string, incarnation QueueID, record PublishRecord, tag PublishTag) ([]byte, error) {
	command := QueueCommand{Kind: PublishMessage, Queue: queue, Incarnation: incarnation, Body: record.Body,
		packedVersion: record.packedVersion(), CommandDedup: dedupFor(tag),
		NowUnixNS: record.NowUnixNS, PublishTTL: publishTTLFor(record.ExpiresAtUnixMS, nil)}
	return encodeCommand(command, record.Prefix)
}

// EncodeFencePublishes builds the fence for tag.N sequences from tag.Seq on.
func EncodeFencePublishes(queue string, tag PublishTag) ([]byte, error) {
	return EncodeCommand(QueueCommand{Kind: FencePublishes, Queue: queue, CommandDedup: dedupFor(tag)})
}

var errInvalidDedupSnapshot = fmt.Errorf("%w: invalid publish dedup state", errInvalidRefSnapshot)

func compareEnqueuerIDs(a, b EnqueuerID) int {
	if a[0] != b[0] {
		if a[0] < b[0] {
			return -1
		}
		return 1
	}
	switch {
	case a[1] < b[1]:
		return -1
	case a[1] > b[1]:
		return 1
	}
	return 0
}

// sortedEnqueuers lists the records for the snapshot header, ordered by ID.
func (s *machineState) sortedEnqueuers() []EnqueuerRecord {
	if len(s.enqueuers) == 0 {
		return nil
	}
	records := make([]EnqueuerRecord, 0, len(s.enqueuers))
	for id, e := range s.enqueuers {
		records = append(records, EnqueuerRecord{ID: id, Floor: e.Floor, High: e.High, Seen: e.Seen,
			Stored: e.Stored, LastT: e.LastT, Touched: e.Touched, Horizon: e.Horizon})
	}
	slices.SortFunc(records, func(a, b EnqueuerRecord) int { return compareEnqueuerIDs(a.ID, b.ID) })
	return records
}

// windowMask is the bits of a record whose sequence is at or above its floor,
// within the window.
func windowMask(floor, high, window uint64) [dedupWords]uint64 {
	var mask [dedupWords]uint64
	if high < floor {
		return mask
	}
	n := min(high-floor+1, window)
	for i := range n >> 6 {
		mask[i] = math.MaxUint64
	}
	if n&63 != 0 {
		mask[n>>6] = 1<<(n&63) - 1
	}
	return mask
}

// validateDedup checks the dedup part of a restored state and builds the maps
// the machine reads.
func (s *machineState) validateDedup() error {
	if s.DedupHorizon < 0 {
		return errInvalidDedupSnapshot
	}
	if len(s.Enqueuers) > maxEnqueuers+fenceSlack || len(s.CopyKeys) > maxCopyKeys {
		return errInvalidDedupSnapshot
	}
	const window = dedupWindow
	var enqueuers map[EnqueuerID]enqueuerState
	if len(s.Enqueuers) != 0 {
		enqueuers = make(map[EnqueuerID]enqueuerState, len(s.Enqueuers))
	}
	for i, r := range s.Enqueuers {
		if r.ID == (EnqueuerID{}) || i > 0 && compareEnqueuerIDs(s.Enqueuers[i-1].ID, r.ID) >= 0 ||
			r.Floor == 0 || r.Floor-1 > r.High || r.Touched > s.DedupTick || r.Horizon < 0 || r.Horizon > s.DedupHorizon {
			return errInvalidDedupSnapshot
		}
		allowed := windowMask(r.Floor, r.High, window)
		for w := range r.Seen {
			if r.Seen[w]&^allowed[w] != 0 || r.Stored[w]&^r.Seen[w] != 0 {
				return errInvalidDedupSnapshot
			}
		}
		enqueuers[r.ID] = enqueuerState{Floor: r.Floor, High: r.High, Seen: r.Seen, Stored: r.Stored,
			LastT: r.LastT, Touched: r.Touched, Horizon: r.Horizon}
	}
	var index map[copyKey]struct{}
	if len(s.CopyKeys) != 0 {
		index = make(map[copyKey]struct{}, len(s.CopyKeys))
	}
	var prev uint64
	for _, k := range s.CopyKeys {
		key := copyKey{k.Source, k.DeadLetter, k.Queue}
		if _, dup := index[key]; dup || k.Source == 0 || k.DeadLetter == 0 || k.Queue == 0 ||
			k.Touched > s.DedupTick || k.Touched < prev {
			return errInvalidDedupSnapshot
		}
		index[key], prev = struct{}{}, k.Touched
	}
	s.enqueuers, s.Enqueuers = enqueuers, nil
	s.copyIndex = index
	return nil
}
