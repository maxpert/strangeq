package clusterqueue

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"maps"
	"math/rand/v2"
	"slices"
	"sync"
	"testing"

	"github.com/maxpert/amqp-go/internal/clusterpayload"
	"github.com/stretchr/testify/require"
)

// This is the protocol model of cross-shard lending. S is the custodian shard
// and D the shard that hosts the dead-letter queues. A random scheduler drives
// the workers of both (as the server does), the consumers at D and the
// operator. The network between them duplicates, loses and delays commands and
// replies, a worker's view of S can be stale, and a worker can crash between
// its fence commit and its sends. The invariants hold after every step:
//
//	I1  every live borrowed key resolves at S, except a late send (a key whose
//	    kind 26 record applied after a Release for it had been issued)
//	I4  every delivery equals what the copy path delivers
//	I5  borrowed bytes, the heap cap, the plan bytes and the parked lists are consistent
//
// and at quiescence:
//
//	I2  S lends nothing and D's outbox is empty
//	I3  every planned (message, destination) was delivered at least once, or
//	    dropped by a source delete before its lend, or by a purge, or its DLQ
//	    was deleted
//
// Draining then frees every span lease exactly once.

const (
	xlSrc       = "/xl-src"
	xlDLQ1      = "/xl-dlq1" // dead-letters to xlSink: second generation
	xlDLQ2      = "/xl-dlq2"
	xlSink      = "/xl-sink"
	xlCustodian = 11
	xlMaxSerial = 6
)

var xlDLQs = []string{xlDLQ1, xlDLQ2}

func xlDest(queue string) int { return slices.Index(xlDLQs, queue) + 1 }

// xlMsg is one source message. Its dead-lettered copies carry a header that
// names (serial, destination), so every delivery can be traced to its origin.
type xlMsg struct {
	rec  PublishRecord
	size uint64
}

var xlPool = sync.OnceValue(func() []xlMsg {
	text := func(n int, seed uint64) []byte { return bytes.Repeat(pattern(48, seed), n/48+1)[:n] }
	shapes := []refShape{
		{"raw-100B", clusterpayload.RawEnvelope, pattern(100, 21)},
		{"raw-300B", clusterpayload.RawEnvelope, pattern(300, 22)},
		{"raw-1KiB", clusterpayload.RawEnvelope, pattern(1<<10, 23)},
		{"raw-4KiB", clusterpayload.RawEnvelope, pattern(4<<10, 24)},
		{"raw-40KiB", clusterpayload.RawEnvelope, pattern(40<<10, 25)},
		{"small-packed-8KiB", clusterpayload.SmallPackedEnvelope, text(8<<10, 26)},
		{"packed-100KiB", clusterpayload.PackedEnvelope, text(100<<10, 27)},
		{"small-packed-3KiB", clusterpayload.SmallPackedEnvelope, text(3<<10, 28)},
	}
	pool := make([]xlMsg, len(shapes))
	for i, shape := range shapes {
		pool[i] = xlMsg{rec: shape.record(i), size: uint64(len(shape.payload))}
	}
	return pool
})

func xlHeader(m xlMsg, serial uint64, dest int) []byte {
	props := binary.BigEndian.AppendUint64(nil, serial)
	props = binary.BigEndian.AppendUint64(props, uint64(dest))
	return refHeader(m.rec.Prefix[0], "dlx", "dead", props, m.size)
}

// xlWant is the stored envelope the copy path delivers for (serial, dest).
func xlWant(m xlMsg, serial uint64, dest int) []byte {
	return concat(xlHeader(m, serial, dest), m.rec.Body)
}

func xlIdentify(body []byte) (serial uint64, dest int, ok bool) {
	if len(body) < 7 {
		return 0, 0, false
	}
	off := 7 + int(body[1]) + int(body[2]) + 14
	if len(body) < off+16 {
		return 0, 0, false
	}
	return binary.BigEndian.Uint64(body[off:]), int(binary.BigEndian.Uint64(body[off+8:])), true
}

type xlConfig struct {
	// planFencesLend sends a kind 26 record fenced by its Plan bit instead of
	// its own Lend.
	planFencesLend bool
	// noSelfRelease ignores a whole-command ErrQueueNotFound.
	noSelfRelease bool
	// authorizePlannedCopies appends an Authorize after the Plan of a planning
	// round and fences the copy by it. Otherwise the Plan bit is the fence, as
	// in the worker today (the dead-letter code in server/cluster_dead_letter.go).
	authorizePlannedCopies bool
}

type xlStats struct {
	inputs, steps, rejected, planned, lendsApplied, authorizeRefusedLent, lendRecords int
	deduped, lateTagged, orphans, copyRecords, releasesApplied, cleared, selfReleases int
	secondGen, requeued, itemsLost, itemsDuplicated, repliesLost, cycles, srcDeletes  int
	srcDeletesKeepingLent, dlqDeletes, purges, delivered, resolved, parkedSeen        int
	crashes, staleRounds, notFound, maxOutbox, closedByDelete, closedBySourceDelete   int
	outages                                                                           int
}

type xlFailure string

func (r *xlRun) failf(format string, args ...any) { panic(xlFailure(fmt.Sprintf(format, args...))) }

type xlKind int

const (
	xlLend xlKind = iota
	xlCopy
	xlRelease
)

// xlItem is a command in flight between the shards.
type xlItem struct {
	kind  xlKind
	round int
	queue string
	ids   []uint64
	keys  []borrowKey
	wire  []byte
}

// xlKey names one destination of one custodian dead letter.
type xlKey struct {
	id    uint64
	queue string
}

// xlOb is one obligation: serial must reach queue.
type xlOb struct {
	serial uint64
	queue  string
}

type xlView struct{ remaining, lent []string }

type xlHeld struct {
	attempt     AttemptID
	incarnation QueueID
}

const (
	xlDeliver = iota
	xlOutage
	xlOrphan
)

type xlRun struct {
	t     *testing.T
	cfg   xlConfig
	in    *propBytes
	stats *xlStats
	s, d  *spliceFix

	serial   uint64
	msgs     map[uint64]xlMsg
	serialOf map[uint64]uint64
	planned  map[uint64]bool

	// The workers' memory. A crash loses all of it except the view, which a
	// new leader may rebuild from state that has not caught up.
	view            map[uint64]xlView
	receipts        []xlKey
	selfRelease     []xlKey
	releasedApplied map[borrowKey]bool

	net []xlItem

	// A worker waits for the reply of a send inside its round only. Rounds
	// are numbered, and a reply that arrives after the next round began, or
	// after a crash, is ignored. The command itself still applies.
	sRounds, dRounds int

	// released holds every key that a Release was issued for. A kind 26 record
	// that creates one of them afterwards is a late send: it can only be an orphan.
	released map[borrowKey]bool
	late     map[borrowKey]bool
	open     map[xlOb]bool
	held     map[string]xlHeld
	down     bool
}

func newXLRun(t *testing.T, data []byte, cfg xlConfig, stats *xlStats) *xlRun {
	t.Helper()
	r := &xlRun{t: t, cfg: cfg, in: &propBytes{b: data}, stats: stats,
		msgs: map[uint64]xlMsg{}, serialOf: map[uint64]uint64{}, planned: map[uint64]bool{}, releasedApplied: map[borrowKey]bool{},
		released: map[borrowKey]bool{}, late: map[borrowKey]bool{}, open: map[xlOb]bool{}, held: map[string]xlHeld{}}
	r.s, r.d = newSpliceFix(t, spliceOpts{}), newSpliceFix(t, spliceOpts{})
	for _, f := range []*spliceFix{r.s, r.d} {
		f.m.state.Version = MachineVersionCrossLend
	}
	r.s.declare(xlSrc, true)
	r.d.declare(xlDLQ1, true)
	r.d.declare(xlDLQ2, false)
	r.d.declare(xlSink, false)
	return r
}

// runCrossLend plays one input and returns the first violated invariant.
func runCrossLend(t *testing.T, data []byte, cfg xlConfig, stats *xlStats) (err error) {
	t.Helper()
	r := newXLRun(t, data, cfg, stats)
	defer func() {
		if p := recover(); p != nil {
			f, ok := p.(xlFailure)
			if !ok {
				panic(p)
			}
			err = errors.New(string(f))
		}
	}()
	r.play()
	r.drain()
	r.finish()
	return nil
}

func (r *xlRun) play() {
	for r.in.i < len(r.in.b) {
		r.stats.steps++
		switch op := r.in.next() % 24; {
		case op < 3:
			r.reject()
		case op < 7:
			flags := r.in.next()
			r.sRound(flags&7 < 5, flags>>3&7 == 0, flags>>6&1 == 0)
		case op < 12:
			r.deliver(r.in.next(), r.in.next())
		case op < 14:
			r.releaseRound()
		case op < 18:
			r.consume([]string{xlDLQ1, xlDLQ2, xlSink}[r.in.next()%3], r.in.next(), false)
		case op < 20:
			r.secondGeneration()
		case op < 23:
			r.operator(r.in.next())
		default:
			r.cycle(r.in.next())
		}
		r.check()
	}
}

// reject publishes a message to the source and dead-letters it.
func (r *xlRun) reject() {
	if r.serial >= xlMaxSerial {
		return
	}
	if r.s.m.state.Queues[xlSrc] == nil {
		r.s.declare(xlSrc, true)
	}
	r.serial++
	pool := xlPool()
	m := pool[(int(r.in.next())+int(r.serial))%len(pool)]
	r.msgs[r.serial] = m
	r.s.publishTo(xlSrc, m.rec)
	r.serialOf[r.s.reject(xlSrc, 1)[0]] = r.serial
	r.stats.rejected++
}

func (r *xlRun) captureView() map[uint64]xlView {
	view := map[uint64]xlView{}
	for id, e := range r.s.m.state.DeadLetters {
		if len(e.Remaining) == 0 && len(e.Lent) != 0 {
			continue // parked: a page never carries it
		}
		view[id] = xlView{slices.Clone(e.Remaining), slices.Clone(e.Lent)}
	}
	return view
}

func (r *xlRun) choosePlan() []string {
	var live []string
	for _, q := range xlDLQs {
		if r.d.m.state.Queues[q] != nil {
			live = append(live, q)
		}
	}
	if len(live) == 0 {
		return nil
	}
	switch r.in.next() % 3 {
	case 0:
		return live[:1]
	case 1:
		return live[len(live)-1:]
	}
	return live
}

func xlAdd(list *[]xlKey, k xlKey) {
	if !slices.Contains(*list, k) {
		*list = append(*list, k)
	}
}

// xlCand is a destination that a round may send to, with the update that fences it.
type xlCand struct {
	id         uint64
	dest       string
	fence      int
	lend       bool
	lentInView bool
}

// sRound is one round of the worker on S's leader. It commits receipts and
// self-releases from the previous sends, then one fence per candidate (a Plan
// bit for a copy in a planning round, otherwise an Authorize, and for a lend
// its own Lend), and sends only what its fence applied for.
func (r *xlRun) sRound(lend, crash, refresh bool) {
	r.sRounds++
	if refresh || r.view == nil {
		r.view = r.captureView()
	} else {
		r.stats.staleRounds++
	}
	var updates []DeadLetterUpdate
	for _, k := range r.receipts {
		updates = append(updates, DeadLetterUpdate{ID: k.id, Completed: k.queue})
	}
	if !r.cfg.noSelfRelease {
		for _, k := range r.selfRelease {
			updates = append(updates, DeadLetterUpdate{ID: k.id, Release: k.queue})
		}
	}
	r.receipts, r.selfRelease = nil, nil

	var cands []xlCand
	authorizeOnLent := map[int]bool{}
	for _, id := range slices.Sorted(maps.Keys(r.view)) {
		v := r.view[id]
		if len(v.remaining) == 0 && len(v.lent) == 0 {
			plan := r.choosePlan()
			if plan == nil {
				continue
			}
			updates = append(updates, DeadLetterUpdate{ID: id, Plan: plan})
			planAt := len(updates) - 1
			for _, dest := range plan {
				switch {
				case lend && r.cfg.planFencesLend:
					cands = append(cands, xlCand{id: id, dest: dest, fence: planAt, lend: true})
				case lend:
					updates = append(updates, DeadLetterUpdate{ID: id, Lend: dest})
					cands = append(cands, xlCand{id: id, dest: dest, fence: len(updates) - 1, lend: true})
				default:
					fence := planAt
					if r.cfg.authorizePlannedCopies {
						updates = append(updates, DeadLetterUpdate{ID: id, Authorize: dest})
						fence = len(updates) - 1
					}
					cands = append(cands, xlCand{id: id, dest: dest, fence: fence})
				}
			}
			continue
		}
		for _, dest := range v.remaining {
			lentInView := slices.Contains(v.lent, dest)
			switch {
			case lentInView || lend:
				updates = append(updates, DeadLetterUpdate{ID: id, Lend: dest})
				cands = append(cands, xlCand{id: id, dest: dest, fence: len(updates) - 1, lend: true, lentInView: lentInView})
			case r.d.m.state.Queues[dest] != nil:
				updates = append(updates, DeadLetterUpdate{ID: id, Authorize: dest})
				entry := r.s.m.state.DeadLetters[id]
				authorizeOnLent[len(updates)-1] = slices.Contains(entry.Lent, dest)
				cands = append(cands, xlCand{id: id, dest: dest, fence: len(updates) - 1})
			}
		}
	}
	if len(updates) == 0 {
		return
	}
	wire, err := EncodeDeadLetterUpdates(updates)
	require.NoError(r.t, err)
	applied := mustDecode(r.t, r.s.m.Apply(wire)).DeadLetterApplied
	bit := func(i int) bool { return applied&(uint64(1)<<i) != 0 }
	for i, u := range updates {
		switch {
		case len(u.Plan) != 0 && bit(i) && !r.planned[u.ID]:
			// An identical plan replayed by a stale view also reports applied.
			r.planned[u.ID] = true
			for _, q := range u.Plan {
				r.open[xlOb{r.serialOf[u.ID], q}] = true
			}
			r.stats.planned++
		case u.Lend != "" && bit(i):
			r.stats.lendsApplied++
		case u.Authorize != "" && !bit(i) && authorizeOnLent[i]:
			r.stats.authorizeRefusedLent++
		case u.Release != "":
			r.stats.selfReleases++
		}
	}
	if crash {
		r.crash()
		return
	}

	envs, copies := map[string][][]byte{}, map[string][]DeadLetterPublishRecord{}
	lendIDs, lendKeys := map[string][]uint64{}, map[string][]borrowKey{}
	copyIDs := map[string][]uint64{}
	resend := map[string]bool{}
	for _, c := range cands {
		entry, ok := r.s.m.state.DeadLetters[c.id]
		if !bit(c.fence) || !ok {
			continue
		}
		stored, err := deliveredBytes(entry.Message)
		require.NoError(r.t, err)
		skip := storedHeaderLen(stored)
		serial := r.serialOf[c.id]
		header := xlHeader(r.msgs[serial], serial, xlDest(c.dest))
		if !c.lend {
			copies[c.dest] = append(copies[c.dest], DeadLetterPublishRecord{Record: PublishRecord{
				Prefix: header, Body: stored[skip:], Packed: stored[0] != clusterpayload.RawEnvelope}})
			copyIDs[c.dest] = append(copyIDs[c.dest], c.id)
			continue
		}
		env, err := clusterpayload.AppendBorrowedEnvelope(nil, header, clusterpayload.BorrowRef{
			Custodian: xlCustodian, DeadLetter: c.id, Skip: uint32(skip), StoredSize: uint32(len(stored)),
			StoredCRC: crc32.Checksum(stored[skip:], journalBodyChecksum), StoredKind: stored[0], Queue: c.dest,
		}, maxMessageBytes)
		require.NoError(r.t, err)
		envs[c.dest] = append(envs[c.dest], env)
		lendIDs[c.dest] = append(lendIDs[c.dest], c.id)
		lendKeys[c.dest] = append(lendKeys[c.dest], borrowKey{xlCustodian, c.id, c.dest})
		resend[c.dest] = resend[c.dest] || c.lentInView
	}
	for _, dest := range slices.Sorted(maps.Keys(envs)) {
		// A resend names no incarnation: its destination may have been replaced.
		incarnation := r.d.inc[dest]
		if resend[dest] {
			incarnation = 0
		}
		wire, err := EncodeBorrowedDeadLetters(dest, incarnation, envs[dest])
		require.NoError(r.t, err)
		r.net = append(r.net, xlItem{kind: xlLend, round: r.sRounds, queue: dest, ids: lendIDs[dest], keys: lendKeys[dest], wire: wire})
	}
	for _, dest := range slices.Sorted(maps.Keys(copies)) {
		wire, err := EncodeDeadLetterPublishBatch(dest, r.d.inc[dest], copies[dest])
		require.NoError(r.t, err)
		r.net = append(r.net, xlItem{kind: xlCopy, round: r.sRounds, queue: dest, ids: copyIDs[dest], wire: wire})
	}
}

// crash drops what a worker holds only in memory.
func (r *xlRun) crash() {
	r.receipts, r.selfRelease = nil, nil
	r.releasedApplied = map[borrowKey]bool{}
	r.sRounds++
	r.dRounds++
	r.stats.crashes++
}

func (r *xlRun) deliver(pick, flags byte) {
	if len(r.net) == 0 {
		return
	}
	i := int(pick) % len(r.net)
	item := r.net[i]
	lost, dup, replyLost := flags&7 == 1, flags&7 == 0, flags>>3&3 == 0
	if !dup {
		r.net = slices.Delete(r.net, i, i+1)
	} else {
		r.stats.itemsDuplicated++
	}
	if lost {
		r.stats.itemsLost++
		return
	}
	r.apply(item, replyLost)
}

func (r *xlRun) deliverAll() {
	items := r.net
	r.net = nil
	for _, item := range items {
		r.apply(item, false)
	}
}

func (r *xlRun) bit(reply QueueResponse, i int) bool {
	return reply.DeadLetterApplied&(uint64(1)<<i) != 0
}

func (r *xlRun) apply(item xlItem, replyLost bool) {
	current := r.sRounds
	if item.kind == xlRelease {
		current = r.dRounds
	}
	replyLost = replyLost || item.round != current
	switch item.kind {
	case xlLend:
		d := r.d.m
		known := make([]bool, len(item.keys))
		for i, key := range item.keys {
			_, live := d.state.borrows[key]
			_, waiting := d.state.releaseIndex[key]
			known[i] = live || waiting
		}
		reply := mustDecode(r.t, d.Apply(item.wire))
		for i, key := range item.keys {
			_, live := d.state.borrows[key]
			switch {
			case known[i] && r.bit(reply, i):
				r.stats.deduped++
			case !known[i] && live && r.released[key]:
				r.late[key] = true
				r.stats.lateTagged++
			}
		}
		if replyLost {
			r.stats.repliesLost++
			return
		}
		for i, id := range item.ids {
			if r.bit(reply, i) {
				xlAdd(&r.receipts, xlKey{id, item.queue})
				r.stats.lendRecords++
			}
		}
		if reply.Count == 0 && reply.Code == errorsToCode[ErrQueueNotFound] {
			r.stats.notFound++
			for i, id := range item.ids {
				r.released[item.keys[i]] = true
				xlAdd(&r.selfRelease, xlKey{id, item.queue})
			}
		}
	case xlCopy:
		reply := mustDecode(r.t, r.d.applyJournaled(item.wire))
		if replyLost {
			r.stats.repliesLost++
			return
		}
		for i, id := range item.ids {
			if r.bit(reply, i) {
				xlAdd(&r.receipts, xlKey{id, item.queue})
				r.stats.copyRecords++
			}
		}
	case xlRelease:
		reply := mustDecode(r.t, r.s.m.Apply(item.wire))
		require.NoError(r.t, reply.Err())
		if replyLost {
			r.stats.repliesLost++
			return
		}
		for i, key := range item.keys {
			if r.bit(reply, i) {
				r.releasedApplied[key] = true
				r.stats.releasesApplied++
			}
		}
	}
}

// releaseRound is one round of the release worker on D's leader. A key whose
// Release was applied only waits for its Clear.
func (r *xlRun) releaseRound() {
	r.dRounds++
	entries := outbox(r.d.m)
	r.stats.maxOutbox = max(r.stats.maxOutbox, len(entries))
	entries = entries[:min(len(entries), MaxClearBorrowReleases)]
	var clear, send []BorrowRelease
	for _, e := range entries {
		if r.releasedApplied[e.key()] {
			clear = append(clear, e)
		} else {
			send = append(send, e)
		}
	}
	if len(clear) != 0 {
		wire, err := EncodeClearBorrowReleases(clear)
		require.NoError(r.t, err)
		require.NoError(r.t, mustDecode(r.t, r.d.m.Apply(wire)).Err())
		for _, e := range clear {
			delete(r.releasedApplied, e.key())
		}
		r.stats.cleared += len(clear)
	}
	if len(send) == 0 {
		return
	}
	item := xlItem{kind: xlRelease, round: r.dRounds}
	var updates []DeadLetterUpdate
	for _, e := range send {
		updates = append(updates, DeadLetterUpdate{ID: e.DeadLetter, Release: e.Queue})
		item.keys = append(item.keys, e.key())
		r.released[e.key()] = true
	}
	var err error
	item.wire, err = EncodeDeadLetterUpdates(updates)
	require.NoError(r.t, err)
	r.net = append(r.net, item)
}

func (r *xlRun) settleKind(choice byte, drain bool) QueueCommandKind {
	switch {
	case drain || choice&7 < 4:
		return AckMessage
	case choice&7 == 4:
		return RequeueMessage
	}
	return DropMessage
}

func (r *xlRun) settle(queue string, attempt AttemptID, kind QueueCommandKind) {
	reply := mustDecode(r.t, r.d.step(queue, kind, func(c *QueueCommand) {
		c.Attempt = attempt
		if kind == DropMessage && r.d.m.state.Queues[queue].Spec.DeadLetter != nil {
			c.RejectedAt = deadLetterTestTime
		}
	}))
	require.NoError(r.t, reply.Err())
}

// consume settles the held message of queue, or claims, delivers and settles
// (or holds) the next one. It reports whether it did anything.
func (r *xlRun) consume(queue string, choice byte, drain bool) bool {
	if r.d.m.state.Queues[queue] == nil {
		delete(r.held, queue)
		return false
	}
	if h, ok := r.held[queue]; ok {
		delete(r.held, queue)
		if h.incarnation == r.d.inc[queue] {
			r.settle(queue, h.attempt, r.settleKind(choice, drain))
			return true
		}
	}
	if len(r.d.m.state.Queues[queue].Ready) == 0 {
		return false
	}
	reply := mustDecode(r.t, r.d.step(queue, ClaimMessage, nil))
	require.NoError(r.t, reply.Err())
	delivery := reply.Result.Delivery
	body, status := r.resolve(bytes.Clone(delivery.Body))
	switch status {
	case xlOutage:
		r.stats.requeued++
		r.settle(queue, delivery.Attempt, RequeueMessage)
		return true
	case xlOrphan:
		r.stats.orphans++
		r.settle(queue, delivery.Attempt, AckMessage)
		return true
	}
	r.delivered(body)
	if !drain && choice>>6 == 0 {
		r.held[queue] = xlHeld{delivery.Attempt, r.d.inc[queue]}
		return true
	}
	r.settle(queue, delivery.Attempt, r.settleKind(choice, drain))
	return true
}

// resolve is the consumer's decode step: a borrowed envelope is read from S.
func (r *xlRun) resolve(body []byte) ([]byte, int) {
	if body[0] != clusterpayload.BorrowedEnvelope {
		return body, xlDeliver
	}
	_, ref, err := clusterpayload.ParseBorrowedEnvelope(body, maxMessageBytes)
	if err != nil {
		r.failf("a stored borrowed envelope does not parse: %v", err)
	}
	if r.down {
		return nil, xlOutage
	}
	got := captureBorrowed(r.t, r.s.m, BorrowedBodyItem{DeadLetter: ref.DeadLetter, Queue: ref.Queue})
	if !got[0].Found {
		if key := borrowKeyOf(ref); !r.late[key] {
			r.failf("I1: borrowed %+v is read by a consumer and does not resolve at S, and it is not a late send", key)
		}
		return nil, xlOrphan
	}
	resolved, _, err := clusterpayload.ResolveBorrowed(body, got[0].Body, maxMessageBytes)
	if err != nil {
		r.failf("I4: resolving %+v: %v", borrowKeyOf(ref), err)
	}
	r.stats.resolved++
	return resolved, xlDeliver
}

func (r *xlRun) delivered(body []byte) {
	serial, dest, ok := xlIdentify(body)
	m, known := r.msgs[serial]
	if !ok || !known || dest < 1 || dest > len(xlDLQs) {
		r.failf("I4: a delivered body names serial %d, destination %d", serial, dest)
	}
	if !bytes.Equal(body, xlWant(m, serial, dest)) {
		r.failf("I4: delivery of message %d to %s differs from the copy path's (%d bytes against %d)",
			serial, xlDLQs[dest-1], len(body), len(xlWant(m, serial, dest)))
	}
	delete(r.open, xlOb{serial, xlDLQs[dest-1]})
	r.stats.delivered++
}

func (r *xlRun) dUpdate(update DeadLetterUpdate) {
	wire, err := EncodeDeadLetterUpdates([]DeadLetterUpdate{update})
	require.NoError(r.t, err)
	require.NoError(r.t, mustDecode(r.t, r.d.m.Apply(wire)).Err())
}

// secondGeneration is the worker on D for dead letters that D itself rejected.
// It plans the sink, resolves a borrowed body and copies it, and never lends.
func (r *xlRun) secondGeneration() {
	for _, id := range slices.Sorted(maps.Keys(r.d.m.state.DeadLetters)) {
		e := r.d.m.state.DeadLetters[id]
		if len(e.Remaining) == 0 {
			r.dUpdate(DeadLetterUpdate{ID: id, Plan: []string{xlSink}})
			continue
		}
		stored, err := deliveredBytes(e.Message)
		require.NoError(r.t, err)
		resolved, status := r.resolve(stored)
		switch status {
		case xlOutage:
			continue
		case xlOrphan:
			r.dUpdate(DeadLetterUpdate{ID: id, Completed: xlSink})
			continue
		}
		skip := storedHeaderLen(resolved)
		wire, err := EncodeDeadLetterPublishBatch(xlSink, r.d.inc[xlSink], []DeadLetterPublishRecord{{Move: id, Record: PublishRecord{
			Prefix: resolved[:skip], Body: resolved[skip:], Packed: resolved[0] != clusterpayload.RawEnvelope}}})
		require.NoError(r.t, err)
		require.NoError(r.t, mustDecode(r.t, r.d.applyJournaled(wire)).Err())
		r.stats.secondGen++
	}
}

func (r *xlRun) operator(sel byte) {
	dlq := xlDLQs[r.in.next()%2]
	switch sel % 8 {
	case 0:
		q := r.d.m.state.Queues[dlq]
		if q == nil {
			return
		}
		for _, message := range q.Ready {
			body, err := deliveredBytes(message)
			require.NoError(r.t, err)
			if serial, dest, ok := xlIdentify(body); ok && dest >= 1 && dest <= len(xlDLQs) {
				delete(r.open, xlOb{serial, xlDLQs[dest-1]})
			}
		}
		require.NoError(r.t, apply(r.t, r.d.m, QueueCommand{Kind: PurgeQueue, Queue: dlq, Incarnation: r.d.inc[dlq]}).Err())
		r.stats.purges++
	case 1:
		if r.d.m.state.Queues[dlq] == nil {
			return
		}
		for ob := range r.open {
			if ob.queue == dlq {
				delete(r.open, ob)
				r.stats.closedByDelete++
			}
		}
		delete(r.held, dlq)
		require.NoError(r.t, apply(r.t, r.d.m, QueueCommand{Kind: DeleteQueue, Queue: dlq, Incarnation: r.d.inc[dlq]}).Err())
		r.stats.dlqDeletes++
	case 2, 6:
		for _, name := range xlDLQs {
			if r.d.m.state.Queues[name] == nil {
				r.d.declare(name, name == xlDLQ1)
			}
		}
	case 3:
		if r.s.m.state.Queues[xlSrc] == nil {
			return
		}
		keeps := false
		for _, id := range slices.Sorted(maps.Keys(r.s.m.state.DeadLetters)) {
			e := r.s.m.state.DeadLetters[id]
			if e.Source != xlSrc {
				continue
			}
			keeps = keeps || len(e.Lent) != 0
			for _, q := range e.Remaining {
				if !slices.Contains(e.Lent, q) && r.open[xlOb{r.serialOf[id], q}] {
					delete(r.open, xlOb{r.serialOf[id], q})
					r.stats.closedBySourceDelete++
				}
			}
		}
		require.NoError(r.t, apply(r.t, r.s.m, QueueCommand{Kind: DeleteQueue, Queue: xlSrc, Incarnation: r.s.inc[xlSrc]}).Err())
		r.stats.srcDeletes++
		if keeps {
			r.stats.srcDeletesKeepingLent++
		}
	case 4:
		r.down = true
		r.stats.outages++
	case 5:
		r.crash()
	default:
		r.down = false
	}
}

// xlSweep lists the ids a worker would walk.
func xlSweep(m *Machine) []uint64 {
	var ids []uint64
	for _, id := range m.state.deadLetterIDs {
		if _, ok := m.state.DeadLetters[id]; ok {
			ids = append(ids, id)
		}
	}
	return ids
}

// cycle replaces S or D with a machine restored from its own snapshot.
func (r *xlRun) cycle(sel byte) {
	f := r.s
	if sel&1 == 1 {
		f = r.d
	}
	image, counters := stateImage(r.t, f.m), countersOf(f.m)
	parked, sweep, borrows := slices.Clone(f.m.state.parkedIDs), xlSweep(f.m), maps.Clone(f.m.state.borrows)
	pending := maps.Clone(f.m.state.deadLetterPending)
	borrowed, has := f.m.state.borrowedBytes, f.m.HasDeadLetters()
	restoreLike(r.t, f)
	require.Equal(r.t, image, stateImage(r.t, f.m), "a restored machine writes the same snapshot")
	require.Equal(r.t, counters, countersOf(f.m))
	require.True(r.t, slices.Equal(parked, f.m.state.parkedIDs), "%v vs %v", parked, f.m.state.parkedIDs)
	require.True(r.t, slices.Equal(sweep, xlSweep(f.m)), "%v vs %v", sweep, xlSweep(f.m))
	require.Equal(r.t, len(borrows), len(f.m.state.borrows))
	require.Equal(r.t, borrowed, f.m.state.borrowedBytes)
	require.Equal(r.t, has, f.m.HasDeadLetters())
	require.Equal(r.t, pending, f.m.state.deadLetterPending, "restore rebuilds the pending counts")
	r.stats.cycles++
}

func (r *xlRun) checkDeadLetters(name string, m *Machine) {
	s := &m.state
	var plan uint64
	var parked []uint64
	for id, e := range s.DeadLetters {
		plan += deadLetterNamesBytes(e.Remaining) + deadLetterNamesBytes(e.Lent)
		if len(e.Remaining) == 0 && len(e.Lent) != 0 {
			parked = append(parked, id)
			if slices.Contains(s.deadLetterIDs, id) {
				r.failf("I5: %s parked entry %d is still in the sweep list", name, id)
			}
		} else if !slices.Contains(s.deadLetterIDs, id) {
			r.failf("I5: %s entry %d needs work and is not in the sweep list", name, id)
		}
	}
	slices.Sort(parked)
	if plan != s.deadLetterPlanBytes {
		r.failf("I5: %s plan bytes %d, entries hold %d", name, s.deadLetterPlanBytes, plan)
	}
	if !slices.Equal(parked, s.parkedIDs) && (len(parked) != 0 || len(s.parkedIDs) != 0) {
		r.failf("I5: %s parked list %v, entries say %v", name, s.parkedIDs, parked)
	}
	if want := recountDeadLetterPending(s); !maps.Equal(want, s.deadLetterPending) {
		r.failf("I5: %s pending counts %v, entries say %v", name, s.deadLetterPending, want)
	}
	if m.HasDeadLetters() != (len(s.DeadLetters) > len(parked)) {
		r.failf("I5: %s HasDeadLetters disagrees with the entries", name)
	}
	r.stats.parkedSeen += len(parked)
}

func (r *xlRun) check() {
	s, d := r.s.m, r.d.m
	for key := range d.state.borrows {
		e, ok := s.state.DeadLetters[key.deadLetter]
		if !ok || key.custodian != xlCustodian || !slices.Contains(e.Lent, key.queue) {
			if !r.late[key] {
				r.failf("I1: live borrowed key %+v does not resolve at S (entry present %v) and is not a late send", key, ok)
			}
		}
	}
	requireBorrowState(r.t, d)
	if d.state.splicedBytes+d.state.borrowedBytes > maxSplicedBytes {
		r.failf("I5: spliced %d + borrowed %d exceed the heap cap", d.state.splicedBytes, d.state.borrowedBytes)
	}
	if len(s.state.borrows) != 0 || len(s.state.BorrowReleases) != 0 {
		r.failf("I5: the custodian holds borrower state")
	}
	r.checkDeadLetters("S", s)
	r.checkDeadLetters("D", d)
}

func (r *xlRun) fingerprint() string {
	return fmt.Sprintf("%x|%x|%d %d %d", stateImage(r.t, r.s.m), stateImage(r.t, r.d.m), len(r.net), len(r.receipts), len(r.selfRelease))
}

// drain runs the workers and consumers over a reliable network until nothing
// changes. Destinations that were deleted stay deleted, so a lend to one can
// only finish through the self-release.
func (r *xlRun) drain() {
	r.down = false
	var last string
	stable := 0
	for iter := 0; iter < 60 && stable < 2; iter++ {
		r.sRound(true, false, true)
		r.deliverAll()
		r.releaseRound()
		r.deliverAll()
		r.releaseRound()
		r.secondGeneration()
		for _, q := range []string{xlDLQ1, xlDLQ2, xlSink} {
			for n := 0; n < 100 && r.consume(q, 0, true); n++ {
			}
		}
		r.check()
		if fp := r.fingerprint(); fp == last {
			stable++
		} else {
			last, stable = fp, 0
		}
	}
	if stable < 2 {
		r.failf("no quiescence after 60 drain rounds")
	}
}

func (r *xlRun) finish() {
	s, d := r.s.m, r.d.m
	for _, id := range slices.Sorted(maps.Keys(s.state.DeadLetters)) {
		if e := s.state.DeadLetters[id]; len(e.Lent) != 0 {
			r.failf("I2: at quiescence S still lends dead letter %d to %v (remaining %v)", id, e.Lent, e.Remaining)
		}
	}
	if d.HasBorrowReleases() || len(outbox(d)) != 0 {
		r.failf("I2: at quiescence D's outbox holds %v", outbox(d))
	}
	if len(d.state.borrows) != 0 || d.state.borrowedBytes != 0 {
		r.failf("I2: at quiescence D still holds %d borrowed messages", len(d.state.borrows))
	}
	if len(d.state.DeadLetters) != 0 || d.state.messages != 0 {
		r.failf("at quiescence D holds %d messages and %d pending dead letters", d.state.messages, len(d.state.DeadLetters))
	}
	if len(r.open) != 0 {
		r.failf("I3: planned and never delivered, dropped or purged: %v", slices.SortedFunc(maps.Keys(r.open), func(a, b xlOb) int {
			return cmpOb(a, b)
		}))
	}
	for _, f := range []*spliceFix{r.s, r.d} {
		m := f.m
		for _, name := range slices.Sorted(maps.Keys(m.state.Queues)) {
			require.NoError(r.t, apply(r.t, m, QueueCommand{Kind: DeleteQueue, Queue: name, Incarnation: m.state.Queues[name].ID}).Err())
		}
		require.Zero(r.t, m.state.messages)
		require.Zero(r.t, m.state.bodies)
		require.Zero(r.t, m.state.splicedBytes)
		require.Zero(r.t, m.state.borrowedBytes)
		require.Empty(r.t, m.state.spanLeases, "every span lease is released")
		require.Empty(r.t, m.state.DeadLetters)
		require.Empty(r.t, m.state.parkedIDs)
		require.Zero(r.t, f.j.live(), "every journal retain is released exactly once")
	}
}

func cmpOb(a, b xlOb) int {
	if a.serial != b.serial {
		return int(a.serial) - int(b.serial)
	}
	return bytes.Compare([]byte(a.queue), []byte(b.queue))
}

func xlInput(rng *rand.Rand) []byte {
	data := make([]byte, 60+rng.IntN(200))
	for i := range data {
		data[i] = byte(rng.Uint32())
	}
	return data
}

func xlInputs() int {
	if testing.Short() {
		return 300
	}
	return 2500
}

func TestCrossLendProperty(t *testing.T) {
	inputs := xlInputs()
	rng := rand.New(rand.NewPCG(26, 0x1e4d))
	var stats xlStats
	var at int
	t.Cleanup(func() {
		if t.Failed() {
			t.Logf("failing input index %d", at)
		}
	})
	for i := range inputs {
		at = i
		data := xlInput(rng)
		if err := runCrossLend(t, data, xlConfig{}, &stats); err != nil {
			t.Fatalf("input %d: %v\ninput: %#v", i, err, data)
		}
		stats.inputs++
	}
	t.Logf("%+v", stats)
	require.Positive(t, stats.rejected)
	require.Positive(t, stats.planned)
	require.Positive(t, stats.lendsApplied, "the generator must lend")
	require.Positive(t, stats.authorizeRefusedLent, "a stale Authorize must meet a lent destination")
	require.Positive(t, stats.lendRecords)
	require.Positive(t, stats.deduped, "retried kind 26 records must be deduped")
	require.Positive(t, stats.lateTagged, "a late send must happen")
	require.Positive(t, stats.orphans)
	require.Positive(t, stats.copyRecords, "the copy path must run")
	require.Positive(t, stats.releasesApplied)
	require.Positive(t, stats.cleared)
	require.Positive(t, stats.selfReleases, "a whole-command ErrQueueNotFound must lead to a Release")
	require.Positive(t, stats.notFound)
	require.Positive(t, stats.secondGen)
	require.Positive(t, stats.requeued, "a custodian outage must delay a delivery")
	require.Positive(t, stats.itemsLost)
	require.Positive(t, stats.itemsDuplicated)
	require.Positive(t, stats.repliesLost)
	require.Positive(t, stats.cycles)
	require.Positive(t, stats.srcDeletes)
	require.Positive(t, stats.srcDeletesKeepingLent, "a source delete must meet a lent entry")
	require.Positive(t, stats.dlqDeletes)
	require.Positive(t, stats.purges)
	require.Positive(t, stats.delivered)
	require.Positive(t, stats.resolved)
	require.Positive(t, stats.parkedSeen, "an entry must park")
	require.Positive(t, stats.crashes)
	require.Positive(t, stats.staleRounds)
	require.Positive(t, stats.closedByDelete)
	require.Positive(t, stats.closedBySourceDelete)
	require.Positive(t, stats.maxOutbox)
}

// TestCrossLendCatchesWorkerMutations runs the model with workers that break a
// rule of the protocol. The model must notice.
func TestCrossLendCatchesWorkerMutations(t *testing.T) {
	for name, cfg := range map[string]xlConfig{
		"a Plan bit fences a lend":            {planFencesLend: true},
		"no self-release on ErrQueueNotFound": {noSelfRelease: true},
	} {
		t.Run(name, func(t *testing.T) {
			rng := rand.New(rand.NewPCG(26, 0x1e4d))
			for i := range xlInputs() {
				var stats xlStats
				if err := runCrossLend(t, xlInput(rng), cfg, &stats); err != nil {
					t.Logf("caught at input %d: %v", i, err)
					return
				}
			}
			t.Fatal("the model did not catch the injected fault")
		})
	}
}
