package clusterqueue

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"io"
	"maps"
	"math/rand/v2"
	"slices"
	"testing"

	"github.com/maxpert/amqp-go/internal/clusterpayload"
	"github.com/stretchr/testify/require"
)

// wideStats counts what a set of runs exercised, so a generator that stops
// reaching a command path fails the test instead of passing vacuously.
type wideStats struct {
	cycles, restoredFresh                      int
	batchPublishes, claimBatches               int
	settleBatches, planned, completed          int
	moves, moveAccepted, deadLetterEntries     int
	purges, expiries, sourcedPublishes, packed int
	deletes, deletesWithPending                int

	refMoves, refAccepted               int
	secondGeneration, cyclesWithSpliced int

	updateBatches, lends, releases, planReplays, planReplaysRefused int
	borrowPublishes, borrowAccepted, borrowDeduped, clears, cleared int
	cyclesWithParked, cyclesWithOutbox                              int
	cyclesWithBorrows, cyclesWithBorrowedPending                    int

	taggedStored, taggedDeduped, taggedStale                      int
	fences, fencesStored, fencesUnknown                           int
	sweepBursts, enqueuersDropped, horizonRaised, copyKeysExpired int
	copies, copiesStored, copiesDeduped                           int
	cyclesWithEnqueuers, cyclesWithCopyKeys, cyclesWithHorizon    int
	cyclesWithZeroByteOutbox                                      int

	orderStored, orderRefused                            int
	ringReplays, ringStale, ringConflict, cyclesWithRing int
}

// wideTagger is one publisher channel: an enqueuer
// with a sequence counter and a gateway clock that only moves forward.
type wideTagger struct {
	id        EnqueuerID
	next      uint64
	t         int64
	lastSeq   uint64
	lastCount int
	lastT     int64
}

// wideRun applies one command stream to two replicas. The cycled replica is
// captured and restored many times in the middle of the stream. Either replica
// may keep the hot payload cache, so a plain reference can face a hot replica.
type wideRun struct {
	t         *testing.T
	rng       *rand.Rand
	journal   fakeJournal
	ref       *Machine
	cycled    *Machine
	hotCycled bool
	chasing   bool
	stats     *wideStats
	taggers   []wideTagger
	sent      [][]byte
	issued    map[wideIssued]QueueCommand
}

// wideIssued names a session command by queue, session and sequence.
type wideIssued struct {
	queue string
	id    SessionID
	seq   uint64
}

func newWideMachine(hot bool) *Machine {
	m := Machine{}
	if hot {
		m = NewHotPayloadMachine(newHotPayloadCache())
	}
	return &m
}

func isPublishKind(k QueueCommandKind) bool {
	return k == PublishMessage || k == PublishBatch || k == PublishDeadLetter
}

func (r *wideRun) cmd(what string, step int, c QueueCommand) QueueResponse {
	r.t.Helper()
	wire, err := EncodeCommand(c)
	require.NoError(r.t, err, what)
	return r.send(what, step, wire, isPublishKind(c.Kind))
}

// send applies wire to both replicas through the same journal source and
// requires byte-identical replies.
func (r *wideRun) send(what string, step int, wire []byte, journaled bool) QueueResponse {
	r.t.Helper()
	var source io.ReaderAt
	if journaled && r.rng.IntN(5) != 0 {
		source = r.journal.source(wire)
		r.stats.sourcedPublishes++
	}
	want, err := r.ref.ApplyJournaled(wire, true, source)
	require.NoError(r.t, err, what)
	got, err := r.cycled.ApplyJournaled(wire, true, source)
	require.NoError(r.t, err, what)
	require.Equal(r.t, want, got, "%s reply differs at step %d", what, step)
	return mustDecode(r.t, want)
}

func (r *wideRun) body() []byte {
	size := []int{1 + r.rng.IntN(100), 1 << 10, 33<<10 + r.rng.IntN(16<<10)}[r.rng.IntN(3)]
	// One draw seeds the bytes: a draw per byte was most of a run under -race.
	var seed [32]byte
	binary.LittleEndian.PutUint64(seed[:], r.rng.Uint64())
	body := make([]byte, size)
	_, _ = rand.NewChaCha8(seed).Read(body)
	return body
}

// packedRecord is a compressed envelope whose logical size exceeds its wire size.
func (r *wideRun) packedRecord() PublishRecord {
	body := bytes.Repeat([]byte("ABCD"), 8<<10+r.rng.IntN(8<<10))
	header := make([]byte, 21)
	header[0] = clusterpayload.PackedEnvelope
	binary.BigEndian.PutUint32(header[3:7], 14)
	binary.BigEndian.PutUint64(header[11:19], uint64(len(body)))
	packed := clusterpayload.Pack(body)
	require.NotEmpty(r.t, packed)
	return PublishRecord{Prefix: header, Body: packed, Packed: true}
}

type wideQueueCounters struct {
	unacked, consumers uint64
	pushEligible       []SessionID
}

// wideCounters holds every replicated counter. deadLetterIDs is left out on
// purpose: the live replica keeps stale IDs until compaction while a restored
// one is dense, and nothing replicated reads it. coldBytes and inlineBytes are
// local caches.
type wideCounters struct {
	messages, bodies, sessions               uint64
	copyBytes, copySlots, savings, planBytes uint64
	unrefBytes, splicedBytes                 uint64
	borrowedBytes                            uint64
	parked, outbox, borrows                  int
	deadLetterPending                        map[string]uint64
	enqueuers, copyKeys                      int
	horizon                                  int64
	tick                                     uint64
	queues                                   map[string]wideQueueCounters
}

func wideCountersOf(m *Machine) wideCounters {
	s := &m.state
	c := wideCounters{messages: s.messages, bodies: s.bodies, sessions: s.sessions, copyBytes: s.deadLetterCopyBytes,
		copySlots: s.deadLetterCopySlots, savings: s.packingSavings, planBytes: s.deadLetterPlanBytes,
		splicedBytes: s.splicedBytes, borrowedBytes: s.borrowedBytes, parked: len(s.parkedIDs), deadLetterPending: maps.Clone(s.deadLetterPending),
		outbox: len(liveBorrowReleases(s.BorrowReleases)), borrows: len(s.borrows), enqueuers: len(s.enqueuers),
		copyKeys: len(s.CopyKeys), horizon: s.DedupHorizon, tick: s.DedupTick, unrefBytes: s.unrefBytes,
		queues: map[string]wideQueueCounters{}}
	for name, q := range s.Queues {
		qc := wideQueueCounters{unacked: q.unacked, consumers: q.consumers}
		if len(q.pushEligible) != 0 {
			qc.pushEligible = slices.Clone(q.pushEligible)
		}
		c.queues[name] = qc
	}
	return c
}

func (r *wideRun) cycle(step int) {
	r.t.Helper()
	state, refs, err := r.cycled.CaptureRefSnapshotWithPrefix()()
	require.NoError(r.t, err)
	if r.cycled.state.splicedBytes != 0 {
		r.stats.cyclesWithSpliced++
	}
	r.countBorrowState()
	target := r.cycled
	if r.rng.IntN(3) == 0 {
		target = newWideMachine(r.hotCycled)
		r.stats.restoredFresh++
	}
	require.NoError(r.t, target.RestoreRefs(state, refs, r.journal.spanHolds()), "cycle at step %d", step)
	if target != r.cycled {
		r.cycled.ReleaseJournalSources()
	}
	r.cycled = target
	r.stats.cycles++
	r.compare(step)
}

func (r *wideRun) compare(step int) {
	r.t.Helper()
	list := r.cmd("list", step, QueueCommand{Kind: ListQueues})
	for _, info := range list.Queues {
		r.cmd("describe "+info.Name, step, QueueCommand{Kind: DescribeQueue, Queue: info.Name})
	}
	require.Equal(r.t, wideCountersOf(r.ref), wideCountersOf(r.cycled), "counters differ at step %d", step)
	require.True(r.t, maps.Equal(r.ref.state.gateways, r.cycled.state.gateways), "gateway index differs at step %d", step)
	requireBorrowState(r.t, r.ref)
	requireBorrowState(r.t, r.cycled)
	want, wantRefs, err := r.ref.CaptureRefSnapshotWithPrefix()()
	require.NoError(r.t, err)
	got, gotRefs, err := r.cycled.CaptureRefSnapshotWithPrefix()()
	require.NoError(r.t, err)
	require.Equal(r.t, want, got, "ref state bytes differ at step %d", step)
	require.Equal(r.t, wantRefs, gotRefs, "refs differ at step %d", step)
}

// sessionCmd sends a session command and remembers it, so that a later step
// can repeat it.
func (r *wideRun) sessionCmd(what string, i int, c QueueCommand) QueueResponse {
	r.t.Helper()
	reply := r.cmd(what, i, c)
	r.issued[wideIssued{c.Queue, c.Session, c.Sequence}] = c
	return reply
}

// replaySession repeats a session command of one of the last 8 sequences, or
// sends a different command under that sequence. A session answers the first
// from its ring and refuses the second.
func (r *wideRun) replaySession(i int, name string, id SessionID, sess *sessionState, template QueueCommand) {
	back := uint64(1 + r.rng.IntN(8))
	if sess.Sequence <= back {
		return
	}
	seq := sess.Sequence - back
	c, known := r.issued[wideIssued{name, id, seq}]
	if !known || r.rng.IntN(5) == 0 {
		c = template
		c.Kind, c.Sequence = ClaimMessage, seq
	}
	reply := r.cmd("session replay", i, c)
	switch reply.Code {
	case "":
		r.stats.ringReplays++
	case errorsToCode[ErrStaleSequence]:
		r.stats.ringStale++
	case errorsToCode[ErrSequenceConflict]:
		r.stats.ringConflict++
	}
}

func (r *wideRun) step(i int, names []string) {
	name := names[r.rng.IntN(len(names))]
	q := r.ref.state.Queues[name]
	if q != nil && r.rng.IntN(5) == 0 {
		r.dedupStep(i, name, q)
		return
	}
	if q == nil {
		spec := QueueSpec{Durable: name != "scratch" || r.rng.IntN(2) == 0}
		if name == "dl" {
			spec.DeadLetter = &DeadLetterPolicy{Exchange: "dlx", RoutingKey: "dead", HasRoutingKey: true}
		}
		r.cmd("declare", i, QueueCommand{Kind: DeclareQueue, Queue: name, QueueSpec: spec})
		return
	}
	sessions := slices.Sorted(func(yield func(SessionID) bool) {
		for id := range q.Sessions {
			if !yield(id) {
				return
			}
		}
	})
	if (len(sessions) == 0 || r.rng.IntN(12) == 0) && len(sessions) < 4 {
		r.cmd("open", i, QueueCommand{Kind: OpenQueueSession, Queue: name, Incarnation: q.ID, Session: q.LastSession + 1,
			Owner: fmt.Sprintf("c%d", q.LastSession+1), Prefetch: uint32(1 + r.rng.IntN(6)), Consumer: true,
			AutoAssign: r.rng.IntN(3) == 0, Deadline: 100 + int64(r.rng.IntN(50)),
			Body: openBody(detGateways[r.rng.IntN(len(detGateways))])})
		return
	}
	id := sessions[r.rng.IntN(len(sessions))]
	sess := q.Sessions[id]
	next := QueueCommand{Queue: name, Incarnation: q.ID, Session: id, Owner: sess.Owner, Sequence: sess.Sequence + 1}
	if r.rng.IntN(10) == 0 {
		r.replaySession(i, name, id, sess, next)
		return
	}
	attempts := slices.Sorted(func(yield func(AttemptID) bool) {
		for attempt := range sess.Flights {
			if !yield(attempt) {
				return
			}
		}
	})
	switch op := r.rng.IntN(36); {
	case op < 6 && r.rng.IntN(4) == 0:
		wire, err := EncodePublishCommand(name, q.ID, r.packedRecord())
		require.NoError(r.t, err)
		r.send("packed publish", i, wire, true)
		r.stats.packed++
	case op < 6:
		r.cmd("publish", i, QueueCommand{Kind: PublishMessage, Queue: name, Body: r.body()})
	case op < 9:
		bodies := make([][]byte, 2+r.rng.IntN(3))
		for j := range bodies {
			bodies[j] = r.body()
		}
		wire, err := EncodePublishBatch(name, q.ID, bodies)
		require.NoError(r.t, err)
		r.send("publish batch", i, wire, true)
		r.stats.batchPublishes++
	case op < 12:
		next.Kind = ClaimMessage
		r.sessionCmd("claim", i, next)
	case op < 15:
		next.Kind, next.ClaimLimit, next.ClaimBytes = ClaimBatch, uint32(1+r.rng.IntN(5)), 1<<20
		r.sessionCmd("claim batch", i, next)
		r.stats.claimBatches++
	case op < 18 && len(attempts) > 0:
		next.Kind = []QueueCommandKind{AckMessage, RequeueMessage, DropMessage}[r.rng.IntN(3)]
		next.Attempt = attempts[r.rng.IntN(len(attempts))]
		if next.Kind == DropMessage {
			next.RejectedAt = 50
		}
		r.sessionCmd("settle", i, next)
	case op < 22 && len(attempts) > 1:
		next.Kind = SettleBatch
		next.Settlement = []QueueCommandKind{AckMessage, RequeueMessage, DropMessage}[r.rng.IntN(3)]
		if next.Settlement == DropMessage {
			next.RejectedAt = 50
		}
		next.Attempts = slices.Clone(attempts[:2+r.rng.IntN(len(attempts)-1)])
		r.sessionCmd("settle batch", i, next)
		r.stats.settleBatches++
	case op == 22:
		next.Kind = ReleaseQueueSession
		if len(attempts) > 0 {
			next.Attempt = attempts[r.rng.IntN(len(attempts))]
		}
		r.cmd("release", i, next)
	case op == 23 && r.rng.IntN(2) == 0:
		r.cmd("expire", i, QueueCommand{Kind: ExpireSessions, Deadline: 100 + int64(r.rng.IntN(60))})
		r.stats.expiries++
	case op == 23:
		r.cmd("gateway down", i, QueueCommand{Kind: GatewayDown, NowUnixNS: 100 + int64(r.rng.IntN(60)),
			Body: GatewayBody(detGateways[1+r.rng.IntN(len(detGateways)-1)])})
	case op == 24 && r.rng.IntN(3) == 0:
		r.cmd("purge", i, QueueCommand{Kind: PurgeQueue, Queue: name, Incarnation: q.ID})
		r.stats.purges++
	case op >= 34:
		pending := 0
		for _, entry := range r.ref.state.DeadLetters {
			if entry.Source == name {
				pending++
			}
		}
		r.cmd("delete", i, QueueCommand{Kind: DeleteQueue, Queue: name, Incarnation: q.ID})
		r.stats.deletes++
		if pending != 0 {
			r.stats.deletesWithPending++
		}
	case op >= 25 && op < 31:
		r.deadLetter(i)
	case op == 31:
		r.crossLendUpdates(i, nil)
	case op == 32:
		r.borrowPublish(i, name)
	case op == 33:
		r.clearReleases(i)
	default:
		r.cmd("describe", i, QueueCommand{Kind: DescribeQueue, Queue: name})
	}
}

// dedupStep sends dedup traffic: tagged publishes and late copies of them,
// fences, bursts of ExpireSessions with deadlines that jump either way, and
// keyed dead-letter copies.
func (r *wideRun) dedupStep(i int, name string, q *queueState) {
	tg := &r.taggers[r.rng.IntN(len(r.taggers))]
	small := func() PublishRecord {
		body := make([]byte, 1+r.rng.IntN(60))
		for k := range body {
			body[k] = byte(r.rng.Uint32())
		}
		return PublishRecord{Body: body}
	}
	switch op := r.rng.IntN(11); {
	case op < 4:
		n := 1
		if r.rng.IntN(2) == 0 {
			n = 2 + r.rng.IntN(4)
		}
		tg.t += int64(r.rng.IntN(40))
		if r.rng.IntN(20) == 0 {
			tg.t += 5000
		}
		tag := PublishTag{ID: tg.id, Seq: tg.next + 1, T: tg.t}
		if tg.lastCount != 0 && r.rng.IntN(2) == 0 {
			tag.P = tg.lastSeq + uint64(tg.lastCount) - 1
		}
		tg.next += uint64(n)
		tg.lastSeq, tg.lastCount, tg.lastT = tag.Seq, n, tag.T
		var wire []byte
		var err error
		if n == 1 {
			wire, err = EncodeTaggedPublishCommand(name, q.ID, small(), tag)
		} else {
			records := make([]PublishRecord, n)
			for j := range records {
				records[j] = small()
			}
			wire, err = EncodeTaggedPublishBatchRecords(name, q.ID, records, tag)
		}
		require.NoError(r.t, err)
		reply := r.send("tagged publish", i, wire, true)
		switch {
		case reply.Code == errorsToCode[ErrPublishOrder]:
			r.stats.orderRefused++
		case reply.Code == "":
			r.stats.taggedStored++
			if tag.P != 0 {
				r.stats.orderStored++
			}
		}
		r.sent = append(r.sent, wire)
		if len(r.sent) > 8 {
			r.sent = r.sent[1:]
		}
	case op == 4 && len(r.sent) != 0:
		reply := r.send("tagged replay", i, r.sent[r.rng.IntN(len(r.sent))], true)
		switch {
		case reply.Code == errorsToCode[ErrStaleSequence]:
			r.stats.taggedStale++
		case reply.Code == "" && reply.Count > 0:
			r.stats.taggedDeduped++
		}
	case op == 5 || op == 6:
		tag := PublishTag{ID: tg.id, Seq: tg.lastSeq, T: tg.lastT, N: uint8(tg.lastCount)}
		if tg.lastCount == 0 || r.rng.IntN(4) == 0 {
			tag = PublishTag{ID: tg.id, Seq: tg.next + 1 + uint64(r.rng.IntN(8)), T: tg.t + 1, N: uint8(1 + r.rng.IntN(4))}
		}
		wire, err := EncodeFencePublishes(name, tag)
		require.NoError(r.t, err)
		reply := r.send("fence", i, wire, false)
		switch {
		case reply.Code == "":
			r.stats.fences++
			if reply.Stored != 0 {
				r.stats.fencesStored++
			}
		case reply.Code == errorsToCode[ErrStaleSequence]:
			r.stats.fencesUnknown++
		}
	case op == 7 || op == 8:
		bursts := 1
		switch roll := r.rng.IntN(16); {
		case roll < 4:
			bursts = 2 + r.rng.IntN(30)
		case roll == 4:
			bursts = 120 + r.rng.IntN(20)
		}
		s := &r.ref.state
		enqueuers, keys, horizon := len(s.enqueuers), len(s.CopyKeys), s.DedupHorizon
		for range bursts {
			r.cmd("expire", i, QueueCommand{Kind: ExpireSessions, Deadline: 1 + int64(r.rng.IntN(110))})
		}
		r.stats.sweepBursts++
		r.stats.enqueuersDropped += max(0, enqueuers-len(s.enqueuers))
		r.stats.copyKeysExpired += max(0, keys-len(s.CopyKeys))
		if s.DedupHorizon > horizon {
			r.stats.horizonRaised++
		}
	default:
		source := uint64(borrowCustodian + r.rng.IntN(2))
		depth := len(q.Ready)
		var wire []byte
		var err error
		if op == 9 {
			wire, err = EncodeDeadLetterCopy(name, q.ID, source, uint64(1+r.rng.IntN(6)), small())
		} else {
			count := 2 + r.rng.IntN(2)
			ids := make([]uint64, count)
			records := make([]DeadLetterPublishRecord, count)
			for j := range ids {
				ids[j], records[j].Record = uint64(1+r.rng.IntN(6)), small()
			}
			wire, err = EncodeDeadLetterCopyBatch(name, q.ID, source, ids, records)
		}
		require.NoError(r.t, err)
		reply := r.send("keyed copy", i, wire, true)
		switch {
		case reply.Code == "":
			r.stats.copies++
			if len(q.Ready) > depth {
				r.stats.copiesStored++
			} else {
				r.stats.copiesDeduped++
			}
		}
	}
}

// deadLetter drives the pending dead-letter outbox: plan a fanout, move a copy
// into a same-shard destination, or complete a destination without moving.
func (r *wideRun) deadLetter(i int) {
	ids := slices.Sorted(func(yield func(uint64) bool) {
		for id := range r.ref.state.DeadLetters {
			if !yield(id) {
				return
			}
		}
	})
	r.stats.deadLetterEntries = max(r.stats.deadLetterEntries, len(ids))
	if len(ids) == 0 {
		r.cmd("publish", i, QueueCommand{Kind: PublishMessage, Queue: "dl", Body: r.body()})
		return
	}
	id := ids[r.rng.IntN(len(ids))]
	if r.rng.IntN(2) == 0 {
		for _, candidate := range ids {
			if r.ref.state.DeadLetters[candidate].Message.Spliced != 0 {
				id = candidate
			}
		}
	}
	entry := r.ref.state.DeadLetters[id]
	if len(entry.Remaining)+len(entry.Lent) != 0 && r.rng.IntN(3) == 0 {
		r.crossLendUpdates(i, ids)
		return
	}
	if len(entry.Remaining) == 0 {
		plan := [][]string{{"dead"}, {"dead", "work"}, {"work"}, {"dead", "scratch", "work"}, {"dl"}, {"dead", "dl"}, {"dl"}, {"dl", "work"}}[r.rng.IntN(8)]
		r.cmd("plan", i, QueueCommand{Kind: UpdateDeadLetter, DeadLetter: &DeadLetterUpdate{ID: id, Plan: plan}})
		r.stats.planned++
		return
	}
	target := entry.Remaining[r.rng.IntN(len(entry.Remaining))]
	if slices.Contains(entry.Remaining, "dl") && r.rng.IntN(2) == 0 {
		target = "dl"
	}
	dest := r.ref.state.Queues[target]
	if dest == nil || r.rng.IntN(4) == 0 {
		r.cmd("complete", i, QueueCommand{Kind: UpdateDeadLetter, DeadLetter: &DeadLetterUpdate{ID: id, Completed: target}})
		r.stats.completed++
		return
	}
	if r.rng.IntN(2) == 0 && r.refMove(i, ids, target, dest) {
		return
	}
	wire, err := EncodeDeadLetterPublish(target, dest.ID, id, PublishRecord{Body: r.body()})
	require.NoError(r.t, err)
	before := len(entry.Remaining)
	reply := r.send("dead letter move", i, wire, true)
	r.stats.moves++
	if _, still := r.ref.state.DeadLetters[id]; reply.Code == "" && (!still || len(r.ref.state.DeadLetters[id].Remaining) < before) {
		r.stats.moveAccepted++
	}
}

// refMove sends one kind 25 command for 1-3 entries pending for target. A raw
// source takes any Skip in [7, size]. A packed source must keep a valid
// envelope, so Skip is its current header: 21, or Spliced once it has moved.
// It returns false when no pending entry can move by reference.
func (r *wideRun) refMove(i int, ids []uint64, target string, dest *queueState) bool {
	var pending []uint64
	for _, id := range ids {
		if _, ok := slices.BinarySearch(r.ref.state.DeadLetters[id].Remaining, target); ok && r.ref.state.DeadLetters[id].Message.bodySize() >= 7 {
			pending = append(pending, id)
		}
	}
	if len(pending) == 0 {
		return false
	}
	first := r.rng.IntN(len(pending))
	pending = pending[first:min(len(pending), first+1+r.rng.IntN(3))]
	records := make([]DeadLetterRefRecord, len(pending))
	spliced := make([]bool, len(pending))
	for j, id := range pending {
		src := r.ref.state.DeadLetters[id].Message
		stored, logical := src.bodySize(), src.LogicalSize
		skip, payload, kind := 7+r.rng.IntN(stored-6), stored, byte(clusterpayload.RawEnvelope)
		if logical != 0 {
			skip = 21
			if src.Spliced != 0 {
				skip = int(src.Spliced)
			}
			payload = logical
			kind = clusterpayload.PackedEnvelope
			if logical-skip < minPackedPayload {
				kind = clusterpayload.SmallPackedEnvelope
			}
		}
		prefix := refPrefix(kind, 21+r.rng.IntN(60), uint64(payload-skip), r.rng.Uint64())
		records[j] = DeadLetterRefRecord{Move: id, Skip: uint32(skip), Prefix: prefix}
		spliced[j] = src.Spliced != 0
	}
	wire, err := EncodeDeadLetterRefMoves(target, dest.ID, records)
	require.NoError(r.t, err)
	reply := r.send("ref move", i, wire, true)
	r.stats.refMoves++
	r.stats.refAccepted += int(reply.Count)
	for j := range records {
		if reply.DeadLetterApplied&(uint64(1)<<j) != 0 && spliced[j] {
			r.stats.secondGeneration++
		}
	}
	if reply.DeadLetterApplied&(uint64(1)<<(len(records)-1)) != 0 && dest.Spec.DeadLetter != nil && !r.chasing && r.rng.IntN(4) != 0 {
		r.rejectUpTo(i, target, r.ref.state.Queues[target].LastMessage)
		r.chaseSpliced(i, target)
	}
	return true
}

// chaseSpliced plans every pending dead letter that came from source's spliced
// messages back into source and moves them by reference again.
func (r *wideRun) chaseSpliced(i int, source string) {
	var ids []uint64
	for _, id := range slices.Sorted(maps.Keys(r.ref.state.DeadLetters)) {
		entry := r.ref.state.DeadLetters[id]
		if entry.Source != source || entry.Message.Spliced == 0 {
			continue
		}
		if len(entry.Remaining) == 0 {
			r.cmd("plan", i, QueueCommand{Kind: UpdateDeadLetter, DeadLetter: &DeadLetterUpdate{ID: id, Plan: []string{source}}})
			r.stats.planned++
		}
		ids = append(ids, id)
	}
	if len(ids) != 0 {
		r.chasing = true
		defer func() { r.chasing = false }()
		r.refMove(i, ids, source, r.ref.state.Queues[source])
	}
}

// rejectUpTo claims and drops the head of queue until message id has been
// dropped, so a spliced message is dead-lettered a second time. Random
// settlement alone reaches that too rarely to count on.
func (r *wideRun) rejectUpTo(i int, name string, id MessageID) {
	for range 64 {
		q := r.ref.state.Queues[name]
		sessions := slices.Sorted(func(yield func(SessionID) bool) {
			for sid := range q.Sessions {
				if !yield(sid) {
					return
				}
			}
		})
		if len(sessions) == 0 {
			r.cmd("open", i, QueueCommand{Kind: OpenQueueSession, Queue: name, Incarnation: q.ID, Session: q.LastSession + 1,
				Owner: fmt.Sprintf("c%d", q.LastSession+1), Prefetch: 4, Consumer: true, Deadline: 100 + int64(r.rng.IntN(50))})
			continue
		}
		sess := q.Sessions[sessions[0]]
		claim := QueueCommand{Kind: ClaimMessage, Queue: name, Incarnation: q.ID, Session: sessions[0], Owner: sess.Owner, Sequence: sess.Sequence + 1}
		got := r.cmd("claim", i, claim).Result.Delivery
		if got.MessageID == 0 {
			return
		}
		sess = r.ref.state.Queues[name].Sessions[sessions[0]]
		claim.Kind, claim.Attempt, claim.RejectedAt, claim.Sequence = DropMessage, got.Attempt, 50, sess.Sequence+1
		r.cmd("drop", i, claim)
		if got.MessageID == id {
			return
		}
	}
}

// countBorrowState records which borrow state a snapshot cycle is about to cover.
func (r *wideRun) countBorrowState() {
	s := &r.cycled.state
	if len(s.parkedIDs) != 0 {
		r.stats.cyclesWithParked++
	}
	if len(liveBorrowReleases(s.BorrowReleases)) != 0 {
		r.stats.cyclesWithOutbox++
	}
	if len(s.borrows) != 0 {
		r.stats.cyclesWithBorrows++
	}
	for _, entry := range s.DeadLetters {
		if entry.Message.Borrowed {
			r.stats.cyclesWithBorrowedPending++
			break
		}
	}
	if len(s.enqueuers) != 0 {
		r.stats.cyclesWithEnqueuers++
	}
	if len(s.CopyKeys) != 0 {
		r.stats.cyclesWithCopyKeys++
	}
	for _, q := range s.Queues {
		if slices.ContainsFunc(slices.Collect(maps.Values(q.Sessions)), func(sess *sessionState) bool { return len(sess.Ring) != 0 }) {
			r.stats.cyclesWithRing++
			break
		}
	}
	if s.DedupHorizon != 0 {
		r.stats.cyclesWithHorizon++
	}
	if slices.ContainsFunc(liveBorrowReleases(s.BorrowReleases), func(b BorrowRelease) bool { return b.Bytes == 0 }) {
		r.stats.cyclesWithZeroByteOutbox++
	}
}

// crossLendUpdates sends one kind 23 batch of 1-3 custody updates: a Lend, a
// Release, an Authorize, a replayed or fresh Plan, or a Completed, each for a
// pending entry (or an unknown one) and mostly for one of its destinations.
// A replayed Plan must be refused while the entry has a lent destination.
func (r *wideRun) crossLendUpdates(i int, ids []uint64) {
	if len(ids) == 0 {
		ids = slices.Sorted(maps.Keys(r.ref.state.DeadLetters))
	}
	if len(ids) == 0 {
		return
	}
	names := []string{"dl", "work", "scratch", "dead"}
	var updates []DeadLetterUpdate
	var entries []pendingDeadLetter
	for range 1 + r.rng.IntN(3) {
		id := ids[r.rng.IntN(len(ids))]
		if r.rng.IntN(16) == 0 {
			id = 9999
		}
		entry, ok := r.ref.state.DeadLetters[id]
		pool := names
		switch pick := r.rng.IntN(4); {
		case pick < 2 && len(entry.Remaining) != 0:
			pool = entry.Remaining
		case pick == 2 && len(entry.Lent) != 0:
			pool = entry.Lent
		}
		dest := pool[r.rng.IntN(len(pool))]
		update := DeadLetterUpdate{ID: id}
		switch r.rng.IntN(7) {
		case 0, 1:
			update.Lend = dest
		case 2, 3:
			update.Release = dest
		case 4:
			update.Authorize = dest
		case 5:
			update.Completed = dest
		default:
			update.Plan = slices.Clone(entry.Remaining)
			if len(update.Plan) == 0 {
				update.Plan = []string{"dead", "work"}[:1+r.rng.IntN(2)]
			}
		}
		updates = append(updates, update)
		if !ok {
			entry = pendingDeadLetter{}
		}
		entries = append(entries, entry)
	}
	wire, err := EncodeDeadLetterUpdates(updates)
	require.NoError(r.t, err)
	reply := r.send("custody updates", i, wire, false)
	r.stats.updateBatches++
	for j, update := range updates {
		bit := reply.DeadLetterApplied&(uint64(1)<<j) != 0
		entry := entries[j]
		switch {
		case update.Lend != "":
			r.stats.lends++
		case update.Release != "":
			r.stats.releases++
		case len(update.Plan) != 0 && slices.Equal(entry.Remaining, update.Plan) && len(entry.Remaining) != 0 && j == 0:
			// Only the first update sees the entry as read: later updates of
			// the batch may have changed it.
			r.stats.planReplays++
			if len(entry.Lent) != 0 {
				require.False(r.t, bit, "a plan replay while lent at step %d", i)
				r.stats.planReplaysRefused++
			}
		}
	}
}

// borrowPublish sends one kind 26 command of 1-3 envelopes to queue. Ids come
// from a small range so that retries hit the dedupe.
func (r *wideRun) borrowPublish(i int, queue string) {
	q := r.ref.state.Queues[queue]
	if q == nil {
		return
	}
	var envs [][]byte
	for range 1 + r.rng.IntN(3) {
		envs = append(envs, borrowedEnvelope(r.t, queue, uint64(1+r.rng.IntN(6)), 50+r.rng.IntN(300), 24+r.rng.IntN(60)))
	}
	incarnation := q.ID
	if r.rng.IntN(2) == 0 {
		incarnation = 0
	}
	wire, err := EncodeBorrowedDeadLetters(queue, incarnation, envs)
	require.NoError(r.t, err)
	before := len(r.ref.state.borrows)
	reply := r.send("borrowed publish", i, wire, false)
	r.stats.borrowPublishes++
	r.stats.borrowAccepted += int(reply.Count)
	r.stats.borrowDeduped += int(reply.Count) - (len(r.ref.state.borrows) - before)
}

// clearReleases clears up to three outbox entries, sometimes with a key that
// is not in the outbox.
func (r *wideRun) clearReleases(i int) {
	waiting := outbox(r.ref)
	var drop []BorrowRelease
	for range 1 + r.rng.IntN(3) {
		if len(waiting) != 0 && r.rng.IntN(5) != 0 {
			drop = append(drop, waiting[r.rng.IntN(len(waiting))])
		} else {
			drop = append(drop, BorrowRelease{Custodian: 99, DeadLetter: uint64(1 + r.rng.IntN(6)), Queue: "dl"})
		}
	}
	wire, err := EncodeClearBorrowReleases(drop)
	require.NoError(r.t, err)
	before := len(outbox(r.ref))
	reply := r.send("clear releases", i, wire, false)
	r.stats.clears++
	require.NoError(r.t, reply.Err())
	r.stats.cleared += before - len(outbox(r.ref))
}

func runWideDeterminism(t *testing.T, seed uint64, steps int, stats *wideStats) {
	t.Helper()
	// Rotate plain/plain, hot/hot and plain reference against a hot replica.
	hotRef, hotCycled := []bool{false, true, false}[seed%3], []bool{false, true, true}[seed%3]
	r := &wideRun{t: t, rng: rand.New(rand.NewPCG(seed, seed*7+3)), ref: newWideMachine(hotRef),
		cycled: newWideMachine(hotCycled), hotCycled: hotCycled, stats: stats,
		issued: map[wideIssued]QueueCommand{}}
	for k := range uint64(4) {
		r.taggers = append(r.taggers, wideTagger{id: EnqueuerID{seed<<8 | k + 1, 99}, t: int64(1000 * (k + 1))})
	}
	names := []string{"dl", "dl", "work", "scratch", "dead"}
	for i := range steps {
		r.step(i, names)
		if r.rng.IntN(16) == 0 {
			r.cycle(i)
		}
	}
	r.cycle(steps)
	require.NotEmpty(t, r.ref.state.Queues)
	for _, holds := range journalHolds(r.cycled) {
		require.Positive(t, holds)
	}
	r.ref.ReleaseJournalSources()
	r.cycled.ReleaseJournalSources()
}

func TestRefSnapshotDeterminismWide(t *testing.T) {
	const seeds, steps = 48, 500
	var stats wideStats
	for seed := uint64(1); seed <= uint64(seeds); seed++ {
		t.Run(fmt.Sprintf("seed%d", seed), func(t *testing.T) {
			runWideDeterminism(t, seed, steps, &stats)
		})
	}
	require.GreaterOrEqual(t, stats.cycles, seeds*(steps/32), "capture and restore cycles")
	require.NotZero(t, stats.restoredFresh)
	require.NotZero(t, stats.batchPublishes)
	require.NotZero(t, stats.packed)
	require.NotZero(t, stats.claimBatches)
	require.NotZero(t, stats.settleBatches)
	require.NotZero(t, stats.planned)
	require.NotZero(t, stats.moveAccepted, "same-shard dead-letter moves must land")
	require.NotZero(t, stats.deadLetterEntries)
	require.NotZero(t, stats.purges)
	require.NotZero(t, stats.expiries)
	require.NotZero(t, stats.deletes)
	require.NotZero(t, stats.deletesWithPending, "deletes must reach queues with pending dead letters")
	require.NotZero(t, stats.refMoves)
	require.NotZero(t, stats.refAccepted, "by-reference moves must land")
	require.NotZero(t, stats.secondGeneration, "a moved message must be dead-lettered and moved again")
	require.NotZero(t, stats.cyclesWithSpliced, "snapshots must carry spliced messages")
	require.NotZero(t, stats.updateBatches)
	require.NotZero(t, stats.lends)
	require.NotZero(t, stats.releases)
	require.NotZero(t, stats.planReplays)
	require.NotZero(t, stats.planReplaysRefused, "a plan replay must meet a lent destination")
	require.NotZero(t, stats.borrowPublishes)
	require.NotZero(t, stats.borrowAccepted)
	require.NotZero(t, stats.borrowDeduped, "retried kind 26 records must be deduped")
	require.NotZero(t, stats.clears)
	require.NotZero(t, stats.cleared)
	require.NotZero(t, stats.cyclesWithParked, "snapshots must carry parked entries")
	require.NotZero(t, stats.cyclesWithOutbox, "snapshots must carry an outbox")
	require.NotZero(t, stats.cyclesWithBorrows, "snapshots must carry borrowed messages")
	require.NotZero(t, stats.cyclesWithBorrowedPending, "snapshots must carry a borrowed pending dead letter")
	require.NotZero(t, stats.taggedStored)
	require.NotZero(t, stats.taggedDeduped, "a late copy of a tagged publish must be deduped")
	require.NotZero(t, stats.taggedStale, "a fenced or old sequence must be refused")
	require.NotZero(t, stats.fences)
	require.NotZero(t, stats.fencesStored, "a fence must meet a stored publish")
	require.NotZero(t, stats.fencesUnknown, "a fence must meet the horizon")
	require.NotZero(t, stats.sweepBursts)
	require.NotZero(t, stats.enqueuersDropped, "the sweep must expire enqueuer records")
	require.NotZero(t, stats.horizonRaised, "the sweep must raise the horizon")
	require.NotZero(t, stats.copyKeysExpired, "copy keys must expire by ticks")
	require.NotZero(t, stats.copies)
	require.NotZero(t, stats.copiesStored)
	require.NotZero(t, stats.copiesDeduped, "a resent keyed copy must be deduped")
	require.NotZero(t, stats.orderStored, "a publish with a stored predecessor must apply")
	require.NotZero(t, stats.orderRefused, "a publish with an unstored predecessor must be refused")
	require.NotZero(t, stats.ringReplays, "a session must repeat an older outcome")
	require.NotZero(t, stats.ringStale)
	require.NotZero(t, stats.ringConflict, "a different command under an old sequence must conflict")
	require.NotZero(t, stats.cyclesWithRing, "snapshots must carry session rings")
	require.NotZero(t, stats.cyclesWithEnqueuers, "snapshots must carry enqueuer records")
	require.NotZero(t, stats.cyclesWithCopyKeys, "snapshots must carry copy keys")
	require.NotZero(t, stats.cyclesWithHorizon, "snapshots must carry a horizon")
	require.NotZero(t, stats.cyclesWithZeroByteOutbox, "snapshots must carry a zero-byte outbox entry")
	require.NotZero(t, stats.completed)
	t.Logf("%+v", stats)
}
