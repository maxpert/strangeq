package clusterqueue

import (
	"bytes"
	"fmt"
	"io"
	"maps"
	"math/rand/v2"
	"runtime"
	"runtime/debug"
	"slices"
	"testing"
	"unsafe"

	"github.com/maxpert/amqp-go/internal/clusterproposal"
	"github.com/stretchr/testify/require"
)

// tailRef is the test's reference queue: the ready IDs in order, as one slice.
type tailRef struct {
	ready   []MessageID
	flights map[AttemptID]MessageID
	next    MessageID
}

func (r *tailRef) claimed(t *testing.T, d Delivery) {
	t.Helper()
	require.NotEmpty(t, r.ready, "a claim of an empty reference")
	require.Equal(t, r.ready[0], d.MessageID, "claims come in reference order")
	r.ready = r.ready[1:]
	r.flights[d.Attempt] = d.MessageID
}

func (r *tailRef) requeued(attempt AttemptID) {
	id := r.flights[attempt]
	delete(r.flights, attempt)
	i, _ := slices.BinarySearch(r.ready, id)
	r.ready = slices.Insert(r.ready, i, id)
}

// TestReadyTailMatchesSliceReference drives a journaled machine deep enough to use the ready tail
// and checks every reply against a twin with inline bodies, every claim against a plain slice of
// IDs, and the tail invariants after every command, with restores into a non-empty tail
// mid-stream. Publishes carry mixed per-message expiries, which are compared with the twin's; a
// capture taken mid-stream must encode later exactly as it did when taken; the bounded seed stays
// deep, so publishes drop the head while the tail is not empty; each seed ends with the restart
// discard over head and tail.
func TestReadyTailMatchesSliceReference(t *testing.T) { readyTailMatchesSliceReference(t, 0) }

// TestReadyTailMatchesSliceReferenceSeed1 is TestReadyTailMatchesSliceReference on a second
// unbounded stream.
func TestReadyTailMatchesSliceReferenceSeed1(t *testing.T) { readyTailMatchesSliceReference(t, 1) }

// TestReadyTailMatchesSliceReferenceBounded is TestReadyTailMatchesSliceReference on a bounded
// queue that never drains, so publishes drop the head through refills while the tail is not empty.
func TestReadyTailMatchesSliceReferenceBounded(t *testing.T) {
	readyTailMatchesSliceReference(t, 2)
}

// readyTailMatchesSliceReference is one seed's stream. It is long by design: one table of random
// operations, each step followed by every check against the twin and the reference.
//
//nolint:gocyclo // a model test's op table and its checks read as one unit; split, a seed's draws hide
func readyTailMatchesSliceReference(t *testing.T, seed uint64) {
	// 400 steps restore into a tail four times, encode two captures late and drain through refills.
	const steps = 400
	const maxBody = 300 // the race detector's cost is per byte copied
	refillChecks := 0   // steps that refilled the head (unbounded seed)
	rng := rand.New(rand.NewPCG(seed, 0x7a11))
	f := newColdFix(t)
	ref := &tailRef{flights: map[AttemptID]MessageID{}}
	// The last seed bounds the queue and never drains it, so publishes drop the head through
	// refills while the tail holds messages.
	const maxLength = tailRouteDepth + 2*tailChunkRecords
	bounded := seed == 2
	if bounded {
		for _, m := range []*Machine{f.m, f.twin} {
			m.state.Queues[queueName].Spec.Policy = &QueuePolicySpec{MaxLength: maxLength}
		}
	}
	var prevTail, restores, refills, dropsWithTail, captures int
	var sawTail bool
	publish := func() {
		records := make([]PublishRecord, 2+rng.IntN(MaxPublishBatchMessages-1))
		// Expiries lie far ahead (claims pass no clock), so they never fire; one in four
		// records differs from the batch's, so tail runs carry overrides.
		expires := int64(1<<50) + int64(rng.IntN(3))
		for i := range records {
			records[i] = PublishRecord{Body: pattern(1+rng.IntN(maxBody), rng.Uint64())}
			switch rng.IntN(4) {
			case 0:
			case 1:
				records[i].ExpiresAtUnixMS = expires + 1 + int64(i)
			default:
				records[i].ExpiresAtUnixMS = expires
			}
			ref.next++
			ref.ready = append(ref.ready, ref.next)
			// A requeue may leave the queue over its bound; the next publish evicts down to it.
			for bounded && len(ref.ready) > maxLength {
				ref.ready = ref.ready[1:]
				if f.m.state.Queues[queueName].tail.n != 0 {
					dropsWithTail++
				}
			}
		}
		wire, err := EncodePublishBatchRecords(queueName, f.inc, records)
		require.NoError(t, err)
		f.publishWire(wire, f.node.append(wire, rng.IntN(64)))
	}
	// A capture taken at one step must encode the same bytes at a later one.
	var captured func() ([]byte, []clusterproposal.BodyRef, error)
	var capturedState []byte
	var capturedRefs []clusterproposal.BodyRef
	flight := func() (AttemptID, bool) {
		if len(ref.flights) == 0 {
			return 0, false
		}
		keys := slices.Sorted(func(yield func(AttemptID) bool) {
			for k := range ref.flights {
				if !yield(k) {
					return
				}
			}
		})
		return keys[rng.IntN(len(keys))], true
	}
	// ackAll settles every flight as acked, a whole batch per command, as a consumer acking with
	// multiple does.
	ackAll := func() {
		attempts := slices.Sorted(maps.Keys(ref.flights))
		for len(attempts) != 0 {
			n := min(len(attempts), MaxSettlementBatch)
			r := f.mustRun(f.cmd(QueueCommand{Kind: SettleBatch, Settlement: AckMessage, Attempts: attempts[:n]}))
			resp, err := DecodeResponse(r.got)
			require.NoError(t, err)
			require.NoError(t, resp.Err(), "batch ack")
			for _, attempt := range attempts[:n] {
				delete(ref.flights, attempt)
			}
			attempts = attempts[n:]
		}
	}
	fill := tailRouteDepth + 3*tailChunkRecords
	if bounded {
		fill = maxLength
	}
	for len(ref.ready) < fill {
		publish()
	}
	for step := range steps {
		switch op := rng.IntN(1000); {
		case op < 300:
			publish()
		case op < 500:
			r := f.mustRun(f.cmd(QueueCommand{Kind: ClaimMessage}))
			resp, err := DecodeResponse(r.got)
			require.NoError(t, err)
			if resp.Err() == nil {
				ref.claimed(t, resp.Result.Delivery)
			}
		case op < 650:
			r := f.mustRun(f.claim(uint32(1 + rng.IntN(MaxClaimBatchMessages))))
			resp, err := DecodeResponse(r.got)
			require.NoError(t, err)
			for _, d := range resp.Deliveries {
				ref.claimed(t, d)
			}
		case op < 850:
			if attempt, ok := flight(); ok {
				r := f.mustRun(f.cmd(QueueCommand{Kind: AckMessage, Attempt: attempt}))
				resp, err := DecodeResponse(r.got)
				require.NoError(t, err)
				require.NoError(t, resp.Err(), "ack (step %d)", step)
				delete(ref.flights, attempt)
			}
		case op < 930:
			if attempt, ok := flight(); ok {
				r := f.mustRun(f.cmd(QueueCommand{Kind: RequeueMessage, Attempt: attempt}))
				resp, err := DecodeResponse(r.got)
				require.NoError(t, err)
				require.NoError(t, resp.Err(), "requeue (step %d)", step)
				ref.requeued(attempt)
			}
		case op < 980:
			if bounded || len(ref.ready) <= tailRouteDepth {
				publish()
				break
			}
			// A drain empties the head through refills: settle every flight, then claim and ack whole batches.
			ackAll()
			// It stops at the first refill, so the refilled records stay in the head to be checked.
			q := f.m.state.Queues[queueName]
			for tail := q.tail.n; q.tail.n == tail && q.readyLen() != 0; {
				r := f.mustRun(f.claim(MaxClaimBatchMessages))
				resp, err := DecodeResponse(r.got)
				require.NoError(t, err)
				for _, d := range resp.Deliveries {
					ref.claimed(t, d)
				}
				ackAll()
			}
		case op < 981:
			f.mustRun(f.cmd(QueueCommand{Kind: PurgeQueue}))
			f.seq-- // a purge is not a session command, so it takes no sequence number
			ref.ready = nil
		default:
			publish()
		}
		if step%(steps/4) == steps/8 {
			// Restores land at fixed steps, so every seed restores whatever its random draws,
			// and always into a tail.
			for len(ref.ready) <= tailRouteDepth+tailChunkRecords {
				publish()
			}
			f.m = restoreTailFix(t, f)
			require.Positive(t, f.m.state.Queues[queueName].tail.n, "the restore filled a tail (step %d)", step)
			restores++
			prevTail = f.m.state.Queues[queueName].tail.n // a restore re-splits head and tail; only a later shrink is a refill
		}
		switch step % 200 {
		case 10:
			captured = f.m.CaptureRefSnapshot()
			var err error
			capturedState, capturedRefs, err = f.m.CaptureRefSnapshot()()
			require.NoError(t, err)
		case 90:
			if captured != nil {
				state, refs, err := captured()
				require.NoError(t, err)
				require.Equal(t, capturedState, state, "a capture encodes what it saw (step %d)", step)
				require.Equal(t, capturedRefs, refs, "a capture's refs (step %d)", step)
				captured = nil
				captures++
			}
		}
		q := f.m.state.Queues[queueName]
		tq := f.twin.state.Queues[queueName]
		sawTail = sawTail || q.tail.n != 0
		require.False(t, len(q.Ready) == 0 && q.tail.n != 0, "I3: the head is empty only with the tail (step %d)", step)
		require.Equal(t, len(tq.Ready), q.readyLen(), "depth against the twin (step %d)", step)
		require.Equal(t, len(ref.ready), q.readyLen(), "depth (step %d)", step)
		require.Equal(t, tq.readyBytes, q.readyBytes, "ready bytes (step %d)", step)
		require.Equal(t, f.twin.state.bodies, f.m.state.bodies, "bodies (step %d)", step)
		require.Equal(t, f.twin.state.messages, f.m.state.messages, "messages (step %d)", step)
		// Every 50 steps, and whenever a refill moved tail records (and their bases) into the head.
		if refilled := q.tail.n < prevTail; refilled || step%50 == 0 {
			require.Equal(t, expiries(tq), expiries(q), "expiries (step %d, refilled %v)", step, refilled)
			if refilled {
				refillChecks++
			}
		}
		prevTail = q.tail.n
		f.node.requireSound(t, fmt.Sprintf("step %d", step))
		require.Equal(t, journalHolds(f.m), f.node.heldSpans(), "I2: journal holds per span == bodies + live heads (step %d)", step)
	}
	require.True(t, sawTail, "the stream never reached the tail")
	require.Positive(t, restores, "the stream never restored")
	require.Positive(t, captures, "no capture was encoded late")
	require.Equal(t, expiries(f.twin.state.Queues[queueName]), expiries(f.m.state.Queues[queueName]), "expiries")
	if bounded {
		require.Positive(t, dropsWithTail, "the bounded stream never dropped the head with a tail")
	}
	ackAll()
	// Drain a deep queue to empty: the head refills from the tail until both are empty.
	for len(ref.ready) <= tailRouteDepth+tailChunkRecords {
		publish()
	}
	q := f.m.state.Queues[queueName]
	for len(ref.ready) != 0 {
		before := q.tail.n
		r := f.mustRun(f.claim(MaxClaimBatchMessages))
		resp, err := DecodeResponse(r.got)
		require.NoError(t, err)
		for _, d := range resp.Deliveries {
			ref.claimed(t, d)
		}
		ackAll()
		require.False(t, len(q.Ready) == 0 && q.tail.n != 0, "I3 while draining")
		if q.tail.n < before {
			refills++
		}
	}
	require.Positive(t, refills, "the drain never refilled the head")
	require.Zero(t, q.readyLen())
	// The restart discard over head and tail, with flights released first, keeps what the twin keeps.
	for n := 0; n < tailRouteDepth+3*tailChunkRecords; n += MaxPublishBatchMessages {
		records := make([]PublishRecord, MaxPublishBatchMessages)
		for i := range records {
			records[i] = PublishRecord{Body: recoveryEnvelope(t, byte(1+rng.IntN(2))), ExpiresAtUnixMS: 1<<50 + int64(rng.IntN(2))}
		}
		wire, err := EncodePublishBatchRecords(queueName, f.inc, records)
		require.NoError(t, err)
		f.publishWire(wire, f.node.append(wire, rng.IntN(5)))
	}
	require.Positive(t, q.tail.n)
	for range 3 {
		f.mustRun(f.claim(MaxClaimBatchMessages))
	}
	discard, err := EncodeCommand(QueueCommand{Kind: DiscardTransientMessages})
	require.NoError(t, err)
	got, err := f.m.ApplyJournaled(discard, true, nil)
	require.NoError(t, err)
	require.Equal(t, f.twin.Apply(discard), got, "discard reply")
	tq := f.twin.state.Queues[queueName]
	require.False(t, len(q.Ready) == 0 && q.tail.n != 0, "I3 after the discard")
	require.Equal(t, revIDs(f.twin), revIDs(f.m), "the discard keeps the twin's messages")
	require.Equal(t, tq.readyBytes, q.readyBytes, "ready bytes after the discard")
	require.Equal(t, f.twin.state.messages, f.m.state.messages, "messages after the discard")
	require.Equal(t, f.twin.state.bodies, f.m.state.bodies, "bodies after the discard")
	require.Equal(t, expiries(tq), expiries(q), "expiries after the discard")
	f.mustRun(f.cmd(QueueCommand{Kind: PurgeQueue}))
	require.Zero(t, f.m.state.coldBytes)
	require.Empty(t, journalHolds(f.m), "every span lease is released once the queue is empty")
	f.node.requireSound(t, "after the purge")
	require.Zero(t, f.node.holds(), "I2: the journal holds nothing once the queue is empty")
	t.Logf("%d steps refilled the head", refillChecks)
	if !bounded {
		// A bounded queue drops its head instead of refilling it inside the steps.
		require.Positive(t, refillChecks, "no step refilled the head")
	}
}

// TestRestoreRefsFailureReleasesItsHolds is change 5: a RestoreRefs whose Nth retain fails
// leaves the journal holding exactly what it held before, whichever ref fails.
func TestRestoreRefsFailureReleasesItsHolds(t *testing.T) {
	f := newColdFix(t)
	body := bytes.Repeat([]byte{'r'}, 600)
	for range 6 {
		f.publishOne(body, 3)
	}
	f.publishBatch([][]byte{body, body, body}, 5)
	state, refs, err := f.m.CaptureRefSnapshot()()
	require.NoError(t, err)
	before := f.node.heldSpans()
	require.Equal(t, journalHolds(f.m), before, "I2 before the restore")
	for fail := 1; fail <= 3; fail++ {
		f.node.mu.Lock()
		f.node.failRetainAt = f.node.retains + fail
		f.node.mu.Unlock()
		restored := &Machine{}
		require.Error(t, restored.RestoreRefs(state, refs, f.node.spanHolds()), "retain %d fails", fail)
		require.Equal(t, before, f.node.heldSpans(), "change 5: failed RestoreRefs releases what it took (retain %d fails)", fail)
		f.node.requireSound(t, fmt.Sprintf("failed restore %d", fail))
	}
}

// journalHolds is the journal holds m owns on each span: one per held cold body and one per live
// dictionary head (invariant I2).
func journalHolds(m *Machine) map[[2]int64]int {
	holds := map[[2]int64]int{}
	heads := map[*journalHead]bool{}
	// Neighboring messages mostly share a span and a head, so the counts of a run of one span,
	// and the last head seen, skip the maps.
	var run [2]int64
	runHolds := 0
	var lastHead *journalHead
	count := func(message *messageState) {
		cold := message.cold
		if cold == nil {
			return
		}
		if bodyHeld(cold) {
			if span := [2]int64{cold.ref.SpanStart, cold.ref.SpanEnd}; span != run {
				if runHolds != 0 {
					holds[run] += runHolds
				}
				run, runHolds = span, 0
			}
			runHolds++
		}
		if cold.head != nil && cold.head != lastHead && !heads[cold.head] {
			heads[cold.head] = true
			ref := cold.head.ref()
			holds[[2]int64{ref.SpanStart, ref.SpanEnd}]++
		}
		if cold.head != nil {
			lastHead = cold.head
		}
	}
	for id := range m.state.DeadLetters {
		message := m.state.DeadLetters[id].Message
		count(&message)
	}
	for _, queue := range m.state.Queues {
		for i := range queue.Ready {
			count(&queue.Ready[i]) // by index: a copy of every message is most of the walk under -race
		}
		_ = queue.tail.each(func(message messageState) error {
			count(&message)
			return nil
		})
		for _, session := range queue.Sessions {
			for attempt := range session.Flights {
				message := session.Flights[attempt]
				count(&message)
			}
		}
	}
	if runHolds != 0 {
		holds[run] += runHolds
	}
	return holds
}

// bodyHeld reports whether a cold body owns a journal hold of its own.
func bodyHeld(cold *journalBody) bool { return cold.held }

// journalHoldCount is the journal holds m owns over every span.
func journalHoldCount(m *Machine) (n int) {
	for _, holds := range journalHolds(m) {
		n += holds
	}
	return n
}

// restoreTailFix snapshots the fixture's journaled machine and restores it into a new one that
// reads the same journal.
func restoreTailFix(t *testing.T, f *coldFix) *Machine {
	t.Helper()
	state, refs, err := f.m.CaptureRefSnapshot()()
	require.NoError(t, err)
	restored := &Machine{}
	require.NoError(t, restored.RestoreRefs(state, refs, f.node.spanHolds()))
	restored.state.inlineBytes = maxInlineBodyBytes
	f.m.ReleaseJournalSources()
	return restored
}

// virtualSpanSource is a journal source whose bytes are never read: it only names a span.
type virtualSpanSource struct{ start, end int64 }

func (s *virtualSpanSource) ReadAt(p []byte, x int64) (int, error) { return 0, io.EOF }
func (s *virtualSpanSource) JournalSpan() (int64, int64, int64)    { return s.start, s.end, s.start }
func (s *virtualSpanSource) SpanHolds() clusterproposal.SpanHolds  { return nopSpanHolds{} }

// virtualRangeSource is a virtualSpanSource on a node whose one range reader every command
// shares, the shape of a journal command source: what a retained body keeps is the node's reader.
type virtualRangeSource struct {
	virtualSpanSource
	node *virtualSpanSource
}

func (s *virtualRangeSource) SpanHolds() clusterproposal.SpanHolds { return nopSpanHolds{} }
func (s *virtualRangeSource) JournalRangeReader() io.ReaderAt      { return s.node }

// TestReadyBacklogBytesPerMessage is the memory gate of a deep ready backlog, in bytes the queue's
// structures retain per ready message as readyRetainedBytes counts them. Published 64 messages per
// journal span it costs at most 19 bytes per message with and without a message TTL, and 21 when
// each batch's first record has no expiry; published one message per span, the shape of a
// publisher at a moderate rate, at most 99. Each gate is a ratchet (17.3, 17.3, 18.7 and 90.0 B
// today plus about 10%) that a regression still trips; onePerSpanStepSixTarget is where the step-6
// work must bring the one-per-span cost down to.
func TestReadyBacklogBytesPerMessage(t *testing.T) {
	const onePerSpanStepSixTarget = 32
	// lead-none: each batch's first record has no expiry and the rest share one, so the expiring
	// records must not keep their expiry in the map just because the batch started without one.
	for _, row := range []struct {
		mode          string
		perSpan, gate int
	}{{"none", 64, 19}, {"queue-ttl", 64, 19}, {"lead-none", 64, 21}, {"one-per-span", 1, 99}} {
		mode, perSpan, gate := row.mode, row.perSpan, row.gate
		m := &Machine{}
		spec := QueueSpec{}
		if mode == "queue-ttl" {
			spec.Policy = &QueuePolicySpec{MessageTTLMS: 3_600_000, HasMessageTTL: true}
		}
		declared := apply(t, m, QueueCommand{Kind: DeclareQueue, Queue: queueName, QueueSpec: spec})
		require.NoError(t, declared.Err())
		m.state.inlineBytes = maxInlineBodyBytes
		records := make([]PublishRecord, perSpan)
		for i := range records {
			records[i] = PublishRecord{Body: pattern(16, uint64(i)), NowUnixNS: 1_000_000_000_000}
			if mode == "lead-none" && i != 0 {
				records[i].ExpiresAtUnixMS = 2_000_000_000
			}
		}
		wire, err := EncodePublishBatchRecords(queueName, declared.Queue.Incarnation, records)
		if perSpan == 1 {
			wire, err = EncodePublishCommand(queueName, declared.Queue.Incarnation, records[0])
		}
		require.NoError(t, err)
		var at int64
		node := &virtualSpanSource{}
		publish := func(spans int) {
			for range spans {
				var source io.ReaderAt = &virtualSpanSource{start: at, end: at + int64(len(wire))}
				if perSpan == 1 {
					source = &virtualRangeSource{virtualSpanSource: virtualSpanSource{start: at, end: at + int64(len(wire))}, node: node}
				}
				_, err := m.ApplyJournaled(wire, false, source)
				require.NoError(t, err)
				at += int64(len(wire))
			}
		}
		q := m.state.Queues[queueName]
		publish(2 * tailRouteDepth / perSpan)
		before := readyRetainedBytes(q)
		const measured = 1 << 18
		publish(measured / perSpan)
		perMessage := float64(readyRetainedBytes(q)-before) / measured
		described := apply(t, m, QueueCommand{Kind: DescribeQueue, Queue: queueName, Incarnation: declared.Queue.Incarnation})
		require.Equal(t, uint64(2*tailRouteDepth+measured), described.Queue.Ready)
		switch mode {
		case "queue-ttl":
			require.Len(t, expiries(q), 2*tailRouteDepth+measured, "every message keeps its expiry")
		case "lead-none":
			require.Len(t, expiries(q), (2*tailRouteDepth+measured)/perSpan*(perSpan-1), "every expiring message keeps its expiry")
		}
		t.Logf("%s: %.1f retained bytes per ready message at %d per span (expirations map entries %d, tail records %d)",
			mode, perMessage, perSpan, len(q.expirations), q.tail.n)
		require.LessOrEqual(t, perMessage, float64(gate), "%s (one-per-span step-6 target %d)", mode, onePerSpanStepSixTarget)
	}
}

// readyRetainedBytes charges each structure the queue keeps for its ready messages its size: the
// head's slots and cold bodies, the tail's chunks with their records, runs, head references,
// distinct dictionary heads, logical sizes and general messages, and the expirations map's
// entries at their key and value size. It counts what the queue holds, so the number is the
// product's own and not a heap sample.
func readyRetainedBytes(q *queueState) int64 {
	const (
		message = int64(unsafe.Sizeof(messageState{}))
		body    = int64(unsafe.Sizeof(journalBody{}))
		head    = int64(unsafe.Sizeof(journalHead{}))
		pointer = int64(unsafe.Sizeof(uintptr(0)))
	)
	heads := map[*journalHead]bool{}
	cold := func(m messageState) int64 {
		if m.cold == nil {
			return 0
		}
		n := body
		if h := m.cold.head; h != nil && !heads[h] {
			heads[h] = true
			n += head
		}
		return n
	}
	n := int64(cap(q.Ready)) * message
	for _, m := range q.Ready {
		n += cold(m)
	}
	n += int64(cap(q.tail.chunks)) * pointer
	for _, c := range q.tail.chunks {
		n += int64(unsafe.Sizeof(*c)) + int64(unsafe.Sizeof(*c.rec))
		n += int64(cap(c.runs))*int64(unsafe.Sizeof(tailRun{})) + int64(cap(c.heads))*pointer
		for _, h := range c.heads {
			if !heads[h] {
				heads[h] = true
				n += head
			}
		}
		n += int64(cap(c.logical))*int64(unsafe.Sizeof(uint32(0))) + int64(cap(c.general))*message
		for _, m := range c.general {
			n += cold(m)
		}
	}
	return n + int64(len(q.expirations))*int64(unsafe.Sizeof(MessageID(0))+unsafe.Sizeof(int64(0)))
}

// TestReadyTailRecordsKeepTheirIDs pushes packed records of one span whose IDs skip, and general
// records between them, and checks each record reads back with its own ID and fields.
func TestReadyTailRecordsKeepTheirIDs(t *testing.T) {
	src := &virtualSpanSource{start: 100, end: 200}
	cold := func(off uint32) *journalBody {
		return &journalBody{journalBodyOrigin: journalBodyOrigin{source: src, offset: int64(off)}, size: 4, checksum: off,
			ref: clusterproposal.BodyRef{SpanStart: 100, SpanEnd: 200, Offset: off, Size: 4, CRC: off}, held: true}
	}
	var tail readyTail
	tail.pushCold(10, cold(0), 0, 0, 0, false)
	tail.pushCold(11, cold(4), 0, 0, 0, false)
	tail.pushCold(13, cold(8), 0, 0, 0, false)
	tail.pushGeneral(messageState{ID: 14, Body: []byte("x")})
	tail.pushCold(15, cold(12), 0, 9, 0, false)
	var ids []MessageID
	var offs []int64
	require.NoError(t, tail.each(func(m messageState) error {
		ids = append(ids, m.ID)
		if m.cold != nil {
			offs = append(offs, m.cold.offset)
		}
		return nil
	}))
	require.Equal(t, []MessageID{10, 11, 13, 14, 15}, ids)
	require.Equal(t, []int64{0, 4, 8, 12}, offs)
	require.Equal(t, MessageID(10), tail.firstID())
	for _, id := range []MessageID{10, 11, 13, 14, 15} {
		require.True(t, tail.has(id), "has %d", id)
	}
	for _, id := range []MessageID{9, 12, 16} {
		require.False(t, tail.has(id), "has %d", id)
	}
	head := tail.refill(nil)
	require.Len(t, head, 5)
	require.Equal(t, 9, head[4].LogicalSize)
	require.Zero(t, tail.n)
}

// TestPackableRefusesWhatARecordCannotHold checks each field that keeps a message general.
func TestPackableRefusesWhatARecordCannotHold(t *testing.T) {
	plain := func() messageState {
		return messageState{ID: 1, cold: &journalBody{held: true}}
	}
	require.True(t, plain().packable())
	for name, mutate := range map[string]func(*messageState){
		"no cold body": func(m *messageState) { m.cold = nil },
		"redelivered":  func(m *messageState) { m.Redelivered = true },
		"copy used":    func(m *messageState) { m.DeadLetterCopyUsed = true },
		"spliced":      func(m *messageState) { m.Spliced = 1 },
	} {
		m := plain()
		mutate(&m)
		require.False(t, m.packable(), name)
	}
}

// assignmentSpanSource is a virtual source that is also an assignment journal entry.
type assignmentSpanSource struct{ virtualSpanSource }

func (s *assignmentSpanSource) AssignmentJournalEntry() (uint64, uint64, int64) {
	return 1, 1, s.end - s.start
}

// TestReadyTailKeepsAssignmentDigestsInTheHead checks that a body that needs an assignment digest
// is never packed: a deep queue of them stays in the head with every digest.
func TestReadyTailKeepsAssignmentDigestsInTheHead(t *testing.T) {
	m := &Machine{}
	declared := apply(t, m, QueueCommand{Kind: DeclareQueue, Queue: queueName})
	require.NoError(t, declared.Err())
	wire, err := EncodePublishBatch(queueName, declared.Queue.Incarnation, coldBodies(2, minJournalBodyBytes))
	require.NoError(t, err)
	for i := range int64(tailRouteDepth/2 + 1) {
		at := i * int64(len(wire))
		_, err := m.ApplyJournaled(wire, false, &assignmentSpanSource{virtualSpanSource{start: at, end: at + int64(len(wire))}})
		require.NoError(t, err)
	}
	q := m.state.Queues[queueName]
	require.Zero(t, q.tail.n)
	require.Len(t, q.Ready, tailRouteDepth+2)
	require.NotNil(t, q.Ready[len(q.Ready)-1].cold.assignmentDigest)
}

// TestReadyTailSharesAHeadAcrossRecords checks that records with one dictionary head store it once.
func TestReadyTailSharesAHeadAcrossRecords(t *testing.T) {
	head := &journalHead{spanLen: 64, refs: 2, held: true, size: 3}
	var tail readyTail
	for id := range MessageID(2) {
		tail.pushCold(id+1, &journalBody{size: 7, ref: clusterproposal.BodyRef{SpanEnd: 64, Size: 4}, held: true, head: head}, 0, 0, 0, false)
	}
	require.Len(t, tail.chunks[0].heads, 1)
	require.NoError(t, tail.each(func(m messageState) error {
		require.Same(t, head, m.cold.head)
		require.Equal(t, 7, m.cold.size)
		return nil
	}))
}

// TestSnapshotReadyValidationWithoutAnIDSet checks what replaced the ready ID set: ready IDs must
// strictly increase, and a flight may not repeat a ready ID.
func TestSnapshotReadyValidationWithoutAnIDSet(t *testing.T) {
	build := func() (*Machine, *queueState) {
		m := &Machine{}
		declared := apply(t, m, QueueCommand{Kind: DeclareQueue, Queue: queueName})
		require.NoError(t, declared.Err())
		inc := declared.Queue.Incarnation
		require.NoError(t, apply(t, m, QueueCommand{Kind: OpenQueueSession, Queue: queueName, Incarnation: inc, Session: 1,
			Owner: coldOwner, Prefetch: 10, Consumer: true, Deadline: 10}).Err())
		for i := range 3 {
			require.NoError(t, apply(t, m, QueueCommand{Kind: PublishMessage, Queue: queueName, Incarnation: inc, Body: []byte{byte(i)}}).Err())
		}
		require.NoError(t, apply(t, m, QueueCommand{Kind: ClaimMessage, Queue: queueName, Incarnation: inc, Session: 1, Owner: coldOwner, Sequence: 1}).Err())
		return m, m.state.Queues[queueName]
	}
	m, q := build()
	require.NoError(t, (&machineState{}).validateQueue(q), "an untouched queue validates")
	m, q = build()
	q.Ready[0], q.Ready[1] = q.Ready[1], q.Ready[0]
	require.Error(t, m.state.validateQueue(q), "ready out of ID order")
	m, q = build()
	for attempt, flight := range q.Sessions[1].Flights {
		flight.ID = q.Ready[1].ID
		q.Sessions[1].Flights[attempt] = flight
	}
	require.Error(t, m.state.validateQueue(q), "a flight repeats a ready ID")
}

// TestTailRequeueAfterRestoreSplit: a replica that restores a snapshot splits head and tail at
// 16384 by count, while the log replica's head is deeper (requeues grew it), so the restored
// replica holds in its tail a message older than a live flight. Requeuing that flight is legal and
// must leave both replicas with the same replies and content.
func TestTailRequeueAfterRestoreSplit(t *testing.T) {
	const total = tailRouteDepth + 2
	p := newRevPair(t, QueueSpec{}, 1<<20, 2)
	for range total / 2 {
		p.publish([]PublishRecord{{Body: pattern(16, 1)}, {Body: pattern(16, 2)}}, "publish")
	}
	q := p.a.state.Queues[queueName]
	require.Equal(t, total, q.readyLen())
	// Session 1 takes all but the last message; session 2 takes the last.
	for len(p.flights[1]) < total-1 {
		p.claim(1, uint32(min(MaxClaimBatchMessages, total-1-len(p.flights[1]))), 0, "claim s1")
	}
	p.claim(2, 1, 0, "claim s2")
	require.Len(t, p.flights[2], 1)
	require.Zero(t, q.readyLen())
	// Session 1's channel closes: every one of its deliveries goes back, in order.
	release, err := EncodeCommand(QueueCommand{Kind: ReleaseQueueSession, Queue: queueName, Incarnation: p.inc, Session: 1, Owner: revOwner})
	require.NoError(t, err)
	p.both(release, nil, "release s1")
	require.Equal(t, total-1, len(q.Ready), "log replica: all requeued messages are in the head")
	require.Zero(t, q.tail.n)
	// Newer messages go to the log replica's tail. The restored replica puts its last requeued
	// (redelivered, so general) message in the tail ahead of them.
	p.publish([]PublishRecord{{Body: pattern(16, 3)}, {Body: pattern(16, 4)}, {Body: pattern(16, 5)}}, "publish past the head")
	require.Equal(t, 3, q.tail.n)

	p.restore()
	qb := p.b.state.Queues[queueName]
	t.Logf("log replica: head=%d tail=%d; restored replica: head=%d tail=%d tail.firstID=%d; flight ID=%d",
		len(q.Ready), q.tail.n, len(qb.Ready), qb.tail.n, qb.tail.firstID(), MessageID(total))
	p.compare("right after restore", true)

	// Session 2 nacks its one delivery with requeue.
	requeue := p.cmd(2, QueueCommand{Kind: RequeueMessage, Attempt: p.flights[2][0]})
	_, errA := revRun(p.a, requeue, nil)
	_, errB := revRun(p.b, requeue, nil)
	t.Logf("requeue: log replica err=%v; restored replica err=%v", errA, errB)
	t.Logf("restored replica after requeue: head=%d tail=%d", len(qb.Ready), qb.tail.n)
	require.NoError(t, errA)
	require.NoError(t, errB, "a legal requeue must not be a storage error on a replica that restored a snapshot")
	p.compare("after the requeue", true)
	// Both replicas drain to the same deliveries in ID order.
	for q.readyLen() != 0 {
		p.claim(2, MaxClaimBatchMessages, 0, "drain")
	}
	p.compare("drained", true)
}

// TestTailStandaloneRestartAfterRestoreSplit: the same split, reached by the standalone restart
// path. DiscardTransientMessages releases every session, requeueing its flights, and names no
// queue. The next command that names the queue, a checkpoint taken in between and its restore must
// all succeed, and the restored checkpoint must hold what the node holds.
func TestTailStandaloneRestartAfterRestoreSplit(t *testing.T) {
	const total = tailRouteDepth + 2
	p := newRevPair(t, QueueSpec{Durable: true}, 1<<20, 2)
	for range total / 2 {
		p.publish([]PublishRecord{{Body: pattern(16, 1)}, {Body: pattern(16, 2)}}, "publish")
	}
	for len(p.flights[1]) < total-1 {
		p.claim(1, uint32(min(MaxClaimBatchMessages, total-1-len(p.flights[1]))), 0, "claim s1")
	}
	p.claim(2, 1, 0, "claim s2")
	release, err := EncodeCommand(QueueCommand{Kind: ReleaseQueueSession, Queue: queueName, Incarnation: p.inc, Session: 1, Owner: revOwner})
	require.NoError(t, err)
	p.both(release, nil, "release s1")
	p.restore()

	discard, err := EncodeCommand(QueueCommand{Kind: DiscardTransientMessages})
	require.NoError(t, err)
	_, errDiscard := revRun(p.b, discard, nil)
	describe, err := EncodeCommand(QueueCommand{Kind: DescribeQueue, Queue: queueName, Incarnation: p.inc})
	require.NoError(t, err)
	_, errDescribe := revRun(p.b, describe, nil)
	t.Logf("restart of the restored node: DiscardTransientMessages err=%v; next DescribeQueue err=%v", errDiscard, errDescribe)
	// A checkpoint taken right after the restart.
	state, refs, err := p.b.CaptureRefSnapshot()()
	require.NoError(t, err)
	errRestore := (&Machine{}).RestoreRefs(state, refs, p.node.spanHolds())
	t.Logf("checkpoint taken between the two commands: restore err=%v", errRestore)
	require.NoError(t, errDiscard)
	require.NoError(t, errDescribe, "a read-only describe after a standalone restart must not be a storage error")
	require.NoError(t, errRestore, "a checkpoint taken after the restart must restore")
	restored := &Machine{}
	require.NoError(t, restored.RestoreRefs(state, refs, p.node.spanHolds()))
	restored.state.inlineBytes = maxInlineBodyBytes
	require.Equal(t, revDump(t, p.b, "restarted"), revDump(t, restored, "checkpoint"))
}

type revConfig struct {
	name     string
	spec     QueueSpec
	prefetch uint32
	dict     bool
	ttl      bool
	bytes    bool // compare snapshot bytes too
}

// TestReadyTailRestoreKeepsTailOnlyExpiries: when only packed tail records have expiries (bases,
// no map entries), a snapshot must still carry them and a restore must give them back.
func TestReadyTailRestoreKeepsTailOnlyExpiries(t *testing.T) {
	m := &Machine{}
	declared := apply(t, m, QueueCommand{Kind: DeclareQueue, Queue: queueName})
	require.NoError(t, declared.Err())
	m.state.inlineBytes = maxInlineBodyBytes
	var at int64
	publish := func(expires int64) {
		records := make([]PublishRecord, 64)
		for i := range records {
			records[i] = PublishRecord{Body: pattern(16, uint64(i)), ExpiresAtUnixMS: expires}
		}
		wire, err := EncodePublishBatchRecords(queueName, declared.Queue.Incarnation, records)
		require.NoError(t, err)
		_, err = m.ApplyJournaled(wire, false, &virtualSpanSource{start: at, end: at + int64(len(wire))})
		require.NoError(t, err)
		at += int64(len(wire))
	}
	for range tailRouteDepth / 64 {
		publish(0)
	}
	publish(1 << 50)
	q := m.state.Queues[queueName]
	require.Empty(t, q.expirations, "the tail keeps its expiries as run bases")
	require.Len(t, expiries(q), 64)
	state, refs, err := m.CaptureRefSnapshot()()
	require.NoError(t, err)
	restored := &Machine{}
	require.NoError(t, restored.RestoreRefs(state, refs, holdsFrom(func(start, end int64) (io.ReaderAt, func(), error) {
		return &virtualSpanSource{start: start, end: end}, func() {}, nil
	})))
	require.Equal(t, expiries(q), expiries(restored.state.Queues[queueName]))
}

// TestReadyTailRefillAllocations: a refill makes one slab of cold bodies, and the head's array is
// reused from one refill to the next, so draining the tail costs one allocation per chunk, not
// one per message.
func TestReadyTailRefillAllocations(t *testing.T) {
	const perSpan, chunks = 64, 6
	m := &Machine{}
	declared := apply(t, m, QueueCommand{Kind: DeclareQueue, Queue: queueName})
	require.NoError(t, declared.Err())
	m.state.inlineBytes = maxInlineBodyBytes
	wire, err := EncodePublishBatch(queueName, declared.Queue.Incarnation, coldBodies(perSpan, 16))
	require.NoError(t, err)
	for i := range int64((tailRouteDepth + chunks*tailChunkRecords) / perSpan) {
		at := i * int64(len(wire))
		_, err := m.ApplyJournaled(wire, false, &virtualSpanSource{start: at, end: at + int64(len(wire))})
		require.NoError(t, err)
	}
	q := m.state.Queues[queueName]
	require.Equal(t, chunks*tailChunkRecords, q.tail.n)
	for len(q.Ready) != 0 && q.tail.n == chunks*tailChunkRecords {
		q.popReadyHead() // the first refill sizes the head's array
	}
	before := q.tail.n
	// Mallocs counts the whole process, and a collection inside the window adds
	// allocations the refills did not make. With collection off for the window,
	// the count is the refills' alone.
	defer debug.SetGCPercent(debug.SetGCPercent(-1))
	var s0, s1 runtime.MemStats
	runtime.ReadMemStats(&s0)
	for q.tail.n != 0 {
		q.popReadyHead()
	}
	runtime.ReadMemStats(&s1)
	refills := before / tailChunkRecords
	perRefill := float64(s1.Mallocs-s0.Mallocs) / float64(refills)
	t.Logf("%d refills: %.1f allocations per refill of %d records", refills, perRefill, tailChunkRecords)
	require.LessOrEqual(t, perRefill, 64.0, "at most 64 allocations per refill")
	require.LessOrEqual(t, perRefill, float64(tailChunkRecords/refillSlab)+0.5, "one allocation per slab; the head's array is reused")
}

// TestReadyTailHeldMessagesDoNotPinRefills drains a deep tail and keeps one message in every
// tailChunkRecords: as an unacked flight, or as a pending dead letter. Refills share bodies in
// slabs, so a held message keeps its slab alive; the heap with the holders as they are must stay
// within twice the heap with each held body copied on its own, and one held message may keep at
// most 36 KiB.
func TestReadyTailHeldMessagesDoNotPinRefills(t *testing.T) {
	const chunks = 200
	for _, holder := range []string{"flight", "dead-letter"} {
		t.Run(holder, func(t *testing.T) {
			const perSpan, maxPinned = 64, 36 << 10
			m := &Machine{}
			spec := QueueSpec{}
			if holder == "dead-letter" {
				spec.DeadLetter = &DeadLetterPolicy{Exchange: "dlx"}
			}
			declared := apply(t, m, QueueCommand{Kind: DeclareQueue, Queue: queueName, QueueSpec: spec})
			require.NoError(t, declared.Err())
			inc := declared.Queue.Incarnation
			require.NoError(t, apply(t, m, QueueCommand{Kind: OpenQueueSession, Queue: queueName, Incarnation: inc, Session: 1,
				Owner: coldOwner, Prefetch: 1 << 24, Consumer: true, Deadline: 10}).Err())
			m.state.inlineBytes = maxInlineBodyBytes
			wire, err := EncodePublishBatch(queueName, inc, coldBodies(perSpan, 16))
			require.NoError(t, err)
			total := tailRouteDepth + chunks*tailChunkRecords
			var at int64
			for i := 0; i < total; i += perSpan {
				_, err := m.ApplyJournaled(wire, false, &virtualSpanSource{start: at, end: at + int64(len(wire))})
				require.NoError(t, err)
				at += int64(len(wire))
			}
			q := m.state.Queues[queueName]
			var seq uint64
			run := func(c QueueCommand) {
				seq++
				c.Queue, c.Incarnation, c.Session, c.Owner, c.Sequence = queueName, inc, 1, coldOwner, seq
				data, err := EncodeCommand(c)
				require.NoError(t, err)
				_, err = m.ApplyCommitted(data, false)
				require.NoError(t, err)
			}
			for q.readyLen() != 0 {
				run(QueueCommand{Kind: ClaimBatch, ClaimLimit: MaxClaimBatchMessages, ClaimBytes: MaxClaimBatchBytes})
			}
			var batch []AttemptID
			held := 0
			for attempt := AttemptID(1); attempt <= AttemptID(total); attempt++ {
				if attempt%tailChunkRecords == 7 {
					held++
					if holder == "dead-letter" {
						run(QueueCommand{Kind: DropMessage, Attempt: attempt, RejectedAt: 1_000_000_000_000})
					}
					continue
				}
				batch = append(batch, attempt)
				if len(batch) == MaxSettlementBatch {
					run(QueueCommand{Kind: SettleBatch, Settlement: AckMessage, Attempts: batch})
					batch = nil
				}
			}
			for _, attempt := range batch {
				run(QueueCommand{Kind: AckMessage, Attempt: attempt})
			}
			sess := q.Sessions[1]
			if holder == "flight" {
				require.Len(t, sess.Flights, held)
			} else {
				require.Empty(t, sess.Flights)
				require.Len(t, m.state.DeadLetters, held)
			}
			heap := func() uint64 {
				var s runtime.MemStats
				runtime.GC()
				runtime.ReadMemStats(&s)
				return s.HeapAlloc
			}
			asHeld := heap()
			// The baseline: every held body copied out on its own.
			for attempt, message := range sess.Flights {
				sess.Flights[attempt] = message.ownCold()
			}
			for id, entry := range m.state.DeadLetters {
				entry.Message = entry.Message.ownCold()
				m.state.DeadLetters[id] = entry
			}
			owned := heap()
			pinned := (float64(asHeld) - float64(owned)) / float64(held)
			t.Logf("%s: %d held, one per %d delivered: heap %.1f MiB as held, %.1f MiB with each body copied out; %.0f B pinned per held message",
				holder, held, tailChunkRecords, float64(asHeld)/(1<<20), float64(owned)/(1<<20), pinned)
			require.LessOrEqual(t, asHeld, 2*owned, "held messages cost at most twice their own bodies")
			require.LessOrEqual(t, pinned, float64(maxPinned), "one held message keeps at most a small slab")
			runtime.KeepAlive(m)
		})
	}
}

// TestReadyTailRefillDropsADeepHeadsArray (s2-review round 2): a requeue near the front of a deep
// head gives the head an array with room in front, 1.75 times the head. Once that head is
// consumed, refills of tailChunkRecords must not keep (and clear) that array.
func TestReadyTailRefillDropsADeepHeadsArray(t *testing.T) {
	const perSpan, deepHead = 64, 200_000
	m := &Machine{}
	declared := apply(t, m, QueueCommand{Kind: DeclareQueue, Queue: queueName})
	require.NoError(t, declared.Err())
	inc := declared.Queue.Incarnation
	require.NoError(t, apply(t, m, QueueCommand{Kind: OpenQueueSession, Queue: queueName, Incarnation: inc, Session: 1,
		Owner: coldOwner, Prefetch: 1 << 20, Consumer: true, Deadline: 10}).Err())
	m.state.inlineBytes = maxInlineBodyBytes
	// Messages with no journal source are not compactable: with an empty tail they all go to the head.
	plain, err := EncodePublishBatch(queueName, inc, coldBodies(perSpan, 16))
	require.NoError(t, err)
	for i := 0; i < deepHead; i += perSpan {
		_, err := m.ApplyCommitted(plain, false)
		require.NoError(t, err)
	}
	q := m.state.Queues[queueName]
	var at int64
	for i := 0; i < 4*tailChunkRecords; i += perSpan {
		_, err := m.ApplyJournaled(plain, false, &virtualSpanSource{start: at, end: at + int64(len(plain))})
		require.NoError(t, err)
		at += int64(len(plain))
	}
	require.Equal(t, deepHead, len(q.Ready))
	require.Equal(t, 4*tailChunkRecords, q.tail.n)
	var seq uint64
	run := func(c QueueCommand) {
		seq++
		c.Queue, c.Incarnation, c.Session, c.Owner, c.Sequence = queueName, inc, 1, coldOwner, seq
		data, err := EncodeCommand(c)
		require.NoError(t, err)
		_, err = m.ApplyCommitted(data, false)
		require.NoError(t, err)
	}
	// One delivery goes back to the front of the deep head.
	run(QueueCommand{Kind: ClaimMessage})
	run(QueueCommand{Kind: RequeueMessage, Attempt: 1})
	deep := cap(q.readyBuf)
	require.Greater(t, deep, deepHead, "the requeue gave the head an array with room in front")
	for q.tail.n > 2*tailChunkRecords {
		q.popReadyHead()
	}
	t.Logf("after one requeue the head's array held %d slots; after two refills it holds %d", deep, cap(q.readyBuf))
	require.LessOrEqual(t, cap(q.readyBuf), 2*tailChunkRecords, "a refilled head does not keep an array sized for a head long gone")
}
