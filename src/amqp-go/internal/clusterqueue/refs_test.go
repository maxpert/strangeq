package clusterqueue

import (
	"bytes"
	"hash/crc32"
	"io"
	"math/rand/v2"
	"testing"

	"github.com/maxpert/amqp-go/internal/clusterproposal"
	"github.com/stretchr/testify/require"
)

// spanSource is a command source that also implements JournalSpan and Retain,
// the way the journal-backed Raft sources do.
type spanSource struct {
	*bytes.Reader
	start, end, base int64
	retained         *int
	released         *int
}

func (s *spanSource) JournalSpan() (int64, int64, int64) { return s.start, s.end, s.base }

func (s *spanSource) SpanHolds() clusterproposal.SpanHolds {
	return counterHolds{retained: s.retained, released: s.released}
}

type spanCounters struct{ retained, released int }

func (c *spanCounters) source(wire []byte, start, end, base int64) *spanSource {
	return &spanSource{Reader: bytes.NewReader(wire), start: start, end: end, base: base,
		retained: &c.retained, released: &c.released}
}

func mustDecode(t *testing.T, reply []byte) QueueResponse {
	t.Helper()
	response, err := DecodeResponse(reply)
	require.NoError(t, err)
	return response
}

func publishWire(t *testing.T, body []byte) []byte {
	t.Helper()
	wire, err := EncodeCommand(QueueCommand{Kind: PublishMessage, Queue: queueName, Body: body})
	require.NoError(t, err)
	return wire
}

func publishJournaled(t *testing.T, m *Machine, wire []byte, source io.ReaderAt) QueueResponse {
	t.Helper()
	reply, err := m.ApplyJournaled(wire, true, source)
	require.NoError(t, err)
	return mustDecode(t, reply)
}

func TestMachineAccepts64KiBBacklogBeyondTheOldCap(t *testing.T) {
	body := bytes.Repeat([]byte{0x5a}, 64<<10)
	wire := publishWire(t, body)
	const count = 1000 // 62.5 MiB, above the old 48 MiB cap of 768 bodies

	var counters spanCounters
	m, _ := claimBatchFixture(t, 4)
	for i := range count {
		response := publishJournaled(t, m, wire, counters.source(wire, 0, int64(len(wire)), 0))
		require.NoError(t, response.Err(), "publish %d", i)
	}
	require.EqualValues(t, count, m.state.messages)
}

func TestEveryBodyGetsARefWithInlineCacheForSmallBodies(t *testing.T) {
	m, _ := claimBatchFixture(t, 4)
	small, large := []byte("tiny"), bytes.Repeat([]byte{7}, 40<<10)
	var counters spanCounters
	smallWire := publishWire(t, small)
	largeWire := publishWire(t, large)
	// Span [100, 100000), source offset 0 is journal position 130.
	publishJournaled(t, m, smallWire, counters.source(smallWire, 100, 100000, 130))
	publishJournaled(t, m, largeWire, counters.source(largeWire, 100, 100000, 130))

	ready := m.state.Queues[queueName].Ready
	require.Len(t, ready, 2)
	for i, body := range [][]byte{small, large} {
		message := ready[i]
		require.NotNil(t, message.cold)
		wire := [][]byte{smallWire, largeWire}[i]
		offset := bytes.Index(wire, body)
		require.Equal(t, clusterproposal.BodyRef{
			SpanStart: 100, SpanEnd: 100000, Offset: uint32(30 + offset), Size: uint32(len(body)),
			CRC: crc32.Checksum(body, journalBodyChecksum),
		}, message.cold.ref)
		require.True(t, message.cold.held)
	}
	require.Equal(t, small, ready[0].Body, "a small body keeps an inline cache")
	require.True(t, ready[0].inline)
	require.Empty(t, ready[1].Body)
	require.EqualValues(t, len(small), m.state.inlineBytes)
	require.EqualValues(t, len(large), m.state.coldBytes)
	require.Equal(t, 2, counters.retained, "each body holds the span once (I2: refs equal bodies plus heads)")
}

func TestInlineCacheStopsAtThePerShardBudget(t *testing.T) {
	m, _ := claimBatchFixture(t, 4)
	body := bytes.Repeat([]byte{9}, 30<<10)
	wire := publishWire(t, body)
	var counters spanCounters
	count := maxInlineBodyBytes/len(body) + 3
	for range count {
		require.NoError(t, publishJournaled(t, m, wire, counters.source(wire, 0, int64(len(wire)), 0)).Err())
	}
	require.LessOrEqual(t, m.state.inlineBytes, uint64(maxInlineBodyBytes))
	ready := m.state.Queues[queueName].Ready
	inline := 0
	for _, message := range ready {
		if message.inline {
			inline++
			continue
		}
		require.Empty(t, message.Body)
		require.NotNil(t, message.cold)
	}
	require.Equal(t, maxInlineBodyBytes/len(body), inline)
	require.EqualValues(t, (count-inline)*len(body), m.state.coldBytes)

	// A snapshot never loses or double counts the cache.
	state, refs := capture(t, m)
	require.Len(t, refs, count, "every body travels as a ref, cached or not")
	require.Less(t, len(state), count*len(body)/10, "no body bytes are written")
	require.EqualValues(t, maxInlineBodyBytes/len(body), inlineCount(m))
}

func inlineCount(m *Machine) int {
	n := 0
	for _, message := range m.state.Queues[queueName].Ready {
		if message.inline {
			n++
		}
	}
	return n
}

func TestDeliveriesAreIdenticalWithAndWithoutRefs(t *testing.T) {
	bodies := [][]byte{[]byte("a"), bytes.Repeat([]byte{3}, 33<<10), bytes.Repeat([]byte{4}, 100)}
	refs, session := claimBatchFixture(t, 4)
	plain, _ := claimBatchFixture(t, 4)
	var counters spanCounters
	for _, body := range bodies {
		wire := publishWire(t, body)
		a := publishJournaled(t, refs, wire, counters.source(wire, 10, 10+int64(len(wire)), 10))
		b := publishJournaled(t, plain, wire, nil)
		require.Equal(t, b, a)
	}
	session.Sequence = 1
	claim := claimBatchRequest(t, session, 3, 1<<20)
	want, err := plain.ApplyCommitted(claim, true)
	require.NoError(t, err)
	// The claim is read through the journal sources the bodies were published from.
	got, err := refs.ApplyCommitted(claim, true)
	require.NoError(t, err)
	require.Equal(t, want, got)
}

func TestSpanLeasesReleaseWhenLastBodyLeaves(t *testing.T) {
	m, session := claimBatchFixture(t, 4)
	var counters spanCounters
	body := bytes.Repeat([]byte{2}, 40<<10)
	wire := publishWire(t, body)
	for range 3 {
		publishJournaled(t, m, wire, counters.source(wire, 0, int64(len(wire)), 0))
	}
	require.Equal(t, 3, counters.retained, "one hold per body")
	require.Len(t, journalHolds(m), 1)
	require.Zero(t, counters.released)

	purge := session
	purge.Kind = PurgeQueue
	require.NoError(t, apply(t, m, purge).Err())
	require.Equal(t, 3, counters.released)
	require.Empty(t, journalHolds(m))

	other := counters.source(wire, 0, int64(len(wire)), 0)
	other.start = 5
	other.end = 5 + int64(len(wire))
	publishJournaled(t, m, wire, other)
	publishJournaled(t, m, wire, counters.source(wire, 0, int64(len(wire)), 0))
	require.Len(t, journalHolds(m), 2)
	m.ReleaseJournalSources()
	require.Equal(t, 5, counters.retained)
	require.Equal(t, counters.retained, counters.released, "the journal gets every hold back")
}

func TestMachineRejectsSourceWithoutJournalSpan(t *testing.T) {
	m, _ := claimBatchFixture(t, 4)
	wire := publishWire(t, []byte("body"))
	_, err := m.ApplyJournaled(wire, true, bytes.NewReader(wire))
	require.ErrorIs(t, err, errIndexedSourceNeedsSpan)
	require.Zero(t, m.state.messages)
	// A nil source stays valid.
	require.NoError(t, publishJournaled(t, m, wire, nil).Err())
}

func TestZeroJournalSpanIsUnspanned(t *testing.T) {
	var counters spanCounters
	for _, size := range []int{1, 100, minJournalBodyBytes} {
		wire := publishWire(t, bytes.Repeat([]byte{7}, size))
		m, _ := claimBatchFixture(t, 4)
		_, err := m.ApplyJournaled(wire, true, counters.source(wire, 0, 0, 0))
		require.ErrorIs(t, err, errIndexedSourceNeedsSpan, "a publish of %d bytes needs a real span", size)
		require.Zero(t, m.state.messages)
	}
}

func TestInvalidJournalSpanIsAStorageError(t *testing.T) {
	m, _ := claimBatchFixture(t, 4)
	wire := publishWire(t, []byte("body"))
	var counters spanCounters
	for _, source := range []*spanSource{
		counters.source(wire, -1, 100, 0),
		counters.source(wire, 10, 10, 10),
		counters.source(wire, 0, 4, 0),
		counters.source(wire, 50, 1000, 0),
	} {
		_, err := m.ApplyJournaled(wire, true, source)
		require.Error(t, err)
	}
	require.Zero(t, m.state.messages)
	require.Zero(t, counters.retained)
}

// TestRetainSpanTakesOneHoldPerCall: every retain takes its own journal hold, the releases of one
// span merge into one queued hold, and a flush gives them back in one call. A source without span
// holds is not held.
func TestRetainSpanTakesOneHoldPerCall(t *testing.T) {
	m := &Machine{}
	var counters spanCounters
	source := &spanSource{start: 10, end: 20, retained: &counters.retained, released: &counters.released}
	for range 2 {
		held, err := m.state.retainSpan(source, 10, 20)
		require.NoError(t, err)
		require.True(t, held)
	}
	require.Equal(t, 2, counters.retained)
	m.state.releaseSpan(10, 20)
	m.state.releaseSpan(10, 20)
	require.Equal(t, []clusterproposal.SpanHold{{Start: 10, End: 20, N: 2}}, m.state.pending)
	require.Zero(t, counters.released, "a release waits for the flush")
	require.NoError(t, m.state.flushHolds())
	require.Equal(t, 2, counters.released)
	require.Empty(t, m.state.pending)
	held, err := m.state.retainSpan(bytes.NewReader(nil), 10, 20)
	require.NoError(t, err)
	require.False(t, held)
}

// buildSettlementPair returns a machine whose queue holds a filler backlog past
// the inline budget, then an auto-assign session with four queued bodies.
func buildSettlementPair(t *testing.T, spanned bool) (*Machine, QueueCommand) {
	t.Helper()
	m := new(Machine)
	var counters spanCounters
	publish := func(queue string, body []byte) {
		wire, err := EncodeCommand(QueueCommand{Kind: PublishMessage, Queue: queue, Body: body})
		require.NoError(t, err)
		var source io.ReaderAt
		if spanned {
			source = counters.source(wire, 0, int64(len(wire)), 0)
		}
		require.NoError(t, publishJournaled(t, m, wire, source).Err())
	}
	require.NoError(t, apply(t, m, QueueCommand{Kind: DeclareQueue, Queue: "filler"}).Err())
	declared := apply(t, m, QueueCommand{Kind: DeclareQueue, Queue: queueName})
	for range maxInlineBodyBytes/1024 + 1 {
		publish("filler", bytes.Repeat([]byte{1}, 1024))
	}
	open := QueueCommand{Kind: OpenQueueSession, Queue: queueName, Incarnation: declared.Queue.Incarnation,
		Session: 1, Owner: "registered", Prefetch: 2, Consumer: true, AutoAssign: true, Deadline: 100}
	require.NoError(t, apply(t, m, open).Err())
	for _, body := range []string{"first", "second", "third", "fourth"} {
		publish(queueName, []byte(body))
	}
	return m, open
}

func TestSettlementPageIgnoresInlineBudget(t *testing.T) {
	refs, open := buildSettlementPair(t, true)
	plain, _ := buildSettlementPair(t, false)
	first, after := readRegisteredAssignments(t, plain, open, 0)
	ack := QueueCommand{Kind: AckMessage, Queue: queueName, Incarnation: open.Incarnation, Session: 1,
		Owner: open.Owner, Sequence: 1, Attempt: first[0].Attempt, AssignmentAfter: &after}
	data, err := EncodeCommand(ack)
	require.NoError(t, err)
	want := plain.Apply(data)
	require.NotNil(t, mustDecode(t, want).AssignmentAfter)
	require.Equal(t, want, refs.Apply(data), "the page must not depend on the local inline budget")
}

func TestSpanHeldOncePerBodyAcrossBatch(t *testing.T) {
	m, session := claimBatchFixture(t, 4)
	m.state.Queues[queueName].Sessions[1].Prefetch = 64
	var counters spanCounters
	bodies := make([][]byte, 64)
	for i := range bodies {
		bodies[i] = bytes.Repeat([]byte{byte(i)}, 100+i)
		if i%16 == 0 {
			bodies[i] = bytes.Repeat([]byte{byte(i)}, 40<<10)
		}
	}
	batch, err := EncodePublishBatch(queueName, session.Incarnation, bodies)
	require.NoError(t, err)
	require.NoError(t, publishJournaled(t, m, batch, counters.source(batch, 0, int64(len(batch)), 0)).Err())
	require.Equal(t, len(bodies), counters.retained, "one hold per body")
	var attempts []AttemptID
	for len(attempts) < len(bodies) {
		session.Sequence++
		reply, err := m.ApplyCommitted(claimBatchRequest(t, session, MaxClaimBatchMessages, MaxClaimBatchBytes), true)
		require.NoError(t, err)
		claimed := mustDecode(t, reply)
		require.NotEmpty(t, claimed.Deliveries)
		for _, d := range claimed.Deliveries {
			require.Equal(t, bodies[len(attempts)], d.Body)
			attempts = append(attempts, d.Attempt)
		}
	}
	for i, attempt := range attempts {
		require.Equal(t, i, counters.released, "ack %d gives back its body's hold at once", i)
		session.Sequence++
		ack := session
		ack.Kind, ack.Attempt = AckMessage, attempt
		require.NoError(t, apply(t, m, ack).Err())
	}
	require.Equal(t, len(bodies), counters.released)
	require.Empty(t, journalHolds(m))
	require.Zero(t, m.state.inlineBytes)
	require.Zero(t, m.state.coldBytes)
}

func TestSmallBodiesGetRefsAndBoundedHeapCopy(t *testing.T) {
	refs, session := claimBatchFixture(t, 4)
	plain, _ := claimBatchFixture(t, 4)
	refs.state.Queues[queueName].Sessions[1].Prefetch = 64
	plain.state.Queues[queueName].Sessions[1].Prefetch = 64

	var counters spanCounters
	count := (20 << 20) / 1024
	for i := range count {
		body := bytes.Repeat([]byte{byte(i)}, 1024)
		body[0], body[1] = byte(i>>8), byte(i)
		wire := publishWire(t, body)
		require.NoError(t, publishJournaled(t, refs, wire, counters.source(wire, 0, int64(len(wire)), 0)).Err())
		require.NoError(t, publishJournaled(t, plain, wire, nil).Err())
	}
	q := refs.state.Queues[queueName]
	require.Equal(t, count, q.readyLen())
	i := 0
	hasRef := func(message messageState) error {
		require.NotNil(t, message.cold, "message %d", i)
		i++
		return nil
	}
	for _, message := range q.Ready {
		require.NoError(t, hasRef(message))
	}
	require.NoError(t, q.tail.each(hasRef))
	require.LessOrEqual(t, refs.state.inlineBytes, uint64(maxInlineBodyBytes))

	claimed := 0
	for claimed < count {
		session.Sequence++
		claim := claimBatchRequest(t, session, MaxClaimBatchMessages, MaxClaimBatchBytes)
		want, err := plain.ApplyCommitted(claim, true)
		require.NoError(t, err)
		got, err := refs.ApplyCommitted(claim, true)
		require.NoError(t, err)
		wantReply, gotReply := mustDecode(t, want), mustDecode(t, got)
		require.NotEmpty(t, gotReply.Deliveries)
		require.Len(t, gotReply.Deliveries, len(wantReply.Deliveries))
		for i, d := range gotReply.Deliveries {
			require.Equal(t, wantReply.Deliveries[i].Body, d.Body, "claimed %d", claimed+i)
		}
		claimed += len(gotReply.Deliveries)
		for _, d := range gotReply.Deliveries {
			session.Sequence++
			ack := session
			ack.Kind, ack.Attempt = AckMessage, d.Attempt
			require.NoError(t, apply(t, refs, ack).Err())
			require.NoError(t, apply(t, plain, ack).Err())
		}
	}
}

type differentialPair struct {
	t            *testing.T
	refs, plain  *Machine
	counters     spanCounters
	auto, manual QueueCommand
	held         []AttemptID
	hits         map[string]int // each regime the run reached, see TestRefsLocalOnly
}

func (p *differentialPair) same(what string, i int, want, got []byte) {
	p.t.Helper()
	if what == "auto settle" && !bytes.Equal(want, got) && p.largePage(mustDecode(p.t, want)) {
		// Page presence for bodies >= minJournalBodyBytes depends on whether a
		// replica holds them by ref or on the heap. The page is not
		// replicated state, so only the rest of the reply must match.
		a, b := mustDecode(p.t, want), mustDecode(p.t, got)
		p.hits["ref-held page skipped"]++
		require.Nil(p.t, b.AssignmentAfter, "%s %d: a ref-held large body skips the page", what, i)
		require.Empty(p.t, b.AssignmentPage)
		a.AssignmentAfter, a.AssignmentPage, a.assignmentPageEncode, a.assignmentPageBytes = nil, nil, nil, 0
		wantBytes, err := encodeQueueReply(a)
		require.NoError(p.t, err)
		gotBytes, err := encodeQueueReply(b)
		require.NoError(p.t, err)
		require.Equal(p.t, wantBytes, gotBytes, "%s %d", what, i)
		return
	}
	require.Equal(p.t, want, got, "%s %d: the reply must not depend on refs", what, i)
	a, errA := DecodeResponse(want)
	b, errB := DecodeResponse(got)
	if errA == nil && errB == nil {
		require.Equal(p.t, a.Result.Delivery.Body, b.Result.Delivery.Body, "%s %d", what, i)
		require.Equal(p.t, len(a.Deliveries), len(b.Deliveries), "%s %d", what, i)
		for j := range a.Deliveries {
			require.Equal(p.t, a.Deliveries[j].Body, b.Deliveries[j].Body, "%s %d delivery %d", what, i, j)
		}
	}
}

// largePage reports whether the page the plain machine just returned holds a
// body >= minJournalBodyBytes.
func (p *differentialPair) largePage(reply QueueResponse) bool {
	if reply.AssignmentAfter == nil {
		return false
	}
	command := QueueCommand{Queue: p.auto.Queue, Incarnation: p.auto.Incarnation, Session: p.auto.Session,
		Owner: p.auto.Owner, ClaimLimit: MaxClaimBatchMessages, ClaimBytes: MaxSettlementAssignmentPageBytes}
	deliveries, _, err := p.plain.ReadAssignments(command, *reply.AssignmentAfter)
	require.NoError(p.t, err)
	for _, d := range deliveries {
		if len(d.Body) >= minJournalBodyBytes {
			return true
		}
	}
	return false
}

func (p *differentialPair) publish(i int, wire []byte) {
	p.t.Helper()
	want, errA := p.plain.ApplyJournaled(wire, true, nil)
	got, errB := p.refs.ApplyJournaled(wire, true, p.counters.source(wire, 0, int64(len(wire)), 0))
	require.Equal(p.t, errA == nil, errB == nil, "publish %d", i)
	p.same("publish", i, want, got)
}

func (p *differentialPair) committed(what string, i int, wire []byte) []byte {
	p.t.Helper()
	want, errA := p.plain.ApplyCommitted(wire, true)
	got, errB := p.refs.ApplyCommitted(wire, true)
	require.Equal(p.t, errA == nil, errB == nil, "%s %d", what, i)
	p.same(what, i, want, got)
	return want
}

func settleName(kind QueueCommandKind) string {
	if kind == RequeueMessage {
		return "requeue"
	}
	return "ack"
}

func TestRefsLocalOnly(t *testing.T) {
	rng := rand.New(rand.NewPCG(1, 2))
	steps := 5000
	if testing.Short() {
		steps = 600
	}
	p := &differentialPair{t: t, refs: new(Machine), plain: new(Machine), hits: map[string]int{}}
	both := func(c QueueCommand) QueueResponse {
		data, err := EncodeCommand(c)
		require.NoError(t, err)
		want, got := p.plain.Apply(data), p.refs.Apply(data)
		require.Equal(t, want, got)
		return mustDecode(t, want)
	}
	require.NoError(t, both(QueueCommand{Kind: DeclareQueue, Queue: "filler"}).Err())
	declared := both(QueueCommand{Kind: DeclareQueue, Queue: queueName})
	require.NoError(t, declared.Err())
	filler := bytes.Repeat([]byte{1}, 1024)
	for range maxInlineBodyBytes/len(filler) + 1 {
		wire, err := EncodeCommand(QueueCommand{Kind: PublishMessage, Queue: "filler", Body: filler})
		require.NoError(t, err)
		p.publish(-1, wire)
	}
	p.auto = QueueCommand{Queue: queueName, Incarnation: declared.Queue.Incarnation, Session: 1, Owner: "auto"}
	open := p.auto
	open.Kind, open.Prefetch, open.Consumer, open.AutoAssign, open.Deadline = OpenQueueSession, 3, true, true, 100
	require.NoError(t, both(open).Err())
	p.manual = QueueCommand{Queue: queueName, Incarnation: declared.Queue.Incarnation, Session: 2, Owner: "manual"}
	open = p.manual
	open.Kind, open.Prefetch, open.Consumer, open.Deadline = OpenQueueSession, 8, true, 100
	require.NoError(t, both(open).Err())

	body := func() []byte {
		size := 900 + rng.IntN(300)
		if rng.IntN(4) == 0 {
			size = 32<<10 + rng.IntN(8<<10)
			p.hits["large body"]++
		}
		b := make([]byte, size)
		for j := range b {
			b[j] = byte(rng.Uint32())
		}
		return b
	}
	for i := range steps {
		switch rng.IntN(8) {
		case 0, 1:
			wire, err := EncodeCommand(QueueCommand{Kind: PublishMessage, Queue: queueName, Incarnation: p.auto.Incarnation, Body: body()})
			require.NoError(t, err)
			p.publish(i, wire)
			p.hits["publish"]++
		case 2:
			bodies := make([][]byte, 2+rng.IntN(6))
			for j := range bodies {
				bodies[j] = body()
			}
			wire, err := EncodePublishBatch(queueName, p.auto.Incarnation, bodies)
			require.NoError(t, err)
			p.publish(i, wire)
			p.hits["publish batch"]++
		case 3:
			p.manual.Sequence++
			wire := claimBatchRequest(t, p.manual, uint32(1+rng.IntN(8)), MaxClaimBatchBytes)
			for _, d := range mustDecode(t, p.committed("claim batch", i, wire)).Deliveries {
				p.held = append(p.held, d.Attempt)
				p.hits["claim batch delivery"]++
			}
		case 4:
			p.manual.Sequence++
			c := p.manual
			c.Kind = ClaimMessage
			wire, err := EncodeCommand(c)
			require.NoError(t, err)
			if attempt := mustDecode(t, p.committed("claim", i, wire)).Result.Delivery.Attempt; attempt != 0 {
				p.held = append(p.held, attempt)
				p.hits["claim delivery"]++
			}
		case 5, 6:
			if len(p.held) == 0 {
				continue
			}
			k := rng.IntN(len(p.held))
			c := p.manual
			p.manual.Sequence++
			c.Sequence = p.manual.Sequence
			c.Kind, c.Attempt = AckMessage, p.held[k]
			if rng.IntN(3) == 0 {
				c.Kind = RequeueMessage
			}
			p.held = append(p.held[:k], p.held[k+1:]...)
			wire, err := EncodeCommand(c)
			require.NoError(t, err)
			p.committed("settle", i, wire)
			p.hits["manual "+settleName(c.Kind)]++
		case 7:
			first, after := readRegisteredAssignments(t, p.plain, p.auto, 0)
			if len(first) == 0 {
				continue
			}
			p.auto.Sequence++
			c := p.auto
			c.Kind, c.Attempt = AckMessage, first[0].Attempt
			if rng.IntN(4) == 0 {
				c.Kind = RequeueMessage
			}
			if c.Kind == AckMessage && rng.IntN(5) != 0 {
				c.AssignmentAfter = &after
				p.hits["auto ack with assignment page"]++
			}
			wire, err := EncodeCommand(c)
			require.NoError(t, err)
			p.committed("auto settle", i, wire)
			p.hits["auto "+settleName(c.Kind)]++
		}
	}
	require.NotEmpty(t, p.refs.state.Queues[queueName].Sessions)
	if p.counters.retained > 0 {
		p.hits["body ref retained"]++
	}
	for _, regime := range []string{"publish", "publish batch", "large body", "claim batch delivery", "claim delivery",
		"manual ack", "manual requeue", "auto ack", "auto requeue", "auto ack with assignment page", "ref-held page skipped", "body ref retained"} {
		require.NotZero(t, p.hits[regime], "the run never reached %q: %v", regime, p.hits)
	}
}
