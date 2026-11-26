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

func (s *spanSource) Retain() (io.ReaderAt, func(), error) {
	*s.retained++
	return s.Reader, func() { *s.released++ }, nil
}

type spanCounters struct{ retained, released int }

func (c *spanCounters) source(wire []byte, start, end, base int64) *spanSource {
	return &spanSource{Reader: bytes.NewReader(wire), start: start, end: end, base: base,
		retained: &c.retained, released: &c.released}
}

func upgradedMachine(t *testing.T) (*Machine, QueueCommand) {
	t.Helper()
	m, session := claimBatchFixture(t, 4)
	data, err := EncodeUpgradeMachine(MachineVersionIndexed)
	require.NoError(t, err)
	require.NoError(t, mustDecode(t, m.Apply(data)).Err())
	require.EqualValues(t, MachineVersionIndexed, m.MachineVersion())
	return m, session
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

func TestIndexedMachineAccepts64KiBBacklogBeyondLegacyCap(t *testing.T) {
	body := bytes.Repeat([]byte{0x5a}, 64<<10)
	wire := publishWire(t, body)
	const count = 1000 // 62.5 MiB, above the legacy 48 MiB cap of 768 bodies

	var counters spanCounters
	indexed, _ := upgradedMachine(t)
	for i := range count {
		response := publishJournaled(t, indexed, wire, counters.source(wire, 0, int64(len(wire)), 0))
		require.NoError(t, response.Err(), "publish %d", i)
	}
	require.EqualValues(t, count, indexed.state.messages)

	legacy, _ := claimBatchFixture(t, 4)
	accepted := 0
	for range count {
		response := publishJournaled(t, legacy, wire, counters.source(wire, 0, int64(len(wire)), 0))
		if response.Err() != nil {
			require.ErrorIs(t, response.Err(), ErrCapacity)
			break
		}
		accepted++
	}
	require.Equal(t, maxBodyBytes/len(body), accepted, "version 0 keeps the legacy body cap")
}

func TestVersionZeroSpanSourceDecidesCapacityLikeNilSource(t *testing.T) {
	body := bytes.Repeat([]byte{1}, 64<<10)
	wire := publishWire(t, body)
	var counters spanCounters
	withSpan, _ := claimBatchFixture(t, 4)
	plain, _ := claimBatchFixture(t, 4)
	for i := range 800 {
		a := publishJournaled(t, withSpan, wire, counters.source(wire, 0, int64(len(wire)), 0))
		b := publishJournaled(t, plain, wire, nil)
		require.Equal(t, b.Code, a.Code, "publish %d", i)
		require.Equal(t, b.Result, a.Result, "publish %d", i)
	}
	require.Equal(t, plain.state.bodies, withSpan.state.bodies)
	require.Equal(t, mustSnapshot(t, plain), mustSnapshot(t, withSpan), "version 0 v2 bytes are unchanged")
}

func TestEveryBodyGetsARefWithInlineCacheForSmallBodies(t *testing.T) {
	m, _ := upgradedMachine(t)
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
		require.NotNil(t, message.cold.lease)
	}
	require.Equal(t, small, ready[0].Body, "a small body keeps an inline cache")
	require.True(t, ready[0].inline)
	require.Empty(t, ready[1].Body)
	require.EqualValues(t, len(small), m.state.inlineBytes)
	require.EqualValues(t, len(large), m.state.coldBytes)
	require.Equal(t, 1, counters.retained, "both bodies share one lease on the span")
}

func TestInlineCacheStopsAtThePerShardBudget(t *testing.T) {
	m, _ := upgradedMachine(t)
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

	// A snapshot never loses or double counts the cache, and reads uncached bodies.
	reference, _ := claimBatchFixture(t, 4)
	for range count {
		require.NoError(t, publishJournaled(t, reference, wire, nil).Err())
	}
	m.state.Version = 0
	require.Equal(t, mustSnapshot(t, reference), mustSnapshot(t, m))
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
	refs, session := upgradedMachine(t)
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
	m, session := upgradedMachine(t)
	var counters spanCounters
	body := bytes.Repeat([]byte{2}, 40<<10)
	wire := publishWire(t, body)
	for range 3 {
		publishJournaled(t, m, wire, counters.source(wire, 0, int64(len(wire)), 0))
	}
	require.Equal(t, 1, counters.retained)
	require.Len(t, m.state.spanLeases, 1)
	require.Zero(t, counters.released)

	purge := session
	purge.Kind = PurgeQueue
	require.NoError(t, apply(t, m, purge).Err())
	require.Equal(t, 1, counters.released)
	require.Empty(t, m.state.spanLeases)

	other := counters.source(wire, 0, int64(len(wire)), 0)
	other.start = 5
	other.end = 5 + int64(len(wire))
	publishJournaled(t, m, wire, other)
	publishJournaled(t, m, wire, counters.source(wire, 0, int64(len(wire)), 0))
	require.Len(t, m.state.spanLeases, 2)
	m.ReleaseJournalSources()
	require.Empty(t, m.state.spanLeases)
	require.Equal(t, counters.retained, counters.released)
}

func TestIndexedMachineRejectsSourceWithoutJournalSpan(t *testing.T) {
	m, _ := upgradedMachine(t)
	wire := publishWire(t, []byte("body"))
	_, err := m.ApplyJournaled(wire, true, bytes.NewReader(wire))
	require.ErrorIs(t, err, errIndexedSourceNeedsSpan)
	require.Zero(t, m.state.messages)
	// A nil source stays valid, and a version 0 machine accepts any source.
	require.NoError(t, publishJournaled(t, m, wire, nil).Err())
	legacy, _ := claimBatchFixture(t, 4)
	require.NoError(t, publishJournaled(t, legacy, wire, bytes.NewReader(wire)).Err())
}

func TestZeroJournalSpanIsUnspanned(t *testing.T) {
	var counters spanCounters
	for _, size := range []int{1, 100, minJournalBodyBytes} {
		wire := publishWire(t, bytes.Repeat([]byte{7}, size))
		legacy, _ := claimBatchFixture(t, 4)
		require.NoError(t, publishJournaled(t, legacy, wire, counters.source(wire, 0, 0, 0)).Err(), "V0 publish of %d bytes", size)
		require.EqualValues(t, 1, legacy.state.messages)
		require.Empty(t, legacy.state.spanLeases)

		m, _ := upgradedMachine(t)
		_, err := m.ApplyJournaled(wire, true, counters.source(wire, 0, 0, 0))
		require.ErrorIs(t, err, errIndexedSourceNeedsSpan, "a V1 machine still needs a real span")
		require.Zero(t, m.state.messages)
	}
}

func TestInvalidJournalSpanIsAStorageError(t *testing.T) {
	m, _ := upgradedMachine(t)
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

func TestRetainSpanSharesOneRetain(t *testing.T) {
	m := &Machine{}
	calls := 0
	retain := func(start, end int64) (io.ReaderAt, func(), error) {
		calls++
		return bytes.NewReader(nil), func() { calls-- }, nil
	}
	a, err := m.state.retainSpan(10, 20, retain)
	require.NoError(t, err)
	b, err := m.state.retainSpan(10, 20, retain)
	require.NoError(t, err)
	require.Same(t, a, b)
	require.Equal(t, 1, calls)
	a.unref()
	b.unref()
	require.Zero(t, calls)
	require.Empty(t, m.state.spanLeases)
	_, err = m.state.retainSpan(5, 5, retain)
	require.Error(t, err)
}

// buildSettlementPair returns a machine whose queue holds a filler backlog past
// the inline budget, then an auto-assign session with four queued bodies.
func buildSettlementPair(t *testing.T, spanned bool) (*Machine, QueueCommand) {
	t.Helper()
	m := new(NewAssignmentMachine())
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

func TestSpanLeaseSharedAcrossBatch(t *testing.T) {
	m, session := upgradedMachine(t)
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
	require.Equal(t, 1, counters.retained)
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
		require.Zero(t, counters.released, "ack %d", i)
		session.Sequence++
		ack := session
		ack.Kind, ack.Attempt = AckMessage, attempt
		require.NoError(t, apply(t, m, ack).Err())
	}
	require.Equal(t, 1, counters.released)
	require.Empty(t, m.state.spanLeases)
	require.Zero(t, m.state.inlineBytes)
	require.Zero(t, m.state.coldBytes)
}

func TestSmallBodiesGetRefsAndBoundedHeapCopy(t *testing.T) {
	refs, session := upgradedMachine(t)
	plain, _ := claimBatchFixture(t, 4)
	data, err := EncodeUpgradeMachine(MachineVersionIndexed)
	require.NoError(t, err)
	require.NoError(t, mustDecode(t, plain.Apply(data)).Err())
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
	ready := refs.state.Queues[queueName].Ready
	require.Len(t, ready, count)
	for i, message := range ready {
		require.NotNil(t, message.cold, "message %d", i)
	}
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
}

func (p *differentialPair) same(what string, i int, want, got []byte) {
	p.t.Helper()
	if what == "auto settle" && !bytes.Equal(want, got) && p.largePage(mustDecode(p.t, want)) {
		// Page presence for bodies >= minJournalBodyBytes depends on whether a
		// replica holds them by ref or on the heap. The page is not
		// replicated state, so only the rest of the reply must match.
		a, b := mustDecode(p.t, want), mustDecode(p.t, got)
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

func runRefsLocalOnly(t *testing.T, version uint8) {
	rng := rand.New(rand.NewPCG(1, 2))
	p := &differentialPair{t: t, refs: new(NewAssignmentMachine()), plain: new(NewAssignmentMachine())}
	if version > 0 {
		upgrade, err := EncodeUpgradeMachine(MachineVersionIndexed)
		require.NoError(t, err)
		for _, m := range []*Machine{p.refs, p.plain} {
			require.NoError(t, mustDecode(t, m.Apply(upgrade)).Err())
		}
	}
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
		}
		b := make([]byte, size)
		for j := range b {
			b[j] = byte(rng.Uint32())
		}
		return b
	}
	for i := range 5000 {
		switch rng.IntN(8) {
		case 0, 1:
			wire, err := EncodeCommand(QueueCommand{Kind: PublishMessage, Queue: queueName, Incarnation: p.auto.Incarnation, Body: body()})
			require.NoError(t, err)
			p.publish(i, wire)
		case 2:
			bodies := make([][]byte, 2+rng.IntN(6))
			for j := range bodies {
				bodies[j] = body()
			}
			wire, err := EncodePublishBatch(queueName, p.auto.Incarnation, bodies)
			require.NoError(t, err)
			p.publish(i, wire)
		case 3:
			p.manual.Sequence++
			wire := claimBatchRequest(t, p.manual, uint32(1+rng.IntN(8)), MaxClaimBatchBytes)
			for _, d := range mustDecode(t, p.committed("claim batch", i, wire)).Deliveries {
				p.held = append(p.held, d.Attempt)
			}
		case 4:
			p.manual.Sequence++
			c := p.manual
			c.Kind = ClaimMessage
			wire, err := EncodeCommand(c)
			require.NoError(t, err)
			if attempt := mustDecode(t, p.committed("claim", i, wire)).Result.Delivery.Attempt; attempt != 0 {
				p.held = append(p.held, attempt)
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
			}
			wire, err := EncodeCommand(c)
			require.NoError(t, err)
			p.committed("auto settle", i, wire)
		}
	}
	require.NotEmpty(t, p.refs.state.Queues[queueName].Sessions)
	if version == 0 {
		require.Equal(t, mustSnapshot(t, p.plain), mustSnapshot(t, p.refs))
	}
}

func TestRefsLocalOnly(t *testing.T) {
	t.Run("version0", func(t *testing.T) { runRefsLocalOnly(t, 0) })
	t.Run("version1", func(t *testing.T) { runRefsLocalOnly(t, 1) })
}
