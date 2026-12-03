package clusterqueue

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"testing"

	"github.com/maxpert/amqp-go/internal/clusterpayload"
	"github.com/maxpert/amqp-go/internal/clusterproposal"
	"github.com/stretchr/testify/require"
)

// fakeJournal is a flat journal. Every command gets its own span, and a span
// reader has offset 0 at the span start, as the production retain does.
type fakeJournal struct {
	data               []byte
	retained, released int
	failRetainAt       int // 1-based retain call that fails; 0 never fails
	onRelease          func()
	calls              int
	holds              *retainHolds
}

// journalSource is a spanSource whose releases also reach the journal's hook.
type journalSource struct {
	*spanSource
	journal *fakeJournal
}

func (s journalSource) SpanHolds() clusterproposal.SpanHolds { return s.journal.spanHolds() }

// spanHolds is the journal's one SpanHolds, which its sources and restores share.
func (j *fakeJournal) spanHolds() *retainHolds {
	if j.holds == nil {
		j.holds = holdsFrom(j.retain)
	}
	return j.holds
}

func (j *fakeJournal) source(wire []byte) journalSource {
	start := int64(len(j.data))
	j.data = append(j.data, wire...)
	return journalSource{journal: j, spanSource: &spanSource{Reader: bytes.NewReader(wire), start: start,
		end: start + int64(len(wire)), base: start, retained: &j.retained, released: &j.released}}
}

func (j *fakeJournal) retain(start, end int64) (io.ReaderAt, func(), error) {
	j.calls++
	if j.failRetainAt != 0 && j.calls == j.failRetainAt {
		return nil, nil, errors.New("injected retain failure")
	}
	j.retained++
	return bytes.NewReader(j.data[start:end]), func() {
		j.released++
		if j.onRelease != nil {
			j.onRelease()
		}
	}, nil
}

func (j *fakeJournal) live() int { return j.retained - j.released }

func applyWire(t *testing.T, m *Machine, wire []byte, source io.ReaderAt) []byte {
	t.Helper()
	reply, err := m.ApplyJournaled(wire, true, source)
	require.NoError(t, err)
	return reply
}

func capture(t *testing.T, m *Machine) ([]byte, []clusterproposal.BodyRef) {
	t.Helper()
	state, refs, err := m.CaptureRefSnapshot()()
	require.NoError(t, err)
	return state, refs
}

func goldenBody(size, fill, i int) []byte {
	body := make([]byte, size)
	for j := range body {
		body[j] = byte(fill + (j*7+i)%13)
	}
	return body
}

// goldenWires is a small script over three queues: a dead-letter queue with two consumers, a
// plain one, and a scratch queue. It holds in-flight, requeued, dropped and packed messages.
func goldenWires(t *testing.T) [][]byte {
	t.Helper()
	var wires [][]byte
	add := func(c QueueCommand) {
		wire, err := EncodeCommand(c)
		require.NoError(t, err)
		wires = append(wires, wire)
	}
	incarnation := map[string]QueueID{"jobs": 1, "plain": 2, "scratch": 3}
	for _, c := range []QueueCommand{
		{Kind: DeclareQueue, Queue: "jobs", QueueSpec: QueueSpec{Durable: true,
			DeadLetter: &DeadLetterPolicy{Exchange: "dlx", RoutingKey: "dead", HasRoutingKey: true}}},
		{Kind: DeclareQueue, Queue: "plain", QueueSpec: QueueSpec{Durable: true}},
		{Kind: DeclareQueue, Queue: "scratch"},
	} {
		add(c)
	}
	open := func(queue string, session SessionID, owner string, prefetch uint32) {
		add(QueueCommand{Kind: OpenQueueSession, Queue: queue, Incarnation: incarnation[queue], Session: session,
			Owner: owner, Prefetch: prefetch, Consumer: true, Deadline: 1000})
	}
	open("jobs", 1, "c1", 4)
	open("jobs", 2, "c2", 4)
	open("plain", 1, "p1", 2)
	publish := func(queue string, size, fill, count int) {
		for i := range count {
			add(QueueCommand{Kind: PublishMessage, Queue: queue, Body: goldenBody(size, fill, i)})
		}
	}
	publish("jobs", 1024, 1, 3)
	publish("jobs", 40960, 2, 2)
	packed := bytes.Repeat([]byte("ABCD"), 65536/4)
	header := make([]byte, 21)
	header[0] = clusterpayload.PackedEnvelope
	binary.BigEndian.PutUint32(header[3:7], 14)
	binary.BigEndian.PutUint64(header[11:19], uint64(len(packed)))
	wire, err := EncodePublishCommand("jobs", incarnation["jobs"],
		PublishRecord{Prefix: header, Body: clusterpayload.Pack(packed), Packed: true})
	require.NoError(t, err)
	wires = append(wires, wire)
	publish("jobs", 1024, 3, 2)
	publish("plain", 1024, 4, 2)
	publish("scratch", 40960, 5, 1)

	sequence := map[[2]any]uint64{}
	owners := map[[2]any]string{{"jobs", SessionID(1)}: "c1", {"jobs", SessionID(2)}: "c2", {"plain", SessionID(1)}: "p1"}
	session := func(queue string, id SessionID, kind QueueCommandKind) QueueCommand {
		key := [2]any{queue, id}
		sequence[key]++
		return QueueCommand{Kind: kind, Queue: queue, Incarnation: incarnation[queue], Session: id,
			Owner: owners[key], Sequence: sequence[key]}
	}
	claim := func(queue string, id SessionID, count int) {
		for range count {
			add(session(queue, id, ClaimMessage))
		}
	}
	claim("jobs", 1, 2)
	claim("jobs", 2, 2)
	requeue := session("jobs", 1, RequeueMessage)
	requeue.Attempt = 1
	add(requeue)
	claim("jobs", 1, 1)
	drop := session("jobs", 2, DropMessage)
	drop.Attempt, drop.RejectedAt = 3, 77
	add(drop)
	claim("plain", 1, 1)
	return wires
}

func goldenMachine(t *testing.T, j *fakeJournal) *Machine {
	t.Helper()
	m := &Machine{}
	for i, wire := range goldenWires(t) {
		var source io.ReaderAt
		if j != nil {
			source = j.source(wire)
		}
		require.NoError(t, mustDecode(t, applyWire(t, m, wire, source)).Err(), "step %d", i)
	}
	return m
}

type pageInfo struct{ start, length int }

// splitPages returns the header and the pages of v3 queue state.
func splitPages(t *testing.T, state []byte) (header []byte, pages []pageInfo) {
	t.Helper()
	require.Equal(t, refSnapshotFormat, state[0])
	hdrLen, n := binary.Uvarint(state[1:])
	at := 1 + n + int(hdrLen)
	header = state[1+n : at]
	for at < len(state) {
		length := int(binary.LittleEndian.Uint32(state[at:]))
		pages = append(pages, pageInfo{start: at, length: length})
		at += refPageHeader + length
	}
	require.Equal(t, len(state), at)
	return header, pages
}

func TestRefSnapshotOmitsBodies(t *testing.T) {
	m, _ := claimBatchFixture(t, 4)
	body := bytes.Repeat([]byte{0x42}, 1<<10)
	wire := publishWire(t, body)
	const count = 200_000
	span := int64(len(wire)) * count
	var counters spanCounters
	for i := range count {
		source := counters.source(wire, 0, span, int64(i)*int64(len(wire)))
		reply, err := m.ApplyJournaled(wire, false, source)
		require.NoError(t, err)
		require.Nil(t, reply)
	}
	require.EqualValues(t, count, m.state.messages)
	state, refs := capture(t, m)
	require.Len(t, refs, count)
	total := len(state) + len(clusterproposal.AppendBodyRefs(nil, refs))
	require.LessOrEqual(t, total, 3200<<10, "state %d + refs: %d bytes for %d x 1 KiB", len(state), total, count)
	require.Less(t, total, count*(1<<10)/50, "no body bytes may travel")

	restored := &Machine{}
	require.NoError(t, restored.RestoreRefs(state, refs, holdsFrom(func(start, end int64) (io.ReaderAt, func(), error) {
		return bytes.NewReader(nil), func() {}, nil
	})))
	require.EqualValues(t, count, restored.state.messages)
	require.Equal(t, m.state.bodies, restored.state.bodies)
}

func TestRefSnapshotPagesBounded(t *testing.T) {
	m, _ := claimBatchFixture(t, 4)
	chunk := publishWire(t, bytes.Repeat([]byte{7}, 200<<10))
	huge := publishWire(t, bytes.Repeat([]byte{9}, 10<<20))
	for range 100 {
		require.NoError(t, mustDecode(t, applyWire(t, m, chunk, nil)).Err())
	}
	require.NoError(t, mustDecode(t, applyWire(t, m, huge, nil)).Err())
	for range 40 {
		require.NoError(t, mustDecode(t, applyWire(t, m, chunk, nil)).Err())
	}
	state, refs := capture(t, m)
	require.Empty(t, refs, "no journal source means every body is inline")
	_, pages := splitPages(t, state)
	require.GreaterOrEqual(t, len(pages), 4)
	oversized := 0
	for _, page := range pages {
		if page.length > refPageBytes {
			oversized++
			require.Less(t, page.length, 10<<20+64, "an oversized page holds only the one large record")
		}
	}
	require.Equal(t, 1, oversized)

	restored := &Machine{}
	require.NoError(t, restored.RestoreRefs(state, nil, nil))
	require.Equal(t, m.state.bodies, restored.state.bodies)
	again, _ := capture(t, restored)
	require.Equal(t, state, again)
}

func TestRefSnapshotRoundTripCounters(t *testing.T) {
	var j fakeJournal
	m := goldenMachine(t, &j)
	require.NotEmpty(t, m.state.DeadLetters)
	state, refs := capture(t, m)
	require.NotEmpty(t, refs)

	var j2 fakeJournal
	j2.data = j.data
	restored := &Machine{}
	require.NoError(t, restored.RestoreRefs(state, refs, j2.spanHolds()))
	a, b := m.state, restored.state
	require.Equal(t, a.messages, b.messages)
	require.Equal(t, a.bodies, b.bodies)
	require.Equal(t, a.sessions, b.sessions)
	require.Equal(t, a.packingSavings, b.packingSavings)
	require.Equal(t, a.deadLetterCopyBytes, b.deadLetterCopyBytes)
	require.Equal(t, a.deadLetterCopySlots, b.deadLetterCopySlots)
	require.Equal(t, a.deadLetterPlanBytes, b.deadLetterPlanBytes)
	require.Equal(t, a.deadLetterIDs, b.deadLetterIDs)
	require.Equal(t, a.coldBytes+a.inlineBytes, b.coldBytes+b.inlineBytes, "every ref'd body counts as cold or cached")
	for name, q := range a.Queues {
		r := b.Queues[name]
		require.Equal(t, q.unacked, r.unacked, name)
		require.Equal(t, q.consumers, r.consumers, name)
		require.Equal(t, q.pushEligible, r.pushEligible, name)
		require.Equal(t, len(q.Ready), len(r.Ready), name)
	}
	again, againRefs := capture(t, restored)
	require.Equal(t, state, again)
	require.Equal(t, refs, againRefs)
	require.Equal(t, j2.retained, journalHoldCount(restored), "one hold per held body and per live head")

	// The restored machine reads every body back through the retain reader.
	for _, name := range []string{"jobs", "plain", "scratch"} {
		wire := mustEncode(t, QueueCommand{Kind: DescribeQueue, Queue: name})
		require.Equal(t, m.Apply(wire), restored.Apply(wire))
	}
	drainBoth(t, m, restored)
}

// drainBoth claims everything on a fresh session in both machines and compares the replies.
func drainBoth(t *testing.T, a, b *Machine) {
	t.Helper()
	for _, name := range []string{"jobs", "plain", "scratch"} {
		qa := a.state.Queues[name]
		open, _ := EncodeCommand(QueueCommand{Kind: OpenQueueSession, Queue: name, Incarnation: qa.ID, Session: qa.LastSession + 1,
			Owner: "drain", Prefetch: 100, Consumer: true, Deadline: 2000})
		require.Equal(t, a.Apply(open), b.Apply(open))
		for seq := uint64(1); ; seq++ {
			claim, _ := EncodeCommand(QueueCommand{Kind: ClaimMessage, Queue: name, Incarnation: qa.ID,
				Session: qa.LastSession, Owner: "drain", Sequence: seq})
			want, got := a.Apply(claim), b.Apply(claim)
			require.Equal(t, want, got, "%s claim %d", name, seq)
			if mustDecode(t, want).Err() != nil {
				break
			}
		}
	}
}

func TestRefSnapshotRestoreFailsClosedOnRetainError(t *testing.T) {
	var source fakeJournal
	m := goldenMachine(t, &source)
	state, refs := capture(t, m)
	spans, holds := len(journalHolds(m)), journalHoldCount(m)
	require.Greater(t, spans, 3)

	var oldJ fakeJournal
	target := goldenMachine(t, &oldJ)
	extra := mustEncode(t, QueueCommand{Kind: PublishMessage, Queue: "jobs", Body: []byte("only the target has this message")})
	require.NoError(t, mustDecode(t, applyWire(t, target, extra, oldJ.source(extra))).Err())
	require.NotEqual(t, m.state.messages, target.state.messages)
	before, _ := capture(t, target)
	held := oldJ.live()
	require.NotZero(t, held)

	for _, failAt := range []int{1, 3, spans} {
		failing := fakeJournal{data: source.data, failRetainAt: failAt}
		err := target.RestoreRefs(state, refs, failing.spanHolds())
		require.ErrorContains(t, err, "injected retain failure", "fail at %d", failAt)
		require.Zero(t, failing.live(), "every lease taken before the failure is released (fail at %d)", failAt)
		after, _ := capture(t, target)
		require.Equal(t, before, after, "the machine is unchanged (fail at %d)", failAt)
		require.Equal(t, held, oldJ.live(), "the old state keeps its leases (fail at %d)", failAt)
	}

	good := fakeJournal{data: source.data}
	oldJ.onRelease = func() {
		require.Equal(t, m.state.messages, target.state.messages, "old leases go after the new state is in place")
	}
	require.NoError(t, target.RestoreRefs(state, refs, good.spanHolds()))
	require.Zero(t, oldJ.live(), "the old leases go only after the swap")
	require.Equal(t, holds, good.live())
	after, _ := capture(t, target)
	require.Equal(t, state, after)
	target.ReleaseJournalSources()
	require.Zero(t, good.live())
}

func TestRefSnapshotRejectsCorruptInput(t *testing.T) {
	var j fakeJournal
	m := goldenMachine(t, &j)
	state, refs := capture(t, m)
	_, pages := splitPages(t, state)
	restore := func(state []byte, refs []clusterproposal.BodyRef) (*Machine, *fakeJournal, error) {
		target := &Machine{}
		jj := &fakeJournal{data: j.data}
		err := target.RestoreRefs(state, refs, jj.spanHolds())
		if err != nil {
			require.Zero(t, jj.live(), "a failed restore holds no lease")
		}
		return target, jj, err
	}
	flip := func(at int) []byte {
		out := bytes.Clone(state)
		out[at] ^= 0x40
		return out
	}
	_, _, err := restore(state, refs)
	require.NoError(t, err)
	cases := map[string]struct {
		state []byte
		refs  []clusterproposal.BodyRef
	}{
		"page crc":                    {flip(pages[0].start + refPageHeader), refs},
		"page length":                 {flip(pages[0].start + 2), refs},
		"truncated page":              {state[:len(state)-3], refs},
		"missing pages":               {state[:pages[0].start], refs},
		"extra byte":                  {append(bytes.Clone(state), 0), refs},
		"fewer refs":                  {state, refs[:len(refs)-1]},
		"more refs":                   {state, append(slicesClone(refs), refs[0])},
		"bad ref":                     {state, append(slicesClone(refs[:len(refs)-1]), clusterproposal.BodyRef{SpanStart: 1, SpanEnd: 2, Offset: 1, Size: 1})},
		"header":                      {flip(3), refs},
		"empty":                       {[]byte{refSnapshotFormat}, nil},
		"refs with inline-only state": {mustSnapshot(t, goldenMachine(t, nil)), refs},
	}
	for name, c := range cases {
		_, _, err := restore(c.state, c.refs)
		require.Error(t, err, name)
	}
}

func slicesClone(refs []clusterproposal.BodyRef) []clusterproposal.BodyRef {
	return append([]clusterproposal.BodyRef(nil), refs...)
}

func TestStateRefusesTheLegacyEncoder(t *testing.T) {
	m := goldenMachine(t, nil)
	_, err := m.Snapshot()
	require.ErrorIs(t, err, errIndexedStateNeedsRefSnapshot)
	_, err = m.AppendSnapshot([]byte("prefix"), []byte("more"))
	require.ErrorIs(t, err, errIndexedStateNeedsRefSnapshot)
}

func TestRestoredInlineBodiesStayInlineWhileNewBodiesGetRefs(t *testing.T) {
	inline := mustSnapshot(t, goldenMachine(t, nil))
	m := &Machine{}
	require.NoError(t, m.RestoreRefs(inline, nil, nil))

	var j fakeJournal
	wire := mustEncode(t, QueueCommand{Kind: PublishMessage, Queue: "jobs", Body: bytes.Repeat([]byte{3}, 5<<10)})
	for range 3 {
		require.NoError(t, mustDecode(t, applyWire(t, m, wire, j.source(wire))).Err())
	}
	state, refs := capture(t, m)
	require.Len(t, refs, 3, "restored inline bodies stay inline; only new bodies get refs")

	j2 := fakeJournal{data: j.data}
	restored := &Machine{}
	require.NoError(t, restored.RestoreRefs(state, refs, j2.spanHolds()))
	again, againRefs := capture(t, restored)
	require.Equal(t, state, again)
	require.Equal(t, refs, againRefs)
	drainBoth(t, m, restored)
}

func TestRestoreAcceptsBeyondTheOldCaps(t *testing.T) {
	const oldMessageCap = 131072
	m, _ := claimBatchFixture(t, 4)
	declared := mustDecode(t, m.Apply(mustEncode(t, QueueCommand{Kind: DescribeQueue, Queue: queueName})))
	open := QueueCommand{Kind: OpenQueueSession, Queue: queueName, Incarnation: declared.Queue.Incarnation, Session: 2,
		Owner: "late", Prefetch: 1, Consumer: true, Deadline: 100}
	require.NoError(t, mustDecode(t, m.Apply(mustEncode(t, open))).Err())
	wire := publishWire(t, []byte("x"))
	for range oldMessageCap + 10 {
		m.Apply(wire)
	}
	claim := QueueCommand{Kind: ClaimMessage, Queue: queueName, Incarnation: declared.Queue.Incarnation, Session: 2, Owner: "late", Sequence: 1}
	require.NoError(t, mustDecode(t, m.Apply(mustEncode(t, claim))).Err())
	state, refs := capture(t, m)
	restored := &Machine{}
	require.NoError(t, restored.RestoreRefs(state, refs, nil), "latest ready count above the old cap is valid")
	require.EqualValues(t, oldMessageCap+10, restored.state.messages)
}

func mustEncode(t *testing.T, c QueueCommand) []byte {
	t.Helper()
	wire, err := EncodeCommand(c)
	require.NoError(t, err)
	return wire
}

// forgeRefHeader re-encodes the header of a ref snapshot after mutate edits its in-memory form.
// The pages are kept as they are, so every checksum still holds.
func forgeRefHeader(t *testing.T, state []byte, mutate func(*refSnapshotHeader)) []byte {
	t.Helper()
	return forgeWireHeader(t, state, func(w *snapshotHeaderWire) {
		header, err := w.header()
		require.NoError(t, err)
		mutate(&header)
		*w = header.wire()
	})
}

// forgeWireHeader is forgeRefHeader on the wire form, where a list can be out of order.
func forgeWireHeader(t *testing.T, state []byte, mutate func(*snapshotHeaderWire)) []byte {
	t.Helper()
	hdrLen, n := binary.Uvarint(state[1:])
	var wire snapshotHeaderWire
	rest, err := wire.UnmarshalMsg(state[1+n : 1+n+int(hdrLen)])
	require.NoError(t, err)
	require.Empty(t, rest)
	mutate(&wire)
	hdr, err := wire.MarshalMsg(nil)
	require.NoError(t, err)
	out := binary.AppendUvarint([]byte{refSnapshotFormat}, uint64(len(hdr)))
	out = append(out, hdr...)
	return append(out, state[1+n+int(hdrLen):]...)
}

func TestRefSnapshotRejectsForgedHeaders(t *testing.T) {
	var j fakeJournal
	m := goldenMachine(t, &j)
	state, refs := capture(t, m)
	restore := func(blob []byte) error {
		target := goldenMachine(t, nil)
		before, _ := capture(t, target)
		jj := &fakeJournal{data: j.data}
		err := target.RestoreRefs(blob, refs, jj.spanHolds())
		if err != nil {
			require.Zero(t, jj.live(), "a failed restore holds no lease")
			after, _ := capture(t, target)
			require.Equal(t, before, after, "a failed restore leaves the machine unchanged")
		}
		return err
	}
	require.NoError(t, restore(forgeRefHeader(t, state, func(*refSnapshotHeader) {})), "the re-encoding itself is valid")

	// A list that isn't strictly increasing by key is refused: a duplicate of its first entry
	// appended, and its first two entries swapped.
	order := map[string]func(*snapshotHeaderWire, bool) bool{
		"queues": func(w *snapshotHeaderWire, swap bool) bool { return disorder(&w.Queues, swap) },
		"sessions": func(w *snapshotHeaderWire, swap bool) bool {
			for i := range w.Queues {
				if disorder(&w.Queues[i].Sessions, swap) {
					return true
				}
			}
			return false
		},
		"flight counts": func(w *snapshotHeaderWire, swap bool) bool {
			for i := range w.Queues {
				if disorder(&w.Queues[i].Flights, swap) {
					return true
				}
			}
			return false
		},
		"dead letters": func(w *snapshotHeaderWire, swap bool) bool { return disorder(&w.DeadLetters, swap) },
	}
	for name, unsort := range order {
		for _, swap := range []bool{false, true} {
			var applied bool
			blob := forgeWireHeader(t, state, func(w *snapshotHeaderWire) { applied = unsort(w, swap) })
			if !applied {
				continue
			}
			t.Run(fmt.Sprintf("%s swap %v", name, swap), func(t *testing.T) {
				require.ErrorIs(t, restore(blob), errInvalidRefSnapshot)
			})
		}
	}

	for name, mutate := range map[string]func(*refSnapshotHeader){
		"format 7":  func(h *refSnapshotHeader) { h.Format = machineFormat - 1 },
		"format 9":  func(h *refSnapshotHeader) { h.Format = machineFormat + 1 },
		"no format": func(h *refSnapshotHeader) { h.Format = 0 },
	} {
		t.Run(name, func(t *testing.T) {
			require.ErrorIs(t, restore(forgeRefHeader(t, state, mutate)), errInvalidRefSnapshot)
		})
	}
}

// disorder breaks the order of list and reports whether it could: with swap it needs two entries.
func disorder[S ~[]E, E any](list *S, swap bool) bool {
	switch {
	case swap && len(*list) >= 2:
		(*list)[0], (*list)[1] = (*list)[1], (*list)[0]
	case !swap && len(*list) >= 1:
		*list = append(*list, (*list)[0])
	default:
		return false
	}
	return true
}
