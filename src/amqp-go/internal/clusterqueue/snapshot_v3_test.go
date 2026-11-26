package clusterqueue

import (
	"bytes"
	"encoding/binary"
	"errors"
	"io"
	"maps"
	"os"
	"slices"
	"testing"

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
}

// journalSource is a spanSource whose releases also reach the journal's hook.
type journalSource struct {
	*spanSource
	journal *fakeJournal
}

func (s journalSource) Retain() (io.ReaderAt, func(), error) {
	reader, release, err := s.spanSource.Retain()
	return reader, func() {
		release()
		if s.journal.onRelease != nil {
			s.journal.onRelease()
		}
	}, err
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

// plainSource has no JournalSpan: bodies read from it are cold without a ref.
type plainSource struct{ *bytes.Reader }

func applyWire(t *testing.T, m *Machine, wire []byte, source io.ReaderAt) []byte {
	t.Helper()
	reply, err := m.ApplyJournaled(wire, true, source)
	require.NoError(t, err)
	return reply
}

func upgrade(t *testing.T, m *Machine) {
	t.Helper()
	data, err := EncodeUpgradeMachine(MachineVersionIndexed)
	require.NoError(t, err)
	require.NoError(t, mustDecode(t, m.Apply(data)).Err())
}

func capture(t *testing.T, m *Machine) ([]byte, []clusterproposal.BodyRef, bool) {
	t.Helper()
	state, refs, legacy, err := m.CaptureRefSnapshot()()
	require.NoError(t, err)
	return state, refs, legacy
}

// stateImage is the snapshot of m at any machine version.
func stateImage(t *testing.T, m *Machine) []byte {
	t.Helper()
	state, _, _ := capture(t, m)
	return state
}

func goldenMachine(t *testing.T, j *fakeJournal, upgraded bool) *Machine {
	t.Helper()
	m := &Machine{}
	wires := goldenWires(t)
	for i, wire := range wires {
		if i == len(wires)-1 && upgraded {
			upgrade(t, m)
		}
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
	require.Equal(t, refSnapshotVersion, state[0])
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
	m, _ := upgradedMachine(t)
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
	state, refs, legacy := capture(t, m)
	require.False(t, legacy)
	require.Len(t, refs, count)
	total := len(state) + len(clusterproposal.AppendBodyRefs(nil, refs))
	require.LessOrEqual(t, total, 3200<<10, "state %d + refs: %d bytes for %d x 1 KiB", len(state), total, count)
	require.Less(t, total, count*(1<<10)/50, "no body bytes may travel")

	restored := &Machine{}
	require.NoError(t, restored.RestoreRefs(state, refs, func(start, end int64) (io.ReaderAt, func(), error) {
		return bytes.NewReader(nil), func() {}, nil
	}))
	require.EqualValues(t, count, restored.state.messages)
	require.Equal(t, m.state.bodies, restored.state.bodies)
}

func TestRefSnapshotPagesBounded(t *testing.T) {
	m, _ := upgradedMachine(t)
	chunk := publishWire(t, bytes.Repeat([]byte{7}, 200<<10))
	huge := publishWire(t, bytes.Repeat([]byte{9}, 10<<20))
	for range 100 {
		require.NoError(t, mustDecode(t, applyWire(t, m, chunk, nil)).Err())
	}
	require.NoError(t, mustDecode(t, applyWire(t, m, huge, nil)).Err())
	for range 40 {
		require.NoError(t, mustDecode(t, applyWire(t, m, chunk, nil)).Err())
	}
	state, refs, _ := capture(t, m)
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
	again, _, _ := capture(t, restored)
	require.Equal(t, state, again)
}

func TestRefSnapshotRoundTripCounters(t *testing.T) {
	var j fakeJournal
	m := goldenMachine(t, &j, true)
	require.NotEmpty(t, m.state.DeadLetters)
	state, refs, legacy := capture(t, m)
	require.False(t, legacy)
	require.NotEmpty(t, refs)

	var j2 fakeJournal
	j2.data = j.data
	restored := &Machine{}
	require.NoError(t, restored.RestoreRefs(state, refs, j2.retain))
	a, b := m.state, restored.state
	require.Equal(t, a.Version, b.Version)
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
	again, againRefs, _ := capture(t, restored)
	require.Equal(t, state, again)
	require.Equal(t, refs, againRefs)
	require.Equal(t, j2.retained, len(m.state.spanLeases), "one retain per distinct span")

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
	m := goldenMachine(t, &source, true)
	state, refs, _ := capture(t, m)
	spans := len(m.state.spanLeases)
	require.Greater(t, spans, 3)

	var oldJ fakeJournal
	target := goldenMachine(t, &oldJ, true)
	extra := mustEncode(t, QueueCommand{Kind: PublishMessage, Queue: "jobs", Body: []byte("only the target has this message")})
	require.NoError(t, mustDecode(t, applyWire(t, target, extra, oldJ.source(extra))).Err())
	require.NotEqual(t, m.state.messages, target.state.messages)
	before, _, _ := capture(t, target)
	held := oldJ.live()
	require.NotZero(t, held)

	for _, failAt := range []int{1, 3, spans} {
		failing := fakeJournal{data: source.data, failRetainAt: failAt}
		err := target.RestoreRefs(state, refs, failing.retain)
		require.ErrorContains(t, err, "injected retain failure", "fail at %d", failAt)
		require.Zero(t, failing.live(), "every lease taken before the failure is released (fail at %d)", failAt)
		after, _, _ := capture(t, target)
		require.Equal(t, before, after, "the machine is unchanged (fail at %d)", failAt)
		require.Equal(t, held, oldJ.live(), "the old state keeps its leases (fail at %d)", failAt)
	}

	good := fakeJournal{data: source.data}
	oldJ.onRelease = func() {
		require.Equal(t, m.state.messages, target.state.messages, "old leases go after the new state is in place")
	}
	require.NoError(t, target.RestoreRefs(state, refs, good.retain))
	require.Zero(t, oldJ.live(), "the old leases go only after the swap")
	require.Equal(t, spans, good.live())
	after, _, _ := capture(t, target)
	require.Equal(t, state, after)
	target.ReleaseJournalSources()
	require.Zero(t, good.live())
}

func TestRefSnapshotRejectsCorruptInput(t *testing.T) {
	var j fakeJournal
	m := goldenMachine(t, &j, true)
	state, refs, _ := capture(t, m)
	_, pages := splitPages(t, state)
	restore := func(state []byte, refs []clusterproposal.BodyRef) (*Machine, *fakeJournal, error) {
		target := &Machine{}
		jj := &fakeJournal{data: j.data}
		err := target.RestoreRefs(state, refs, jj.retain)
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
		"page crc":       {flip(pages[0].start + refPageHeader), refs},
		"page length":    {flip(pages[0].start + 2), refs},
		"truncated page": {state[:len(state)-3], refs},
		"missing pages":  {state[:pages[0].start], refs},
		"extra byte":     {append(bytes.Clone(state), 0), refs},
		"fewer refs":     {state, refs[:len(refs)-1]},
		"more refs":      {state, append(slicesClone(refs), refs[0])},
		"bad ref":        {state, append(slicesClone(refs[:len(refs)-1]), clusterproposal.BodyRef{SpanStart: 1, SpanEnd: 2, Offset: 1, Size: 1})},
		"header":         {flip(3), refs},
		"empty":          {[]byte{refSnapshotVersion}, nil},
		"refs with v2":   {mustSnapshot(t, goldenMachine(t, nil, false)), refs},
	}
	for name, c := range cases {
		_, _, err := restore(c.state, c.refs)
		require.Error(t, err, name)
	}
}

func slicesClone(refs []clusterproposal.BodyRef) []clusterproposal.BodyRef {
	return append([]clusterproposal.BodyRef(nil), refs...)
}

func TestRefSnapshotOfAVersionZeroMachineIsLegacyAndRestoresAtVersionZero(t *testing.T) {
	m := goldenMachine(t, nil, false)
	data, refs, legacy := capture(t, m)
	require.True(t, legacy)
	require.Nil(t, refs)
	target := &Machine{}
	require.NoError(t, target.RestoreRefs(data, nil, nil))
	require.Zero(t, target.MachineVersion())
}

func TestIndexedStateRefusesTheLegacyEncoder(t *testing.T) {
	m := goldenMachine(t, nil, true)
	_, err := m.Snapshot()
	require.ErrorIs(t, err, errIndexedStateNeedsRefSnapshot)
	data := mustSnapshot(t, goldenMachine(t, nil, false))
	var v2 machineState
	require.NoError(t, snapshotDecoding.Unmarshal(data[1:], &v2))
	v2.Version = 1
	var forged bytes.Buffer
	forged.WriteByte(snapshotVersion)
	require.NoError(t, snapshotEncoding.MarshalToBuffer(&v2, &forged))
	require.ErrorContains(t, (&Machine{}).Restore(forged.Bytes()), "version")
}

func TestVersionZeroSnapshotByteIdentical(t *testing.T) {
	fixture, err := os.ReadFile("testdata/v2_golden_queue.bin")
	require.NoError(t, err)
	var j fakeJournal
	for name, journal := range map[string]*fakeJournal{"span source": &j, "nil source": nil} {
		m := goldenMachine(t, journal, false)
		state, refs, legacy := capture(t, m)
		require.True(t, legacy, name)
		require.Nil(t, refs, name)
		require.Equal(t, fixture, state, name)
		legacyBytes, err := m.Snapshot()
		require.NoError(t, err)
		require.Equal(t, fixture, legacyBytes, name)
		restored := &Machine{}
		require.NoError(t, restored.RestoreRefs(fixture, nil, nil))
		require.Equal(t, fixture, mustSnapshot(t, restored), name)
	}
}

func TestV2RestoreThenUpgradeInlineSection(t *testing.T) {
	v2 := mustSnapshot(t, goldenMachine(t, nil, false))
	m := &Machine{}
	require.NoError(t, m.RestoreRefs(v2, nil, nil))
	require.Zero(t, m.MachineVersion())
	upgrade(t, m)

	var j fakeJournal
	wire := mustEncode(t, QueueCommand{Kind: PublishMessage, Queue: "jobs", Body: bytes.Repeat([]byte{3}, 5<<10)})
	for range 3 {
		require.NoError(t, mustDecode(t, applyWire(t, m, wire, j.source(wire))).Err())
	}
	state, refs, legacy := capture(t, m)
	require.False(t, legacy)
	require.Len(t, refs, 3, "restored v2 bodies stay inline; only new bodies get refs")

	j2 := fakeJournal{data: j.data}
	restored := &Machine{}
	require.NoError(t, restored.RestoreRefs(state, refs, j2.retain))
	again, againRefs, _ := capture(t, restored)
	require.Equal(t, state, again)
	require.Equal(t, refs, againRefs)
	drainBoth(t, m, restored)
}

func TestColdBodyWithoutSpanIsWrittenInlineAfterUpgrade(t *testing.T) {
	m := &Machine{}
	require.NoError(t, apply(t, m, QueueCommand{Kind: DeclareQueue, Queue: queueName}).Err())
	body := bytes.Repeat([]byte{5}, 64<<10)
	wire := publishWire(t, body)
	require.NoError(t, mustDecode(t, applyWire(t, m, wire, plainSource{bytes.NewReader(wire)})).Err())
	require.NotNil(t, m.state.Queues[queueName].Ready[0].cold)
	require.False(t, hasRef(m.state.Queues[queueName].Ready[0]))
	upgrade(t, m)
	state, refs, _ := capture(t, m)
	require.Empty(t, refs)
	restored := &Machine{}
	require.NoError(t, restored.RestoreRefs(state, nil, nil))
	require.Equal(t, body, restored.state.Queues[queueName].Ready[0].Body)

	// A cold body that no longer reads back fails the capture instead of writing garbage.
	m.state.Queues[queueName].Ready[0].cold.source = bytes.NewReader(nil)
	_, _, _, err := m.CaptureRefSnapshot()()
	require.Error(t, err)
}

func TestIndexedRestoreAcceptsBeyondLegacyCaps(t *testing.T) {
	m, _ := upgradedMachine(t)
	declared := mustDecode(t, m.Apply(mustEncode(t, QueueCommand{Kind: DescribeQueue, Queue: queueName})))
	open := QueueCommand{Kind: OpenQueueSession, Queue: queueName, Incarnation: declared.Queue.Incarnation, Session: 2,
		Owner: "late", Prefetch: 1, Consumer: true, Deadline: 100}
	require.NoError(t, mustDecode(t, m.Apply(mustEncode(t, open))).Err())
	wire := publishWire(t, []byte("x"))
	for range maxMessages + 10 {
		m.Apply(wire)
	}
	claim := QueueCommand{Kind: ClaimMessage, Queue: queueName, Incarnation: declared.Queue.Incarnation, Session: 2, Owner: "late", Sequence: 1}
	require.NoError(t, mustDecode(t, m.Apply(mustEncode(t, claim))).Err())
	state, refs, _ := capture(t, m)
	restored := &Machine{}
	require.NoError(t, restored.RestoreRefs(state, refs, nil), "latest ready count above the legacy cap is valid at version 1")
	require.EqualValues(t, maxMessages+10, restored.state.messages)
}

func mustEncode(t *testing.T, c QueueCommand) []byte {
	t.Helper()
	wire, err := EncodeCommand(c)
	require.NoError(t, err)
	return wire
}

// forgeRefHeader re-encodes the CBOR header of a v3 blob after mutate edits
// it. The pages are kept as they are, so every checksum still holds.
func forgeRefHeader(t *testing.T, state []byte, mutate func(*refSnapshotHeader)) []byte {
	t.Helper()
	hdrLen, n := binary.Uvarint(state[1:])
	var header refSnapshotHeader
	require.NoError(t, refSnapshotDecoding.Unmarshal(state[1+n:1+n+int(hdrLen)], &header))
	mutate(&header)
	var hdr bytes.Buffer
	require.NoError(t, snapshotEncoding.MarshalToBuffer(&header, &hdr))
	out := binary.AppendUvarint([]byte{refSnapshotVersion}, uint64(hdr.Len()))
	out = append(out, hdr.Bytes()...)
	return append(out, state[1+n+int(hdrLen):]...)
}

func TestRefSnapshotRejectsForgedHeaders(t *testing.T) {
	var j fakeJournal
	m := goldenMachine(t, &j, true)
	state, refs, _ := capture(t, m)
	restore := func(blob []byte) error {
		target := goldenMachine(t, nil, true)
		before, _, _ := capture(t, target)
		jj := &fakeJournal{data: j.data}
		err := target.RestoreRefs(blob, refs, jj.retain)
		if err != nil {
			require.Zero(t, jj.live(), "a failed restore holds no lease")
			after, _, _ := capture(t, target)
			require.Equal(t, before, after, "a failed restore leaves the machine unchanged")
		}
		return err
	}
	require.NoError(t, restore(forgeRefHeader(t, state, func(*refSnapshotHeader) {})), "the re-encoding itself is valid")

	var queue string
	var session SessionID
	forgeRefHeader(t, state, func(h *refSnapshotHeader) {
		for _, name := range slices.Sorted(maps.Keys(h.State.Queues)) {
			for _, id := range slices.Sorted(maps.Keys(h.State.Queues[name].Sessions)) {
				if queue == "" {
					queue, session = name, id
				}
			}
		}
	})
	require.NotEmpty(t, queue, "the golden state has a session")

	for name, mutate := range map[string]func(*refSnapshotHeader){
		"version 7": func(h *refSnapshotHeader) { h.State.Version = MachineVersionPushAssignments + 1 },
		"flight in the header": func(h *refSnapshotHeader) {
			h.State.Queues[queue].Sessions[session].Flights = map[AttemptID]messageState{1: {ID: 1, Body: []byte("x")}}
		},
		"ready in the header": func(h *refSnapshotHeader) {
			h.State.Queues[queue].Ready = []messageState{{ID: 1, Body: []byte("x")}}
		},
		"dead letter body in the header": func(h *refSnapshotHeader) {
			for id, entry := range h.State.DeadLetters {
				entry.Message = messageState{ID: 1, Body: []byte("x")}
				h.State.DeadLetters[id] = entry
				return
			}
		},
	} {
		t.Run(name, func(t *testing.T) {
			require.ErrorIs(t, restore(forgeRefHeader(t, state, mutate)), errInvalidRefSnapshot)
		})
	}
}
