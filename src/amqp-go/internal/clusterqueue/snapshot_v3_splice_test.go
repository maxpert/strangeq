package clusterqueue

import (
	"bytes"
	"encoding/binary"
	"errors"
	"hash/crc32"
	"maps"
	"slices"
	"testing"

	"github.com/maxpert/amqp-go/internal/clusterproposal"
	"github.com/stretchr/testify/require"
)

// deliveredAll lists every message body a machine holds, in a fixed order:
// ready, then flights, then pending dead letters.
func deliveredAll(t *testing.T, m *Machine) [][]byte {
	t.Helper()
	var out [][]byte
	add := func(message messageState) {
		got, err := deliveredBytes(message)
		require.NoError(t, err)
		out = append(out, got)
	}
	for _, name := range slices.Sorted(maps.Keys(m.state.Queues)) {
		q := m.state.Queues[name]
		for _, message := range q.Ready {
			add(message)
		}
		for _, id := range slices.Sorted(maps.Keys(q.Sessions)) {
			for _, attempt := range slices.Sorted(maps.Keys(q.Sessions[id].Flights)) {
				add(q.Sessions[id].Flights[attempt])
			}
		}
	}
	for _, id := range slices.Sorted(maps.Keys(m.state.DeadLetters)) {
		add(m.state.DeadLetters[id].Message)
	}
	return out
}

// splicedZoo holds every spliced representation in one machine.
func splicedZoo(t *testing.T) *spliceFix {
	t.Helper()
	f := newSpliceFix(t, spliceOpts{})
	for _, name := range []string{"/zoo-a", "/zoo-b", "/zoo-c"} {
		f.declare(name, name == "/zoo-a")
	}
	// Cold with a ref, packed, small (an inline cache over a cold body), heap
	// (no journal source at all) and the fan-out message.
	records := []PublishRecord{rawRecord(48<<10, 30), packedSpliceRecord(31), rawRecord(4<<10, 32),
		rawRecord(2<<10, 33), rawRecord(40<<10, 34)}
	for i, record := range records {
		if i != 3 {
			f.publish(record)
			continue
		}
		wire, err := EncodePublishCommand(queueName, f.inc[queueName], record)
		require.NoError(t, err)
		_, err = f.m.ApplyCommitted(wire, false)
		require.NoError(t, err)
	}
	ids := f.reject(queueName, 5)
	for i, id := range ids {
		if i == 4 {
			f.plan(id, "/zoo-a", "/zoo-b")
			continue
		}
		f.plan(id, "/zoo-a")
	}
	for i, id := range ids {
		f.move(id, "/zoo-a", 21, validPrefix(records[i], 60+i, uint64(40+i)))
	}
	f.move(ids[4], "/zoo-b", 30, validPrefix(records[4], 77, 50))
	// Second generation: zoo-a's first message is dead-lettered again with a
	// shorter skip than its prefix, and the next one with a longer skip.
	second := f.reject("/zoo-a", 2)
	f.plan(second[0], "/zoo-c")
	f.move(second[0], "/zoo-c", 40, validPrefix(records[0], 33, 51))
	// A flight, and a spliced message left pending.
	session := f.sessions["/zoo-b"]
	session.Kind, session.Sequence = ClaimMessage, session.Sequence+1
	session.Attempt, session.RejectedAt = 0, 0
	require.NoError(t, apply(t, f.m, session).Err())
	f.sessions["/zoo-b"] = session
	// Unspanned: a retained body without a span, published before the upgrade.
	f.m.state.Version = 0
	unspanned := rawRecord(40<<10, 35)
	wire, err := EncodePublishCommand(queueName, f.inc[queueName], unspanned)
	require.NoError(t, err)
	var retained, released int
	f.publishWire(wire, retainOnlySource{Reader: bytes.NewReader(wire), retained: &retained, released: &released})
	f.m.state.Version = MachineVersionRefMove
	last := f.reject(queueName, 1)[0]
	f.plan(last, "/zoo-c")
	f.move(last, "/zoo-c", 21, validPrefix(unspanned, 45, 52))
	return f
}

func restoreFrom(t *testing.T, f *spliceFix) (*Machine, *fakeJournal) {
	t.Helper()
	state, refs, legacy := capture(t, f.m)
	require.False(t, legacy)
	rj := &fakeJournal{data: f.j.data}
	restored := &Machine{}
	require.NoError(t, restored.RestoreRefs(state, refs, rj.retain))
	return restored, rj
}

func TestRefSnapshotSplicedRoundTrip(t *testing.T) {
	f := splicedZoo(t)
	m := f.m
	require.NotZero(t, m.state.splicedBytes)
	spliced := 0
	for _, name := range slices.Sorted(maps.Keys(m.state.Queues)) {
		for _, message := range m.state.Queues[name].Ready {
			if message.Spliced != 0 {
				spliced++
			}
		}
	}
	require.GreaterOrEqual(t, spliced, 5)

	state, refs, _ := capture(t, m)
	restored, rj := restoreFrom(t, f)
	state2, refs2, _ := capture(t, restored)
	require.Equal(t, state, state2, "a restored machine writes identical v3 bytes")
	require.Equal(t, refs, refs2)
	require.Equal(t, deliveredAll(t, m), deliveredAll(t, restored))
	require.Equal(t, m.state.splicedBytes, restored.state.splicedBytes)
	require.Equal(t, m.EstimatedSnapshotBytes(), restored.EstimatedSnapshotBytes())
	require.Equal(t, m.state.bodies, restored.state.bodies)
	require.Equal(t, m.state.messages, restored.state.messages)
	require.Equal(t, m.state.packingSavings, restored.state.packingSavings)
	require.Equal(t, m.state.unrefBytes, restored.state.unrefBytes)

	distinct := map[[2]int64]bool{}
	for _, ref := range refs {
		distinct[[2]int64{ref.SpanStart, ref.SpanEnd}] = true
	}
	require.Len(t, restored.state.spanLeases, len(distinct), "one lease per span")
	require.Equal(t, len(distinct), rj.live())

	// Draining the restored machine returns every counter and releases every lease.
	for _, name := range slices.Sorted(maps.Keys(restored.state.Queues)) {
		require.NoError(t, apply(t, restored, QueueCommand{Kind: DeleteQueue, Queue: name,
			Incarnation: restored.state.Queues[name].ID}).Err())
	}
	require.Zero(t, restored.state.splicedBytes)
	require.Zero(t, restored.state.messages)
	require.Zero(t, restored.state.bodies)
	require.Zero(t, restored.state.unrefBytes)
	require.Zero(t, restored.state.packingSavings)
	require.Empty(t, restored.state.spanLeases)
	require.Zero(t, rj.live())
}

func TestRefSnapshotHeapPackedSplicedBodyWithAnyBoundaryRoundTrips(t *testing.T) {
	f := newSpliceFix(t, spliceOpts{})
	f.declare(spliceDLQ, false)
	record := packedSpliceRecord(60)
	wire, err := EncodePublishCommand(queueName, f.inc[queueName], record)
	require.NoError(t, err)
	_, err = f.m.ApplyCommitted(wire, false)
	require.NoError(t, err)
	id := f.reject(queueName, 1)[0]
	f.plan(id, spliceDLQ)
	// Apply cannot tell where the header ends, so this is a state apply produces.
	f.move(id, spliceDLQ, 5, pattern(30, 61))
	state, refs, _ := capture(t, f.m)
	restored := &Machine{}
	require.NoError(t, restored.RestoreRefs(state, refs, nil))
	state2, _, _ := capture(t, restored)
	require.Equal(t, state, state2)
	require.Equal(t, deliveredAll(t, f.m), deliveredAll(t, restored))
}

// forgePages keeps the header and replaces every page with one page of records.
func forgePages(state []byte, records ...[]byte) []byte {
	hdrLen, n := binary.Uvarint(state[1:])
	out := bytes.Clone(state[:1+n+int(hdrLen)])
	page := bytes.Join(records, nil)
	var head [refPageHeader]byte
	binary.LittleEndian.PutUint32(head[:4], uint32(len(page)))
	binary.LittleEndian.PutUint32(head[4:], crc32.Checksum(page, journalBodyChecksum))
	return append(append(out, head[:]...), page...)
}

func splicedRef(idDelta int64, flags byte, spliced, rawSkip uint64, prefix []byte) []byte {
	rec := binary.AppendVarint(nil, idDelta)
	rec = append(rec, flags)
	rec = binary.AppendUvarint(rec, spliced)
	rec = binary.AppendUvarint(rec, rawSkip)
	return append(rec, prefix...)
}

func splicedInline(idDelta int64, flags byte, spliced uint64, body []byte) []byte {
	rec := binary.AppendVarint(nil, idDelta)
	rec = append(rec, flags|recInline)
	rec = binary.AppendUvarint(rec, spliced)
	rec = binary.AppendUvarint(rec, uint64(len(body)))
	return append(rec, body...)
}

func TestRefSnapshotRejectsBadSplice(t *testing.T) {
	// Two spliced messages in one queue, each holding a ref of its own.
	f := newSpliceFix(t, spliceOpts{})
	f.declare(spliceDLQ, false)
	for i := range 2 {
		f.publish(rawRecord(40<<10, uint64(70+i)))
		id := f.reject(queueName, 1)[0]
		f.plan(id, spliceDLQ)
		f.move(id, spliceDLQ, 21, pattern(40, uint64(80+i)))
	}
	state, refs, _ := capture(t, f.m)
	require.Len(t, refs, 2)
	size := uint64(refs[0].Size)

	heap := newSpliceFix(t, spliceOpts{})
	heap.declare(spliceDLQ, false)
	wire, err := EncodePublishCommand(queueName, heap.inc[queueName], rawRecord(2<<10, 90))
	require.NoError(t, err)
	_, err = heap.m.ApplyCommitted(wire, false)
	require.NoError(t, err)
	id := heap.reject(queueName, 1)[0]
	heap.plan(id, spliceDLQ)
	heap.move(id, spliceDLQ, 21, pattern(40, 91))
	heapState, heapRefs, _ := capture(t, heap.m)
	require.Empty(t, heapRefs)

	pending := newSpliceFix(t, spliceOpts{})
	pending.declare(spliceDLQ, false)
	pending.publish(rawRecord(40<<10, 92))
	pending.reject(queueName, 1)
	pendingState, pendingRefs, _ := capture(t, pending.m)

	restore := func(t *testing.T, blob []byte, refs []clusterproposal.BodyRef, journal []byte) error {
		t.Helper()
		target := newSpliceFix(t, spliceOpts{})
		target.publish(rawRecord(40<<10, 99))
		before, _, _ := capture(t, target.m)
		jj := &fakeJournal{data: journal}
		err := target.m.RestoreRefs(blob, refs, jj.retain)
		if err != nil {
			require.Zero(t, jj.live(), "a failed restore holds no lease")
			after, _, _ := capture(t, target.m)
			require.Equal(t, before, after, "a failed restore leaves the machine unchanged")
		}
		return err
	}
	refused := func(err error) bool {
		return errors.Is(err, errInvalidRefSnapshot) || errors.Is(err, ErrCapacity)
	}

	valid := forgePages(state, splicedRef(1, recSpliced, 40, 5, pattern(40, 1)), splicedRef(1, recSpliced, 40, 5, pattern(40, 2)))
	require.NoError(t, restore(t, valid, refs, f.j.data), "the hand-built records are valid")
	validHeap := forgePages(heapState, splicedInline(1, recSpliced, 40, pattern(100, 3)))
	require.NoError(t, restore(t, validHeap, nil, nil))

	oversize := bytes.Repeat([]byte{7}, maxMessageBytes)
	bigPrefix := bytes.Repeat([]byte{9}, 5<<20)
	for name, tc := range map[string]struct {
		blob []byte
		refs []clusterproposal.BodyRef
	}{
		"recSpliced under header version 1": {forgeRefHeader(t, valid, func(h *refSnapshotHeader) { h.State.Version = MachineVersionIndexed }), refs},
		"header version 7":                  {forgeRefHeader(t, valid, func(h *refSnapshotHeader) { h.State.Version = MachineVersionPushAssignments + 1 }), refs},
		"unknown flag 1<<6": {forgePages(state, splicedRef(1, recSpliced|1<<6, 40, 5, pattern(40, 1)),
			splicedRef(1, recSpliced, 40, 5, pattern(40, 2))), refs},
		"rawSkip beyond the ref": {forgePages(state, splicedRef(1, recSpliced, 40, size+1, pattern(40, 1)),
			splicedRef(1, recSpliced, 40, 5, pattern(40, 2))), refs},
		"Spliced zero on a ref": {forgePages(state, splicedRef(1, recSpliced, 0, 5, nil),
			splicedRef(1, recSpliced, 40, 5, pattern(40, 2))), refs},
		"oversize result": {forgePages(state, splicedRef(1, recSpliced, maxMessageBytes, 5, oversize),
			splicedRef(1, recSpliced, 40, 5, pattern(40, 2))), refs},
		"prefix cut short": {forgePages(state, splicedRef(1, recSpliced, 40, 5, pattern(40, 1)),
			splicedRef(1, recSpliced, 40, 5, pattern(10, 2))), refs},
		"splicedBytes over the cap": {forgePages(state, splicedRef(1, recSpliced, 5<<20, 5, bigPrefix),
			splicedRef(1, recSpliced, 5<<20, 5, bigPrefix)), refs},
		"Spliced beyond the inline body": {forgePages(heapState, splicedInline(1, recSpliced, 200, pattern(100, 3))), nil},
		"Spliced zero inline":            {forgePages(heapState, splicedInline(1, recSpliced, 0, pattern(100, 3))), nil},
		"header message with Spliced": {forgeRefHeader(t, pendingState, func(h *refSnapshotHeader) {
			for id, entry := range h.State.DeadLetters {
				entry.Message = messageState{Spliced: 1}
				h.State.DeadLetters[id] = entry
				return
			}
		}), pendingRefs},
	} {
		t.Run(name, func(t *testing.T) {
			journal := f.j.data
			if tc.refs == nil {
				journal = nil
			}
			if name == "header message with Spliced" {
				journal = pending.j.data
			}
			err := restore(t, tc.blob, tc.refs, journal)
			require.Error(t, err)
			require.True(t, refused(err), "%v", err)
		})
	}

	t.Run("version 0 state with a forged Spliced", func(t *testing.T) {
		m := &Machine{}
		require.NoError(t, apply(t, m, QueueCommand{Kind: DeclareQueue, Queue: queueName}).Err())
		require.NoError(t, apply(t, m, QueueCommand{Kind: PublishMessage, Queue: queueName, Body: []byte("body")}).Err())
		snapshot := mustSnapshot(t, m)
		require.NoError(t, (&Machine{}).Restore(snapshot))
		m.state.Queues[queueName].Ready[0].Spliced = 2
		forged := mustSnapshot(t, m)
		err := (&Machine{}).Restore(forged)
		require.Error(t, err)
	})
}

func TestEstimatedSnapshotBytesCountsSplicedPrefixes(t *testing.T) {
	f := newSpliceFix(t, spliceOpts{})
	f.declare(spliceDLQ, false)
	const count = 100
	for i := range count {
		f.publish(rawRecord(64<<10, uint64(200+i)))
	}
	for _, id := range f.reject(queueName, count) {
		f.plan(id, spliceDLQ)
		f.move(id, spliceDLQ, 64, pattern(512, 1))
	}
	require.EqualValues(t, count*512, f.m.state.splicedBytes)
	state, refs, legacy := capture(t, f.m)
	require.False(t, legacy)
	actual := uint64(len(state) + len(clusterproposal.AppendBodyRefs(nil, refs)))
	estimate := f.m.EstimatedSnapshotBytes()
	require.GreaterOrEqual(t, estimate, uint64(count*512), "the prefixes are counted")
	require.LessOrEqual(t, estimate, 2*actual, "estimate %d vs actual %d", estimate, actual)
	require.LessOrEqual(t, actual, 2*estimate, "estimate %d vs actual %d", estimate, actual)
}
