package clusterqueue

import (
	"bytes"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestIO0AppliedEntriesCountedByKind(t *testing.T) {
	require.Less(t, int(ExpireMessages), QueueKindSlots, "every command kind has a counter slot")

	m := &Machine{}
	require.Equal(t, QueueStats{}, m.QueueStats(), "a machine that applied nothing reports zero")

	var wantEntries, wantBytes [QueueKindSlots]uint64
	count := func(kind QueueCommandKind, wire []byte) QueueResponse {
		wantEntries[kind]++
		wantBytes[kind] += uint64(len(wire))
		return mustDecode(t, m.Apply(wire))
	}
	send := func(c QueueCommand) QueueResponse {
		wire, err := EncodeCommand(c)
		require.NoError(t, err)
		return count(c.Kind, wire)
	}

	declared := send(QueueCommand{Kind: DeclareQueue, Queue: queueName})
	require.NoError(t, declared.Err())
	inc := declared.Queue.Incarnation
	session := QueueCommand{Queue: queueName, Incarnation: inc, Session: 1, Owner: "stats"}
	open := session
	open.Kind, open.Prefetch, open.Consumer, open.Deadline = OpenQueueSession, 8, true, 10
	require.NoError(t, send(open).Err())
	for i := range 2 {
		wire, err := EncodePublishBatch(queueName, inc, [][]byte{bytes.Repeat([]byte{byte(i + 1)}, 100), []byte("small")})
		require.NoError(t, err)
		require.NoError(t, count(PublishBatch, wire).Err())
	}
	claim := session
	claim.Kind, claim.Sequence, claim.ClaimLimit, claim.ClaimBytes = ClaimBatch, 1, 4, MaxClaimBatchBytes
	require.NoError(t, send(claim).Err())
	settle := session
	settle.Kind, settle.Sequence, settle.Settlement, settle.Attempts = SettleBatch, 2, AckMessage, []AttemptID{1, 2}
	require.NoError(t, send(settle).Err())
	// A command that decodes is counted whatever the machine answers.
	missing, err := EncodeCommand(QueueCommand{Kind: DescribeQueue, Queue: "no-such-queue"})
	require.NoError(t, err)
	require.ErrorIs(t, count(DescribeQueue, missing).Err(), ErrQueueNotFound)

	// An entry that does not decode has no kind, so it is not counted.
	require.ErrorIs(t, mustDecode(t, m.Apply([]byte{0xff, 1, 2})).Err(), ErrInvalidCommand)

	got := m.QueueStats()
	require.Equal(t, wantEntries, got.AppliedEntries)
	require.Equal(t, wantBytes, got.AppliedBytes)
	require.EqualValues(t, 2, got.AppliedEntries[PublishBatch])
	require.EqualValues(t, 1, got.AppliedEntries[ClaimBatch])
	require.Zero(t, got.AppliedEntries[AckMessage])
	require.Zero(t, got.AppliedEntries[0], "slot 0 is no kind")
}

func TestIO0DeliverySourcesCounted(t *testing.T) {
	t.Run("inline", func(t *testing.T) {
		bodies := [][]byte{bytes.Repeat([]byte{1}, 100), bytes.Repeat([]byte{2}, 200), bytes.Repeat([]byte{3}, 300), bytes.Repeat([]byte{4}, 400)}
		m, session := claimBatchFixture(t, 4, bodies...)
		session.Sequence = 1
		wire := m.Apply(claimBatchRequest(t, session, 3, 1<<20))
		require.Len(t, mustDecode(t, wire).Deliveries, 3)
		require.Equal(t, ReadCount{Bodies: 3, Bytes: 600}, m.QueueStats().DeliveryInline, "a batch counts each body once, as inline")

		session.Kind, session.Sequence = ClaimMessage, 2
		require.NoError(t, apply(t, m, session).Err())
		require.Equal(t, ReadCount{Bodies: 4, Bytes: 1000}, m.QueueStats().DeliveryInline, "a single claim counts too")
		require.Zero(t, m.QueueStats().DeliveryHot)
		require.Zero(t, m.QueueStats().DeliveryCold)
	})

	t.Run("cold", func(t *testing.T) {
		f := newColdFix(t)
		f.publishBatch(coldBodies(4, 1<<10), 0)
		reply := f.mustRun(f.claim(3))
		require.True(t, reply.captured)
		got := f.m.QueueStats()
		require.Equal(t, ReadCount{Bodies: 3, Bytes: 3 << 10}, got.DeliveryCold, "bodies read from the journal")
		require.Zero(t, got.DeliveryInline)
		require.Zero(t, got.DeliveryHot)

		f.mustRun(f.cmd(QueueCommand{Kind: ClaimMessage}))
		require.Equal(t, ReadCount{Bodies: 4, Bytes: 4 << 10}, f.m.QueueStats().DeliveryCold, "a single cold claim counts too")
	})

	t.Run("hot", func(t *testing.T) {
		cache := NewHotPayloadCache()
		machine, session := claimBatchFixture(t, 2)
		machine.hotPayloads = cache
		first, second := bytes.Repeat([]byte{0xa1}, 64<<10), bytes.Repeat([]byte{0x36}, 64<<10)
		publish, err := EncodePublishBatch(queueName, session.Incarnation, [][]byte{first, second})
		require.NoError(t, err)
		const prefix = 16
		backing := make([]byte, prefix+len(publish), prefix+len(publish)+4096)
		copy(backing[prefix:], publish)
		command := backing[prefix:]
		source := &ownedHotPayloadSource{
			hotPayloadSource: &hotPayloadSource{Reader: bytes.NewReader(bytes.Clone(command))},
			prefix:           prefix, capacity: cap(backing),
		}
		_, err = machine.ApplyJournaled(command, false, source)
		require.NoError(t, err)

		session.Sequence = 1
		require.Len(t, mustDecode(t, machine.Apply(claimBatchRequest(t, session, 2, 1<<20))).Deliveries, 2)
		got := machine.QueueStats()
		require.Equal(t, ReadCount{Bodies: 2, Bytes: 128 << 10}, got.DeliveryHot, "bodies copied from the hot cache")
		require.Zero(t, got.DeliveryCold)
		require.Zero(t, got.DeliveryInline)
		require.Zero(t, source.reads.Load())
	})

	t.Run("assignment pages", func(t *testing.T) {
		var st readStats
		f := newColdFix(t)
		f.publishBatch(coldBodies(2, 1<<10), 0)
		cold := f.m.state.Queues[queueName].Ready
		deliveries := []Delivery{
			{MessageID: 7, Attempt: 1, Body: []byte("inline-body")},
			cold[0].delivery(2), cold[1].delivery(3),
		}
		encode, _, err := captureInlineAssignmentPage(deliveries, assignmentPageHeader{Through: 3, Count: 3}, &st)
		require.NoError(t, err)
		_, err = encode()
		require.NoError(t, err)
		require.EqualValues(t, 1, st.inline.bodies.Load())
		require.EqualValues(t, len("inline-body"), st.inline.bytes.Load())
		require.EqualValues(t, 2, st.cold.bodies.Load())
		require.EqualValues(t, 2<<10, st.cold.bytes.Load())
		require.Zero(t, st.hot.bodies.Load())
	})

	t.Run("replica page records", func(t *testing.T) {
		var st readStats
		body := bytes.Repeat([]byte{0xcd}, 64<<10)
		message, err := (journalBodyOrigin{source: missingAssignmentSource{}, offset: 37}).message(9, body)
		require.NoError(t, err)
		inline := Delivery{MessageID: 12, Attempt: 6, Body: []byte("restored-inline")}
		encode, _, err := captureAssignmentReplica([]Delivery{message.delivery(5), inline},
			assignmentPageHeader{Through: 7, Count: 2}, AssignmentCoverage{Term: 8, First: 90, Last: 95}, &st)
		require.NoError(t, err)
		_, err = encode()
		require.NoError(t, err)
		require.EqualValues(t, 1, st.inline.bodies.Load(), "the record that carries its body counts")
		require.EqualValues(t, len("restored-inline"), st.inline.bytes.Load())
		require.Zero(t, st.cold.bodies.Load(), "a referenced body is not read")
	})
}

func TestIO0DeadLetterAndBorrowedReadBytes(t *testing.T) {
	f := newCustodyFix(t, 2, 40<<10, "a", "b")
	before := f.m.QueueStats()
	require.Zero(t, before.DeadLetterReadBytes)
	require.Zero(t, before.BorrowedReadBytes)

	page := f.page()
	require.Len(t, page.Entries, 2)
	got := f.m.QueueStats()
	require.EqualValues(t, 2*(40<<10), got.DeadLetterReadBytes, "the page encoder reads both bodies")
	require.Zero(t, got.BorrowedReadBytes)
	require.Equal(t, before.DeliveryCold, got.DeliveryCold, "dead-letter reads are not deliveries")
	require.Equal(t, before.DeliveryInline, got.DeliveryInline)

	require.EqualValues(t, 0b11, f.update(DeadLetterUpdate{ID: f.ids[0], Lend: "a"}, DeadLetterUpdate{ID: f.ids[1], Lend: "b"}))
	bodies := f.borrow(BorrowedBodyItem{DeadLetter: f.ids[0], Queue: "a"}, BorrowedBodyItem{DeadLetter: 99, Queue: "a"},
		BorrowedBodyItem{DeadLetter: f.ids[1], Queue: "b"})
	require.Len(t, bodies, 3)
	got = f.m.QueueStats()
	require.EqualValues(t, 2*(40<<10), got.BorrowedReadBytes, "an unknown item reads nothing")
	require.EqualValues(t, 2*(40<<10), got.DeadLetterReadBytes, "borrowed reads do not count as dead-letter reads")
}

func TestIO0StatsSurviveSnapshotCloneAndRestore(t *testing.T) {
	m := Machine{}
	declared := apply(t, &m, QueueCommand{Kind: DeclareQueue, Queue: queueName})
	require.NoError(t, declared.Err())
	session := QueueCommand{Queue: queueName, Incarnation: declared.Queue.Incarnation, Session: 1, Owner: "stats"}
	open := session
	open.Kind, open.Prefetch, open.Consumer, open.Deadline = OpenQueueSession, 4, true, 10
	require.NoError(t, apply(t, &m, open).Err())
	require.NoError(t, apply(t, &m, QueueCommand{Kind: PublishMessage, Queue: queueName, Body: []byte("one")}).Err())
	session.Kind, session.Sequence = ClaimMessage, 1
	require.NoError(t, apply(t, &m, session).Err())
	before := m.QueueStats()
	require.EqualValues(t, 1, before.AppliedEntries[PublishMessage])
	require.EqualValues(t, 1, before.DeliveryInline.Bodies)

	clone := m.CloneForSnapshot()
	require.Equal(t, before, clone.QueueStats(), "a clone reports the counters it was cloned from")
	require.Same(t, m.state.stats, clone.state.stats, "a clone shares the counter block instead of copying it")
	snapshot, _, err := clone.CaptureRefSnapshot()()
	require.NoError(t, err)

	require.NoError(t, apply(t, &m, QueueCommand{Kind: PublishMessage, Queue: queueName, Body: []byte("two")}).Err())
	after := m.QueueStats()
	require.EqualValues(t, 2, after.AppliedEntries[PublishMessage])
	require.Equal(t, after, clone.QueueStats(), "later applies show through the clone")

	require.NoError(t, m.Restore(snapshot))
	require.Equal(t, after, m.QueueStats(), "restoring queue state keeps the counters")
	require.NoError(t, apply(t, &m, QueueCommand{Kind: DescribeQueue, Queue: queueName}).Err())
	require.EqualValues(t, after.AppliedEntries[DescribeQueue]+1, m.QueueStats().AppliedEntries[DescribeQueue])

	fresh := Machine{}
	require.NoError(t, fresh.Restore(snapshot))
	require.Equal(t, QueueStats{}, fresh.QueueStats(), "a restore never imports another machine's counters")
}

func TestIO0QueueStatsAddAndNilReadStats(t *testing.T) {
	a := QueueStats{DeliveryInline: ReadCount{1, 10}, DeliveryHot: ReadCount{2, 20}, DeliveryCold: ReadCount{3, 30},
		DeadLetterReadBytes: 4, BorrowedReadBytes: 5}
	a.AppliedEntries[PublishBatch], a.AppliedBytes[PublishBatch] = 6, 60
	b := QueueStats{DeliveryInline: ReadCount{10, 100}, DeliveryHot: ReadCount{20, 200}, DeliveryCold: ReadCount{30, 300},
		DeadLetterReadBytes: 40, BorrowedReadBytes: 50}
	b.AppliedEntries[PublishBatch], b.AppliedEntries[ClaimBatch], b.AppliedBytes[ClaimBatch] = 60, 7, 70
	sum := a.Add(b)
	require.Equal(t, ReadCount{11, 110}, sum.DeliveryInline)
	require.Equal(t, ReadCount{22, 220}, sum.DeliveryHot)
	require.Equal(t, ReadCount{33, 330}, sum.DeliveryCold)
	require.EqualValues(t, 44, sum.DeadLetterReadBytes)
	require.EqualValues(t, 55, sum.BorrowedReadBytes)
	require.EqualValues(t, 66, sum.AppliedEntries[PublishBatch])
	require.EqualValues(t, 7, sum.AppliedEntries[ClaimBatch])
	require.EqualValues(t, 60, sum.AppliedBytes[PublishBatch])
	require.EqualValues(t, 70, sum.AppliedBytes[ClaimBatch])
	require.Equal(t, a, a.Add(QueueStats{}))

	// A nil stats pointer skips counting and the read still works.
	got, err := (Delivery{MessageID: 1, Attempt: 1, Body: []byte("x")}).appendBody(nil, nil)
	require.NoError(t, err)
	require.Equal(t, []byte("x"), got)
	var machine *machineStats
	require.Nil(t, machine.deliveryReads())
	require.Nil(t, machine.deadLetterReads())
	require.Nil(t, machine.borrowedReads())
	machine.noteApplied(PublishBatch, 10)
	machine.noteApplied(QueueKindSlots, 10)
	live := new(machineStats)
	live.noteApplied(QueueCommandKind(QueueKindSlots), 10)
	require.Equal(t, QueueStats{}, live.snapshot(), "a kind beyond the slots is not counted")
}
