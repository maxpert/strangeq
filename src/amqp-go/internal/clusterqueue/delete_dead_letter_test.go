package clusterqueue

import (
	"bytes"
	"testing"

	"github.com/stretchr/testify/require"
)

// rejectInto declares name with a dead-letter policy, publishes n journaled
// bodies, claims each one and rejects it without requeue. Every body becomes a
// pending dead letter that still holds its journal span lease. When plan is
// set each dead letter also gets a destination plan.
func rejectInto(t *testing.T, m *Machine, j *fakeJournal, name string, n int, plan bool) {
	t.Helper()
	declared := apply(t, m, QueueCommand{Kind: DeclareQueue, Queue: name,
		QueueSpec: QueueSpec{Durable: true, DeadLetter: &DeadLetterPolicy{Exchange: "dlx"}}})
	require.NoError(t, declared.Err())
	session := QueueCommand{Queue: name, Incarnation: declared.Queue.Incarnation, Session: 1, Owner: "consumer",
		Prefetch: uint32(n), Deadline: deadLetterTestTime}
	session.Kind = OpenQueueSession
	require.NoError(t, apply(t, m, session).Err())
	for i := range n {
		wire, err := EncodePublishCommand(name, declared.Queue.Incarnation, PublishRecord{Body: bytes.Repeat([]byte{byte(i + 1)}, 40<<10)})
		require.NoError(t, err)
		require.NoError(t, mustDecode(t, applyWire(t, m, wire, j.source(wire))).Err())
		session.Kind, session.Sequence, session.Attempt, session.RejectedAt = ClaimMessage, uint64(2*i+1), 0, 0
		require.NoError(t, apply(t, m, session).Err())
		for attempt := range m.state.Queues[name].Sessions[1].Flights {
			session.Kind, session.Sequence, session.Attempt, session.RejectedAt = DropMessage, uint64(2*i+2), attempt, deadLetterTestTime
			require.NoError(t, apply(t, m, session).Err())
		}
	}
	if plan {
		for id, entry := range m.state.DeadLetters {
			if entry.Source == name {
				deadLetterUpdate(t, m, DeadLetterUpdate{ID: id, Plan: []string{"dlq-a", "dlq-b"}})
			}
		}
	}
}

func pendingFrom(m *Machine, source string) int {
	n := 0
	for _, entry := range m.state.DeadLetters {
		if entry.Source == source {
			n++
		}
	}
	return n
}

type deleteCounters struct {
	bodies, messages, planBytes, copyBytes, copySlots, coldBytes, inlineBytes, unrefBytes uint64
	leases                                                                                int
	pending                                                                               int
}

func deleteCountersOf(m *Machine) deleteCounters {
	s := &m.state
	return deleteCounters{bodies: s.bodies, messages: s.messages, planBytes: s.deadLetterPlanBytes,
		copyBytes: s.deadLetterCopyBytes, copySlots: s.deadLetterCopySlots, coldBytes: s.coldBytes,
		inlineBytes: s.inlineBytes, unrefBytes: s.unrefBytes, leases: len(s.spanLeases), pending: len(s.DeadLetters)}
}

func deleteQueue(t *testing.T, m *Machine, name string) {
	t.Helper()
	q := m.state.Queues[name]
	require.NotNil(t, q)
	require.NoError(t, apply(t, m, QueueCommand{Kind: DeleteQueue, Queue: name, Incarnation: q.ID}).Err())
}

// requireRestoreMatches captures m, restores into a fresh machine and requires
// identical bytes and counters, which is what another replica would hold.
func requireRestoreMatches(t *testing.T, m *Machine, j *fakeJournal) {
	t.Helper()
	state, refs, _ := capture(t, m)
	fresh := &Machine{}
	require.NoError(t, fresh.RestoreRefs(state, refs, j.retain))
	freshState, freshRefs, _ := capture(t, fresh)
	require.Equal(t, state, freshState)
	require.Equal(t, refs, freshRefs)
	require.Equal(t, deleteCountersOf(m).bodies, deleteCountersOf(fresh).bodies)
	require.Equal(t, deleteCountersOf(m).messages, deleteCountersOf(fresh).messages)
	require.Equal(t, deleteCountersOf(m).planBytes, deleteCountersOf(fresh).planBytes)
	require.Equal(t, deleteCountersOf(m).pending, deleteCountersOf(fresh).pending)
	require.Equal(t, m.state.deadLetterPending, fresh.state.deadLetterPending, "restore rebuilds the pending counts")
	requireDeadLetterPending(t, fresh)
	fresh.ReleaseJournalSources()
}

func TestDeleteQueueDropsItsPendingDeadLetters(t *testing.T) {
	for _, plan := range []bool{false, true} {
		m := &Machine{}
		upgrade(t, m)
		var j fakeJournal
		before := deleteCountersOf(m)
		rejectInto(t, m, &j, "src", 5, plan)
		require.Equal(t, 5, pendingFrom(m, "src"))
		require.Equal(t, 5, j.live(), "each pending dead letter holds a span lease")
		require.Equal(t, plan, m.state.deadLetterPlanBytes != 0)

		deleteQueue(t, m, "src")

		require.Zero(t, pendingFrom(m, "src"))
		require.False(t, m.HasDeadLetters())
		require.Empty(t, m.state.deadLetterIDs)
		require.Equal(t, before, deleteCountersOf(m), "plan=%v", plan)
		require.Zero(t, j.live(), "span leases must be released")
		requireRestoreMatches(t, m, &j)
	}
}

func TestDeleteQueueKeepsOtherSourcesDeadLetters(t *testing.T) {
	m := &Machine{}
	upgrade(t, m)
	var j fakeJournal
	rejectInto(t, m, &j, "a", 3, true)
	afterA := deleteCountersOf(m)
	rejectInto(t, m, &j, "b", 4, true)
	afterB := deleteCountersOf(m)

	deleteQueue(t, m, "a")

	got := deleteCountersOf(m)
	require.Zero(t, pendingFrom(m, "a"))
	require.Equal(t, 4, pendingFrom(m, "b"))
	require.Equal(t, afterB.bodies-afterA.bodies, got.bodies)
	require.Equal(t, afterB.messages-afterA.messages, got.messages)
	require.Equal(t, afterB.planBytes-afterA.planBytes, got.planBytes)
	require.Equal(t, afterB.copyBytes-afterA.copyBytes, got.copyBytes)
	require.Equal(t, afterB.copySlots-afterA.copySlots, got.copySlots)
	require.Equal(t, 4, got.leases)
	require.Equal(t, 4, j.live())
	require.Len(t, m.state.deadLetterIDs, 4)
	requireRestoreMatches(t, m, &j)

	deleteQueue(t, m, "b")
	require.Equal(t, deleteCounters{}, deleteCountersOf(m))
	require.Zero(t, j.live())
}

func TestDeleteQueueKeepsDeadLettersAtVersionZero(t *testing.T) {
	m := &Machine{}
	var j fakeJournal
	rejectInto(t, m, &j, "src", 2, false)
	deleteQueue(t, m, "src")
	require.Equal(t, 2, pendingFrom(m, "src"), "version 0 replicas keep them, so replicas replaying old logs agree")
}

func TestDeleteSourceKeepsLentDestinations(t *testing.T) {
	f := newCustodyFix(t, MachineVersionCrossLend, 4, 40<<10)
	a, b, c, d := f.ids[0], f.ids[1], f.ids[2], f.ids[3]
	require.EqualValues(t, 1, f.update(DeadLetterUpdate{ID: a, Plan: []string{"a", "b"}}))
	require.EqualValues(t, 1, f.update(DeadLetterUpdate{ID: b, Plan: []string{"a"}}))
	require.EqualValues(t, 1, f.update(DeadLetterUpdate{ID: c, Plan: []string{"c"}}))
	require.EqualValues(t, 1, f.update(DeadLetterUpdate{ID: d, Plan: []string{"a", "b"}}))
	// a: lent a, unconfirmed. b: lent a, confirmed, so parked. d: lent a, confirmed, b still owed.
	require.EqualValues(t, 0b1, f.update(DeadLetterUpdate{ID: a, Lend: "a"}))
	require.EqualValues(t, 0b11, f.update(DeadLetterUpdate{ID: b, Lend: "a"}, DeadLetterUpdate{ID: b, Completed: "a"}))
	require.EqualValues(t, 0b11, f.update(DeadLetterUpdate{ID: d, Lend: "a"}, DeadLetterUpdate{ID: d, Completed: "a"}))
	require.Equal(t, 4, f.j.live())

	deleteQueue(t, f.m, "src")

	_, gone := f.m.state.DeadLetters[c]
	require.False(t, gone, "an entry with no lend is dropped as at version 2")
	require.Equal(t, []string{"a"}, f.m.state.DeadLetters[a].Remaining, "a lent, unconfirmed destination is kept")
	require.Equal(t, []string{"a"}, f.m.state.DeadLetters[a].Lent)
	require.Empty(t, f.m.state.DeadLetters[d].Remaining, "a non-lent destination is dropped")
	require.Equal(t, []string{"a"}, f.m.state.DeadLetters[d].Lent)
	require.Equal(t, 3, f.j.live())
	require.True(t, f.m.HasDeadLetters(), "a is still owed its kind 26 record")
	require.Equal(t, []uint64{a}, f.m.state.deadLetterIDs)
	require.Equal(t, []uint64{b, d}, f.m.state.parkedIDs, "d became parked by the drop")
	require.EqualValues(t, 3*9+9, f.m.state.deadLetterPlanBytes, "a: Remaining+Lent, b: Lent, d: Lent")
	f.requireRestoreRebuilds()

	got := f.borrow(BorrowedBodyItem{DeadLetter: d, Queue: "a"})
	require.True(t, got[0].Found, "a kept entry stays readable after the source is gone")
	require.Equal(t, f.bodies[3], got[0].Body)

	require.EqualValues(t, 0b111, f.update(DeadLetterUpdate{ID: a, Release: "a"}, DeadLetterUpdate{ID: b, Release: "a"}, DeadLetterUpdate{ID: d, Release: "a"}))
	f.requireNoLeak()
}

func TestDeleteSourceAtVersionTwoStillDropsEverything(t *testing.T) {
	f := newCustodyFix(t, MachineVersionRefMove, 3, 40<<10, "a", "b")
	deleteQueue(t, f.m, "src")
	f.requireNoLeak()
	for _, plan := range []bool{false, true} {
		m := &Machine{}
		toVersion(t, m, MachineVersionRefMove)
		var j fakeJournal
		rejectInto(t, m, &j, "src", 3, plan)
		deleteQueue(t, m, "src")
		require.Equal(t, deleteCounters{}, deleteCountersOf(m), "plan=%v", plan)
		require.Zero(t, j.live())
	}
}
