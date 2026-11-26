package clusterqueue

import (
	"fmt"
	"testing"

	"github.com/stretchr/testify/require"
)

// pushFixture declares queueName on m and opens one AutoAssign consumer.
func pushFixture(t *testing.T, m *Machine, prefetch uint32) QueueCommand {
	t.Helper()
	declared := apply(t, m, QueueCommand{Kind: DeclareQueue, Queue: queueName})
	require.NoError(t, declared.Err())
	open := QueueCommand{Kind: OpenQueueSession, Queue: queueName, Incarnation: declared.Queue.Incarnation,
		Session: 1, Owner: "push", Prefetch: prefetch, Consumer: true, AutoAssign: true, Deadline: 100}
	require.NoError(t, apply(t, m, open).Err())
	return open
}

func publishN(t *testing.T, m *Machine, incarnation QueueID, n int) {
	t.Helper()
	for i := range n {
		require.NoError(t, apply(t, m, QueueCommand{Kind: PublishMessage, Queue: queueName,
			Incarnation: incarnation, Body: []byte{byte('a' + i)}}).Err())
	}
}

func pageRequest(open QueueCommand, after AttemptID) AssignmentRequest {
	return AssignmentRequest{Queue: open.Queue, Incarnation: open.Incarnation, Session: open.Session,
		Owner: open.Owner, After: after, Limit: MaxClaimBatchMessages, Bytes: MaxClaimBatchBytes}
}

func TestAssignmentPageReadyRoundTrip(t *testing.T) {
	m := new(NewAssignmentMachine())
	open := pushFixture(t, m, 2)
	publishN(t, m, open.Incarnation, 5)
	request := pageRequest(open, 0)

	encode, size, err := m.CaptureAssignmentPage(request)
	require.NoError(t, err)
	require.NotZero(t, size)
	page, err := encode()
	require.NoError(t, err)

	deliveries, through, depth, err := DecodeAssignmentPageReady(page, request)
	require.NoError(t, err)
	require.Len(t, deliveries, 2)
	require.EqualValues(t, 2, through)
	require.EqualValues(t, 3, depth.Ready, "5 published, 2 assigned")

	legacy, legacyThrough, err := DecodeAssignmentPage(page, request)
	require.NoError(t, err)
	require.Equal(t, deliveries, legacy)
	require.Equal(t, through, legacyThrough)

	// An empty page still reports the depth.
	_, _, emptyDepth, err := DecodeAssignmentPageReady(mustPage(t, m, pageRequest(open, 2)), pageRequest(open, 2))
	require.NoError(t, err)
	require.EqualValues(t, 3, emptyDepth.Ready)
	_, _, _, err = DecodeAssignmentPageReady(page, AssignmentRequest{})
	require.ErrorIs(t, err, ErrInvalidCommand)
}

func mustPage(t *testing.T, m *Machine, request AssignmentRequest) []byte {
	t.Helper()
	encode, _, err := m.CaptureAssignmentPage(request)
	require.NoError(t, err)
	page, err := encode()
	require.NoError(t, err)
	return page
}

func TestAssignmentPageReadyIsBoundedAndOmittedAtZero(t *testing.T) {
	request := AssignmentRequest{Queue: queueName, Incarnation: 1, Session: 1, Owner: "o", Limit: 1, Bytes: 1}
	over, err := encodeFrame(assignmentPageHeader{Through: 0, Ready: maxIndexedMessages + 1}, nil)
	require.NoError(t, err)
	_, _, _, err = DecodeAssignmentPageReady(over, request)
	require.ErrorIs(t, err, ErrInvalidCommand)

	zero, err := encodeFrame(assignmentPageHeader{}, nil)
	require.NoError(t, err)
	require.NotContains(t, string(zero), "Ready", "a zero depth keeps the pre-V6 page bytes")
}

func TestLocalAssignmentPageCarriesReady(t *testing.T) {
	m, _, request, _ := borrowedAssignmentFixture(t, 2)
	require.NoError(t, apply(t, m, QueueCommand{Kind: PublishMessage, Queue: queueName,
		Incarnation: request.Incarnation, Body: []byte("queued")}).Err())
	for _, allowBorrow := range []bool{true, false} {
		encode, _, err := m.CaptureLocalAssignmentPage(request, allowBorrow)
		require.NoError(t, err)
		page, err := encode()
		require.NoError(t, err)
		require.EqualValues(t, 1, page.Ready, "borrow=%v", allowBorrow)
		require.EqualValues(t, 2, page.Through)
		page.Release()
	}
}

func upgradeToVersion(t *testing.T, m *Machine, version uint8) {
	t.Helper()
	data, err := EncodeUpgradeMachine(version)
	require.NoError(t, err)
	require.NoError(t, mustDecode(t, m.Apply(data)).Err())
	require.Equal(t, version, m.MachineVersion())
}

// defaultMachines are the two machines the default engine builds: plain and
// with the node-wide hot payload cache. Neither is an assignment machine.
func defaultMachines() map[string]func() *Machine {
	return map[string]func() *Machine{
		"default":     func() *Machine { return &Machine{} },
		"hot payload": func() *Machine { return new(NewHotPayloadMachine(NewHotPayloadCache())) },
	}
}

func TestV6AssignmentFramesRefusedBelowV6(t *testing.T) {
	for name, build := range defaultMachines() {
		t.Run(name, func(t *testing.T) {
			m := build()
			upgradeToVersion(t, m, MachineVersionPipelines)
			declared := apply(t, m, QueueCommand{Kind: DeclareQueue, Queue: queueName})
			require.NoError(t, declared.Err())
			pull := QueueCommand{Kind: OpenQueueSession, Queue: queueName, Incarnation: declared.Queue.Incarnation,
				Session: 1, Owner: "pull", Prefetch: 3, Consumer: true, Deadline: 100}
			require.NoError(t, apply(t, m, pull).Err())
			before := stateImage(t, m)

			push := pull
			push.Session, push.Owner, push.AutoAssign = 2, "push", true
			require.ErrorIs(t, apply(t, m, push).Err(), ErrInvalidCommand, "AutoAssign open below V6")
			credit := QueueCommand{Kind: SetAssignmentCredit, Queue: queueName, Incarnation: pull.Incarnation,
				Session: 1, Owner: "pull", Sequence: 1, Prefetch: 5}
			require.ErrorIs(t, apply(t, m, credit).Err(), ErrInvalidCommand, "SetAssignmentCredit below V6")
			require.Equal(t, before, stateImage(t, m), "a refused frame changes nothing")

			upgradeToVersion(t, m, MachineVersionPushAssignments)
			require.NoError(t, apply(t, m, push).Err(), "AutoAssign open at V6")
			require.True(t, m.state.Queues[queueName].Sessions[2].AutoAssign)
		})
	}
}

// pushScript drives one AutoAssign consumer through publish, ack, DLX drop,
// requeue and release, checking each transition.
func pushScript(t *testing.T, m *Machine, dead bool) {
	t.Helper()
	spec := QueueSpec{}
	if dead {
		spec = QueueSpec{Durable: true, DeadLetter: &DeadLetterPolicy{Exchange: "dlx", RoutingKey: "dead", HasRoutingKey: true}}
	}
	declared := apply(t, m, QueueCommand{Kind: DeclareQueue, Queue: queueName, QueueSpec: spec})
	require.NoError(t, declared.Err())
	open := QueueCommand{Kind: OpenQueueSession, Queue: queueName, Incarnation: declared.Queue.Incarnation,
		Session: 1, Owner: "push", Prefetch: 3, Consumer: true, AutoAssign: true, Deadline: 100}
	require.NoError(t, apply(t, m, open).Err())
	q := m.state.Queues[queueName]
	sess := q.Sessions[1]
	flights := func() map[AttemptID]MessageID {
		out := make(map[AttemptID]MessageID, len(sess.Flights))
		for attempt, message := range sess.Flights {
			out[attempt] = message.ID
		}
		return out
	}
	ready := func() (ids []MessageID, redelivered []bool) {
		for _, message := range q.Ready {
			ids, redelivered = append(ids, message.ID), append(redelivered, message.Redelivered)
		}
		return ids, redelivered
	}
	seq := uint64(0)
	settle := func(kind QueueCommandKind, attempt AttemptID) {
		t.Helper()
		seq++
		c := QueueCommand{Kind: kind, Queue: queueName, Incarnation: open.Incarnation, Session: 1, Owner: "push",
			Sequence: seq, Attempt: attempt}
		if kind == DropMessage {
			c.RejectedAt = 50
		}
		require.NoError(t, apply(t, m, c).Err(), "%v of %d", kind, attempt)
	}

	publishN(t, m, open.Incarnation, 5)
	require.Equal(t, map[AttemptID]MessageID{1: 1, 2: 2, 3: 3}, flights(), "prefetch 3 of 5")
	require.EqualValues(t, 3, sess.AssignedThrough)
	ids, _ := ready()
	require.Equal(t, []MessageID{4, 5}, ids)

	settle(AckMessage, 1)
	settle(AckMessage, 2)
	require.Equal(t, map[AttemptID]MessageID{3: 3, 4: 4, 5: 5}, flights(), "two acks assign two more")
	require.EqualValues(t, 5, sess.AssignedThrough)
	ids, _ = ready()
	require.Empty(t, ids)

	publishN(t, m, open.Incarnation, 3)
	ids, _ = ready()
	require.Equal(t, []MessageID{6, 7, 8}, ids, "credit is full, so publishes stay ready")

	settle(DropMessage, 3)
	require.Equal(t, map[AttemptID]MessageID{4: 4, 5: 5, 6: 6}, flights(), "a drop frees credit for a replacement")
	if dead {
		require.Len(t, m.state.DeadLetters, 1)
	}

	settle(RequeueMessage, 4)
	require.Equal(t, map[AttemptID]MessageID{5: 5, 6: 6, 7: 7}, flights(), "a requeue goes to the tail")
	ids, redelivered := ready()
	require.Equal(t, []MessageID{8, 4}, ids)
	require.Equal(t, []bool{false, true}, redelivered)

	settle(AckMessage, 5)
	settle(AckMessage, 6)
	require.Equal(t, map[AttemptID]MessageID{7: 7, 8: 8, 9: 4}, flights())
	require.True(t, sess.Flights[9].Redelivered, "the requeued message is reassigned as redelivered")
	require.False(t, sess.Flights[8].Redelivered)

	seq++
	released := apply(t, m, QueueCommand{Kind: ReleaseQueueSession, Queue: queueName, Incarnation: open.Incarnation,
		Session: 1, Owner: "push", Sequence: seq})
	require.NoError(t, released.Err())
	ids, redelivered = ready()
	require.Equal(t, []MessageID{7, 8, 4}, ids, "release requeues the flights in attempt order")
	require.Equal(t, []bool{true, true, true}, redelivered)
	require.Zero(t, q.unacked)
	require.Empty(t, q.pushEligible)
}

func TestV6DefaultMachineAssignsOnPublishAndSettle(t *testing.T) {
	for name, build := range defaultMachines() {
		for _, dead := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/dead-letter=%v", name, dead), func(t *testing.T) {
				m := build()
				upgradeToVersion(t, m, MachineVersionPushAssignments)
				pushScript(t, m, dead)
			})
		}
	}
}

func TestV6SnapshotRoundTripDefaultMachine(t *testing.T) {
	m := &Machine{}
	upgradeToVersion(t, m, MachineVersionPushAssignments)
	declared := apply(t, m, QueueCommand{Kind: DeclareQueue, Queue: queueName})
	require.NoError(t, declared.Err())
	inc := declared.Queue.Incarnation
	for id, prefetch := range []uint32{2, 4} {
		require.NoError(t, apply(t, m, QueueCommand{Kind: OpenQueueSession, Queue: queueName, Incarnation: inc,
			Session: SessionID(id + 1), Owner: "c" + string(rune('1'+id)), Prefetch: prefetch, Consumer: true,
			AutoAssign: true, Deadline: 100}).Err())
	}
	publishN(t, m, inc, 5)
	q := m.state.Queues[queueName]
	require.Equal(t, []SessionID{2}, q.pushEligible, "session 1 is full, session 2 still has credit")

	state, refs, legacy, err := m.CaptureRefSnapshot()()
	require.NoError(t, err)
	require.False(t, legacy)
	restored := &Machine{}
	require.NoError(t, restored.RestoreRefs(state, refs, (&fakeJournal{}).retain))
	rq := restored.state.Queues[queueName]
	require.Equal(t, q.pushEligible, rq.pushEligible)
	require.Equal(t, q.LastAssignedSession, rq.LastAssignedSession)
	require.Equal(t, stateImage(t, m), stateImage(t, restored))

	for step, c := range []QueueCommand{
		{Kind: PublishMessage, Queue: queueName, Incarnation: inc, Body: []byte("next")},
		{Kind: AckMessage, Queue: queueName, Incarnation: inc, Session: 1, Owner: "c1", Sequence: 1, Attempt: 1},
		{Kind: SetAssignmentCredit, Queue: queueName, Incarnation: inc, Session: 2, Owner: "c2", Sequence: 1, Prefetch: 9},
		{Kind: PublishMessage, Queue: queueName, Incarnation: inc, Body: []byte("last")},
	} {
		require.Equal(t, apply(t, m, c), apply(t, restored, c), "step %d", step)
	}
	require.Equal(t, stateImage(t, m), stateImage(t, restored))
	require.Equal(t, q.pushEligible, rq.pushEligible)
}

func TestV6RestoreGatesAutoAssignOnTheSnapshotVersion(t *testing.T) {
	v6 := &Machine{}
	upgradeToVersion(t, v6, MachineVersionPushAssignments)
	open := pushFixture(t, v6, 2)
	publishN(t, v6, open.Incarnation, 3)
	state, refs, _, err := v6.CaptureRefSnapshot()()
	require.NoError(t, err)

	forged := forgeRefHeader(t, state, func(h *refSnapshotHeader) { h.State.Version = MachineVersionPipelines })
	target := &Machine{}
	err = target.RestoreRefs(forged, refs, (&fakeJournal{}).retain)
	require.Error(t, err, "a V5 snapshot cannot hold a registered consumer")
	require.ErrorContains(t, err, "in snapshot")

	require.NoError(t, (&Machine{}).RestoreRefs(state, refs, (&fakeJournal{}).retain))
}

func TestV6V5SnapshotRestoresThenUpgrades(t *testing.T) {
	v5 := &Machine{}
	upgradeToVersion(t, v5, MachineVersionPipelines)
	declared := apply(t, v5, QueueCommand{Kind: DeclareQueue, Queue: queueName})
	require.NoError(t, declared.Err())
	inc := declared.Queue.Incarnation
	pull := QueueCommand{Kind: OpenQueueSession, Queue: queueName, Incarnation: inc, Session: 1, Owner: "pull",
		Prefetch: 2, Consumer: true, Deadline: 100}
	require.NoError(t, apply(t, v5, pull).Err())
	publishN(t, v5, inc, 3)
	require.NoError(t, apply(t, v5, QueueCommand{Kind: ClaimMessage, Queue: queueName, Incarnation: inc,
		Session: 1, Owner: "pull", Sequence: 1}).Err())

	state, refs, _, err := v5.CaptureRefSnapshot()()
	require.NoError(t, err)
	restored := &Machine{}
	require.NoError(t, restored.RestoreRefs(state, refs, (&fakeJournal{}).retain))
	require.EqualValues(t, MachineVersionPipelines, restored.MachineVersion())

	push := pull
	push.Session, push.Owner, push.AutoAssign = 2, "push", true
	require.ErrorIs(t, apply(t, restored, push).Err(), ErrInvalidCommand)
	upgradeToVersion(t, restored, MachineVersionPushAssignments)
	require.NoError(t, apply(t, restored, push).Err())
	rq := restored.state.Queues[queueName]
	require.Len(t, rq.Sessions[2].Flights, 2, "the new push consumer takes the 2 ready messages")
	require.Len(t, rq.Sessions[1].Flights, 1, "the pull session keeps its claim")
}

func TestV6WindowedSettlesReplayOnPushSession(t *testing.T) {
	m := &Machine{}
	upgradeToVersion(t, m, MachineVersionPushAssignments)
	open := pushFixture(t, m, 8)
	publishN(t, m, open.Incarnation, 16)
	settle := func(seq uint64, attempts ...AttemptID) QueueCommand {
		return QueueCommand{Kind: SettleBatch, Queue: queueName, Incarnation: open.Incarnation, Session: 1,
			Owner: open.Owner, Sequence: seq, Settlement: AckMessage, Attempts: attempts}
	}
	var replies [5]QueueResponse
	for seq := uint64(1); seq <= 4; seq++ {
		replies[seq] = apply(t, m, settle(seq, AttemptID(2*seq-1), AttemptID(2*seq)))
		require.NoError(t, replies[seq].Err(), "settle %d", seq)
	}
	sess := m.state.Queues[queueName].Sessions[1]
	require.Len(t, sess.Flights, 8, "every settle refilled its credit")
	require.EqualValues(t, 16, sess.AssignedThrough)
	image := stateImage(t, m)

	replay := apply(t, m, settle(2, 3, 4))
	require.NoError(t, replay.Err())
	require.Equal(t, replies[2], replay, "sequence 2 answers from the ring")
	require.Equal(t, image, stateImage(t, m), "a replay settles and assigns nothing")
	require.ErrorIs(t, apply(t, m, settle(2, 3, 5)).Err(), ErrSequenceConflict)
	require.ErrorIs(t, apply(t, m, settle(6, 9, 10)).Err(), ErrSequenceGap)
	require.NoError(t, apply(t, m, settle(5, 9, 10)).Err())
}

// coldPushPair is a V6 machine whose bodies are cold on a counting journal,
// and a plain twin that holds the same bodies inline.
func coldPushPair(t *testing.T, prefetch uint32) (m, twin *Machine, node *nodeJournal, open QueueCommand) {
	t.Helper()
	node = &nodeJournal{}
	node.pad(777)
	m, twin = &Machine{}, &Machine{}
	for _, machine := range []*Machine{m, twin} {
		upgradeToVersion(t, machine, MachineVersionPushAssignments)
		open = pushFixture(t, machine, prefetch)
	}
	m.state.inlineBytes = maxInlineBodyBytes
	return m, twin, node, open
}

func publishColdPair(t *testing.T, m, twin *Machine, node *nodeJournal, wire []byte) {
	t.Helper()
	_, err := m.ApplyJournaled(wire, false, node.append(wire, 0))
	require.NoError(t, err)
	_, err = twin.ApplyCommitted(wire, false)
	require.NoError(t, err)
}

func TestAssignmentPageCarriesReadyAndCoalescesColdReads(t *testing.T) {
	m, twin, node, open := coldPushPair(t, 33)
	bodies := coldBodies(36, 1<<10)
	wire, err := EncodePublishBatch(queueName, open.Incarnation, bodies)
	require.NoError(t, err)
	publishColdPair(t, m, twin, node, wire)
	request := pageRequest(open, 0)

	encode, size, err := m.CaptureAssignmentPage(request)
	require.NoError(t, err)
	require.GreaterOrEqual(t, size, minDeferredReplyBytes, "a page that reads the journal is encoded off the group lock")
	before := node.calls.Load()
	page, err := encode()
	require.NoError(t, err)
	require.EqualValues(t, 1, node.calls.Load()-before, "32 adjacent cold bodies are one ranged read")

	twinEncode, _, err := twin.CaptureAssignmentPage(request)
	require.NoError(t, err)
	want, err := twinEncode()
	require.NoError(t, err)
	require.Equal(t, want, page, "the page bytes do not depend on where the bodies sit")

	deliveries, through, depth, err := DecodeAssignmentPageReady(page, request)
	require.NoError(t, err)
	require.Len(t, deliveries, 32)
	require.EqualValues(t, 32, through)
	require.EqualValues(t, 3, depth.Ready, "36 published, 33 assigned")
	for i, delivery := range deliveries {
		require.Equal(t, bodies[i], delivery.Body)
	}
}

func TestAssignmentPageSmallColdBodyIsDeferred(t *testing.T) {
	m, twin, node, open := coldPushPair(t, 5)
	publishColdPair(t, m, twin, node, publishWire(t, []byte("small")))
	request := pageRequest(open, 0)

	_, size, err := twin.CaptureAssignmentPage(request)
	require.NoError(t, err)
	require.Less(t, size, minDeferredReplyBytes, "an inline body keeps the inline path")
	encode, size, err := m.CaptureAssignmentPage(request)
	require.NoError(t, err)
	require.EqualValues(t, minDeferredReplyBytes, size, "a small cold body still reads the journal")
	before := node.calls.Load()
	page, err := encode()
	require.NoError(t, err)
	require.EqualValues(t, 1, node.calls.Load()-before)
	deliveries, _, _, err := DecodeAssignmentPageReady(page, request)
	require.NoError(t, err)
	require.Len(t, deliveries, 1)
	require.Equal(t, []byte("small"), deliveries[0].Body)
}
