package clusterqueue

import (
	"testing"

	"github.com/stretchr/testify/require"
)

// deadLetterBacklog rejects n messages of a dead-lettering queue, so n dead
// letters wait for a plan and the queue itself is empty.
func deadLetterBacklog(t *testing.T, m *Machine, n int) QueueID {
	t.Helper()
	declared := apply(t, m, QueueCommand{Kind: DeclareQueue, Queue: queueName,
		QueueSpec: QueueSpec{Durable: true, DeadLetter: &DeadLetterPolicy{Exchange: "dlx"}}})
	require.NoError(t, declared.Err())
	rejecter := QueueCommand{Kind: OpenQueueSession, Queue: queueName, Incarnation: declared.Queue.Incarnation,
		Session: 1, Owner: "rejecter", Prefetch: 1, Consumer: true, Deadline: deadLetterTestTime}
	require.NoError(t, apply(t, m, rejecter).Err())
	for i := range n {
		require.NoError(t, apply(t, m, QueueCommand{Kind: PublishMessage, Queue: queueName,
			Incarnation: declared.Queue.Incarnation, Body: []byte{byte(i)}}).Err())
		rejecter.Kind, rejecter.Sequence, rejecter.Attempt, rejecter.RejectedAt = ClaimMessage, rejecter.Sequence+1, 0, 0
		claimed := apply(t, m, rejecter)
		require.NoError(t, claimed.Err())
		rejecter.Kind, rejecter.Sequence = DropMessage, rejecter.Sequence+1
		rejecter.Attempt, rejecter.RejectedAt = claimed.Result.Delivery.Attempt, deadLetterTestTime
		require.NoError(t, apply(t, m, rejecter).Err())
	}
	require.EqualValues(t, n, m.DeadLettering(queueName))
	return declared.Queue.Incarnation
}

func TestPublishReplyReportsDeadLetteringBelowTheReadyFloor(t *testing.T) {
	m := &Machine{}
	incarnation := deadLetterBacklog(t, m, 3)
	reply := apply(t, m, QueueCommand{Kind: PublishMessage, Queue: queueName, Incarnation: incarnation, Body: []byte("x")})
	require.NoError(t, reply.Err())
	require.EqualValues(t, 1, reply.Queue.Ready, "one ready message is under the floor, the backlog still shows")
	require.EqualValues(t, 3, reply.Queue.DeadLettering)
	require.EqualValues(t, 1, reply.Queue.Consumers)

	batch := applyPublishBatchWire(t, m, QueueCommand{Kind: publishBatchWireKind, Queue: queueName},
		publishBatchWireBody([]byte("a"), []byte("b")))
	require.NoError(t, batch.Err())
	require.EqualValues(t, 3, batch.Queue.Ready)
	require.EqualValues(t, 3, batch.Queue.DeadLettering)
}

func TestPublishReplyAddsNothingWithoutABacklog(t *testing.T) {
	m := &Machine{}
	incarnation := deadLetterBacklog(t, m, 1)
	// The dead letter moves to its destination, so nothing is pending.
	deadLetterUpdate(t, m, DeadLetterUpdate{ID: m.state.LastDeadLetter, Plan: []string{"dlq"}})
	deadLetterUpdate(t, m, DeadLetterUpdate{ID: m.state.LastDeadLetter, Completed: "dlq"})
	require.Zero(t, m.DeadLettering(queueName))
	reply := apply(t, m, QueueCommand{Kind: PublishMessage, Queue: queueName, Incarnation: incarnation, Body: []byte("x")})
	require.NoError(t, reply.Err())
	require.Equal(t, QueueInfo{}, reply.Queue, "no backlog and a shallow queue keep the reply as small as before")
}

func TestDescribeReportsDeadLetteringAndDeclareDoesNot(t *testing.T) {
	m := &Machine{}
	deadLetterBacklog(t, m, 4)
	described := apply(t, m, QueueCommand{Kind: DescribeQueue, Queue: queueName})
	require.NoError(t, described.Err())
	require.EqualValues(t, 4, described.Queue.DeadLettering)
	require.Zero(t, described.Queue.Ready)

	declared := apply(t, m, QueueCommand{Kind: DeclareQueue, Queue: queueName,
		QueueSpec: QueueSpec{Durable: true, DeadLetter: &DeadLetterPolicy{Exchange: "dlx"}}})
	require.NoError(t, declared.Err())
	require.Zero(t, declared.Queue.DeadLettering, "declare-ok message_count stays the ready count")
	listed := apply(t, m, QueueCommand{Kind: DeclareQueue, Queue: queueName,
		QueueSpec: QueueSpec{Durable: true, DeadLetter: &DeadLetterPolicy{Exchange: "dlx"}}})
	require.Zero(t, listed.Queue.DeadLettering)
}

func TestAssignmentPageCarriesDeadLettering(t *testing.T) {
	m := new(Machine)
	incarnation := deadLetterBacklog(t, m, 3)
	push := QueueCommand{Kind: OpenQueueSession, Queue: queueName, Incarnation: incarnation,
		Session: 2, Owner: "push", Prefetch: 2, Consumer: true, AutoAssign: true, Deadline: deadLetterTestTime}
	require.NoError(t, apply(t, m, push).Err())
	publishN(t, m, incarnation, 3)
	request := pageRequest(push, 0)

	encode, _, err := m.CaptureAssignmentPage(request)
	require.NoError(t, err)
	wire, err := encode()
	require.NoError(t, err)
	deliveries, _, depth, err := DecodeAssignmentPageReady(wire, request)
	require.NoError(t, err)
	require.Len(t, deliveries, 2)
	require.Equal(t, AssignmentDepth{Ready: 1, DeadLettering: 3}, depth)

	for _, borrow := range []bool{false, true} {
		encodeLocal, _, err := m.CaptureLocalAssignmentPage(request, borrow)
		require.NoError(t, err)
		page, err := encodeLocal()
		require.NoError(t, err)
		require.EqualValues(t, 1, page.Ready, "borrow=%v", borrow)
		require.EqualValues(t, 3, page.DeadLettering, "borrow=%v", borrow)
		page.Release()
	}
}

func TestLocalBorrowedPageCarriesDeadLettering(t *testing.T) {
	m, _, request, _ := borrowedAssignmentFixture(t, 2)
	m.state.deadLetterPending = map[string]uint64{queueName: 9}
	encode, _, err := m.CaptureLocalAssignmentPage(request, true)
	require.NoError(t, err)
	page, err := encode()
	require.NoError(t, err)
	require.EqualValues(t, 9, page.DeadLettering)
	page.Release()
	m.ReleaseJournalSources()
}

// A zero backlog is not written, and a page that omits it reads as 0.
func TestDeadLetteringIsOmittedAtZeroAndTolerated(t *testing.T) {
	request := AssignmentRequest{Queue: queueName, Incarnation: 1, Session: 1, Owner: "o", Limit: 1, Bytes: 1}
	zero := pageFrame(t, frameTag, kindAssignmentPage, &assignmentPageHeader{}, nil)
	_, _, zeroMeta, _, err := parseFrame(zero, frameTag)
	require.NoError(t, err)
	require.Equal(t, []byte{0x80}, zeroMeta, "a zero backlog is not written")
	info, err := (&QueueInfo{Ready: 3}).MarshalMsg(nil)
	require.NoError(t, err)
	require.Equal(t, msgpMap("r", uint64(3)), info, "a zero depth is not written")

	omitted := pageFrame(t, frameTag, kindAssignmentPage, &assignmentPageHeader{Ready: 7}, nil)
	_, _, depth, err := DecodeAssignmentPageReady(omitted, request)
	require.NoError(t, err)
	require.Equal(t, AssignmentDepth{Ready: 7}, depth, "a page without the member reports no backlog")

	current := pageFrame(t, frameTag, kindAssignmentPage, &assignmentPageHeader{Ready: 7, DeadLettering: 5}, nil)
	_, _, depth, err = DecodeAssignmentPageReady(current, request)
	require.NoError(t, err)
	require.Equal(t, AssignmentDepth{Ready: 7, DeadLettering: 5}, depth)
}
