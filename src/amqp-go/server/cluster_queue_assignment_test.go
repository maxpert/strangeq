package server

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/maxpert/amqp-go/internal/cluster"
	"github.com/maxpert/amqp-go/internal/clusterqueue"
	"github.com/maxpert/amqp-go/internal/clusterraft"
	"github.com/maxpert/amqp-go/protocol"
	"github.com/stretchr/testify/require"
)

type observedAssignmentNode struct {
	*cluster.Node
	mu          sync.Mutex
	commands    []clusterqueue.QueueCommand
	pageReads   int
	pageReplies int
	waitStarted chan struct{}
}

func (n *observedAssignmentNode) Submit(ctx context.Context, queue string, wire []byte) ([]byte, error) {
	if command, err := clusterqueue.DecodeCommand(wire); err == nil {
		n.mu.Lock()
		n.commands = append(n.commands, command)
		n.mu.Unlock()
	}
	reply, err := n.Node.Submit(ctx, queue, wire)
	if result, decodeErr := clusterqueue.DecodeResponse(reply); err == nil && decodeErr == nil && result.AssignmentAfter != nil {
		n.mu.Lock()
		n.pageReplies++
		n.mu.Unlock()
	}
	return reply, err
}

func (n *observedAssignmentNode) WaitAssignmentReady(ctx context.Context, request clusterqueue.AssignmentRequest) error {
	n.mu.Lock()
	started := n.waitStarted
	n.waitStarted = nil
	if started != nil {
		close(started)
	}
	n.mu.Unlock()
	return n.Node.WaitAssignmentReady(ctx, request)
}

func (n *observedAssignmentNode) ReadAssignmentPage(ctx context.Context, request clusterqueue.AssignmentRequest) ([]clusterqueue.Delivery, clusterqueue.AttemptID, error) {
	n.mu.Lock()
	n.pageReads++
	n.mu.Unlock()
	return n.Node.ReadAssignmentPage(ctx, request)
}

func (n *observedAssignmentNode) observeNextWait() <-chan struct{} {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.waitStarted = make(chan struct{})
	return n.waitStarted
}

func (n *observedAssignmentNode) count(kind clusterqueue.QueueCommandKind) int {
	n.mu.Lock()
	defer n.mu.Unlock()
	count := 0
	for i := range n.commands {
		got := &n.commands[i]
		if got.Kind == kind {
			count++
		}
	}
	return count
}

func (n *observedAssignmentNode) settlementAssignmentRequests() int {
	n.mu.Lock()
	defer n.mu.Unlock()
	count := 0
	for i := range n.commands {
		command := &n.commands[i]
		if command.AssignmentAfter != nil {
			count++
		}
	}
	return count
}

func (n *observedAssignmentNode) assignmentPageReads() int {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.pageReads
}

func (n *observedAssignmentNode) settlementAssignmentReplies() int {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.pageReplies
}

func TestClusterQueueAssignmentAckReplySuppliesNextFlight(t *testing.T) {
	node, err := cluster.OpenLocal(cluster.Config{
		Directory: t.TempDir(), Shards: 1, ExperimentalAssignments: true,
		NewMachine: func(uint64) clusterraft.Machine { return NewClusterMachine() },
	})
	require.NoError(t, err)
	defer node.Close()
	peer := &observedAssignmentNode{Node: node}
	b := NewClusterBroker(peer)
	const queue = "mqtt-committed-refill"
	_, err = b.DeclareQueue(queue, true, false, false, nil)
	require.NoError(t, err)
	// Keep one item ready after the ACK assigns its replacement: settlement
	// pages are an opportunistic reply produced while the queue remains hot.
	for _, body := range []string{"first", "replacement", "still-ready"} {
		require.NoError(t, b.PublishMessage("", queue, &protocol.Message{Body: []byte(body)}))
	}

	assignment, err := b.OpenQueueAssignment(t.Context(), queue, 1)
	require.NoError(t, err)
	defer assignment.Close(t.Context())
	first, err := assignment.Read(t.Context(), 1, clusterqueue.MaxClaimBatchBytes)
	require.NoError(t, err)
	require.Len(t, first, 1)
	require.Equal(t, "first", string(first[0].Message.Body))
	first[0].Message.ReleaseBody()
	require.Equal(t, 1, peer.assignmentPageReads())

	require.NoError(t, b.AcknowledgeGetDelivery(first[0].Message.DeliveryTag))
	require.Equal(t, 1, peer.settlementAssignmentRequests(), "the ACK requests its newly committed replacement")
	require.Equal(t, 1, peer.settlementAssignmentReplies(), "the committed ACK returns the replacement page")
	replacement, err := assignment.Read(t.Context(), 1, clusterqueue.MaxClaimBatchBytes)
	require.NoError(t, err)
	require.Len(t, replacement, 1)
	require.Equal(t, "replacement", string(replacement[0].Message.Body))
	replacement[0].Message.ReleaseBody()
	require.Equal(t, 1, peer.assignmentPageReads(), "the next flight came from the committed ACK reply")
}

func TestClusterQueueAssignmentBufferedPageHonorsReadBudgets(t *testing.T) {
	session := &clusterSession{assignmentPage: bufferedAssignmentPage{
		after: 0, through: 3,
		deliveries: []clusterqueue.Delivery{
			{Attempt: 1, Body: []byte("four")},
			{Attempt: 2, Body: []byte("five!")},
			{Attempt: 3, Body: []byte("six!!!")},
		},
	}}

	page := session.takeBufferedAssignmentPageBounded(2, 8)
	require.Equal(t, []clusterqueue.AttemptID{1}, assignmentAttempts(page.deliveries), "the byte budget leaves the second flight buffered")
	session.assignmentCursor = page.through
	page = session.takeBufferedAssignmentPageBounded(1, clusterqueue.MaxClaimBatchBytes)
	require.Equal(t, []clusterqueue.AttemptID{2}, assignmentAttempts(page.deliveries), "the count budget leaves the third flight buffered")
	session.assignmentCursor = page.through
	page = session.takeBufferedAssignmentPageBounded(2, clusterqueue.MaxClaimBatchBytes)
	require.Equal(t, []clusterqueue.AttemptID{3}, assignmentAttempts(page.deliveries))
	require.Empty(t, session.assignmentPage.deliveries)
}

func assignmentAttempts(deliveries []clusterqueue.Delivery) []clusterqueue.AttemptID {
	attempts := make([]clusterqueue.AttemptID, len(deliveries))
	for i := range deliveries {
		attempts[i] = deliveries[i].Attempt
	}
	return attempts
}

func TestClusterQueueAssignmentUsesRegisteredFlightsAndKeepsMessageIdentity(t *testing.T) {
	node, err := cluster.OpenLocal(cluster.Config{
		Directory: t.TempDir(), Shards: 1, ExperimentalAssignments: true,
		NewMachine: func(uint64) clusterraft.Machine { return NewClusterMachine() },
	})
	require.NoError(t, err)
	defer node.Close()
	peer := &observedAssignmentNode{Node: node}
	b := NewClusterBroker(peer)
	const queue = "mqtt-assignment"
	_, err = b.DeclareQueue(queue, true, false, false, nil)
	require.NoError(t, err)
	require.True(t, b.SupportsQueueAssignments())
	require.NoError(t, b.PublishMessage("", queue, &protocol.Message{Body: []byte("persistent")}))

	assignment, err := b.OpenQueueAssignment(t.Context(), queue, 1)
	require.NoError(t, err)
	require.NoError(t, assignment.WaitReady(t.Context()))
	first, err := assignment.Read(t.Context(), 1, clusterqueue.MaxClaimBatchBytes)
	require.NoError(t, err)
	require.Len(t, first, 1)
	require.Equal(t, "persistent", string(first[0].Message.Body))
	identity := first[0].MessageID
	require.NotZero(t, identity)
	first[0].Message.ReleaseBody()
	require.NoError(t, b.RejectGetDelivery(first[0].Message.DeliveryTag, true))

	require.NoError(t, assignment.WaitReady(t.Context()))
	requeued, err := assignment.Read(t.Context(), 1, clusterqueue.MaxClaimBatchBytes)
	require.NoError(t, err)
	require.Len(t, requeued, 1)
	require.Equal(t, identity, requeued[0].MessageID)
	require.True(t, requeued[0].Message.Redelivered)
	requeuedTag := requeued[0].Message.DeliveryTag
	requeued[0].Message.ReleaseBody()

	reopened, err := b.OpenQueueAssignment(t.Context(), queue, 1)
	require.NoError(t, err)
	defer reopened.Close(t.Context())
	waitStarted := peer.observeNextWait()
	waited := make(chan error, 1)
	go func() { waited <- reopened.WaitReady(t.Context()) }()
	<-waitStarted
	select {
	case err := <-waited:
		t.Fatalf("replacement became ready before the old flight was released: %v", err)
	default:
	}
	canceled, cancel := context.WithCancel(t.Context())
	cancel()
	require.ErrorIs(t, assignment.Close(canceled), context.Canceled)
	require.NoError(t, assignment.Close(t.Context()), "a retry releases the read-but-unsent flight")
	require.NoError(t, assignment.Close(t.Context()), "close is idempotent")
	require.Error(t, b.RejectGetDelivery(requeuedTag, true), "close purges the handle's ordinary delivery tags")
	select {
	case err := <-waited:
		require.NoError(t, err, "the release commit directly reassigns the flight and wakes the replacement")
	case <-time.After(5 * time.Second):
		t.Fatal("replacement did not wake when close reassigned the old flight")
	}
	info, err := b.describe(t.Context(), queue)
	require.NoError(t, err)
	require.Zero(t, info.Ready, "the release commit assigned directly to the waiting replacement")
	require.EqualValues(t, 1, info.Unacknowledged)
	recovered, err := reopened.Read(t.Context(), 1, clusterqueue.MaxClaimBatchBytes)
	require.NoError(t, err)
	require.Len(t, recovered, 1)
	require.Equal(t, identity, recovered[0].MessageID, "release and reassignment preserve queue identity")
	require.True(t, recovered[0].Message.Redelivered)
	recovered[0].Message.ReleaseBody()
	require.NoError(t, b.AcknowledgeGetDelivery(recovered[0].Message.DeliveryTag))

	require.Zero(t, peer.count(clusterqueue.ClaimBatch), "registered assignment reads do not replicate ClaimBatch")
	require.Equal(t, 1, peer.settlementAssignmentRequests(), "dedicated ACKs request a committed replacement page")
	require.Equal(t, 1, peer.count(clusterqueue.RequeueMessage))
	require.Equal(t, 1, peer.count(clusterqueue.AckMessage))
	require.Equal(t, 1, peer.count(clusterqueue.ReleaseQueueSession), "the explicitly closed handle releases exactly once")
}

func TestClusterQueueAssignmentWaitStopsOnClose(t *testing.T) {
	node, err := cluster.OpenLocal(cluster.Config{
		Directory: t.TempDir(), Shards: 1, ProcessDurability: true, ExperimentalAssignments: true,
		NewMachine: func(uint64) clusterraft.Machine { return NewClusterMachine() },
	})
	require.NoError(t, err)
	defer node.Close()
	b := NewClusterBroker(node)
	_, err = b.DeclareQueue("idle-assignment", true, false, false, nil)
	require.NoError(t, err)
	assignment, err := b.OpenQueueAssignment(t.Context(), "idle-assignment", 1)
	require.NoError(t, err)
	waited := make(chan error, 1)
	go func() { waited <- assignment.WaitReady(context.Background()) }()
	require.NoError(t, assignment.Close(t.Context()))
	select {
	case err := <-waited:
		require.ErrorIs(t, err, context.Canceled)
	case <-time.After(5 * time.Second):
		t.Fatal("assignment wait did not stop when the handle closed")
	}
}
