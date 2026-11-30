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
	waitStarted chan struct{}
}

func (n *observedAssignmentNode) Submit(ctx context.Context, queue string, wire []byte) ([]byte, error) {
	if command, err := clusterqueue.DecodeCommand(wire); err == nil {
		n.mu.Lock()
		n.commands = append(n.commands, command)
		n.mu.Unlock()
	}
	return n.Node.Submit(ctx, queue, wire)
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
	for _, got := range n.commands {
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
	for _, command := range n.commands {
		if command.AssignmentAfter != nil {
			count++
		}
	}
	return count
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
	require.Zero(t, peer.settlementAssignmentRequests(), "dedicated reads do not request unused settlement response pages")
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
