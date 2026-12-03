package server

import (
	"context"
	"testing"

	"github.com/maxpert/amqp-go/internal/clusterqueue"
	"github.com/maxpert/amqp-go/protocol"
	"github.com/stretchr/testify/require"
)

// A publish costs its record's submission, its envelope header (one allocation) and the record's
// copy of that header, and no context of its own: every call of the publish path bounds its
// cluster calls with the broker's shared deadline.
func TestPublishPathMakesNoContextPerMessage(t *testing.T) {
	const queue = "rpc.deadline.allocs"
	b := NewClusterBroker(&localClusterMachine{machine: *NewClusterMachine()})
	_, err := b.DeclareQueue(queue, true, false, false, nil)
	require.NoError(t, err)
	body := []byte("x")
	message := &protocol.Message{Body: body}
	target := clusterTarget{Queue: queue}
	submit := testing.AllocsPerRun(1000, func() {
		_, err := b.submitPublishRecord(context.Background(), target, b.publishRecord(nil, body), clusterqueue.PublishTag{})
		require.NoError(t, err)
	})
	publish := testing.AllocsPerRun(1000, func() {
		gated, err := b.publishMessageDepth("", queue, message, nil, newCapacityWaiter(nil), nil)
		require.NoError(t, err)
		require.Empty(t, gated)
	})
	require.Equal(t, submit+2, publish, "allocations of a publish over its record's submission (%v)", submit)
}

// A command issued in order gives the leader one attempt bound to accept it, through the session's
// attempt deadline rather than a context per command: a refused admission costs its encoding only.
func TestOrderedAdmissionMakesNoContextPerCommand(t *testing.T) {
	const queue = "ordered.admission.allocs"
	b := NewClusterBroker(&localClusterMachine{machine: *NewClusterMachine()})
	_, err := b.DeclareQueue(queue, true, false, false, nil)
	require.NoError(t, err)
	s, err := b.openSession(t.Context(), queue, false, 1, false)
	require.NoError(t, err)
	t.Cleanup(func() { _ = s.release() })
	refuse := func(context.Context, string, []byte) (func(context.Context) ([]byte, error), error) { return nil, nil }
	command := clusterqueue.QueueCommand{Kind: clusterqueue.ClaimMessage, Queue: queue, Incarnation: s.incarnation, Session: s.id, Owner: s.owner}
	encode := testing.AllocsPerRun(1000, func() {
		issued := command
		issued.Sequence = s.issued + 1
		_, err := clusterqueue.EncodeCommand(issued)
		require.NoError(t, err)
	})
	s.mu.Lock()
	admit := testing.AllocsPerRun(1000, func() {
		f, err := s.tryIssueOrderedLocked(context.Background(), refuse, &command, 0)
		require.NoError(t, err)
		require.Nil(t, f)
	})
	s.mu.Unlock()
	require.Equal(t, encode, admit, "allocations of a refused admission over its encoding (%v)", encode)
}
