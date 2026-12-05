package server

import (
	"context"
	"errors"
	"strconv"
	"testing"

	"github.com/maxpert/amqp-go/broker"
	"github.com/maxpert/amqp-go/protocol"
	"github.com/stretchr/testify/require"
)

type enumerableClusterMachine struct{ localClusterMachine }

// QueryEachShard reads the one shard as its leader would after a quorum fence.
func (m *enumerableClusterMachine) QueryEachShard(_ context.Context, command []byte) ([][]byte, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	reply, err := m.machine.Query(command)
	if err != nil {
		return nil, err
	}
	return [][]byte{reply}, nil
}

func (m *enumerableClusterMachine) SubmitEachShard(ctx context.Context, command []byte) ([][]byte, error) {
	reply, err := m.Submit(ctx, "", command)
	if err != nil {
		return nil, err
	}
	return [][]byte{reply}, nil
}

func TestClusterQueueDeclareSemanticEquivalenceAndErrors(t *testing.T) {
	b := NewClusterBroker(&localClusterMachine{})
	declare := func(name string, durable, autoDelete, exclusive bool, args map[string]interface{}) error {
		_, _, _, err := b.DeclareQueueWithOwner(name, durable, autoDelete, exclusive, args, "conn")
		return err
	}
	err := declare("q", true, false, false, map[string]interface{}{
		"x-message-ttl": int32(1000),
	})
	require.NoError(t, err)

	// Integer widths are one AMQP argument class, while the state machine still
	// authoritatively checks the exact committed declaration on the retry.
	err = declare("q", true, false, false, map[string]interface{}{
		"x-message-ttl": int64(1000),
	})
	require.NoError(t, err)

	err = declare("q", true, false, false, map[string]interface{}{
		"x-message-ttl": int32(2000),
	})
	require.ErrorIs(t, err, broker.ErrInequivalentArgs)
	require.Contains(t, err.Error(), "inequivalent arg 'x-message-ttl' for queue 'q' in vhost '/'")
	// RabbitMQ 4.4 prints a value present on both sides bare (rabbit_misc.erl
	// val/1; live: "received '1.0e3' but current is '1000'").
	require.Contains(t, err.Error(), "received '2000' but current is '1000'")

	err = declare("q", false, false, false, map[string]interface{}{
		"x-message-ttl": int32(1000),
	})
	require.ErrorIs(t, err, broker.ErrInequivalentArgs)
	require.Contains(t, err.Error(), "inequivalent arg 'durable' for queue 'q' in vhost '/'")

	err = declare("exclusive", false, false, true, nil)
	require.NoError(t, err)
	err = declare("exclusive", false, false, false, nil)
	require.ErrorIs(t, err, broker.ErrQueueLocked)
	require.Contains(t, err.Error(), "exclusive access")
}

func TestClusterQueueDeclareMaxQueuesProtectsNewDeclarations(t *testing.T) {
	b := NewClusterBroker(&enumerableClusterMachine{})
	b.setMaxQueues(1)

	_, err := b.DeclareQueue("q1", true, false, false, nil)
	require.NoError(t, err)
	_, err = b.DeclareQueue("q1", true, false, false, nil)
	require.NoError(t, err, "an equivalent redeclare is allowed at the limit")
	_, err = b.DeclareQueue("q2", true, false, false, nil)
	require.True(t, errors.Is(err, broker.ErrQueueLimitReached))
	require.Contains(t, err.Error(), "queue limit in cluster (1) is reached")
}

// A queue's message IDs live in its own sequence (AMQP 0-9-1 §1.1, §2.1.1:
// queues are independent): a queue declared after another has minted a
// thousand messages starts at its own first, so its first delivery never walks
// IDs another queue used.
func TestLateDeclaredQueueStartsAtItsOwnFirstMessage(t *testing.T) {
	h := newFrameHarness(t, &localClusterMachine{}, 100)
	h.declare("warm", nil)
	for i := range 1000 {
		h.publish("warm", strconv.Itoa(i))
	}
	h.declare("late", nil)
	h.publish("late", "first")
	consumer := &protocol.Consumer{ID: "late", Tag: "late", Channel: h.ch, Queue: "late", PrefetchCount: 100,
		Messages: make(chan *protocol.Delivery, 1), Cancel: make(chan struct{}, 1)}
	require.NoError(t, h.b.registerConsumer("late", consumer.ID, consumer))
	t.Cleanup(func() { require.NoError(t, h.b.UnregisterConsumer(consumer.ID)) })
	h.b.mu.Lock()
	entry := h.b.consumers[consumer.ID]
	entry.live = entry.session.ctx // no dispatcher runs
	h.b.mu.Unlock()
	result, err := entry.nextManualClaims(context.Background())
	require.NoError(t, err)
	require.Len(t, result.Deliveries, 1)
	require.EqualValues(t, 1, result.Deliveries[0].MessageID, "the late queue's first message is its own first")
}
