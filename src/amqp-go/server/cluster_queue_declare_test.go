package server

import (
	"context"
	"errors"
	"testing"

	"github.com/maxpert/amqp-go/broker"
	"github.com/stretchr/testify/require"
)

type enumerableClusterMachine struct{ localClusterMachine }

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
