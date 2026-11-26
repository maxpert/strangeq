package server

import (
	"testing"

	"github.com/maxpert/amqp-go/internal/clusterqueue"
	"github.com/maxpert/amqp-go/protocol"
	"github.com/stretchr/testify/require"
)

func TestClusterMachineBoundedUnderPressure(t *testing.T) {
	header, err := encodeClusterMessageHeader(&protocol.Message{Exchange: "", RoutingKey: "dlq", Body: []byte("payload")})
	require.NoError(t, err)
	move, err := clusterqueue.EncodeDeadLetterRefMoves("dlq", 1, []clusterqueue.DeadLetterRefRecord{{Move: 1, Skip: 7, Prefix: header}})
	require.NoError(t, err)

	m := NewClusterMachine()
	require.True(t, m.BoundedUnderPressure(move))
	require.False(t, m.AddsNoBody(move), "kind 25 adds journal bytes, so the deny-list still refuses it")
	require.True(t, clusterqueue.IsBoundedUnderPressure(move))

	for kind := clusterqueue.QueueCommandKind(1); kind < clusterqueue.MoveDeadLetterRefs; kind++ {
		command, err := clusterqueue.EncodeCommand(clusterqueue.QueueCommand{Kind: kind, Queue: "q"})
		if err != nil {
			continue
		}
		require.False(t, m.BoundedUnderPressure(command), "kind %d", kind)
	}
	copyMove, err := clusterqueue.EncodeDeadLetterPublish("dlq", 1, 1, clusterqueue.PublishRecord{Prefix: header, Body: []byte("payload")})
	require.NoError(t, err)
	require.False(t, m.BoundedUnderPressure(copyMove))
	require.False(t, m.BoundedUnderPressure([]byte{exchangePrefix, 1, 2, 3}))
	require.False(t, m.BoundedUnderPressure(nil))
	require.False(t, m.BoundedUnderPressure([]byte("garbage")))
	require.False(t, m.BoundedUnderPressure(move[:len(move)-1]), "a truncated move is not valid")
}
