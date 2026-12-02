package server

import (
	"testing"

	"github.com/maxpert/amqp-go/internal/clusterproposal"
	"github.com/maxpert/amqp-go/internal/clusterqueue"
	"github.com/maxpert/amqp-go/protocol"
	"github.com/stretchr/testify/require"
)

func TestClusterMachineJournalClass(t *testing.T) {
	m := NewClusterMachine()
	publish, err := clusterqueue.EncodeCommand(clusterqueue.QueueCommand{Kind: clusterqueue.PublishMessage, Queue: "q", Body: []byte("b")})
	require.NoError(t, err)
	ack, err := clusterqueue.EncodeCommand(clusterqueue.QueueCommand{Kind: clusterqueue.AckMessage, Queue: "q", Incarnation: 1, Session: 1, Sequence: 1, Owner: "o", Attempt: 1})
	require.NoError(t, err)
	header, err := encodeClusterMessageHeader(&protocol.Message{Exchange: "", RoutingKey: "dlq", Body: []byte("payload")})
	require.NoError(t, err)
	move, err := clusterqueue.EncodeDeadLetterRefMoves("dlq", 1, []clusterqueue.DeadLetterRefRecord{{Move: 1, Skip: 7, Prefix: header}})
	require.NoError(t, err)
	copyMove, err := clusterqueue.EncodeDeadLetterPublish("dlq", 1, 1, clusterqueue.PublishRecord{Prefix: header, Body: []byte("payload")})
	require.NoError(t, err)

	require.Equal(t, clusterproposal.AddsBody, m.JournalClass(publish), "publishes add bodies")
	require.Equal(t, clusterproposal.AddsBody, m.JournalClass(copyMove), "a dead-letter copy adds a body")
	require.Equal(t, clusterproposal.Free, m.JournalClass(ack), "acks free space")
	require.Equal(t, clusterproposal.Bounded, m.JournalClass(move), "a by-reference move adds only a header")
	require.Equal(t, clusterproposal.AddsBody, m.JournalClass(move[:len(move)-1]), "a truncated move is not valid")
	require.Equal(t, clusterproposal.Free, m.JournalClass(append([]byte{exchangePrefix}, `{"op":"declare"}`...)), "exchange commands carry no bodies")
	require.Equal(t, clusterproposal.AddsBody, m.JournalClass([]byte{1, 2, 3}), "garbage is refused first")
	require.Equal(t, clusterproposal.AddsBody, m.JournalClass([]byte("garbage")))
	require.Equal(t, clusterproposal.AddsBody, m.JournalClass(nil))
}
