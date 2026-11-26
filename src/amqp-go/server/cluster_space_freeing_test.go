package server

import (
	"testing"

	"github.com/maxpert/amqp-go/internal/clusterqueue"
	"github.com/stretchr/testify/require"
)

func TestClusterMachineAddsNoBody(t *testing.T) {
	m := NewClusterMachine()
	publish, err := clusterqueue.EncodeCommand(clusterqueue.QueueCommand{Kind: clusterqueue.PublishMessage, Queue: "q", Body: []byte("b")})
	require.NoError(t, err)
	ack, err := clusterqueue.EncodeCommand(clusterqueue.QueueCommand{Kind: clusterqueue.AckMessage, Queue: "q", Incarnation: 1, Session: 1, Sequence: 1, Owner: "o", Attempt: 1})
	require.NoError(t, err)
	require.False(t, m.AddsNoBody(publish), "publishes add bodies")
	require.True(t, m.AddsNoBody(ack), "acks free space")
	require.True(t, m.AddsNoBody(append([]byte{exchangePrefix}, `{"op":"declare"}`...)), "exchange commands carry no bodies")
	require.False(t, m.AddsNoBody([]byte{1, 2, 3}), "garbage is refused")
	require.False(t, m.AddsNoBody(nil))
}
