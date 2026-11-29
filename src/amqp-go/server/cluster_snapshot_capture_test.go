package server

import (
	"bytes"
	"testing"

	"github.com/maxpert/amqp-go/internal/clusterqueue"
	"github.com/maxpert/amqp-go/protocol"
	"github.com/stretchr/testify/require"
)

func TestClusterSnapshotCaptureOwnsMutableShardState(t *testing.T) {
	state := &localClusterMachine{}
	broker := NewClusterBroker(state)
	queue, err := broker.DeclareQueue("captured", true, false, false, nil)
	require.NoError(t, err)
	require.NoError(t, broker.DeclareExchange("captured-direct", "direct", true, false, false, nil))
	require.NoError(t, broker.BindQueue("captured", "captured-direct", "before", nil))
	message := &protocol.Message{
		Exchange: "captured-direct", RoutingKey: "before", Body: bytes.Repeat([]byte{7, 0}, 32<<10),
	}
	header, err := encodeClusterMessageHeader(message)
	require.NoError(t, err)
	wire, err := clusterqueue.EncodePublishCommand("captured", clusterqueue.QueueID(queue.Ordinal),
		clusterqueue.PublishRecord{Prefix: header, Body: message.Body})
	require.NoError(t, err)
	var journal spanJournal
	receipt, err := state.machine.ApplyJournaled(wire, true, journal.source(wire))
	require.NoError(t, err)
	published, err := clusterqueue.DecodeResponse(receipt)
	require.NoError(t, err)
	require.NoError(t, published.Err())

	want, wantRefs, err := state.machine.CaptureRefSnapshot()()
	require.NoError(t, err)
	require.NotEmpty(t, wantRefs, "the body is a reference into the journal")
	encode := state.machine.CaptureRefSnapshot()

	claimed, _, _, err := broker.GetMessageForGetOwned("captured", false, "mutation")
	require.NoError(t, err)
	require.True(t, bytes.Equal(message.Body, claimed.Body), "the active machine must claim its original cold body")
	require.NoError(t, broker.BindQueue("captured", "captured-direct", "after", nil))
	require.NoError(t, broker.PublishMessage("captured-direct", "after", &protocol.Message{Body: []byte("new live state")}))
	after, _, err := state.machine.CaptureRefSnapshot()()
	require.NoError(t, err)
	require.False(t, bytes.Equal(want, after), "the active queue and binding must have changed")

	got, gotRefs, err := encode()
	require.NoError(t, err)
	require.True(t, bytes.Equal(want, got), "the frozen checkpoint must retain the original state and wire bytes")
	require.Equal(t, wantRefs, gotRefs)
	restored := &localClusterMachine{}
	require.NoError(t, restored.machine.RestoreRefs(got, gotRefs, (&spanJournal{data: journal.data}).retain))
	reader := NewClusterBroker(restored)
	replayed, _, _, err := reader.GetMessageForGetOwned("captured", false, "restored")
	require.NoError(t, err)
	require.True(t, bytes.Equal(message.Body, replayed.Body))
	reader.RequeueGetDeliveries("restored")
	broker.RequeueGetDeliveries("mutation")
}
