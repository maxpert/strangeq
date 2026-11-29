package clusterqueue

import (
	"bytes"
	"testing"

	"github.com/maxpert/amqp-go/internal/clusterproposal"
	"github.com/stretchr/testify/require"
)

func TestEstimatedSnapshotBytesIndexedExcludesBodies(t *testing.T) {
	m, _ := claimBatchFixture(t, 4)
	wire := publishWire(t, bytes.Repeat([]byte{0x42}, 64<<10))
	const count = 1000
	span := int64(len(wire)) * count
	var counters spanCounters
	for i := range count {
		reply, err := m.ApplyJournaled(wire, false, counters.source(wire, 0, span, int64(i)*int64(len(wire))))
		require.NoError(t, err)
		require.Nil(t, reply)
	}
	require.EqualValues(t, count, m.state.messages)
	require.GreaterOrEqual(t, m.state.bodies, uint64(count)*(64<<10), "bodies are live")

	estimate := m.EstimatedSnapshotBytes()
	require.Less(t, estimate, uint64(64<<10), "estimate %d", estimate)
	require.GreaterOrEqual(t, estimate, uint64(count)*refSnapshotMessageBytes, "refs are counted")

	state, refs := capture(t, m)
	actual := uint64(len(state) + len(clusterproposal.AppendBodyRefs(nil, refs)))
	require.LessOrEqual(t, estimate, 2*actual, "estimate %d vs actual %d", estimate, actual)
	require.LessOrEqual(t, actual, 2*estimate, "estimate %d vs actual %d", estimate, actual)
}

func TestEstimatedSnapshotBytesCountsBodiesWithoutRefs(t *testing.T) {
	m := &Machine{}
	require.NoError(t, apply(t, m, QueueCommand{Kind: DeclareQueue, Queue: queueName}).Err())
	wire := publishWire(t, bytes.Repeat([]byte{0x42}, 64<<10))
	const count = 100
	for range count {
		require.NoError(t, mustDecode(t, applyWire(t, m, wire, nil)).Err())
	}
	restored := &Machine{}
	require.NoError(t, restored.RestoreRefs(mustSnapshot(t, m), nil, nil))

	state, refs := capture(t, restored)
	require.Empty(t, refs, "bodies applied without a journal span have no ref, so the snapshot writes them inline")
	estimate := restored.EstimatedSnapshotBytes()
	require.GreaterOrEqual(t, estimate, uint64(len(state)), "estimate %d vs actual %d", estimate, len(state))
	require.LessOrEqual(t, estimate, 2*uint64(len(state)))

	// The counter follows the bodies out.
	require.EqualValues(t, count*64<<10, restored.state.unrefBytes)
	drain := &Machine{}
	require.NoError(t, drain.RestoreRefs(state, nil, nil))
	require.Equal(t, restored.state.unrefBytes, drain.state.unrefBytes)
	require.NoError(t, mustDecode(t, drain.Apply(mustEncode(t, QueueCommand{Kind: PurgeQueue, Queue: queueName,
		Incarnation: drain.state.Queues[queueName].ID}))).Err())
	require.Zero(t, drain.state.unrefBytes)
}
