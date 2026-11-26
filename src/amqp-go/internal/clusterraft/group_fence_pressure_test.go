package clusterraft

import (
	"context"
	"testing"
	"time"

	"github.com/maxpert/amqp-go/internal/clusterqueue"
	"github.com/stretchr/testify/require"
)

// Under journal pressure a tagged publish adds a body and is refused, but the
// publish fence has to get through, or a parked publisher could never learn
// whether its uncertain attempt was stored. The fence is charged against the
// bounded ceiling C like a move: admitted while used + bounded + n <= C,
// refused past it. Same fixture as TestDeadLetterRefMovesReclaimUnderPressure:
// the real queue machine, 1 GiB quota, 256 MiB extents.
func TestPublishFenceBoundedUnderPressure(t *testing.T) {
	env := newLivenessEnv(t, false)
	group := env.open(31, refPressureMachine{&clusterqueue.Machine{}}, true)
	q := env.store.quota
	ceiling := int64(refPressureCeiling1GiB)
	require.Equal(t, ceiling, boundedCeiling(q))

	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Minute)
	defer cancel()
	rig := newRefPressureRig(t, ctx, group, refPressureEnvelope)
	rig.propose(clusterqueue.QueueCommand{Kind: clusterqueue.UpgradeMachine, MachineVersion: clusterqueue.MachineVersionPublishDedup})

	for fills := 0; !q.underPressure(); fills++ {
		require.Less(t, fills, refPressureMaxFills, "no pressure: %s", env.diagnostics())
		rig.publish(refPressureBatch)
	}
	require.NoError(t, waitTestLocalWrites(ctx, group))

	// A tagged publish, single or batched, adds bodies and is refused.
	tag := clusterqueue.PublishTag{ID: clusterqueue.EnqueuerID{7, 9}, Seq: 1, T: time.Now().UnixMilli()}
	record := clusterqueue.PublishRecord{Body: refPressureEnvelopeFor(1, refPressureEnvelope)}
	single, err := clusterqueue.EncodeTaggedPublishCommand("src", rig.src, record, tag)
	require.NoError(t, err)
	batch, err := clusterqueue.EncodeTaggedPublishBatchRecords("src", rig.src, []clusterqueue.PublishRecord{record, record}, tag)
	require.NoError(t, err)
	for name, wire := range map[string][]byte{"single": single, "batch": batch} {
		_, err = group.Propose(ctx, wire)
		require.ErrorIs(t, err, ErrQuotaPressure, name)
		require.ErrorIs(t, err, ErrBusy, name)
	}

	// The fence is admitted and charged len + 16 + 512.
	fenceTag := tag
	fenceTag.N = 2
	fence, err := clusterqueue.EncodeFencePublishes("src", fenceTag)
	require.NoError(t, err)
	charge := int64(len(fence)) + 16 + boundedEntryOverhead
	var rec boundedRecorder
	q.boundedTrace = rec.record
	defer func() { q.boundedTrace = nil }()
	reply := proposeWire(t, ctx, group, fence)
	require.NoError(t, reply.Err())
	require.Zero(t, reply.Stored, "nothing was stored under this identity")
	require.NoError(t, waitTestLocalWrites(ctx, group))
	events := rec.snapshot()
	require.NotEmpty(t, events, "the fence was admitted without a charge")
	require.Equal(t, byte('g'), events[0].kind)
	require.Equal(t, charge, events[0].size)
	require.LessOrEqual(t, events[0].used+events[0].bounded+events[0].size, ceiling)
	require.Zero(t, q.boundedBytes(), "the charge is released once the entry is written")

	// Room for two more: admitted. Then none: refused at C.
	require.NoError(t, q.reserve(ceiling-q.usedBytes()-2*charge))
	reply = proposeWire(t, ctx, group, fence)
	require.NoError(t, reply.Err())
	require.NoError(t, waitTestLocalWrites(ctx, group))

	require.NoError(t, q.reserve(ceiling-q.usedBytes()-charge+1))
	rec = boundedRecorder{}
	_, err = group.Propose(ctx, fence)
	require.ErrorIs(t, err, ErrQuotaPressure, "used + bounded + n > C")
	events = rec.snapshot()
	require.Len(t, events, 1)
	require.Equal(t, byte('x'), events[0].kind)
	require.Greater(t, events[0].used+events[0].bounded+events[0].size, ceiling)
	require.Zero(t, q.boundedBytes())
	require.Greater(t, q.usedBytes()+charge, ceiling)
	require.Less(t, q.usedBytes(), ceiling, "the refusal came from the charge, not from used alone")
}
