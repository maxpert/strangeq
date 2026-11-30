package mqtt

import (
	"fmt"
	"testing"

	"github.com/maxpert/amqp-go/internal/clustermqtt"
	"github.com/stretchr/testify/require"
)

func TestRecoveryPagesConsumeOneStableCandidateSnapshot(t *testing.T) {
	machine := clustermqtt.NewMachine(nil)
	store := newTestClusterStore(t, 7, machine, nil)
	for i := 0; i < recoveryBatchSize+1; i++ {
		_, err := store.ClaimSession(t.Context(), ClaimSessionRequest{
			ClientID: fmt.Sprintf("client-%03d", i), NowUnixNS: int64(i + 1),
		})
		require.NoError(t, err)
	}

	first, err := store.RecoverOwnedSessions(t.Context(), 1_000)
	require.NoError(t, err)
	require.True(t, first.More)
	require.Equal(t, "client-127", first.NextAfter)
	require.Len(t, store.recoveryCandidates, 1)

	// A session created after the attempt's initial snapshot is deliberately
	// left for the next attempt instead of forcing another full-table scan.
	_, err = store.ClaimSession(t.Context(), ClaimSessionRequest{
		ClientID: "late-client", NowUnixNS: 2_000,
	})
	require.NoError(t, err)
	replacement, err := store.ClaimSession(t.Context(), ClaimSessionRequest{
		ClientID: "client-128", NowUnixNS: 2_001,
	})
	require.NoError(t, err)

	second, err := store.RecoverOwnedSessionsAfter(t.Context(), 3_000, first.NextAfter)
	require.NoError(t, err)
	require.False(t, second.More)
	require.Equal(t, "client-128", second.NextAfter)
	replaced, ok := machine.Session("client-128")
	require.True(t, ok)
	require.True(t, replaced.Connected)
	require.Equal(t, replacement.Epoch, replaced.Epoch, "the saved candidate epoch must fence a replacement claim")
	late, ok := machine.Session("late-client")
	require.True(t, ok)
	require.True(t, late.Connected)

	final, err := store.RecoverOwnedSessions(t.Context(), 4_000)
	require.NoError(t, err)
	require.False(t, final.More)
	require.Equal(t, "late-client", final.NextAfter)
	_, ok = machine.Session("late-client")
	require.False(t, ok)
}
