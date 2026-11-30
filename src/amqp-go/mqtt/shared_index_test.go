package mqtt

import (
	"context"
	"testing"

	"github.com/maxpert/amqp-go/internal/clustermqtt"
	"github.com/stretchr/testify/require"
)

func TestMatchSharedIndexedRotationReconnectAndRestore(t *testing.T) {
	ctx := context.Background()
	machine := clustermqtt.NewMachine(nil)
	store := newTestClusterStore(t, 1, machine, nil)
	const (
		groupA = "$share/a/jobs/+/run"
		groupZ = "$share/z/jobs/#"
	)
	epochs := make(map[string]uint64)
	for _, clientID := range []string{"z-client", "a-client"} {
		claim, err := store.ClaimSession(ctx, ClaimSessionRequest{
			ClientID: clientID, SessionExpiryNS: clustermqtt.SessionNeverExpires, NowUnixNS: 1,
		})
		require.NoError(t, err)
		epochs[clientID] = claim.Epoch
		for _, sub := range []clustermqtt.SubscriptionRecord{
			{Filter: groupZ, QoS: map[string]byte{"a-client": 0, "z-client": 2}[clientID]},
			{Filter: groupA, QoS: map[string]byte{"a-client": 1, "z-client": 0}[clientID]},
		} {
			fenced, saveErr := store.SaveSubscription(ctx, clientID, claim.Epoch, sub, 2)
			require.NoError(t, saveErr)
			require.False(t, fenced)
		}
	}

	// Filters and members retain the old deterministic lexical order, but no
	// membership scan or sort is needed on this publish path.
	require.Equal(t, []SharedTarget{
		{ClientID: "a-client", Filter: groupA, QoS: 1},
		{ClientID: "a-client", Filter: groupZ, QoS: 0},
	}, store.MatchShared("jobs/one/run"))
	require.Empty(t, store.MatchShared("other/topic"), "an unmatched publish must not advance rotation")
	require.Equal(t, []SharedTarget{
		{ClientID: "z-client", Filter: groupA, QoS: 0},
		{ClientID: "z-client", Filter: groupZ, QoS: 2},
	}, store.MatchShared("jobs/one/run"))

	fenced, err := store.Disconnect(ctx, DisconnectRequest{
		ClientID: "z-client", Epoch: epochs["z-client"], NowUnixNS: 3,
	})
	require.NoError(t, err)
	require.False(t, fenced)
	require.Equal(t, []SharedTarget{
		{ClientID: "a-client", Filter: groupA, QoS: 1},
		{ClientID: "a-client", Filter: groupZ, QoS: 0},
	}, store.MatchShared("jobs/one/run"))

	resumed, err := store.ClaimSession(ctx, ClaimSessionRequest{
		ClientID: "z-client", SessionExpiryNS: clustermqtt.SessionNeverExpires, NowUnixNS: 4,
	})
	require.NoError(t, err)
	require.True(t, resumed.SessionPresent)
	require.Equal(t, []SharedTarget{
		{ClientID: "z-client", Filter: groupA, QoS: 0},
		{ClientID: "z-client", Filter: groupZ, QoS: 2},
	}, store.MatchShared("jobs/one/run"))

	snapshot, err := machine.Snapshot()
	require.NoError(t, err)
	restored := clustermqtt.NewMachine(nil)
	require.NoError(t, restored.Restore(snapshot))
	restoredStore := newTestClusterStore(t, 2, restored, nil)
	require.Equal(t, []SharedTarget{
		{ClientID: "a-client", Filter: groupA, QoS: 1},
		{ClientID: "a-client", Filter: groupZ, QoS: 0},
	}, restoredStore.MatchShared("jobs/one/run"))

	fenced, err = restoredStore.RemoveSubscription(ctx, "a-client", epochs["a-client"], groupZ, 5)
	require.NoError(t, err)
	require.False(t, fenced)
	require.Equal(t, []SharedTarget{
		{ClientID: "z-client", Filter: groupA, QoS: 0},
		{ClientID: "z-client", Filter: groupZ, QoS: 2},
	}, restoredStore.MatchShared("jobs/one/run"))
}

func TestMatchSharedIndexedDollarIsolation(t *testing.T) {
	ctx := context.Background()
	machine := clustermqtt.NewMachine(nil)
	store := newTestClusterStore(t, 1, machine, nil)
	claim, err := store.ClaimSession(ctx, ClaimSessionRequest{
		ClientID: "sys-worker", SessionExpiryNS: clustermqtt.SessionNeverExpires, NowUnixNS: 1,
	})
	require.NoError(t, err)
	for _, filter := range []string{
		"$share/root/#",
		"$share/sys/$SYS/#",
		"$share/bad/$share/nested/#",
		"$share//invalid/#",
	} {
		fenced, saveErr := store.SaveSubscription(ctx, "sys-worker", claim.Epoch, clustermqtt.SubscriptionRecord{
			Filter: filter, QoS: 1,
		}, 2)
		require.NoError(t, saveErr)
		require.False(t, fenced)
	}

	require.Equal(t, []SharedTarget{{
		ClientID: "sys-worker", Filter: "$share/sys/$SYS/#", QoS: 1,
	}}, store.MatchShared("$SYS/status"), "root wildcard shared filters must not match $ topics")
	require.Equal(t, []SharedTarget{{
		ClientID: "sys-worker", Filter: "$share/root/#", QoS: 1,
	}}, store.MatchShared("ordinary/topic"))
}
