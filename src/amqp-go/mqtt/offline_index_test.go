package mqtt

import (
	"context"
	"fmt"
	"testing"

	"github.com/maxpert/amqp-go/internal/clustermqtt"
	"github.com/stretchr/testify/require"
)

func BenchmarkMatchOfflineWithUnrelatedSessions(b *testing.B) {
	for _, count := range []int{100, 10_000} {
		b.Run(fmt.Sprintf("sessions=%d", count), func(b *testing.B) {
			ctx := context.Background()
			machine := clustermqtt.NewMachine(nil)
			store, err := NewClusterSessionStore(ClusterStoreConfig{
				NodeID: 1, Machine: machine, Submitter: &directSubmitter{machine: machine},
			})
			require.NoError(b, err)
			for i := range count {
				clientID := fmt.Sprintf("client-%d", i)
				claim, err := store.ClaimSession(ctx, ClaimSessionRequest{
					ClientID: clientID, SessionExpiryNS: clustermqtt.SessionNeverExpires, NowUnixNS: 1,
				})
				require.NoError(b, err)
				_, err = store.SaveSubscription(ctx, clientID, claim.Epoch, clustermqtt.SubscriptionRecord{
					Filter: "devices/" + clientID + "/#", QoS: 1,
				}, 2)
				require.NoError(b, err)
				_, err = store.Disconnect(ctx, DisconnectRequest{ClientID: clientID, Epoch: claim.Epoch, NowUnixNS: 3})
				require.NoError(b, err)
			}
			require.Len(b, store.MatchOffline("devices/client-0/data", 4, nil), 1)
			b.ReportAllocs()
			for b.Loop() {
				store.MatchOffline("devices/client-0/data", 4, nil)
			}
		})
	}
}

func TestMatchOfflineIndexedLifecycleAndTopicSemantics(t *testing.T) {
	ctx := context.Background()
	machine := clustermqtt.NewMachine(nil)
	store := newTestClusterStore(t, 7, machine, nil)

	claim, err := store.ClaimSession(ctx, ClaimSessionRequest{
		ClientID: "indexed", SessionExpiryNS: 10, NowUnixNS: 1,
	})
	require.NoError(t, err)
	for _, sub := range []clustermqtt.SubscriptionRecord{
		{Filter: "sensors/#", QoS: 1},
		{Filter: "sensors/+/temp", QoS: 2},
		{Filter: "#", QoS: 2},
		{Filter: "$SYS/#", QoS: 1},
		{Filter: "$share/workers/sensors/#", QoS: 2},
		{Filter: "sensors/#/invalid", QoS: 2},
	} {
		fenced, saveErr := store.SaveSubscription(ctx, "indexed", claim.Epoch, sub, 2)
		require.NoError(t, saveErr)
		require.False(t, fenced)
	}
	sharedOnly, err := store.ClaimSession(ctx, ClaimSessionRequest{
		ClientID: "shared-only", SessionExpiryNS: clustermqtt.SessionNeverExpires, NowUnixNS: 1,
	})
	require.NoError(t, err)
	fenced, err := store.SaveSubscription(ctx, "shared-only", sharedOnly.Epoch, clustermqtt.SubscriptionRecord{
		Filter: "$share/workers/sensors/#", QoS: 2,
	}, 2)
	require.NoError(t, err)
	require.False(t, fenced)
	fenced, err = store.Disconnect(ctx, DisconnectRequest{ClientID: "shared-only", Epoch: sharedOnly.Epoch, NowUnixNS: 2})
	require.NoError(t, err)
	require.False(t, fenced)

	// A connected session is offline only when its recorded owner is known to
	// be unavailable. Overlapping regular subscriptions collapse to max QoS.
	require.Empty(t, store.MatchOffline("sensors/one/temp", 3, nil))
	require.Empty(t, store.MatchOffline("sensors/one/temp", 3, map[uint64]bool{7: true}))
	require.Equal(t, []OfflineTarget{{
		ClientID: "indexed", QueueGeneration: claim.QueueGeneration, QoS: 2,
	}}, store.MatchOffline("sensors/one/temp", 3, map[uint64]bool{}))

	// A root wildcard cannot match a $ topic; the explicit $SYS filter can.
	require.Equal(t, []OfflineTarget{{
		ClientID: "indexed", QueueGeneration: claim.QueueGeneration, QoS: 1,
	}}, store.MatchOffline("$SYS/status", 3, map[uint64]bool{}))

	fenced, err = store.Disconnect(ctx, DisconnectRequest{
		ClientID: "indexed", Epoch: claim.Epoch, NowUnixNS: 100,
	})
	require.NoError(t, err)
	require.False(t, fenced)
	require.Len(t, store.MatchOffline("sensors/one/temp", 105, nil), 1)

	// Subscription mutations update the derived index immediately.
	fenced, err = store.RemoveSubscription(ctx, "indexed", claim.Epoch, "sensors/+/temp", 106)
	require.NoError(t, err)
	require.False(t, fenced)
	require.Equal(t, byte(2), store.MatchOffline("sensors/one/temp", 106, nil)[0].QoS, "root # still grants QoS 2")
	fenced, err = store.RemoveSubscription(ctx, "indexed", claim.Epoch, "#", 107)
	require.NoError(t, err)
	require.False(t, fenced)
	require.Equal(t, byte(1), store.MatchOffline("sensors/one/temp", 107, nil)[0].QoS)

	// The index is derived from restored session state, not serialized state.
	snapshot, err := machine.Snapshot()
	require.NoError(t, err)
	replica := clustermqtt.NewMachine(nil)
	require.NoError(t, replica.Restore(snapshot))
	replicaStore := newTestClusterStore(t, 9, replica, nil)
	require.Equal(t, []OfflineTarget{{
		ClientID: "indexed", QueueGeneration: claim.QueueGeneration, QoS: 1,
	}}, replicaStore.MatchOffline("sensors/one/temp", 107, nil))

	// Expired sessions do not qualify even before a replicated expiry sweep.
	require.Empty(t, replicaStore.MatchOffline("sensors/one/temp", 110, nil))

	// A clean claim replaces the old subscription set and removes its entries.
	replacement, err := replicaStore.ClaimSession(ctx, ClaimSessionRequest{
		ClientID: "indexed", CleanSession: true, SessionExpiryNS: 10, NowUnixNS: 111,
	})
	require.NoError(t, err)
	require.NotEqual(t, claim.QueueGeneration, replacement.QueueGeneration)
	require.Empty(t, replicaStore.MatchOffline("sensors/one/temp", 112, map[uint64]bool{}))
}
