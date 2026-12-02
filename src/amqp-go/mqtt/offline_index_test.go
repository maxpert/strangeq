package mqtt

import (
	"context"
	"fmt"
	"testing"

	"github.com/maxpert/amqp-go/internal/clustermqtt"
	"github.com/stretchr/testify/require"
)

func BenchmarkMatchRemoteWithUnrelatedSessions(b *testing.B) {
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
			require.Len(b, store.MatchRemote("devices/client-0/data", 1, 4, nil, "").Durable, 1)
			b.ReportAllocs()
			for b.Loop() {
				store.MatchRemote("devices/client-0/data", 1, 4, nil, "")
			}
		})
	}
}

func TestMatchRemoteIndexedLifecycleAndTopicSemantics(t *testing.T) {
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

	// A session connected to this node is routed by the local trie. Connected
	// elsewhere, its effective QoS 1 delivery is enqueued by the origin and any
	// other is forwarded to its node.
	require.Equal(t, RemoteRoute{}, store.MatchRemote("sensors/one/temp", 2, 3, nil, ""))
	elsewhere := newTestClusterStore(t, 8, machine, nil)
	require.Equal(t, RemoteRoute{Nodes: []uint64{7}}, elsewhere.MatchRemote("sensors/one/temp", 2, 3, nil, ""))
	require.Equal(t, RemoteRoute{Nodes: []uint64{7}}, elsewhere.MatchRemote("sensors/one/temp", 0, 3, nil, ""))
	require.Equal(t, RemoteRoute{Durable: []OfflineTarget{{
		ClientID: "indexed", QueueGeneration: claim.QueueGeneration, QoS: 1,
		Filters: []string{"#", "sensors/#", "sensors/+/temp"},
	}}}, elsewhere.MatchRemote("sensors/one/temp", 1, 3, nil, ""))

	// A root wildcard cannot match a $ topic; the explicit $SYS filter can.
	require.Equal(t, RemoteRoute{Durable: []OfflineTarget{{
		ClientID: "indexed", QueueGeneration: claim.QueueGeneration, QoS: 1, Filters: []string{"$SYS/#"},
	}}}, elsewhere.MatchRemote("$SYS/status", 2, 3, nil, ""))

	fenced, err = store.Disconnect(ctx, DisconnectRequest{
		ClientID: "indexed", Epoch: claim.Epoch, NowUnixNS: 100,
	})
	require.NoError(t, err)
	require.False(t, fenced)
	// Disconnected, overlapping regular subscriptions collapse to max QoS.
	require.Equal(t, []OfflineTarget{{
		ClientID: "indexed", QueueGeneration: claim.QueueGeneration, QoS: 2,
		Filters: []string{"#", "sensors/#", "sensors/+/temp"},
	}}, store.MatchRemote("sensors/one/temp", 2, 105, nil, "").Durable)
	// A persistent session's queue keeps QoS 0 too: RabbitMQ binds it to a
	// classic queue when the session expiry is not 0 (rabbit_mqtt_processor
	// queue_type/3, https://www.rabbitmq.com/docs/mqtt) and
	// delivers it on reconnect.
	require.Equal(t, []OfflineTarget{{
		ClientID: "indexed", QueueGeneration: claim.QueueGeneration, QoS: 0,
		Filters: []string{"#", "sensors/#", "sensors/+/temp"},
	}}, store.MatchRemote("sensors/one/temp", 0, 105, nil, "").Durable)

	// Subscription mutations update the derived index immediately.
	fenced, err = store.RemoveSubscription(ctx, "indexed", claim.Epoch, "sensors/+/temp", 106)
	require.NoError(t, err)
	require.False(t, fenced)
	require.Equal(t, byte(2), store.MatchRemote("sensors/one/temp", 2, 106, nil, "").Durable[0].QoS, "root # still grants QoS 2")
	fenced, err = store.RemoveSubscription(ctx, "indexed", claim.Epoch, "#", 107)
	require.NoError(t, err)
	require.False(t, fenced)
	require.Equal(t, byte(1), store.MatchRemote("sensors/one/temp", 2, 107, nil, "").Durable[0].QoS)

	// The index is derived from restored session state, not serialized state.
	snapshot, err := machine.Snapshot()
	require.NoError(t, err)
	replica := clustermqtt.NewMachine(nil)
	require.NoError(t, replica.Restore(snapshot))
	replicaStore := newTestClusterStore(t, 9, replica, nil)
	require.Equal(t, []OfflineTarget{{
		ClientID: "indexed", QueueGeneration: claim.QueueGeneration, QoS: 1, Filters: []string{"sensors/#"},
	}}, replicaStore.MatchRemote("sensors/one/temp", 2, 107, nil, "").Durable)

	// Expired sessions do not qualify even before a replicated expiry sweep.
	require.Equal(t, RemoteRoute{}, replicaStore.MatchRemote("sensors/one/temp", 2, 110, nil, ""))

	// A clean claim replaces the old subscription set and removes its entries.
	replacement, err := replicaStore.ClaimSession(ctx, ClaimSessionRequest{
		ClientID: "indexed", CleanSession: true, SessionExpiryNS: 10, NowUnixNS: 111,
	})
	require.NoError(t, err)
	require.NotEqual(t, claim.QueueGeneration, replacement.QueueGeneration)
	require.Equal(t, RemoteRoute{}, replicaStore.MatchRemote("sensors/one/temp", 2, 112, nil, ""))
	require.Equal(t, RemoteRoute{}, store.MatchRemote("sensors/one/temp", 2, 112, nil, ""))
}
