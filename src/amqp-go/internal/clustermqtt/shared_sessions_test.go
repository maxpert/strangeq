package clustermqtt

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestSharedSessionIndexFollowsSessionLifecycle(t *testing.T) {
	const client = "worker"
	const sharedFilter = "$share/workers/jobs/#"
	m := NewMachine(nil)
	claim := &ClaimSessionCmd{ClientID: client, OwnerNodeID: 1, SessionExpiryNS: 1_000, NowUnixNS: 1}
	epoch := mustApply(t, m, Command{Op: OpClaimSession, ClaimSession: claim}).SessionEpoch
	assertShared := func(machine *Machine, connected bool) {
		t.Helper()
		matches := machine.MatchSharedSubscriptions("jobs/one", func() uint64 { return 0 })
		if connected {
			require.Equal(t, []SharedSubscriptionMatch{{ClientID: client, Filter: sharedFilter, QoS: 1}}, matches)
		} else {
			require.Empty(t, matches)
		}
	}
	subscribe := func(filter string) {
		t.Helper()
		rep := mustApply(t, m, Command{
			Op: OpSetSubscription,
			SetSubscription: &SetSubscriptionCmd{
				ClientID: client, Epoch: epoch,
				Subscription: SubscriptionRecord{Filter: filter, QoS: 1}, NowUnixNS: 2,
			},
		})
		require.Empty(t, rep.Error)
		require.False(t, rep.Fenced)
	}
	subscribe("jobs/#")
	assertShared(m, false)
	subscribe(sharedFilter)
	assertShared(m, true)

	rep := mustApply(t, m, Command{Op: OpDisconnectSession, DisconnectSession: &DisconnectSessionCmd{
		ClientID: client, Epoch: epoch, NowUnixNS: 3, ClearWill: true,
	}})
	require.Empty(t, rep.Error)
	assertShared(m, false)

	claim.OwnerNodeID, claim.NowUnixNS = 2, 4
	epoch = mustApply(t, m, Command{Op: OpClaimSession, ClaimSession: claim}).SessionEpoch
	assertShared(m, true)
	snapshot, err := m.Snapshot()
	require.NoError(t, err)
	restored := NewMachine(nil)
	require.NoError(t, restored.Restore(snapshot))
	assertShared(restored, true)

	rep = mustApply(t, restored, Command{Op: OpRemoveSubscription, RemoveSubscription: &RemoveSubscriptionCmd{
		ClientID: client, Epoch: epoch, Filter: sharedFilter, NowUnixNS: 5,
	}})
	require.Empty(t, rep.Error)
	require.False(t, rep.Fenced)
	assertShared(restored, false)
}
