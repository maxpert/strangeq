package clustermqtt

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func mustApply(t *testing.T, m *Machine, cmd Command) Reply {
	t.Helper()
	raw, err := EncodeCommand(cmd)
	require.NoError(t, err)
	rep, err := DecodeReply(m.Apply(raw))
	require.NoError(t, err)
	return rep
}

func TestMachineSessionClaimTakeoverAndFencing(t *testing.T) {
	var events []ChangeEvent
	m := NewMachine(func(ev ChangeEvent) {
		events = append(events, ev)
	})

	// Initial claim on node 1.
	r1 := mustApply(t, m, Command{
		Op: OpClaimSession,
		ClaimSession: &ClaimSessionCmd{
			ClientID:        "dev-1",
			OwnerNodeID:     1,
			CleanSession:    false,
			SessionExpiryNS: 30_000_000_000,
			NowUnixNS:       1_000,
		},
	})
	require.Empty(t, r1.Error)
	require.Equal(t, uint64(1), r1.SessionEpoch)
	require.Equal(t, uint64(0), r1.PrevOwnerNodeID)
	require.Equal(t, uint64(0), r1.PrevEpoch)
	require.False(t, r1.PrevConnected)
	require.False(t, r1.SessionPresent)

	// Add subscription and QoS 2 inbound packet ID.
	rSub := mustApply(t, m, Command{
		Op: OpSetSubscription,
		SetSubscription: &SetSubscriptionCmd{
			ClientID:     "dev-1",
			Epoch:        1,
			Subscription: SubscriptionRecord{Filter: "telemetry/#", QoS: 1},
			NowUnixNS:    2_000,
		},
	})
	require.Empty(t, rSub.Error)
	require.False(t, rSub.Fenced)

	rQos := mustApply(t, m, Command{
		Op:                OpRecordQoS2Inbound,
		RecordQoS2Inbound: &QoS2InboundCmd{ClientID: "dev-1", Epoch: 1, PacketID: 7, NowUnixNS: 2_500},
	})
	require.Empty(t, rQos.Error)
	require.False(t, rQos.Duplicate)

	// Duplicate QoS 2 record is idempotent and flags Duplicate=true.
	rQosDup := mustApply(t, m, Command{
		Op:                OpRecordQoS2Inbound,
		RecordQoS2Inbound: &QoS2InboundCmd{ClientID: "dev-1", Epoch: 1, PacketID: 7, NowUnixNS: 2_600},
	})
	require.Empty(t, rQosDup.Error)
	require.True(t, rQosDup.Duplicate)

	// Cross-node takeover by node 2 while node 1 still owns epoch 1.
	r2 := mustApply(t, m, Command{
		Op: OpClaimSession,
		ClaimSession: &ClaimSessionCmd{
			ClientID:        "dev-1",
			OwnerNodeID:     2,
			CleanSession:    false,
			SessionExpiryNS: 30_000_000_000,
			NowUnixNS:       3_000,
		},
	})
	require.Empty(t, r2.Error)
	require.Equal(t, uint64(2), r2.SessionEpoch)
	require.Equal(t, uint64(1), r2.PrevOwnerNodeID)
	require.Equal(t, uint64(1), r2.PrevEpoch)
	require.True(t, r2.PrevConnected)
	require.True(t, r2.SessionPresent)

	// Subscriptions and QoS 2 PIDs survived takeover.
	sess := m.View().Sessions["dev-1"]
	require.NotNil(t, sess)
	require.Equal(t, uint64(2), sess.OwnerNodeID)
	require.Contains(t, sess.Subscriptions, "telemetry/#")
	require.Contains(t, sess.QoS2InboundPIDs, uint16(7))

	// Stale node 1 trying to disconnect with epoch 1 MUST be fenced and not mutate state.
	rFence := mustApply(t, m, Command{
		Op: OpDisconnectSession,
		DisconnectSession: &DisconnectSessionCmd{
			ClientID:  "dev-1",
			Epoch:     1,
			NowUnixNS: 4_000,
		},
	})
	require.Empty(t, rFence.Error)
	require.True(t, rFence.Fenced)
	require.Equal(t, uint64(2), rFence.SessionEpoch)
	require.True(t, m.View().Sessions["dev-1"].Connected)

	// Stale node 1 trying to mutate subscriptions with epoch 1 MUST be fenced.
	rSubFence := mustApply(t, m, Command{
		Op: OpRemoveSubscription,
		RemoveSubscription: &RemoveSubscriptionCmd{
			ClientID:  "dev-1",
			Epoch:     1,
			Filter:    "telemetry/#",
			NowUnixNS: 4_100,
		},
	})
	require.True(t, rSubFence.Fenced)
	require.Contains(t, m.View().Sessions["dev-1"].Subscriptions, "telemetry/#")

	// Node 2 releases QoS 2 PID and disconnects cleanly.
	rRel := mustApply(t, m, Command{
		Op:                 OpReleaseQoS2Inbound,
		ReleaseQoS2Inbound: &QoS2InboundCmd{ClientID: "dev-1", Epoch: 2, PacketID: 7, NowUnixNS: 5_000},
	})
	require.Empty(t, rRel.Error)
	require.Empty(t, m.View().Sessions["dev-1"].QoS2InboundPIDs)

	rDisc := mustApply(t, m, Command{
		Op: OpDisconnectSession,
		DisconnectSession: &DisconnectSessionCmd{
			ClientID:  "dev-1",
			Epoch:     2,
			NowUnixNS: 6_000,
			ClearWill: true,
		},
	})
	require.Empty(t, rDisc.Error)
	require.False(t, rDisc.Fenced)
	require.False(t, m.View().Sessions["dev-1"].Connected)
	require.Equal(t, int64(6_000), m.View().Sessions["dev-1"].DisconnectedAtNS)
	require.NotEmpty(t, events)
}

func TestMachineCleanSessionDeletedOnDisconnect(t *testing.T) {
	m := NewMachine(nil)
	r1 := mustApply(t, m, Command{
		Op: OpClaimSession,
		ClaimSession: &ClaimSessionCmd{
			ClientID:     "ephemeral",
			OwnerNodeID:  1,
			CleanSession: true,
			NowUnixNS:    100,
		},
	})
	require.Empty(t, r1.Error)
	require.Contains(t, m.View().Sessions, "ephemeral")

	r2 := mustApply(t, m, Command{
		Op: OpDisconnectSession,
		DisconnectSession: &DisconnectSessionCmd{
			ClientID:  "ephemeral",
			Epoch:     r1.SessionEpoch,
			NowUnixNS: 200,
		},
	})
	require.Empty(t, r2.Error)
	require.NotContains(t, m.View().Sessions, "ephemeral")
}

func TestMachineRetainedAndExpire(t *testing.T) {
	var lastEvent ChangeEvent
	m := NewMachine(func(ev ChangeEvent) {
		lastEvent = ev
	})

	// Set two retained messages: one with expiry, one without.
	r1 := mustApply(t, m, Command{
		Op: OpSetRetained,
		SetRetained: &SetRetainedCmd{
			Topic:       "a/expiring",
			Payload:     []byte("hello"),
			QoS:         1,
			ExpiresAtNS: 10_000,
			NowUnixNS:   1_000,
		},
	})
	require.Empty(t, r1.Error)
	require.Equal(t, ChangeRetainedSet, lastEvent.Kind)

	r2 := mustApply(t, m, Command{
		Op: OpSetRetained,
		SetRetained: &SetRetainedCmd{
			Topic:     "a/permanent",
			Payload:   []byte("world!"),
			QoS:       0,
			NowUnixNS: 1_000,
		},
	})
	require.Empty(t, r2.Error)
	expectedBytes := int64(len("a/expiring") + len("hello") + len("a/permanent") + len("world!"))
	require.Equal(t, expectedBytes, m.View().RetainedBytes)

	// Claim and disconnect a session with 5_000ns expiry.
	rc := mustApply(t, m, Command{
		Op: OpClaimSession,
		ClaimSession: &ClaimSessionCmd{
			ClientID:        "expiring-client",
			OwnerNodeID:     1,
			CleanSession:    false,
			SessionExpiryNS: 5_000,
			NowUnixNS:       1_000,
		},
	})
	require.Empty(t, rc.Error)
	mustApply(t, m, Command{
		Op: OpDisconnectSession,
		DisconnectSession: &DisconnectSessionCmd{
			ClientID:  "expiring-client",
			Epoch:     rc.SessionEpoch,
			NowUnixNS: 2_000,
		},
	})

	// Expire before deadline is a no-op.
	epBefore := m.Epoch()
	re0 := mustApply(t, m, Command{Op: OpExpire, Expire: &ExpireCmd{NowUnixNS: 6_999}})
	require.Equal(t, epBefore, m.Epoch())
	require.Equal(t, uint32(0), re0.ExpiredSessions)
	require.Equal(t, uint32(0), re0.ExpiredRetained)

	// Expire at 10_000 evicts both the session (2_000 + 5_000 = 7_000) and the retained message.
	re1 := mustApply(t, m, Command{Op: OpExpire, Expire: &ExpireCmd{NowUnixNS: 10_000}})
	require.Empty(t, re1.Error)
	require.Equal(t, uint32(1), re1.ExpiredSessions)
	require.Equal(t, uint32(1), re1.ExpiredRetained)
	require.Equal(t, ChangeExpired, lastEvent.Kind)
	require.Equal(t, []string{"a/expiring"}, lastEvent.ExpiredTopics)
	require.Equal(t, []string{"expiring-client"}, lastEvent.ExpiredClients)
	require.NotContains(t, m.View().Sessions, "expiring-client")
	require.NotContains(t, m.View().Retained, "a/expiring")
	require.Contains(t, m.View().Retained, "a/permanent")
	require.Equal(t, int64(len("a/permanent")+len("world!")), m.View().RetainedBytes)

	// Empty payload deletes retained message and zeros RetainedBytes.
	rDel := mustApply(t, m, Command{
		Op: OpSetRetained,
		SetRetained: &SetRetainedCmd{
			Topic:     "a/permanent",
			Payload:   nil,
			NowUnixNS: 11_000,
		},
	})
	require.Empty(t, rDel.Error)
	require.Equal(t, ChangeRetainedDeleted, lastEvent.Kind)
	require.Empty(t, m.View().Retained)
	require.Equal(t, int64(0), m.View().RetainedBytes)
}

func TestMachineHardCapsEnforced(t *testing.T) {
	m := NewMachineWithLimits(Limits{
		MaxSessions:                1,
		MaxRetainedMessages:        1,
		MaxRetainedBytes:           20,
		MaxSubscriptionsPerSession: 1,
		MaxQoS2InflightPerSession:  1,
	}, nil)

	// Session cap = 1.
	r := mustApply(t, m, Command{
		Op:           OpClaimSession,
		ClaimSession: &ClaimSessionCmd{ClientID: "c1", OwnerNodeID: 1, NowUnixNS: 1},
	})
	require.Empty(t, r.Error)

	r = mustApply(t, m, Command{
		Op:           OpClaimSession,
		ClaimSession: &ClaimSessionCmd{ClientID: "c2", OwnerNodeID: 1, NowUnixNS: 2},
	})
	require.Contains(t, r.Error, ErrMaxSessionsExceeded.Error())

	// Subscription cap = 1.
	r = mustApply(t, m, Command{
		Op:              OpSetSubscription,
		SetSubscription: &SetSubscriptionCmd{ClientID: "c1", Epoch: 1, Subscription: SubscriptionRecord{Filter: "a", QoS: 1}},
	})
	require.Empty(t, r.Error)
	r = mustApply(t, m, Command{
		Op:              OpSetSubscription,
		SetSubscription: &SetSubscriptionCmd{ClientID: "c1", Epoch: 1, Subscription: SubscriptionRecord{Filter: "b", QoS: 1}},
	})
	require.Contains(t, r.Error, ErrMaxSubscriptionsExceeded.Error())

	// QoS 2 inflight cap = 1.
	r = mustApply(t, m, Command{
		Op:                OpRecordQoS2Inbound,
		RecordQoS2Inbound: &QoS2InboundCmd{ClientID: "c1", Epoch: 1, PacketID: 1},
	})
	require.Empty(t, r.Error)
	r = mustApply(t, m, Command{
		Op:                OpRecordQoS2Inbound,
		RecordQoS2Inbound: &QoS2InboundCmd{ClientID: "c1", Epoch: 1, PacketID: 2},
	})
	require.Contains(t, r.Error, ErrMaxQoS2InflightExceeded.Error())

	// Retained bytes cap = 20.
	r = mustApply(t, m, Command{
		Op:          OpSetRetained,
		SetRetained: &SetRetainedCmd{Topic: "t1", Payload: make([]byte, 25)},
	})
	require.Contains(t, r.Error, ErrMaxRetainedBytesExceeded.Error())

	// Retained message count cap = 1.
	r = mustApply(t, m, Command{
		Op:          OpSetRetained,
		SetRetained: &SetRetainedCmd{Topic: "t1", Payload: []byte("ok")},
	})
	require.Empty(t, r.Error)
	r = mustApply(t, m, Command{
		Op:          OpSetRetained,
		SetRetained: &SetRetainedCmd{Topic: "t2", Payload: []byte("ok")},
	})
	require.Contains(t, r.Error, ErrMaxRetainedMessagesExceeded.Error())
}
