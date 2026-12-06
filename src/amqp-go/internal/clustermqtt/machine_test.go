package clustermqtt

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestWillDeadlineUsesEarlierOfOriginalSessionExpiryAndDelay(t *testing.T) {
	tests := []struct {
		name       string
		expiry     time.Duration
		delaySec   uint32
		wantOffset time.Duration
	}{
		{name: "session expiry first", expiry: 5 * time.Second, delaySec: 30, wantOffset: 5 * time.Second},
		{name: "will delay first", expiry: 30 * time.Second, delaySec: 5, wantOffset: 5 * time.Second},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			m := NewMachine(nil)
			claim := mustApply(t, m, Command{Op: OpClaimSession, ClaimSession: &ClaimSessionCmd{
				ClientID: "deadline", OwnerNodeID: 1, SessionExpiryNS: int64(tc.expiry),
				Will: &WillRecord{Topic: "status/deadline", DelayIntervalSec: tc.delaySec}, NowUnixNS: 1,
			}})
			const disconnectedAt = int64(time.Second)
			disc := mustApply(t, m, Command{Op: OpDisconnectSession, DisconnectSession: &DisconnectSessionCmd{
				ClientID: "deadline", Epoch: claim.SessionEpoch, NowUnixNS: disconnectedAt,
			}})
			require.Equal(t, disconnectedAt+int64(tc.wantOffset), disc.WillPublishAtNS)
			require.NotNil(t, disc.Will)
		})
	}
}

func TestWillResumeBeforeDeadlineCancelsAndFencesTimer(t *testing.T) {
	m := NewMachine(nil)
	first := mustApply(t, m, Command{Op: OpClaimSession, ClaimSession: &ClaimSessionCmd{
		ClientID: "resume", OwnerNodeID: 1, SessionExpiryNS: int64(time.Minute),
		Will: &WillRecord{Topic: "status/old", DelayIntervalSec: 30}, NowUnixNS: 1,
	}})
	mustApply(t, m, Command{Op: OpDisconnectSession, DisconnectSession: &DisconnectSessionCmd{
		ClientID: "resume", Epoch: first.SessionEpoch, NowUnixNS: int64(time.Second),
	}})
	resumed := mustApply(t, m, Command{Op: OpClaimSession, ClaimSession: &ClaimSessionCmd{
		ClientID: "resume", OwnerNodeID: 2, SessionExpiryNS: int64(time.Minute),
		Will: &WillRecord{Topic: "status/new", DelayIntervalSec: 30}, NowUnixNS: int64(2 * time.Second),
	}})
	require.True(t, resumed.SessionPresent)
	require.False(t, resumed.WillRequired)

	lateTimer := mustApply(t, m, Command{Op: OpDisconnectSession, DisconnectSession: &DisconnectSessionCmd{
		ClientID: "resume", Epoch: first.SessionEpoch, RecoverWill: true, NowUnixNS: int64(40 * time.Second),
	}})
	require.True(t, lateTimer.Fenced)
	require.Equal(t, "status/new", m.View().Sessions["resume"].Will.Topic)
}

func TestDueWillBeginAndReconnectAreSerialized(t *testing.T) {
	m := NewMachine(nil)
	first := mustApply(t, m, Command{Op: OpClaimSession, ClaimSession: &ClaimSessionCmd{
		ClientID: "race", OwnerNodeID: 1, SessionExpiryNS: int64(time.Minute),
		Will: &WillRecord{Topic: "status/race", DelayIntervalSec: 1}, NowUnixNS: 1,
	}})
	mustApply(t, m, Command{Op: OpDisconnectSession, DisconnectSession: &DisconnectSessionCmd{
		ClientID: "race", Epoch: first.SessionEpoch, NowUnixNS: int64(time.Second),
	}})
	begin := mustApply(t, m, Command{Op: OpDisconnectSession, DisconnectSession: &DisconnectSessionCmd{
		ClientID: "race", Epoch: first.SessionEpoch, RecoverWill: true, NowUnixNS: int64(2 * time.Second),
	}})
	require.False(t, begin.Duplicate, "first authoritative sender owns the attempt")

	reconnect := mustApply(t, m, Command{Op: OpClaimSession, ClaimSession: &ClaimSessionCmd{
		ClientID: "race", OwnerNodeID: 2, SessionExpiryNS: int64(time.Minute), NowUnixNS: int64(2 * time.Second),
	}})
	require.True(t, reconnect.WillRequired)
	require.True(t, reconnect.Duplicate, "claimant must not race the active publisher")
	require.Equal(t, first.SessionEpoch, reconnect.SessionEpoch)

	recoveredAfterLease := mustApply(t, m, Command{Op: OpDisconnectSession, DisconnectSession: &DisconnectSessionCmd{
		ClientID: "race", Epoch: first.SessionEpoch, RecoverWill: true, WillAttemptID: 2, NowUnixNS: int64(33 * time.Second),
	}})
	require.False(t, recoveredAfterLease.Duplicate, "an abandoned publication lease must be reclaimable")
	require.True(t, m.View().Sessions["race"].WillPublishing)
}

func TestWillLeaseRenewalAndAttemptFencing(t *testing.T) {
	m := NewMachine(nil)
	claim := mustApply(t, m, Command{Op: OpClaimSession, ClaimSession: &ClaimSessionCmd{
		ClientID: "lease", OwnerNodeID: 1, SessionExpiryNS: int64(time.Minute),
		Will: &WillRecord{Topic: "status/lease"}, NowUnixNS: 1,
	}})
	mustApply(t, m, Command{Op: OpDisconnectSession, DisconnectSession: &DisconnectSessionCmd{
		ClientID: "lease", Epoch: claim.SessionEpoch, NowUnixNS: int64(time.Second),
	}})
	first := mustApply(t, m, Command{Op: OpDisconnectSession, DisconnectSession: &DisconnectSessionCmd{
		ClientID: "lease", Epoch: claim.SessionEpoch, RecoverWill: true, WillAttemptID: 11, NowUnixNS: int64(time.Second),
	}})
	require.Equal(t, uint64(11), first.WillAttemptID)
	renew := mustApply(t, m, Command{Op: OpDisconnectSession, DisconnectSession: &DisconnectSessionCmd{
		ClientID: "lease", Epoch: claim.SessionEpoch, RecoverWill: true, WillAttemptID: 11, NowUnixNS: int64(20 * time.Second),
	}})
	require.False(t, renew.Duplicate)

	competing := mustApply(t, m, Command{Op: OpDisconnectSession, DisconnectSession: &DisconnectSessionCmd{
		ClientID: "lease", Epoch: claim.SessionEpoch, RecoverWill: true, WillAttemptID: 22, NowUnixNS: int64(40 * time.Second),
	}})
	require.True(t, competing.Duplicate, "renewal must keep a healthy slow publisher exclusive")

	staleAbort := mustApply(t, m, Command{Op: OpDisconnectSession, DisconnectSession: &DisconnectSessionCmd{
		ClientID: "lease", Epoch: claim.SessionEpoch, ReleaseWillPublishing: true, WillAttemptID: 22, NowUnixNS: int64(41 * time.Second),
	}})
	require.True(t, staleAbort.Fenced)
	staleComplete := mustApply(t, m, Command{Op: OpDisconnectSession, DisconnectSession: &DisconnectSessionCmd{
		ClientID: "lease", Epoch: claim.SessionEpoch, ClearWill: true, WillAttemptID: 22, NowUnixNS: int64(41 * time.Second),
	}})
	require.True(t, staleComplete.Fenced)
	require.NotNil(t, m.View().Sessions["lease"].Will)
}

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

func TestMachineReplacementAfterDeletionGetsFreshEpochAndQueueGeneration(t *testing.T) {
	m := NewMachine(nil)
	first := mustApply(t, m, Command{
		Op: OpClaimSession,
		ClaimSession: &ClaimSessionCmd{
			ClientID: "replace", OwnerNodeID: 1, SessionExpiryNS: 0, NowUnixNS: 100,
		},
	})
	mustApply(t, m, Command{
		Op: OpDisconnectSession,
		DisconnectSession: &DisconnectSessionCmd{
			ClientID: "replace", Epoch: first.SessionEpoch, NowUnixNS: 200,
		},
	})
	replacement := mustApply(t, m, Command{
		Op: OpClaimSession,
		ClaimSession: &ClaimSessionCmd{
			ClientID: "replace", OwnerNodeID: 2, SessionExpiryNS: 10, NowUnixNS: 300,
		},
	})
	require.Greater(t, replacement.SessionEpoch, first.SessionEpoch)
	require.Greater(t, replacement.QueueGeneration, first.QueueGeneration)

	stale := mustApply(t, m, Command{
		Op: OpDisconnectSession,
		DisconnectSession: &DisconnectSessionCmd{
			ClientID: "replace", Epoch: first.SessionEpoch, NowUnixNS: 400,
		},
	})
	require.True(t, stale.Fenced)
	require.True(t, m.View().Sessions["replace"].Connected)
}

func TestMachineLegacySnapshotRetainsGenerationZeroOnResume(t *testing.T) {
	legacy, err := encodeWire(&snapshotWire{
		Version: snapshotVersion,
		Epoch:   7,
		Sessions: sessionList{{
			ClientID: "legacy", OwnerNodeID: 1, Epoch: 4, Connected: false,
			SessionExpiryNS: SessionNeverExpires, DisconnectedAtNS: 100,
		}},
	})
	require.NoError(t, err)

	m := NewMachine(nil)
	require.NoError(t, m.Restore(legacy))
	resumed := mustApply(t, m, Command{
		Op: OpClaimSession,
		ClaimSession: &ClaimSessionCmd{
			ClientID: "legacy", OwnerNodeID: 2, SessionExpiryNS: SessionNeverExpires, NowUnixNS: 200,
		},
	})
	require.True(t, resumed.SessionPresent)
	require.Zero(t, resumed.QueueGeneration)
	require.Zero(t, m.View().Sessions["legacy"].QueueGeneration)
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

func TestMachineNextExpiryDeadlineTracksUpdatesWillProtectionAndRestore(t *testing.T) {
	m := NewMachine(nil)
	deadline, ok := m.NextExpiryDeadline()
	require.False(t, ok)
	require.Zero(t, deadline)

	// Permanent retained records never schedule a sweep. Replacing an expiring
	// record updates its indexed item rather than leaving a stale deadline.
	mustApply(t, m, Command{Op: OpSetRetained, SetRetained: &SetRetainedCmd{
		Topic: "permanent", Payload: []byte("p"), NowUnixNS: 1,
	}})
	mustApply(t, m, Command{Op: OpSetRetained, SetRetained: &SetRetainedCmd{
		Topic: "moving", Payload: []byte("v1"), ExpiresAtNS: 500, NowUnixNS: 1,
	}})
	deadline, ok = m.NextExpiryDeadline()
	require.True(t, ok)
	require.Equal(t, int64(500), deadline)
	require.Len(t, m.expiries, 1)
	mustApply(t, m, Command{Op: OpSetRetained, SetRetained: &SetRetainedCmd{
		Topic: "moving", Payload: []byte("v2"), ExpiresAtNS: 1_000, NowUnixNS: 2,
	}})
	deadline, ok = m.NextExpiryDeadline()
	require.True(t, ok)
	require.Equal(t, int64(1_000), deadline)
	require.Len(t, m.expiries, 1, "deadline replacement must update in place")

	claim := mustApply(t, m, Command{Op: OpClaimSession, ClaimSession: &ClaimSessionCmd{
		ClientID: "session", OwnerNodeID: 1, SessionExpiryNS: 100, NowUnixNS: 10,
	}})
	mustApply(t, m, Command{Op: OpDisconnectSession, DisconnectSession: &DisconnectSessionCmd{
		ClientID: "session", Epoch: claim.SessionEpoch, NowUnixNS: 200,
	}})
	deadline, ok = m.NextExpiryDeadline()
	require.True(t, ok)
	require.Equal(t, int64(300), deadline)

	protected := mustApply(t, m, Command{Op: OpClaimSession, ClaimSession: &ClaimSessionCmd{
		ClientID: "protected", OwnerNodeID: 1, SessionExpiryNS: 10, NowUnixNS: 10,
		Will: &WillRecord{Topic: "will/protected", Payload: []byte("will"), DelayIntervalSec: 60},
	}})
	mustApply(t, m, Command{Op: OpDisconnectSession, DisconnectSession: &DisconnectSessionCmd{
		ClientID: "protected", Epoch: protected.SessionEpoch, NowUnixNS: 100,
	}})
	deadline, ok = m.NextExpiryDeadline()
	require.True(t, ok)
	require.Equal(t, int64(300), deadline, "unacknowledged Will must not schedule session expiry")
	require.Len(t, m.expiries, 2)

	// Clearing the Will exposes the already-due session expiry immediately.
	mustApply(t, m, Command{Op: OpDisconnectSession, DisconnectSession: &DisconnectSessionCmd{
		ClientID: "protected", Epoch: protected.SessionEpoch, ClearWill: true, NowUnixNS: 250,
	}})
	deadline, ok = m.NextExpiryDeadline()
	require.True(t, ok)
	require.Equal(t, int64(110), deadline)

	reply := mustApply(t, m, Command{Op: OpExpire, Expire: &ExpireCmd{NowUnixNS: 110}})
	require.Equal(t, uint32(1), reply.ExpiredSessions)
	deadline, ok = m.NextExpiryDeadline()
	require.True(t, ok)
	require.Equal(t, int64(300), deadline)

	snapshot, err := m.Snapshot()
	require.NoError(t, err)
	var restored *Machine
	var callbackDeadline int64
	restored = NewMachine(func(event ChangeEvent) {
		if event.Kind == ChangeRestore {
			callbackDeadline, _ = restored.NextExpiryDeadline()
		}
	})
	require.NoError(t, restored.Restore(snapshot))
	deadline, ok = restored.NextExpiryDeadline()
	require.True(t, ok)
	require.Equal(t, int64(300), deadline)
	require.Equal(t, deadline, callbackDeadline, "restore callback must observe the rebuilt deadline index")

	reply = mustApply(t, restored, Command{Op: OpExpire, Expire: &ExpireCmd{NowUnixNS: 1_000}})
	require.Equal(t, uint32(1), reply.ExpiredSessions)
	require.Equal(t, uint32(1), reply.ExpiredRetained)
	_, ok = restored.NextExpiryDeadline()
	require.False(t, ok)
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

func TestMachineClaimReplyCarriesSortedRestoredState(t *testing.T) {
	m := NewMachine(nil)
	r1 := mustApply(t, m, Command{
		Op: OpClaimSession,
		ClaimSession: &ClaimSessionCmd{
			ClientID:        "dev-restore",
			OwnerNodeID:     1,
			CleanSession:    false,
			SessionExpiryNS: SessionNeverExpires,
			NowUnixNS:       1_000,
		},
	})
	require.Empty(t, r1.Error)
	require.Empty(t, r1.Subscriptions)
	require.Empty(t, r1.QoS2InboundPIDs)

	// Insert subscriptions and QoS 2 PIDs in reverse order.
	mustApply(t, m, Command{
		Op: OpSetSubscription,
		SetSubscription: &SetSubscriptionCmd{
			ClientID:     "dev-restore",
			Epoch:        r1.SessionEpoch,
			Subscription: SubscriptionRecord{Filter: "z/topic", QoS: 1},
			NowUnixNS:    1_100,
		},
	})
	mustApply(t, m, Command{
		Op: OpSetSubscription,
		SetSubscription: &SetSubscriptionCmd{
			ClientID:     "dev-restore",
			Epoch:        r1.SessionEpoch,
			Subscription: SubscriptionRecord{Filter: "a/topic", QoS: 2, SubID: 9},
			NowUnixNS:    1_200,
		},
	})
	mustApply(t, m, Command{
		Op:                OpRecordQoS2Inbound,
		RecordQoS2Inbound: &QoS2InboundCmd{ClientID: "dev-restore", Epoch: r1.SessionEpoch, PacketID: 50, NowUnixNS: 1_300},
	})
	mustApply(t, m, Command{
		Op:                OpRecordQoS2Inbound,
		RecordQoS2Inbound: &QoS2InboundCmd{ClientID: "dev-restore", Epoch: r1.SessionEpoch, PacketID: 12, NowUnixNS: 1_400},
	})

	// Takeover returns deterministically sorted Subscriptions and QoS2InboundPIDs in Reply.
	r2 := mustApply(t, m, Command{
		Op: OpClaimSession,
		ClaimSession: &ClaimSessionCmd{
			ClientID:        "dev-restore",
			OwnerNodeID:     2,
			CleanSession:    false,
			SessionExpiryNS: SessionNeverExpires,
			NowUnixNS:       2_000,
		},
	})
	require.Empty(t, r2.Error)
	require.True(t, r2.SessionPresent)
	require.Equal(t, []SubscriptionRecord{
		{Filter: "a/topic", QoS: 2, SubID: 9},
		{Filter: "z/topic", QoS: 1},
	}, r2.Subscriptions)
	require.Equal(t, []uint16{12, 50}, r2.QoS2InboundPIDs)
}

func TestMachineEpochZeroFenced(t *testing.T) {
	m := NewMachine(nil)
	r1 := mustApply(t, m, Command{
		Op: OpClaimSession,
		ClaimSession: &ClaimSessionCmd{
			ClientID:        "fenced-client",
			OwnerNodeID:     1,
			CleanSession:    false,
			SessionExpiryNS: SessionNeverExpires,
			NowUnixNS:       1_000,
		},
	})
	require.Empty(t, r1.Error)
	require.Equal(t, uint64(1), r1.SessionEpoch)

	// Populate one subscription and one QoS 2 PID with valid epoch 1.
	rSub := mustApply(t, m, Command{
		Op: OpSetSubscription,
		SetSubscription: &SetSubscriptionCmd{
			ClientID:     "fenced-client",
			Epoch:        1,
			Subscription: SubscriptionRecord{Filter: "keep/me", QoS: 1},
			NowUnixNS:    1_100,
		},
	})
	require.False(t, rSub.Fenced)
	rQos := mustApply(t, m, Command{
		Op:                OpRecordQoS2Inbound,
		RecordQoS2Inbound: &QoS2InboundCmd{ClientID: "fenced-client", Epoch: 1, PacketID: 42, NowUnixNS: 1_200},
	})
	require.False(t, rQos.Fenced)

	epBefore := m.Epoch()

	// All session-mutating ops with Epoch: 0 MUST be fenced and leave state untouched.
	rep := mustApply(t, m, Command{
		Op: OpSetSubscription,
		SetSubscription: &SetSubscriptionCmd{
			ClientID:     "fenced-client",
			Epoch:        0,
			Subscription: SubscriptionRecord{Filter: "rogue/#", QoS: 1},
			NowUnixNS:    1_300,
		},
	})
	require.Empty(t, rep.Error)
	require.True(t, rep.Fenced)
	require.Equal(t, uint64(1), rep.SessionEpoch)

	rep = mustApply(t, m, Command{
		Op: OpRemoveSubscription,
		RemoveSubscription: &RemoveSubscriptionCmd{
			ClientID:  "fenced-client",
			Epoch:     0,
			Filter:    "keep/me",
			NowUnixNS: 1_400,
		},
	})
	require.Empty(t, rep.Error)
	require.True(t, rep.Fenced)

	rep = mustApply(t, m, Command{
		Op:                OpRecordQoS2Inbound,
		RecordQoS2Inbound: &QoS2InboundCmd{ClientID: "fenced-client", Epoch: 0, PacketID: 99, NowUnixNS: 1_500},
	})
	require.Empty(t, rep.Error)
	require.True(t, rep.Fenced)

	rep = mustApply(t, m, Command{
		Op:                 OpReleaseQoS2Inbound,
		ReleaseQoS2Inbound: &QoS2InboundCmd{ClientID: "fenced-client", Epoch: 0, PacketID: 42, NowUnixNS: 1_600},
	})
	require.Empty(t, rep.Error)
	require.True(t, rep.Fenced)

	rep = mustApply(t, m, Command{
		Op:                OpDisconnectSession,
		DisconnectSession: &DisconnectSessionCmd{ClientID: "fenced-client", Epoch: 0, NowUnixNS: 1_700},
	})
	require.Empty(t, rep.Error)
	require.True(t, rep.Fenced)

	require.Equal(t, epBefore, m.Epoch())
	sess, ok := m.Session("fenced-client")
	require.True(t, ok)
	require.True(t, sess.Connected)
	require.Contains(t, sess.Subscriptions, "keep/me")
	require.NotContains(t, sess.Subscriptions, "rogue/#")
	require.Contains(t, sess.QoS2InboundPIDs, uint16(42))
	require.NotContains(t, sess.QoS2InboundPIDs, uint16(99))
}

func TestMachineSessionExpiryOverrideZeroAndNeverExpires(t *testing.T) {
	m := NewMachine(nil)

	// 1. MQTT 5.0 CleanStart=false with positive expiry, overridden to 0 on DISCONNECT -> deleted immediately.
	r1 := mustApply(t, m, Command{
		Op: OpClaimSession,
		ClaimSession: &ClaimSessionCmd{
			ClientID:        "mqtt5-override-zero",
			OwnerNodeID:     1,
			CleanSession:    false,
			SessionExpiryNS: 60_000_000_000,
			NowUnixNS:       1_000,
		},
	})
	require.Empty(t, r1.Error)

	rDisc := mustApply(t, m, Command{
		Op: OpDisconnectSession,
		DisconnectSession: &DisconnectSessionCmd{
			ClientID:                 "mqtt5-override-zero",
			Epoch:                    r1.SessionEpoch,
			NowUnixNS:                2_000,
			HasSessionExpiryOverride: true,
			SessionExpiryNS:          0,
		},
	})
	require.Empty(t, rDisc.Error)
	require.False(t, rDisc.Fenced)
	require.True(t, rDisc.SessionDeleted)
	_, ok := m.Session("mqtt5-override-zero")
	require.False(t, ok, "session with SessionExpiryInterval=0 disconnect override must be deleted immediately")

	// 2. SessionNeverExpires (-1) survives disconnect and OpExpire far in the future.
	r2 := mustApply(t, m, Command{
		Op: OpClaimSession,
		ClaimSession: &ClaimSessionCmd{
			ClientID:        "immortal-client",
			OwnerNodeID:     1,
			CleanSession:    false,
			SessionExpiryNS: SessionNeverExpires,
			NowUnixNS:       1_000,
		},
	})
	require.Empty(t, r2.Error)

	rDisc2 := mustApply(t, m, Command{
		Op: OpDisconnectSession,
		DisconnectSession: &DisconnectSessionCmd{
			ClientID:  "immortal-client",
			Epoch:     r2.SessionEpoch,
			NowUnixNS: 2_000,
		},
	})
	require.Empty(t, rDisc2.Error)
	require.False(t, rDisc2.SessionDeleted)

	rExp := mustApply(t, m, Command{
		Op:     OpExpire,
		Expire: &ExpireCmd{NowUnixNS: 1_000_000_000_000},
	})
	require.Equal(t, uint32(0), rExp.ExpiredSessions)
	sess, ok := m.Session("immortal-client")
	require.True(t, ok)
	require.False(t, sess.Connected)
	require.Equal(t, SessionNeverExpires, sess.SessionExpiryNS)
}

func TestMachineReadHelpersDefensiveCopies(t *testing.T) {
	m := NewMachine(nil)
	r1 := mustApply(t, m, Command{
		Op: OpClaimSession,
		ClaimSession: &ClaimSessionCmd{
			ClientID:        "c-copy",
			OwnerNodeID:     1,
			CleanSession:    false,
			SessionExpiryNS: SessionNeverExpires,
			NowUnixNS:       100,
		},
	})
	mustApply(t, m, Command{
		Op: OpSetSubscription,
		SetSubscription: &SetSubscriptionCmd{
			ClientID:     "c-copy",
			Epoch:        r1.SessionEpoch,
			Subscription: SubscriptionRecord{Filter: "a/b", QoS: 1},
			NowUnixNS:    200,
		},
	})
	mustApply(t, m, Command{
		Op:          OpSetRetained,
		SetRetained: &SetRetainedCmd{Topic: "t/1", Payload: []byte("abc"), QoS: 1, NowUnixNS: 300},
	})

	require.Equal(t, 1, m.SessionCount())
	require.Equal(t, 1, m.RetainedCount())
	require.Equal(t, int64(len("t/1")+len("abc")), m.RetainedBytes())

	// Mutating returned Session / Retained copies must not affect Machine state.
	s, ok := m.Session("c-copy")
	require.True(t, ok)
	s.Subscriptions["mutated"] = SubscriptionRecord{Filter: "mutated", QoS: 0}
	s2, ok := m.Session("c-copy")
	require.True(t, ok)
	require.NotContains(t, s2.Subscriptions, "mutated")

	ret, ok := m.Retained("t/1")
	require.True(t, ok)
	ret.Payload[0] = 'X'
	ret2, ok := m.Retained("t/1")
	require.True(t, ok)
	require.Equal(t, []byte("abc"), ret2.Payload)
}

func TestMachineLimitsClampedToWireCaps(t *testing.T) {
	m := NewMachineWithLimits(Limits{
		MaxSessions:                maxWireSessions + 500,
		MaxRetainedMessages:        maxWireRetained + 500,
		MaxSubscriptionsPerSession: maxWireSubscriptions + 50,
		MaxQoS2InflightPerSession:  maxWireQoS2PIDs + 50,
	}, nil)
	lim := m.Limits()
	require.Equal(t, maxWireSessions, lim.MaxSessions)
	require.Equal(t, maxWireRetained, lim.MaxRetainedMessages)
	require.Equal(t, maxWireSubscriptions, lim.MaxSubscriptionsPerSession)
	require.Equal(t, maxWireQoS2PIDs, lim.MaxQoS2InflightPerSession)
}

func TestMachineRestoreRejectsInvalidWill(t *testing.T) {
	t.Run("empty will topic", func(t *testing.T) {
		raw, err := encodeWire(&snapshotWire{
			Version: snapshotVersion,
			Epoch:   1,
			Sessions: sessionList{{
				ClientID:    "c1",
				OwnerNodeID: 1,
				Epoch:       1,
				Will:        &willWire{Topic: "", QoS: 1},
			}},
		})
		require.NoError(t, err)
		require.Error(t, NewMachine(nil).Restore(raw))
	})

	t.Run("invalid will qos", func(t *testing.T) {
		raw, err := encodeWire(&snapshotWire{
			Version: snapshotVersion,
			Epoch:   1,
			Sessions: sessionList{{
				ClientID:    "c1",
				OwnerNodeID: 1,
				Epoch:       1,
				Will:        &willWire{Topic: "status/c1", QoS: 3},
			}},
		})
		require.NoError(t, err)
		require.Error(t, NewMachine(nil).Restore(raw))
	})
}

// A claim's queue generation is superseded only once the local replica has
// applied the claim and then a later claim started another generation or the
// session was deleted; a resume keeps the generation.
func TestMachineSessionQueueSuperseded(t *testing.T) {
	m := NewMachine(nil)
	claim := func(clean bool, expiry int64) Reply {
		return mustApply(t, m, Command{Op: OpClaimSession, ClaimSession: &ClaimSessionCmd{
			ClientID: "gen", OwnerNodeID: 1, CleanSession: clean, SessionExpiryNS: expiry, NowUnixNS: 1,
		}})
	}
	first := claim(true, int64(time.Hour))
	require.False(t, m.SessionQueueSuperseded("gen", first.QueueGeneration, first.Epoch), "the current claim")
	require.False(t, m.SessionQueueSuperseded("gen", first.QueueGeneration+1, first.Epoch+1),
		"a claim the local replica has not applied yet")

	resumed := claim(false, int64(time.Hour))
	require.True(t, resumed.SessionPresent)
	require.False(t, m.SessionQueueSuperseded("gen", first.QueueGeneration, first.Epoch), "a resume keeps the generation")

	clean := claim(true, 0)
	require.NotEqual(t, first.QueueGeneration, clean.QueueGeneration)
	require.True(t, m.SessionQueueSuperseded("gen", first.QueueGeneration, first.Epoch), "a clean start replaces the generation")
	require.False(t, m.SessionQueueSuperseded("gen", clean.QueueGeneration, clean.Epoch))

	gone := mustApply(t, m, Command{Op: OpDisconnectSession, DisconnectSession: &DisconnectSessionCmd{
		ClientID: "gen", Epoch: clean.SessionEpoch, NowUnixNS: 2,
	}})
	require.True(t, gone.SessionDeleted)
	require.True(t, m.SessionQueueSuperseded("gen", clean.QueueGeneration, clean.Epoch), "a deleted session")
}
