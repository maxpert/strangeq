package clustermqtt

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestQoS2OutgoingContinuesOnlyOnSamePersistentSession(t *testing.T) {
	m := NewMachine(nil)
	claim := mustApply(t, m, Command{Op: OpClaimSession, ClaimSession: &ClaimSessionCmd{
		ClientID: "shared-worker", OwnerNodeID: 1, SessionExpiryNS: SessionNeverExpires, NowUnixNS: 1,
	}})
	record := QoS2OutgoingRecord{
		PacketID: 41, Sequence: 7, Stage: QoS2OutgoingUnsent,
		SharedFilter: "$share/workers/jobs/#", ExpiresAtNS: 2, Publish: []byte("wire-publish"),
	}
	command, err := EncodeCommand(Command{Op: OpRecordQoS2Outgoing, RecordQoS2Outgoing: &QoS2OutgoingCmd{
		ClientID: "shared-worker", Epoch: claim.SessionEpoch, Record: record, NowUnixNS: 2,
	}})
	require.NoError(t, err)
	reply, err := DecodeReply(m.Apply(command))
	require.NoError(t, err)
	require.Empty(t, reply.Error)
	clear(command)
	m.mu.RLock()
	captured := captureSnapshotLocked(m.epoch, m.sessions, m.retained, m.ephemeral)
	m.mu.RUnlock()
	mustApply(t, m, Command{Op: OpAdvanceQoS2Outgoing, AdvanceQoS2Outgoing: &QoS2OutgoingCmd{
		ClientID: "shared-worker", Epoch: claim.SessionEpoch, PacketID: record.PacketID, Stage: QoS2OutgoingPublish, NowUnixNS: 3,
	}})
	beforeAdvance, err := encodeSnapshot(&captured)
	require.NoError(t, err)
	previous := NewMachine(nil)
	require.NoError(t, previous.Restore(beforeAdvance))
	storedBeforeAdvance, ok := previous.Session("shared-worker")
	require.True(t, ok)
	require.Equal(t, record, storedBeforeAdvance.QoS2Outgoing[record.PacketID])
	require.Equal(t, qos2OutgoingRecordBytes(record), m.View().QoS2OutgoingBytes)

	mustApply(t, m, Command{Op: OpDisconnectSession, DisconnectSession: &DisconnectSessionCmd{
		ClientID: "shared-worker", Epoch: claim.SessionEpoch, NowUnixNS: 4,
	}})
	resumed := mustApply(t, m, Command{Op: OpClaimSession, ClaimSession: &ClaimSessionCmd{
		ClientID: "shared-worker", OwnerNodeID: 2, SessionExpiryNS: SessionNeverExpires, NowUnixNS: 100,
	}})
	require.True(t, resumed.SessionPresent)
	sentRecord := record
	sentRecord.Stage = QoS2OutgoingPublish
	require.Equal(t, []QoS2OutgoingRecord{sentRecord}, resumed.QoS2Outgoing,
		"elapsed application-message expiry must not discard an already-sent QoS 2 PUBLISH")

	mustApply(t, m, Command{Op: OpAdvanceQoS2Outgoing, AdvanceQoS2Outgoing: &QoS2OutgoingCmd{
		ClientID: "shared-worker", Epoch: resumed.SessionEpoch, PacketID: record.PacketID, Stage: QoS2OutgoingPubRel, NowUnixNS: 102,
	}})
	raw, err := m.Snapshot()
	require.NoError(t, err)
	restored := NewMachine(nil)
	require.NoError(t, restored.Restore(raw))
	stored, ok := restored.Session("shared-worker")
	require.True(t, ok)
	require.Equal(t, QoS2OutgoingPubRel, stored.QoS2Outgoing[record.PacketID].Stage)
	require.Equal(t, qos2OutgoingRecordBytes(record), restored.View().QoS2OutgoingBytes)

	mustApply(t, restored, Command{Op: OpReleaseQoS2Outgoing, ReleaseQoS2Outgoing: &QoS2OutgoingCmd{
		ClientID: "shared-worker", Epoch: resumed.SessionEpoch, PacketID: record.PacketID, NowUnixNS: 103,
	}})
	require.Empty(t, restored.View().Sessions["shared-worker"].QoS2Outgoing)
	require.Zero(t, restored.View().QoS2OutgoingBytes)
}

func TestQoS2OutgoingAggregateBytesAreBounded(t *testing.T) {
	limits := DefaultLimits()
	limits.MaxQoS2OutgoingBytes = 8
	m := NewMachineWithLimits(limits, nil)
	claim := mustApply(t, m, Command{Op: OpClaimSession, ClaimSession: &ClaimSessionCmd{
		ClientID: "bounded", OwnerNodeID: 1, SessionExpiryNS: SessionNeverExpires, NowUnixNS: 1,
	}})
	reply := mustApply(t, m, Command{Op: OpRecordQoS2Outgoing, RecordQoS2Outgoing: &QoS2OutgoingCmd{
		ClientID: "bounded", Epoch: claim.SessionEpoch, NowUnixNS: 2,
		Record: QoS2OutgoingRecord{
			PacketID: 1, Sequence: 1, Stage: QoS2OutgoingUnsent,
			SharedFilter: "$share/g/x", Publish: []byte("publish"),
		},
	}})
	require.Contains(t, reply.Error, ErrMaxQoS2OutgoingBytesExceeded.Error())
	require.Zero(t, m.View().QoS2OutgoingBytes)
	require.Empty(t, m.View().Sessions["bounded"].QoS2Outgoing)
}
