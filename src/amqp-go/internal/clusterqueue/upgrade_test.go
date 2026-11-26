package clusterqueue

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestUpgradeMachineEncodingRejectsUnknownVersions(t *testing.T) {
	for _, version := range []uint8{0, MachineVersionPushAssignments + 1, 255} {
		_, err := EncodeUpgradeMachine(version)
		require.ErrorIs(t, err, ErrInvalidCommand, "version %d", version)
	}
	for _, version := range []uint8{MachineVersionIndexed, MachineVersionRefMove, MachineVersionCrossLend, MachineVersionPublishDedup, MachineVersionPipelines, MachineVersionPushAssignments} {
		_, err := EncodeUpgradeMachine(version)
		require.NoError(t, err, "version %d", version)
	}
	data, err := EncodeUpgradeMachine(MachineVersionIndexed)
	require.NoError(t, err)
	command, err := DecodeCommand(data)
	require.NoError(t, err)
	require.Equal(t, UpgradeMachine, command.Kind)
	require.EqualValues(t, 1, command.MachineVersion)
}

func TestUpgradeMachineRequiresEveryOtherFieldZero(t *testing.T) {
	for name, command := range map[string]QueueCommand{
		"queue":      {Kind: UpgradeMachine, MachineVersion: 1, Queue: queueName},
		"body":       {Kind: UpgradeMachine, MachineVersion: 1, Body: []byte("x")},
		"session":    {Kind: UpgradeMachine, MachineVersion: 1, Session: 1},
		"deadline":   {Kind: UpgradeMachine, MachineVersion: 1, Deadline: 1},
		"spec":       {Kind: UpgradeMachine, MachineVersion: 1, QueueSpec: QueueSpec{Durable: true}},
		"attempts":   {Kind: UpgradeMachine, MachineVersion: 1, Attempts: []AttemptID{1}},
		"no version": {Kind: UpgradeMachine},
		"version 7":  {Kind: UpgradeMachine, MachineVersion: MachineVersionPushAssignments + 1},
	} {
		_, err := EncodeCommand(command)
		require.ErrorIs(t, err, ErrInvalidCommand, name)
	}
}

func TestUpgradeMachineAppliesBeforeQueueChecksAndNeverLowers(t *testing.T) {
	m := &Machine{}
	require.Zero(t, m.MachineVersion())
	data, err := EncodeUpgradeMachine(1)
	require.NoError(t, err)
	reply := mustDecode(t, m.Apply(data))
	require.NoError(t, reply.Err(), "no queue exists and none is named")
	require.EqualValues(t, 1, m.MachineVersion())
	require.NoError(t, mustDecode(t, m.Apply(data)).Err(), "replaying an upgrade is harmless")
	m.state.Version = 2
	m.Apply(data)
	require.EqualValues(t, 2, m.MachineVersion(), "Version is max(Version, v)")
}

func TestUpgradeMachineReachesVersionThreeFromEveryVersion(t *testing.T) {
	data, err := EncodeUpgradeMachine(MachineVersionCrossLend)
	require.NoError(t, err)
	for _, from := range []uint8{0, MachineVersionIndexed, MachineVersionRefMove, MachineVersionCrossLend} {
		m := &Machine{}
		m.state.Version = from
		require.NoError(t, mustDecode(t, m.Apply(data)).Err(), "from %d", from)
		require.EqualValues(t, MachineVersionCrossLend, m.MachineVersion(), "from %d", from)
	}
	m := &Machine{}
	m.state.Version = MachineVersionCrossLend
	lower, err := EncodeUpgradeMachine(MachineVersionRefMove)
	require.NoError(t, err)
	require.NoError(t, mustDecode(t, m.Apply(lower)).Err())
	require.EqualValues(t, MachineVersionCrossLend, m.MachineVersion(), "an older upgrade never lowers version 3")
}

func TestUpgradeMachineIsRejectedFromHandCraftedFrames(t *testing.T) {
	m := &Machine{}
	frame, err := encodeFrame(struct {
		Kind           QueueCommandKind
		MachineVersion uint8
		Queue          string
	}{UpgradeMachine, 1, queueName}, nil)
	require.NoError(t, err)
	require.ErrorIs(t, mustDecode(t, m.Apply(frame)).Err(), ErrInvalidCommand)
	require.Zero(t, m.MachineVersion())
}

func TestCapsFollowTheMachineVersion(t *testing.T) {
	var s machineState
	require.EqualValues(t, maxMessages, s.messageCap())
	require.EqualValues(t, maxBodyBytes, s.bodyCap())
	s.Version = MachineVersionIndexed
	require.EqualValues(t, 2_000_000, s.messageCap())
	require.EqualValues(t, uint64(1)<<40, s.bodyCap())
}

func TestVersionZeroStateEncodesWithoutAVersionField(t *testing.T) {
	m, _ := claimBatchFixture(t, 1)
	before := mustSnapshot(t, m)
	require.Zero(t, m.state.Version)
	restored := &Machine{}
	require.NoError(t, restored.Restore(before))
	require.Equal(t, before, mustSnapshot(t, restored))
}
