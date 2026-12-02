package clustermqtt

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func setEphemeral(t *testing.T, m *Machine, node uint64, active bool) Reply {
	t.Helper()
	return mustApply(t, m, Command{Op: OpSetEphemeral, SetEphemeral: &SetEphemeralCmd{NodeID: node, Active: active}})
}

// The ephemeral flag is set and cleared per node, a repeat changes nothing,
// and a snapshot carries it to a restored replica byte for byte.
func TestEphemeralFlagTransitionsAndSnapshot(t *testing.T) {
	m := NewMachine(nil)
	epoch := setEphemeral(t, m, 3, true).Epoch
	require.Equal(t, epoch, setEphemeral(t, m, 3, true).Epoch, "setting a set flag changes nothing")
	setEphemeral(t, m, 1, true)
	require.Equal(t, []uint64{1, 3}, m.EphemeralNodes(nil))
	setEphemeral(t, m, 3, false)
	require.Equal(t, []uint64{1}, m.EphemeralNodes(nil))
	cleared := setEphemeral(t, m, 2, false)
	require.Empty(t, cleared.Error)

	snapshot, err := m.Snapshot()
	require.NoError(t, err)
	replica := NewMachine(nil)
	require.NoError(t, replica.Restore(snapshot))
	require.Equal(t, []uint64{1}, replica.EphemeralNodes(nil))
	again, err := replica.Snapshot()
	require.NoError(t, err)
	require.Equal(t, snapshot, again)

	_, err = EncodeCommand(Command{Op: OpSetEphemeral, SetEphemeral: &SetEphemeralCmd{}})
	require.ErrorIs(t, err, ErrInvalidCommand, "node 0 is not a node")
}

// A version 1 snapshot, written before the flag existed, restores with no
// node flagged; a version 1 snapshot carrying flags is not one.
func TestSnapshotVersionOneRestoresWithoutEphemeralFlags(t *testing.T) {
	v1, err := encodeSnapshot(&snapshotWire{Version: snapshotVersionV1, Epoch: 4})
	require.NoError(t, err)
	m := NewMachine(nil)
	setEphemeral(t, m, 9, true)
	require.NoError(t, m.Restore(v1))
	require.Empty(t, m.EphemeralNodes(nil))

	bad, err := encodeSnapshot(&snapshotWire{Version: snapshotVersionV1, Epoch: 4, Ephemeral: nodeIDList{2}})
	require.NoError(t, err)
	require.ErrorIs(t, m.Restore(bad), ErrUnsupportedSnapshotVersion)
}
