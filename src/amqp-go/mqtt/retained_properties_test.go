package mqtt

import (
	"testing"

	"github.com/maxpert/amqp-go/internal/clustermqtt"
	"github.com/stretchr/testify/require"
)

func TestClusterRetainedReplayPreservesOrderedUserProperties(t *testing.T) {
	machine := clustermqtt.NewMachine(nil)
	store := newTestClusterStore(t, 1, machine, nil)
	const topic = "status/retained-will"
	want := []UserProperty{
		{Key: "state", Value: "offline"},
		{Key: "agent", Value: "gateway"},
		{Key: "state", Value: "retained"},
	}
	properties := append([]UserProperty(nil), want...)
	require.NoError(t, store.SetRetained(t.Context(), RetainedMessage{
		Topic: topic, Payload: []byte("offline"), QoS: 1, TimestampUnixNS: 10,
		Properties: Properties{UserProperties: properties},
	}))
	properties[0].Value = "modified caller slice"
	store.Refresh()
	replay := store.MatchRetained("status/#", 11)
	require.Len(t, replay, 1)
	require.Equal(t, want, replay[0].Properties.UserProperties)

	snapshot, err := machine.Snapshot()
	require.NoError(t, err)
	replica := clustermqtt.NewMachine(nil)
	require.NoError(t, replica.Restore(snapshot))
	replay = newTestClusterStore(t, 2, replica, nil).MatchRetained("status/#", 11)
	require.Len(t, replay, 1)
	require.Equal(t, want, replay[0].Properties.UserProperties)
}

func TestImmediatelyExpiredRetainedPublicationRemovesPriorValue(t *testing.T) {
	s := NewServer(Config{})
	const topic = "status/expiring-will"
	require.True(t, s.applyRetain(topic, []byte("previous"), 1, true, &Properties{}))
	zero := uint32(0)
	require.True(t, s.applyRetain(topic, []byte("offline"), 1, true, &Properties{MessageExpiryInterval: &zero}))
	require.Empty(t, s.Retained().Match(topic, s.cfg.Now().UnixNano()))
}
