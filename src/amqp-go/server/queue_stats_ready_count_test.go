package server

// Seam test: StorageBrokerAdapter.QueueReadyCount (queue_stats.go)
// must keep working against broker, ready depth reflects publishes,
// excludes delivered-but-unacked, and unknown queues report 0 without
// materializing state.

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestQueueReadyCount_AgainstStorageBroker(t *testing.T) {
	srv := newTransactionTestServer(t)
	conn, frameCh := newPipeConnWithFrames(t)
	setupTxChannelAndQueue(t, srv, conn, frameCh, "ready-count-q")

	adapter, ok := srv.Broker.(*StorageBrokerAdapter)
	require.True(t, ok)

	assert.Equal(t, uint32(0), adapter.QueueReadyCount("ready-count-q"), "empty queue")
	assert.Equal(t, uint32(0), adapter.QueueReadyCount("never-declared"),
		"unknown queue reports 0 without materializing queue state")

	publishMessageToQueue(t, srv, "ready-count-q", "m1")
	publishMessageToQueue(t, srv, "ready-count-q", "m2")
	assert.Equal(t, uint32(2), adapter.QueueReadyCount("ready-count-q"))

	// A delivered-but-unacked message leaves READY depth.
	_ = getDeliveryTag(t, srv, conn, frameCh, "ready-count-q")
	assert.Equal(t, uint32(1), adapter.QueueReadyCount("ready-count-q"),
		"delivered-but-unacked is not ready depth")

	// Nil-safety: a zero-value adapter reports 0 instead of panicking.
	var nilAdapter *StorageBrokerAdapter
	assert.Equal(t, uint32(0), nilAdapter.QueueReadyCount("ready-count-q"))
}
