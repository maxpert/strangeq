package storage

// WAL bookkeeping instrumentation.
//
// The WAL index maps can hold several times the standing publish/deliver
// backlog, and the instrumentation lets that split be measured rather than
// guessed. These tests pin that the counters report the real maps under the
// real locks (not a shadow copy), which is what makes the measurement
// trustworthy.

import (
	"testing"

	"github.com/maxpert/amqp-go/protocol"
	"github.com/stretchr/testify/require"
)

// TestWALBookkeepingStats_ReportsInventoryAndIndex proves the counters report
// the live maps: with N unacknowledged records the active inventory holds N
// records and the index holds N physical copies.
func TestWALBookkeepingStats_ReportsInventoryAndIndex(t *testing.T) {
	cfg := walIndexBoundConfig()
	cfg.SyncDisabled = true
	wm, err := NewWALManagerWithConfig(t.TempDir(), cfg)
	require.NoError(t, err)
	t.Cleanup(func() { _ = wm.Close() })

	const n = 100
	for i := uint64(1); i <= n; i++ {
		require.NoError(t, wm.Write("bk-q", &protocol.Message{
			RoutingKey:   "bk-q",
			Body:         []byte("x"),
			DeliveryMode: 2,
			DeliveryTag:  i,
		}, i))
	}

	inventoryRecords, indexCopies, drained := wm.WALBookkeepingStats()
	require.Equal(t, n, inventoryRecords,
		"the active inventory must report every unacknowledged record")
	require.Equal(t, n, indexCopies,
		"the index must report every unacknowledged physical copy")
	require.Zero(t, drained, "no settle-drain has run before the cut")

	// The unexported accessor and the exported one agree: the telemetry path
	// and the test path read the same maps.
	current, _ := wm.sharedWAL.inventorySizesForTest()
	require.Equal(t, inventoryRecords, current)
}
