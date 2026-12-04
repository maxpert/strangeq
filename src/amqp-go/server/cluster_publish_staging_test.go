package server

import (
	"bytes"
	"runtime"
	"testing"

	"github.com/maxpert/amqp-go/protocol"
	"github.com/stretchr/testify/require"
)

func TestClusterPublishStagingDoesNotCopyLargeBody(t *testing.T) {
	burst := &clusterPublishBurst{}
	message := &protocol.Message{
		Exchange: "durable-direct", RoutingKey: "staging-key", ContentType: "application/octet-stream",
		Body: bytes.Repeat([]byte{0x00, 0xff}, 32<<10), DeliveryMode: 2,
	}
	_, err := burst.prepare(1, message)
	require.NoError(t, err)

	// Bytes allocated per prepare, counted like testing.AllocsPerRun counts
	// allocations: a fixed number of runs, no clock.
	defer runtime.GOMAXPROCS(runtime.GOMAXPROCS(1))
	const runs = 100
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	for range runs {
		if _, err := burst.prepare(1, message); err != nil {
			t.Fatal(err)
		}
	}
	runtime.ReadMemStats(&after)
	require.Less(t, (after.TotalAlloc-before.TotalAlloc)/runs, uint64(len(message.Body)/4),
		"staging should allocate envelope metadata without allocating a full payload buffer")
}
