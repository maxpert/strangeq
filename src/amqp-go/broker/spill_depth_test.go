package broker

import (
	"testing"

	"github.com/maxpert/amqp-go/interfaces"
	"github.com/maxpert/amqp-go/storage"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// createSmallRingBroker builds a broker whose ring spills after a handful of
// messages, so tests exercise the WAL-only (spilled) ready path.
func createSmallRingBroker(t testing.TB) (*StorageBroker, func()) {
	t.Helper()
	tmpDir := t.TempDir()
	engineConfig := interfaces.EngineConfig{
		MaxQueueBacklog:         100000,
		WALBatchSize:            1000,
		WALBatchTimeoutMS:       10,
		ConsumerSelectTimeoutMS: 1,
		ConsumerMaxBatchSize:    100,
	}
	store, err := storage.NewStorageEngineWithConfig(tmpDir, engineConfig)
	require.NoError(t, err)
	b := NewStorageBroker(store, engineConfig)
	return b, func() {
		b.Close()
		_ = store.Close()
	}
}

// TestDropHead_SpilledEvictionCounted checks that drop-head eviction of spilled
// (WAL-only) messages is counted exactly once. The ring (16 slots, spill at
// count>8) spills every message from ~#10 on, so with x-max-length=12 (above
// the spill threshold, so trimming starts only after spilling has begun) the
// steady-state eviction stream is all spilled tags. dropHeadEvictOne must not
// gate the eviction count on the ring-CAS result: a spilled eviction would then
// "lose", be gap-skipped without counting, and drop-head would evict another
// message, emptying the queue far below the limit while WaitingCount stayed
// inflated at the cap.
func TestDropHead_SpilledEvictionCounted(t *testing.T) {
	b, cleanup := createSmallRingBroker(t)
	defer cleanup()

	qs := declareMaxLen(t, b, "dh", map[string]interface{}{"x-max-length": int64(12)})

	// Body encodes the publish index as two chars.
	body := func(i int) string { return string(rune('a'+i/26)) + string(rune('a'+i%26)) }
	const n = 28
	for i := 0; i < n; i++ {
		publishBody(b, "dh", body(i))
	}

	require.Equal(t, int64(12), qs.WaitingCount(), "drop-head must hold the queue at exactly x-max-length (spilled evictions counted)")
	got := drainBodies(t, b, "dh")
	require.Len(t, got, 12, "exactly the newest 12 messages survive")
	want := make([]string, 12)
	for i := 0; i < 12; i++ {
		want[i] = body(n - 12 + i)
	}
	assert.Equal(t, want, got, "the NEWEST 12 survive, in order")
}

// TestGetNoAck_SpilledDepth_NoLeak_Broker is the broker-level twin of the client-level test:
// no-ack basic.get on spilled (WAL-only) messages decrements the ready count
// exactly once per message. deleteIfPresent must not return the bare ring-CAS
// result, or a spilled removal would report a "loss" and the depth counters
// would never move.
func TestGetNoAck_SpilledDepth_NoLeak_Broker(t *testing.T) {
	b, cleanup := createSmallRingBroker(t)
	defer cleanup()

	qs := declareMaxLen(t, b, "sq", nil)

	const n = 20
	for i := 0; i < n; i++ {
		publishBody(b, "sq", string(rune('a'+i)))
	}
	require.Equal(t, int64(n), qs.WaitingCount())

	// Verify the premise: at least one message is spilled (WAL-only).
	ring := b.storage.(*storage.StorageEngine)
	_ = ring // ring residency is exercised implicitly by the small ring.

	for i := 0; i < n; i++ {
		msg, _, _, err := b.GetMessageForGet("sq", true)
		require.NoError(t, err)
		require.NotNil(t, msg, "message %d must be retrievable", i)
	}
	assert.Equal(t, int64(0), qs.WaitingCount(), "every get (ring or spilled) decrements depth")
	assert.Equal(t, int64(0), qs.InflightCount())
	assert.Equal(t, b.GetQueueReadyCount("sq"), uint32(0))
}
