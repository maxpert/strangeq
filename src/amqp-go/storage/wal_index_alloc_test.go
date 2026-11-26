package storage

// The allocation budget of the WAL index's per-message update.
//
// The index's copy list is a slice of the physical copies
// (map[recordKey][]*segmentRecord). The common case is exactly one physical
// copy per (queue, tag), so indexing one record costs one allocation (the
// one-element slice). A Go map per published message
// (map[recordKey]map[recordPos]*segmentRecord) would cost two, a map header
// plus a bucket array (~256 bytes), to hold a single pointer, and throw it away
// when the message is acknowledged.
//
// This test names no map type, so it compiles against both shapes and measures
// the difference directly.

import (
	"runtime"
	"testing"

	"github.com/stretchr/testify/require"
)

// TestWALIndexUpdate_AllocatesNoMapPerMessage is the allocation budget for
// indexing a record: how many heap allocations does it cost?
//
// It is written against the index API only (it names no map type), so it
// compiles against both shapes and measures the difference directly.
//
// A per-message map costs two allocations per record (the map header and its
// bucket array). The slice costs one (the one-element slice). The budget is
// 1.5 allocations per indexed record: the map shape lands at ~2.0 and fails,
// the slice shape lands at ~1.0 and passes.
func TestWALIndexUpdate_AllocatesNoMapPerMessage(t *testing.T) {
	const n = 2000
	qw := &QueueWAL{}
	qw.initIndexShards()
	// The records themselves are allocated up front: this test is about the
	// index's per-record cost, not about the record allocation.
	recs := make([]segmentRecord, n)
	for i := range recs {
		recs[i].pos = recordPos{segmentID: 1, position: int64(i)}
		recs[i].queueName = "alloc-q"
		recs[i].deliveryTag = uint64(i)
	}

	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	for i := 0; i < n; i++ {
		qw.indexRecord(&recs[i])
	}
	runtime.ReadMemStats(&after)

	allocsPerRecord := float64(after.Mallocs-before.Mallocs) / n
	bytesPerRecord := float64(after.TotalAlloc-before.TotalAlloc) / n
	require.Less(t, allocsPerRecord, 1.5,
		"indexing ONE record must not allocate a map: %.2f allocations and %.0f bytes per indexed record "+
			"(the copy list must be a slice, not a per-message map)",
		allocsPerRecord, bytesPerRecord)
}
