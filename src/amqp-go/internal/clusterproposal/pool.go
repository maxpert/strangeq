package clusterproposal

import "github.com/maxpert/amqp-go/internal/bufpool"

// Large owned commands reuse their backing once the submission that held them
// has proven its last read (Submission.Finish). The free list is bounded by
// bytes, so an idle node keeps at most poolCapBytes of retired command storage.
const (
	// MinPooledBytes is the smallest command that takes pooled storage. Smaller
	// commands are cheap to allocate and would waste most of a granule.
	MinPooledBytes = 32 << 10
	poolGranule    = 64 << 10
	// poolClasses covers a full publish batch (1 MiB of records) plus its
	// metadata and key prefix. Larger single publishes are allocated fresh.
	poolClasses  = 17
	poolCapBytes = 8 << 20
)

var pool = bufpool.New(MinPooledBytes, poolGranule, poolClasses, poolCapBytes)

// Storage returns backing for an n-byte owned command (key prefix included),
// to be adopted with AdoptPooled once exactly n bytes are written. It returns
// nil when n is outside the pooled range: the caller allocates exactly n
// bytes and uses Adopt.
func Storage(n int) []byte { return pool.Get(n) }

// release returns backing whose last reader has finished.
func release(backing []byte) { pool.Put(backing) }
