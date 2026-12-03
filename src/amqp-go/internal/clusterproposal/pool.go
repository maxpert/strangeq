package clusterproposal

import "github.com/maxpert/amqp-go/internal/bufpool"

// Owned commands reuse their backing once the submission that held them has
// proven its last read (Submission.Finish). Each free list is bounded by bytes,
// so an idle node keeps at most poolCapBytes+smallPoolCapBytes of retired
// command storage.
const (
	// MinPooledBytes is the smallest command that takes a large class.
	// Smaller ones take the small classes.
	MinPooledBytes = 32 << 10
	poolGranule    = 64 << 10
	// poolClasses covers a full publish batch (1 MiB of records) plus its
	// metadata and key prefix. Larger single publishes are allocated fresh.
	poolClasses  = 17
	poolCapBytes = 8 << 20

	// The small classes cover a publish of a body up to just under 32 KiB:
	// one per message at 1 KiB, which is most of what a publish allocates.
	// A command smaller than smallPooledBytes has no payload worth a class.
	smallPooledBytes  = 256
	smallPoolGranule  = 512
	smallPoolClasses  = MinPooledBytes/smallPoolGranule - 1
	smallPoolCapBytes = 1 << 20
)

var (
	pool      = bufpool.New(MinPooledBytes, poolGranule, poolClasses, poolCapBytes)
	smallPool = bufpool.New(smallPooledBytes, smallPoolGranule, smallPoolClasses, smallPoolCapBytes)
)

// Storage returns backing for an n-byte owned command (key prefix included),
// to be adopted with AdoptPooled once exactly n bytes are written. It returns
// nil when n is outside the pooled range: the caller allocates exactly n
// bytes and uses Adopt.
func Storage(n int) []byte {
	if n < MinPooledBytes {
		return smallPool.Get(n)
	}
	return pool.Get(n)
}

// release returns backing whose last reader has finished.
func release(backing []byte) {
	if cap(backing) < MinPooledBytes {
		smallPool.Put(backing)
		return
	}
	pool.Put(backing)
}
