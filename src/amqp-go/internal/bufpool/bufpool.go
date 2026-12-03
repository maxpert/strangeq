// Package bufpool keeps retired large buffers for reuse. A Pool hands out
// storage in whole granules and keeps at most its byte cap of retired storage,
// so an idle process holds a bounded amount. Storage comes back only through
// Put, from a caller that has proven the last read of it.
package bufpool

import "sync"

type Pool struct {
	min, granule, classes, capBytes int

	mu    sync.Mutex
	bytes int
	seq   uint64
	free  [][]retired // per class, oldest first
}

// retired is storage on a free list and the order it was retired in.
type retired struct {
	backing []byte
	seq     uint64
}

// New returns a pool for buffers of min to classes*granule bytes, rounded up
// to a whole granule, keeping at most capBytes of retired storage. The cap
// holds at least one buffer of the largest class.
func New(min, granule, classes, capBytes int) *Pool {
	if classes*granule > capBytes {
		panic("bufpool: the byte cap is smaller than the largest class")
	}
	return &Pool{min: min, granule: granule, classes: classes, capBytes: capBytes, free: make([][]retired, classes)}
}

func (p *Pool) class(n int) (int, bool) {
	if n < p.min || n > p.classes*p.granule {
		return 0, false
	}
	return (n+p.granule-1)/p.granule - 1, true
}

// Get returns zero-length storage with room for n bytes, or nil when n is
// outside the pooled range. Reused storage is not zeroed: the caller writes
// every byte it reads.
func (p *Pool) Get(n int) []byte {
	class, ok := p.class(n)
	if !ok {
		return nil
	}
	p.mu.Lock()
	free := p.free[class]
	if last := len(free) - 1; last >= 0 {
		backing := free[last].backing
		free[last] = retired{}
		p.free[class] = free[:last]
		p.bytes -= cap(backing)
		p.mu.Unlock()
		return backing[:0]
	}
	p.mu.Unlock()
	return make([]byte, 0, (class+1)*p.granule)
}

// Put retires storage whose last reader has finished. Storage that is not
// the exact shape of a class is left to the garbage collector. When the byte
// cap is reached, the oldest retired storage is dropped to make room: storage
// of a size nobody asks for again would otherwise hold the cap for good and
// turn every retirement of the size in demand away. Storage of one class is
// interchangeable, so when the oldest is of the same class the new one is
// dropped instead.
func (p *Pool) Put(backing []byte) {
	class, ok := p.class(cap(backing))
	if !ok || cap(backing) != (class+1)*p.granule {
		return
	}
	backing = backing[:cap(backing)]
	poison(backing)
	p.mu.Lock()
	defer p.mu.Unlock() // a recovered panic must not wedge the pool
	if onFreeList(p.free[class], backing) {
		panic("bufpool: storage Put twice")
	}
	for p.bytes+cap(backing) > p.capBytes {
		if p.oldestClass() == class {
			return
		}
		p.dropOldest()
	}
	p.free[class] = append(p.free[class], retired{backing: backing, seq: p.seq})
	p.seq++
	p.bytes += cap(backing)
}

// oldestClass is the class holding the oldest retired storage. The pool is
// not empty.
func (p *Pool) oldestClass() int {
	oldest := -1
	for class, free := range p.free {
		if len(free) > 0 && (oldest < 0 || free[0].seq < p.free[oldest][0].seq) {
			oldest = class
		}
	}
	return oldest
}

// dropOldest leaves the oldest retired storage to the garbage collector.
func (p *Pool) dropOldest() {
	class := p.oldestClass()
	free := p.free[class]
	p.bytes -= cap(free[0].backing)
	copy(free, free[1:])
	free[len(free)-1] = retired{}
	p.free[class] = free[:len(free)-1]
}
