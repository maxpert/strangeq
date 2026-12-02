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
	free  [][][]byte
}

// New returns a pool for buffers of min to classes*granule bytes, rounded up
// to a whole granule, keeping at most capBytes of retired storage.
func New(min, granule, classes, capBytes int) *Pool {
	return &Pool{min: min, granule: granule, classes: classes, capBytes: capBytes, free: make([][][]byte, classes)}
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
		backing := free[last]
		free[last] = nil
		p.free[class] = free[:last]
		p.bytes -= cap(backing)
		p.mu.Unlock()
		return backing[:0]
	}
	p.mu.Unlock()
	return make([]byte, 0, (class+1)*p.granule)
}

// Put retires storage whose last reader has finished. Storage that is not
// the exact shape of a class, or that would exceed the byte cap, is left to
// the garbage collector.
func (p *Pool) Put(backing []byte) {
	class, ok := p.class(cap(backing))
	if !ok || cap(backing) != (class+1)*p.granule {
		return
	}
	backing = backing[:cap(backing)]
	poison(backing)
	p.mu.Lock()
	if onFreeList(p.free[class], backing) {
		p.mu.Unlock() // a recovered panic must not wedge the pool
		panic("bufpool: storage Put twice")
	}
	if p.bytes+cap(backing) <= p.capBytes {
		p.free[class] = append(p.free[class], backing)
		p.bytes += cap(backing)
	}
	p.mu.Unlock()
}
