// Package gcfloor keeps the Go GC's heap goal at least a fixed number of bytes
// above the live heap.
//
// With the default GOGC of 100 the next collection is due when the heap
// doubles. The broker's live heap is small (5 to 10 MB on a steady queue)
// while it allocates hundreds of MB/s, so it collected about 40 times a second
// with 6 to 9% of wall time stopped on a 1 KiB publish/consume run. The floor
// makes the goal max(2 x live, live + floor): a small heap gets headroom, a
// large one keeps the default. While the live heap is under floor/8 the
// headroom is 8 x live.
//
// It composes with debug.SetMemoryLimit (the alarm monitor ties it to the
// memory watermark): the runtime collects at the lower of the GOGC goal and
// the limit-derived goal, so the floor never lets the heap past the limit.
package gcfloor

import (
	"os"
	"runtime"
	"runtime/debug"
	"runtime/metrics"
	"sync"
)

// DefaultFloor is the broker's heap headroom. RSS on an idle or short-queue
// broker rises by at most this much over the default, which keeps it well under
// RabbitMQ's (about 250 MiB) on every single-node cell.
const DefaultFloor = 64 << 20

// basePercent is the GOGC the tuner never goes below, the runtime default.
const basePercent = 100

// maxPercent caps GOGC, so the floor binds only once the live heap is at least
// floor/8. A percent applies to the live heap the NEXT cycle finds, so one
// chosen while the live heap is tiny multiplies whatever the heap grows to
// before the next collection: at startup a 0.3 MB live heap asks for 21,872,
// and with that the heap reached 246 MB and RSS 212 MiB on a 20k msg/s run.
const maxPercent = 800

// mu serialises the finalizer's adjust with stop.
var mu sync.Mutex

type tuner struct {
	floor    uint64
	previous int // GC percent before Start, restored by stop
	stopped  bool
	sample   []metrics.Sample
}

// Start arms the tuner process-wide and returns a func that disarms it and
// restores the previous GC percent. It does nothing when the operator set
// GOGC. The GC percent is process state: arm one tuner at a time.
func Start(floor uint64) (stop func()) {
	if _, set := os.LookupEnv("GOGC"); set {
		return func() {}
	}
	mu.Lock()
	defer mu.Unlock()
	t := &tuner{floor: floor, sample: []metrics.Sample{{Name: "/gc/heap/live:bytes"}}}
	t.previous = t.adjust()
	t.arm()
	return func() {
		mu.Lock()
		defer mu.Unlock()
		t.stopped = true
		debug.SetGCPercent(t.previous)
	}
}

// arm hangs a finalizer on a fresh sentinel; it runs after the next cycle
// that finds the sentinel unreachable, adjusts, and re-arms itself.
func (t *tuner) arm() {
	sentinel := new([16]byte)
	runtime.SetFinalizer(sentinel, func(*[16]byte) {
		mu.Lock()
		defer mu.Unlock()
		if t.stopped {
			return
		}
		t.adjust()
		t.arm()
	})
}

// adjust sets GOGC so the goal is live + floor while that exceeds 2 x live,
// and returns the percent it replaced. The caller holds mu.
func (t *tuner) adjust() (previous int) {
	metrics.Read(t.sample)
	return debug.SetGCPercent(percentFor(t.sample[0].Value.Uint64(), t.floor))
}

// percentFor is the GOGC that puts the goal at max(2 x live, live + floor),
// capped at maxPercent.
func percentFor(live, floor uint64) int {
	if live == 0 || floor <= live {
		return basePercent
	}
	return int(min((floor*100+live-1)/live, maxPercent))
}
