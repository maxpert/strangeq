package gcfloor

import (
	"os"
	"runtime"
	"runtime/debug"
	"runtime/metrics"
	"testing"
	"time"
)

// These tests change process-wide GC settings; none runs in parallel.

func gcPercent() int {
	p := debug.SetGCPercent(100)
	debug.SetGCPercent(p)
	return p
}

func heap() (live, goal uint64) {
	s := []metrics.Sample{{Name: "/gc/heap/live:bytes"}, {Name: "/gc/heap/goal:bytes"}}
	metrics.Read(s)
	return s[0].Value.Uint64(), s[1].Value.Uint64()
}

// withoutGOGC runs the test as if the operator had not set GOGC, and restores
// the GC percent the test found.
func withoutGOGC(t *testing.T) {
	t.Helper()
	if v, ok := os.LookupEnv("GOGC"); ok {
		os.Unsetenv("GOGC")
		t.Cleanup(func() { os.Setenv("GOGC", v) })
	}
	prev := gcPercent()
	t.Cleanup(func() { debug.SetGCPercent(prev) })
}

// settle collects until the tuner's finalizer has run after a cycle and the
// goal satisfies ok, or the deadline passes.
func settle(ok func(live, goal uint64) bool) (live, goal uint64) {
	deadline := time.Now().Add(3 * time.Second)
	for {
		runtime.GC()
		time.Sleep(10 * time.Millisecond) // the finalizer goroutine adjusts after the cycle
		runtime.GC()                      // the next cycle's goal uses the adjusted percent
		live, goal = heap()
		if ok(live, goal) || time.Now().After(deadline) {
			return live, goal
		}
	}
}

// cycles runs n collections, giving any armed finalizer the chance to run.
func cycles(n int) {
	for range n {
		runtime.GC()
		time.Sleep(5 * time.Millisecond)
	}
}

func TestPercentFor(t *testing.T) {
	for _, c := range []struct {
		live, floor uint64
		want        int
	}{
		{live: 8 << 20, floor: 64 << 20, want: 800},
		{live: 9 << 20, floor: 64 << 20, want: 712}, // rounds up: the goal is never under live + floor
		{live: 3 << 20, floor: 64 << 20, want: maxPercent},
		{live: 300 << 10, floor: 64 << 20, want: maxPercent},
		{live: 64 << 20, floor: 64 << 20, want: 100},
		{live: 128 << 20, floor: 64 << 20, want: 100},
		{live: 0, floor: 64 << 20, want: 100},
	} {
		if got := percentFor(c.live, c.floor); got != c.want {
			t.Errorf("percentFor(%d, %d) = %d, want %d", c.live, c.floor, got, c.want)
		}
	}
}

// A small live heap gets a goal of at least live + floor, so the broker does
// not collect every few MB of allocation.
func TestSmallLiveHeapGetsTheFloorAsHeadroom(t *testing.T) {
	withoutGOGC(t)
	const floor = 48 << 20
	hold := make([]byte, 8<<20) // floor/live under maxPercent/100, so the floor binds
	defer runtime.KeepAlive(hold)
	stop := Start(floor)
	defer stop()
	live, goal := settle(func(live, goal uint64) bool { return goal >= live+floor*7/8 })
	if live >= floor/2 {
		t.Skipf("test binary's live heap %d is too large to observe the floor", live)
	}
	if goal < live+floor*7/8 {
		t.Fatalf("heap goal %d with live %d: want at least live + 7/8 x floor (%d)", goal, live, live+floor*7/8)
	}
}

// A live heap above the floor keeps the runtime default: the floor adds
// headroom, it never shrinks it.
func TestLargeLiveHeapKeepsTheDefaultPercent(t *testing.T) {
	withoutGOGC(t)
	const floor = 8 << 20
	hold := make([]byte, 48<<20)
	stop := Start(floor)
	defer stop()
	settle(func(live, goal uint64) bool { return gcPercent() == basePercent })
	if p := gcPercent(); p != basePercent {
		t.Fatalf("GC percent %d with a live heap above the floor, want %d", p, basePercent)
	}
	runtime.KeepAlive(hold)
}

// A tiny live heap (the broker at startup) gets at most maxPercent: the percent
// applies to the live heap of the next cycle, and an uncapped one multiplies
// the growth between two collections into a heap of hundreds of MB.
func TestTinyLiveHeapCapsThePercent(t *testing.T) {
	withoutGOGC(t)
	runtime.GC()
	if live, _ := heap(); live > 4<<20 {
		t.Skipf("test binary's live heap %d is not tiny", live)
	}
	stop := Start(64 << 20)
	defer stop()
	cycles(5)
	if p := gcPercent(); p > maxPercent {
		t.Fatalf("GC percent %d on a tiny live heap, want at most %d", p, maxPercent)
	}
}

// An operator's GOGC wins: the tuner does not arm.
func TestOperatorGOGCDisablesTheTuner(t *testing.T) {
	prev := gcPercent()
	t.Cleanup(func() { debug.SetGCPercent(prev) })
	t.Setenv("GOGC", "50")
	debug.SetGCPercent(50)
	stop := Start(64 << 20)
	defer stop()
	cycles(5)
	if p := gcPercent(); p != 50 {
		t.Fatalf("GC percent %d after Start with GOGC=50 set, want 50", p)
	}
}

// Stop disarms the tuner and restores the percent it found.
func TestStopRestoresThePreviousPercent(t *testing.T) {
	withoutGOGC(t)
	debug.SetGCPercent(150)
	stop := Start(64 << 20)
	stop()
	cycles(5)
	if p := gcPercent(); p != 150 {
		t.Fatalf("GC percent %d after stop, want the previous 150", p)
	}
}
