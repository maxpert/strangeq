package bufpool

import (
	"bytes"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

const (
	testMin     = 32 << 10
	testGranule = 8 << 10
	testClasses = 16
)

func TestGetClassesAndRange(t *testing.T) {
	p := New(testMin, testGranule, testClasses, 1<<20)
	require.Nil(t, p.Get(testMin-1), "below the pooled range is allocated exactly")
	require.Nil(t, p.Get(testClasses*testGranule+1), "above the pooled range is allocated exactly")
	for _, n := range []int{testMin, testMin + 1, testClasses*testGranule - 1, testClasses * testGranule} {
		backing := p.Get(n)
		require.Zero(t, len(backing))
		require.GreaterOrEqual(t, cap(backing), n)
		require.Zero(t, cap(backing)%testGranule, "capacity is a whole number of granules")
		require.Less(t, cap(backing)-n, testGranule, "no more than one granule of slack")
	}
}

func TestPutRecyclesOnlyExactClassShapes(t *testing.T) {
	p := New(testMin, testGranule, testClasses, 1<<20)
	const n = 40 << 10
	backing := p.Get(n)
	p.Put(backing[:7])
	recycled := p.Get(n)
	require.Same(t, &backing[:1][0], &recycled[:1][0], "a retired buffer is handed out again, at any length")
	if Poisoned {
		require.Equal(t, bytes.Repeat([]byte{0xA5}, cap(recycled)), recycled[:cap(recycled)], "retired storage is poisoned")
	}
	odd := make([]byte, n+100) // not a whole number of granules
	p.Put(odd)
	require.NotSame(t, &odd[0], &p.Get(n + 100)[:1][0], "a buffer that is not a class shape is left to the GC")
}

func TestPutStopsAtTheByteCap(t *testing.T) {
	const capBytes = 1 << 20
	p := New(testMin, testGranule, testClasses, capBytes)
	const n = testClasses * testGranule
	held := make([][]byte, 0, capBytes/n+2)
	for range cap(held) {
		held = append(held, p.Get(n))
	}
	for _, backing := range held {
		p.Put(backing)
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	require.LessOrEqual(t, p.bytes, capBytes)
	require.Equal(t, capBytes/n, len(p.free[testClasses-1]), "the free list fills to the byte cap and no further")
}

// Storage retired once in a size nobody asks for again must not crowd out the
// size in demand. Four publishers cut batches of many sizes, and the command
// pool's 8 MiB filled with one buffer per stray class; every Put of the batch
// size in demand then hit the cap and was dropped, so its Get allocated 1 MiB
// fresh on nearly every batch (rca-large L2, amqp64-1). A full pool makes room
// for new retirements by dropping its oldest retired storage.
func TestPutDisplacesTheOldestRetiredStorageAtTheCap(t *testing.T) {
	const capBytes = 1 << 20
	p := New(testMin, testGranule, testClasses, capBytes)
	// Fill the cap with one buffer of each of several stray classes.
	stray := make([][]byte, 0, testClasses)
	for n, filled := testMin, 0; filled+testClasses*testGranule <= capBytes; n += testGranule {
		backing := p.Get(n)
		stray = append(stray, backing)
		filled += cap(backing)
	}
	for _, backing := range stray {
		p.Put(backing)
	}
	const demand = testClasses * testGranule
	for round := range 3 * len(stray) {
		backing := p.Get(demand)
		p.Put(backing)
		recycled := p.Get(demand)
		require.Same(t, &backing[:1][0], &recycled[:1][0],
			"round %d: the size in demand is retired and handed out again even when stray sizes filled the cap", round)
		p.Put(recycled)
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	require.LessOrEqual(t, p.bytes, capBytes, "displacement keeps the retired bytes under the cap")
}

// Displacement drops the oldest retired storage first, so storage retired
// recently, which is storage still in demand, stays. When the oldest is of
// the new storage's own class the two are interchangeable, and the pool keeps
// what it holds.
func TestDisplacementDropsTheOldestRetirementFirst(t *testing.T) {
	const capBytes = 3 * testMin
	p := New(testMin, testGranule, capBytes/testGranule, capBytes)
	a, b, c := p.Get(testMin+testGranule), p.Get(testMin), p.Get(testMin)
	p.Put(a)
	p.Put(b) // a (oldest), b: 72 KiB of 96
	p.Put(c) // over the cap: a goes
	require.Same(t, &c[:1][0], &p.Get(testMin)[:1][0], "the newest retirement is kept and served first")
	require.Same(t, &b[:1][0], &p.Get(testMin)[:1][0], "the younger retirement stays")
	require.NotSame(t, &a[:1][0], &p.Get(testMin + testGranule)[:1][0], "the oldest retirement was dropped")

	d, e, f, g := p.Get(testMin), p.Get(testMin), p.Get(testMin), p.Get(testMin)
	p.Put(d)
	p.Put(e)
	p.Put(f) // exactly the cap
	p.Put(g) // over it, and the oldest is of g's class: g goes
	for _, want := range [][]byte{f, e, d} {
		require.Same(t, &want[:1][0], &p.Get(testMin)[:1][0], "storage already retired in the class stays")
	}
	require.NotSame(t, &g[:1][0], &p.Get(testMin)[:1][0], "the new storage of the oldest's class was dropped")
}

// Displacement needs room for one buffer of every class, or a Put of the
// largest would drop every retired buffer and still not fit.
func TestNewRefusesACapBelowTheLargestClass(t *testing.T) {
	require.PanicsWithValue(t, "bufpool: the byte cap is smaller than the largest class",
		func() { New(testMin, testGranule, testClasses, testClasses*testGranule-1) })
	require.NotPanics(t, func() { New(testMin, testGranule, testClasses, testClasses*testGranule) })
}

// A second Put of storage that is still retired would hand one buffer to two
// owners; poison builds turn it into a panic instead of a content collision.
func TestDoublePutPanicsInPoisonBuilds(t *testing.T) {
	if !Poisoned {
		t.Skip("the double-Put guard is built only with race or poolpoison")
	}
	p := New(testMin, testGranule, testClasses, 1<<20)
	backing := p.Get(40 << 10)
	p.Put(backing)
	require.PanicsWithValue(t, "bufpool: storage Put twice", func() { p.Put(backing) })
	served := make(chan []byte)
	go func() { served <- p.Get(40 << 10) }()
	select {
	case again := <-served:
		require.Same(t, &backing[:1][0], &again[:1][0], "the first Put still retired the storage")
	case <-time.After(5 * time.Second):
		t.Fatal("a recovered double-Put panic left the pool locked")
	}
}
