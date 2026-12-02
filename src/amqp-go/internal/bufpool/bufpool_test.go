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
