package protocol

import (
	"testing"

	"github.com/stretchr/testify/require"
)

type testLeaseSlot struct{}

func (*testLeaseSlot) LeaseAbort(uint32)        {}
func (*testLeaseSlot) LeaseTransfer(uint32)     {}
func (*testLeaseSlot) LeaseServerDone(uint32)   {}
func (*testLeaseSlot) LeaseBrokerDone(uint32)   {}
func (*testLeaseSlot) LeaseServerFinish(uint32) {}
func (*testLeaseSlot) LeaseState() int32        { return 1 }

func testToken(id uint32) PublishLeaseToken {
	if id == 0 {
		return PublishLeaseToken{}
	}
	return LeaseTokenOf(&testLeaseSlot{}, id)
}

func isPowerOfTwo(n int) bool {
	return n > 0 && (n&(n-1)) == 0
}

func TestTokenQueueWrapAroundFIFOOrderAndLen(t *testing.T) {
	var q TokenQueue
	require.Equal(t, 0, q.Len())
	require.False(t, q.Pop().Valid())
	require.Empty(t, q.Drain())

	// Push 5, pop 3, then push 5 more to wrap across an 8-slot ring without growing.
	for i := uint32(1); i <= 5; i++ {
		q.Push(testToken(i))
		require.Equal(t, int(i), q.Len())
	}
	for i := uint32(1); i <= 3; i++ {
		got := q.Pop()
		require.Equal(t, i, got.gen)
		require.Equal(t, int(5-i), q.Len())
	}
	for i := uint32(6); i <= 10; i++ {
		q.Push(testToken(i))
	}
	require.Equal(t, 7, q.Len())
	require.True(t, isPowerOfTwo(cap(q.items)))

	// Push 4 more to force growth while the live span wraps past the buffer end.
	for i := uint32(11); i <= 14; i++ {
		q.Push(testToken(i))
	}
	require.Equal(t, 11, q.Len())
	require.True(t, isPowerOfTwo(cap(q.items)))

	for i := uint32(4); i <= 14; i++ {
		got := q.Pop()
		require.Equal(t, i, got.gen)
	}
	require.Equal(t, 0, q.Len())
	require.False(t, q.Pop().Valid())

	// Verify zero tokens (malformed/oversized headers) round-trip in FIFO order.
	q.Push(testToken(0))
	q.Push(testToken(42))
	q.Push(testToken(0))
	require.Equal(t, 3, q.Len())
	require.False(t, q.Pop().Valid())
	require.Equal(t, uint32(42), q.Pop().gen)
	require.False(t, q.Pop().Valid())
	require.Equal(t, 0, q.Len())
}

func TestTokenQueueDrainWrapped(t *testing.T) {
	var q TokenQueue
	for i := uint32(1); i <= 6; i++ {
		q.Push(testToken(i))
	}
	for i := uint32(1); i <= 4; i++ {
		require.Equal(t, i, q.Pop().gen)
	}
	for i := uint32(7); i <= 10; i++ {
		q.Push(testToken(i))
	}
	require.Equal(t, 6, q.Len())

	drained := q.Drain()
	require.Len(t, drained, 6)
	for idx, want := range []uint32{5, 6, 7, 8, 9, 10} {
		require.Equal(t, want, drained[idx].gen)
	}
	require.Equal(t, 0, q.Len())
	require.False(t, q.Pop().Valid())

	slots := q.items[:cap(q.items)]
	for i, slot := range slots {
		require.False(t, slot.Valid(), "drained slot %d must not retain lease pointer", i)
	}

	// Queue remains reusable after Drain.
	q.Push(testToken(99))
	require.Equal(t, 1, q.Len())
	require.Equal(t, uint32(99), q.Pop().gen)
	require.Equal(t, 0, q.Len())
}

func TestTokenQueueSteadyChurnBoundedCapacity(t *testing.T) {
	var q TokenQueue
	for i := uint32(1); i <= 500_000; i++ {
		q.Push(testToken(i))
		require.Equal(t, 1, q.Len())
		got := q.Pop()
		require.Equal(t, i, got.gen)
		require.Equal(t, 0, q.Len())
	}
	require.LessOrEqual(t, cap(q.items), 16)
	require.True(t, isPowerOfTwo(cap(q.items)))
}
