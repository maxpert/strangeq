package clusterqueue

import (
	"bytes"
	"fmt"
	"testing"
	"unsafe"

	"github.com/stretchr/testify/require"
	"github.com/tinylib/msgp/msgp"
)

// headerBytes is a snapshot header whose only field after the format is key, holding value.
func headerBytes(key string, value []byte) []byte {
	b := msgp.AppendMapHeader(nil, 2)
	b = msgp.AppendString(b, "f")
	b = msgp.AppendUint8(b, machineFormat)
	b = msgp.AppendString(b, key)
	return append(b, value...)
}

func arrayOf(n int, element func(i int) []byte) []byte {
	b := msgp.AppendArrayHeader(nil, uint32(n))
	for i := range n {
		b = append(b, element(i)...)
	}
	return b
}

// idOnly is a map holding one uint under key: the smallest element with an ID.
func idOnly(key string, id int) []byte {
	return msgp.AppendUint64(msgp.AppendString(msgp.AppendMapHeader(nil, 1), key), uint64(id))
}

// queuesWith is count queues named in increasing order, each with the sessions and flights the two
// funcs make.
func queuesWith(count int, sessions, flights []byte) []byte {
	return arrayOf(count, func(i int) []byte {
		b := msgp.AppendMapHeader(nil, 4)
		b = msgp.AppendString(b, "n")
		b = msgp.AppendString(b, fmt.Sprintf("q%04d", i))
		b = msgp.AppendString(b, "i")
		b = msgp.AppendUint64(b, uint64(i+1))
		b = msgp.AppendString(b, "x")
		b = append(b, sessions...)
		b = msgp.AppendString(b, "f")
		return append(b, flights...)
	})
}

func emptyMaps(n int) []byte {
	return append(msgp.AppendArrayHeader(nil, uint32(n)), bytes.Repeat([]byte{0x80}, n)...)
}

func decodeHeader(b []byte) (alloc uint64, err error) {
	var w snapshotHeaderWire
	alloc = io8Alloc(func() { _, err = w.UnmarshalMsg(b) })
	return alloc, err
}

func TestIO8SnapshotHeaderAllocationFollowsInput(t *testing.T) {
	const slack = 64 << 10
	sessionSize, flightSize := int(unsafe.Sizeof(sessionHeader{})), int(unsafe.Sizeof(flightCount{}))

	t.Run("zero sessions in 64 queues", func(t *testing.T) {
		input := headerBytes("q", queuesWith(64, emptyMaps(maxSessions), emptyMaps(0)))
		alloc, err := decodeHeader(input)
		require.Error(t, err)
		require.LessOrEqual(t, alloc, uint64(slack+2*len(input)), "input %d B", len(input))
	})
	t.Run("zero dead letters", func(t *testing.T) {
		input := headerBytes("D", emptyMaps(1<<20))
		alloc, err := decodeHeader(input)
		require.Error(t, err)
		require.LessOrEqual(t, alloc, uint64(slack+2*len(input)), "input %d B", len(input))
	})
	t.Run("zero borrow releases", func(t *testing.T) {
		input := headerBytes("b", emptyMaps(1<<20))
		alloc, err := decodeHeader(input)
		require.Error(t, err)
		require.LessOrEqual(t, alloc, uint64(slack+2*len(input)), "input %d B", len(input))
	})
	t.Run("zero queues", func(t *testing.T) {
		input := headerBytes("q", emptyMaps(maxQueues))
		alloc, err := decodeHeader(input)
		require.Error(t, err)
		require.LessOrEqual(t, alloc, uint64(slack+2*len(input)), "input %d B", len(input))
	})

	// In order, so the element check passes: only the shared total stops these.
	t.Run("ordered sessions past the shared budget", func(t *testing.T) {
		sessions := arrayOf(maxSessions, func(i int) []byte { return idOnly("i", i+1) })
		input := headerBytes("q", queuesWith(64, sessions, emptyMaps(0)))
		alloc, err := decodeHeader(input)
		require.ErrorIs(t, err, msgp.ErrLimitExceeded)
		require.LessOrEqual(t, alloc, uint64(slack+4*maxSessions*sessionSize), "input %d B", len(input))
	})
	t.Run("ordered flights past the shared budget", func(t *testing.T) {
		flights := arrayOf(maxSessions, func(i int) []byte { return idOnly("s", i+1) })
		input := headerBytes("q", queuesWith(64, emptyMaps(0), flights))
		alloc, err := decodeHeader(input)
		require.ErrorIs(t, err, msgp.ErrLimitExceeded)
		require.LessOrEqual(t, alloc, uint64(slack+4*maxSessions*flightSize), "input %d B", len(input))
	})
}

func TestIO8SnapshotHeaderBudgetIsTheStateTotal(t *testing.T) {
	sessions := func(n int) []byte { return arrayOf(n, func(i int) []byte { return idOnly("i", i+1) }) }
	for name, tc := range map[string]struct {
		perQueue []int
		ok       bool
	}{
		"one queue at the limit":      {[]int{maxSessions}, true},
		"two queues sum to the limit": {[]int{maxSessions / 2, maxSessions / 2}, true},
		"two queues one past":         {[]int{maxSessions / 2, maxSessions/2 + 1}, false},
		"one queue one past":          {[]int{maxSessions + 1}, false},
	} {
		t.Run(name, func(t *testing.T) {
			queues := arrayOf(len(tc.perQueue), func(i int) []byte {
				b := msgp.AppendMapHeader(nil, 3)
				b = msgp.AppendString(msgp.AppendString(b, "n"), fmt.Sprintf("q%d", i))
				b = msgp.AppendUint64(msgp.AppendString(b, "i"), uint64(i+1))
				return append(msgp.AppendString(b, "x"), sessions(tc.perQueue[i])...)
			})
			_, err := decodeHeader(headerBytes("q", queues))
			if tc.ok {
				require.NoError(t, err)
			} else {
				require.ErrorIs(t, err, msgp.ErrLimitExceeded)
			}
		})
	}
}

func TestIO8SnapshotHeaderRefusesListsOutOfOrder(t *testing.T) {
	for name, tc := range map[string][]byte{
		"sessions": headerBytes("q", queuesWith(1,
			arrayOf(2, func(i int) []byte { return idOnly("i", 2-i) }), emptyMaps(0))),
		"flights": headerBytes("q", queuesWith(1, emptyMaps(0),
			arrayOf(2, func(i int) []byte { return idOnly("s", 5) }))),
		"dead letters": headerBytes("D", arrayOf(2, func(i int) []byte { return idOnly("i", 3) })),
	} {
		t.Run(name, func(t *testing.T) {
			_, err := decodeHeader(tc)
			require.ErrorIs(t, err, errInvalidRefSnapshot)
		})
	}
}
