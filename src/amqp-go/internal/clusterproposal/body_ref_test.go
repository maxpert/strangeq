package clusterproposal

import (
	"encoding/binary"
	"math"
	"slices"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestBodyRefsRoundTrip(t *testing.T) {
	refs := []BodyRef{
		{SpanStart: 4096, SpanEnd: 8192, Offset: 0, Size: 1024, CRC: 0xdeadbeef},
		{SpanStart: 4096, SpanEnd: 8192, Offset: 1024, Size: 3072, CRC: 1},
		{SpanStart: 1 << 40, SpanEnd: 1<<40 + 70000, Offset: 5, Size: 65536, CRC: 2},
		{SpanStart: 10, SpanEnd: 11, Offset: 0, Size: 1, CRC: 3}, // backwards delta
	}
	data := AppendBodyRefs([]byte{0xff}, refs)[1:]
	got, n, err := DecodeBodyRefs(append(data, 0xaa), len(refs))
	require.NoError(t, err)
	require.Equal(t, len(data), n)
	require.Equal(t, refs, got)

	empty, n, err := DecodeBodyRefs(nil, 0)
	require.NoError(t, err)
	require.Zero(t, n)
	require.Empty(t, empty)
}

func TestBodyRefsRejectInvalid(t *testing.T) {
	encode := func(delta, length, offset int64, size uint64) []byte {
		b := binary.AppendVarint(nil, delta)
		b = binary.AppendVarint(b, length)
		b = binary.AppendVarint(b, offset)
		b = binary.AppendUvarint(b, size)
		return binary.LittleEndian.AppendUint32(b, 7)
	}
	cases := map[string][]byte{
		"negative start":  encode(-1, 10, 0, 1),
		"empty span":      encode(0, 0, 0, 1),
		"negative span":   encode(0, -5, 0, 1),
		"zero size":       encode(0, 10, 0, 0),
		"past span end":   encode(0, 10, 5, 6),
		"negative offset": encode(0, 10, -1, 1),
		"offset > u32":    encode(0, 1<<40, 1<<32, 1),
		"size > u32":      encode(0, 1<<40, 0, 1<<32),
		"huge start":      encode(1<<63-1, 10, 0, 1),
		"huge offset":     encode(0, 1<<40, 1<<40, 1),
	}
	for name, data := range cases {
		_, _, err := DecodeBodyRefs(data, 1)
		require.ErrorIs(t, err, ErrInvalidBodyRefs, name)
	}
	valid := AppendBodyRefs(nil, []BodyRef{{SpanStart: 0, SpanEnd: 10, Offset: 0, Size: 10}})
	for i := range len(valid) {
		_, _, err := DecodeBodyRefs(valid[:i], 1)
		require.ErrorIs(t, err, ErrInvalidBodyRefs, "truncated at %d", i)
	}
	_, _, err := DecodeBodyRefs(valid, MaxBodyRefs+1)
	require.ErrorIs(t, err, ErrInvalidBodyRefs)
	_, _, err = DecodeBodyRefs(valid, -1)
	require.ErrorIs(t, err, ErrInvalidBodyRefs)
}

func TestBodyRefsCompactForSharedSpan(t *testing.T) {
	const start, size = int64(3 << 30), uint32(1024)
	refs := make([]BodyRef, 64)
	for i := range refs {
		refs[i] = BodyRef{SpanStart: start, SpanEnd: start + 64*int64(size), Offset: uint32(i) * size, Size: size, CRC: uint32(i)}
	}
	data := AppendBodyRefs(nil, refs)
	require.LessOrEqual(t, len(data), 12*len(refs))
}

func TestBodyRefsRoundTripEdges(t *testing.T) {
	refs := []BodyRef{
		{SpanStart: 4096, SpanEnd: 8192, Offset: 0, Size: 1024, CRC: 0xdeadbeef},
		{SpanStart: 4096, SpanEnd: 8192, Offset: 1024, Size: 3072, CRC: 1},
		{SpanStart: 4096, SpanEnd: 8192, Offset: 100, Size: 10, CRC: 2},
		{SpanStart: 4096, SpanEnd: 8192, Offset: 4000, Size: 96, CRC: 3},
		{SpanStart: 4096, SpanEnd: 9000, Offset: 7, Size: 1, CRC: 4},
		{SpanStart: 1 << 40, SpanEnd: 1<<40 + 70000, Offset: 5, Size: 65536, CRC: 5},
		{SpanStart: 10, SpanEnd: 11, Offset: 0, Size: 1, CRC: 6},
		{SpanStart: 0, SpanEnd: 1 << 33, Offset: math.MaxUint32, Size: math.MaxUint32, CRC: 7},
		{SpanStart: 0, SpanEnd: 1 << 33, Offset: 0, Size: 1, CRC: 8},
		{SpanStart: math.MaxInt64 - 1, SpanEnd: math.MaxInt64, Offset: 0, Size: 1, CRC: 9},
		{SpanStart: 0, SpanEnd: math.MaxInt64, Offset: 0, Size: 1, CRC: 10},
	}
	data := AppendBodyRefs(nil, refs)
	got, n, err := DecodeBodyRefs(append(data, 0xaa), len(refs))
	require.NoError(t, err)
	require.Equal(t, len(data), n)
	require.Equal(t, refs, got)
	got, n, err = DecodeBodyRefs(data, 3)
	require.NoError(t, err)
	require.Equal(t, refs[:3], got)
	require.Equal(t, len(AppendBodyRefs(nil, refs[:3])), n)
}

func TestBodyRefsRejectInvalidAfterPrevious(t *testing.T) {
	encode := func(delta, length, offset int64, size uint64) []byte {
		b := binary.AppendVarint(nil, delta)
		b = binary.AppendVarint(b, length)
		b = binary.AppendVarint(b, offset)
		b = binary.AppendUvarint(b, size)
		return binary.LittleEndian.AppendUint32(b, 7)
	}
	_, _, err := DecodeBodyRefs(encode(1<<62, 1<<62, 0, 1), 1)
	require.ErrorIs(t, err, ErrInvalidBodyRefs, "span end overflows int64")
	first := AppendBodyRefs(nil, []BodyRef{{SpanStart: 100, SpanEnd: 200, Offset: 10, Size: 10}})
	cases := map[string][]byte{
		"start goes negative":  slices.Concat(first, encode(-101, 0, 0, 1)),
		"length goes to zero":  slices.Concat(first, encode(0, -100, 0, 1)),
		"offset before span":   slices.Concat(first, encode(0, 0, -21, 1)),
		"past end after delta": slices.Concat(first, encode(0, 0, 80, 1)),
		"end overflows":        slices.Concat(first, encode(math.MaxInt64-100, 0, 0, 1)),
	}
	for name, data := range cases {
		_, _, err := DecodeBodyRefs(data, 2)
		require.ErrorIs(t, err, ErrInvalidBodyRefs, name)
	}
}

func FuzzDecodeBodyRefs(f *testing.F) {
	single := []BodyRef{{SpanStart: 4096, SpanEnd: 8192, Offset: 0, Size: 1024, CRC: 0xdeadbeef}}
	multi := []BodyRef{
		{SpanStart: 4096, SpanEnd: 8192, Offset: 0, Size: 1024, CRC: 0xdeadbeef},
		{SpanStart: 4096, SpanEnd: 8192, Offset: 1024, Size: 3072, CRC: 1},
		{SpanStart: 1 << 40, SpanEnd: 1<<40 + 70000, Offset: 5, Size: 65536, CRC: 2},
		{SpanStart: 10, SpanEnd: 11, Offset: 0, Size: 1, CRC: 3},
	}
	singleBytes := AppendBodyRefs(nil, single)
	multiBytes := AppendBodyRefs(nil, multi)

	f.Add([]byte(nil), 0)
	f.Add([]byte(nil), 1)
	f.Add([]byte(nil), -1)
	f.Add([]byte(nil), MaxBodyRefs)
	f.Add([]byte(nil), MaxBodyRefs+1)
	f.Add(singleBytes, 1)
	f.Add(singleBytes, 2)
	f.Add(multiBytes, len(multi))
	f.Add(append(slices.Clone(multiBytes), 0xaa), len(multi))
	f.Add(singleBytes[:len(singleBytes)-1], 1)

	f.Fuzz(func(t *testing.T, data []byte, count int) {
		refs, n, err := DecodeBodyRefs(data, count)
		if err != nil {
			return
		}
		require.Len(t, refs, count)
		require.GreaterOrEqual(t, n, 0)
		require.LessOrEqual(t, n, len(data))
		for _, r := range refs {
			require.GreaterOrEqual(t, r.SpanStart, int64(0))
			require.Greater(t, r.SpanEnd, r.SpanStart)
			require.NotZero(t, r.Size)
			require.LessOrEqual(t, int64(r.Offset)+int64(r.Size), r.SpanEnd-r.SpanStart)
		}

		reencoded := AppendBodyRefs(nil, refs)
		got, n2, err2 := DecodeBodyRefs(reencoded, count)
		require.NoError(t, err2)
		require.Equal(t, len(reencoded), n2)
		require.Equal(t, refs, got)
	})
}
