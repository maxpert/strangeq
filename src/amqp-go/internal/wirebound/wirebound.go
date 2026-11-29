// Package wirebound holds the bounded array and map codecs behind the IO8 wire types. msgp's
// generated decoders allocate whatever length the wire claims, so every repeated field larger
// than 8 KiB decodes through these helpers instead. Each one refuses a count above max, or above
// what the remaining input could hold, before it allocates anything.
package wirebound

import (
	"slices"

	"github.com/tinylib/msgp/msgp"
)

// ReadSlice decodes an array of at most max elements. An empty array decodes to a nil slice.
func ReadSlice[T any, P interface {
	*T
	msgp.Unmarshaler
}](b []byte, max int) ([]T, []byte, error) {
	n, b, err := readCount(msgp.ReadArrayHeaderBytes, b, max, 1)
	if err != nil || n == 0 {
		return nil, b, err
	}
	s := make([]T, n)
	for i := range s {
		if b, err = P(&s[i]).UnmarshalMsg(b); err != nil {
			return nil, b, msgp.WrapError(err, i)
		}
	}
	return s, b, nil
}

// ReadSliceChecked is ReadSlice for a list whose legal elements are more than a zero value, so
// its legal total is much smaller than an attacker's claim. It allocates only as elements arrive,
// doubling up to the claimed count, and calls check after each one with the element before it
// (nil for the first). An error from check ends the decode, so a list of elements that can't be
// valid costs one chunk, not the whole claim. The result has exactly the decoded count.
func ReadSliceChecked[T any, P interface {
	*T
	msgp.Unmarshaler
}](b []byte, max int, check func(prev, cur *T) error) ([]T, []byte, error) {
	n, b, err := readCount(msgp.ReadArrayHeaderBytes, b, max, 1)
	if err != nil || n == 0 {
		return nil, b, err
	}
	s := make([]T, 0, min(n, firstChunk))
	for i := 0; i < n; i++ {
		if len(s) == cap(s) {
			grown := make([]T, len(s), min(n, 2*cap(s)))
			copy(grown, s)
			s = grown
		}
		s = s[:i+1]
		cur := &s[i]
		if b, err = P(cur).UnmarshalMsg(b); err != nil {
			return nil, b, msgp.WrapError(err, i)
		}
		var prev *T
		if i > 0 {
			prev = &s[i-1]
		}
		if err = check(prev, cur); err != nil {
			return nil, b, msgp.WrapError(err, i)
		}
	}
	return s, b, nil
}

// firstChunk is how many elements ReadSliceChecked allocates before any has decoded.
const firstChunk = 64

// AppendSlice appends s as an array.
func AppendSlice[T any, P interface {
	*T
	msgp.Marshaler
}](b []byte, s []T) ([]byte, error) {
	b = msgp.AppendArrayHeader(b, uint32(len(s)))
	var err error
	for i := range s {
		if b, err = P(&s[i]).MarshalMsg(b); err != nil {
			return b, msgp.WrapError(err, i)
		}
	}
	return b, nil
}

// SliceSize is an upper bound on the encoded size of s.
func SliceSize[T any, P interface {
	*T
	msgp.Sizer
}](s []T) int {
	n := msgp.ArrayHeaderSize
	for i := range s {
		n += P(&s[i]).Msgsize()
	}
	return n
}

// ReadStrings decodes an array of at most max strings. An empty array decodes to a nil slice.
func ReadStrings(b []byte, max int) ([]string, []byte, error) {
	n, b, err := readCount(msgp.ReadArrayHeaderBytes, b, max, 1)
	if err != nil || n == 0 {
		return nil, b, err
	}
	s := make([]string, n)
	for i := range s {
		if s[i], b, err = msgp.ReadStringBytes(b); err != nil {
			return nil, b, msgp.WrapError(err, i)
		}
	}
	return s, b, nil
}

// AppendStrings appends s as an array.
func AppendStrings(b []byte, s []string) []byte {
	b = msgp.AppendArrayHeader(b, uint32(len(s)))
	for _, v := range s {
		b = msgp.AppendString(b, v)
	}
	return b
}

// StringsSize is an upper bound on the encoded size of s.
func StringsSize(s []string) int {
	n := msgp.ArrayHeaderSize
	for _, v := range s {
		n += msgp.StringPrefixSize + len(v)
	}
	return n
}

// ReadStringUint64Map decodes a map of at most max entries. Each entry takes at least two input
// bytes, so a count above len(b)/2 is refused too. An empty map decodes to nil.
func ReadStringUint64Map(b []byte, max int) (map[string]uint64, []byte, error) {
	n, b, err := readCount(msgp.ReadMapHeaderBytes, b, max, 2)
	if err != nil || n == 0 {
		return nil, b, err
	}
	m := make(map[string]uint64, n)
	for i := 0; i < n; i++ {
		var k string
		var v uint64
		if k, b, err = msgp.ReadStringBytes(b); err != nil {
			return nil, b, msgp.WrapError(err, i)
		}
		if v, b, err = msgp.ReadUint64Bytes(b); err != nil {
			return nil, b, msgp.WrapError(err, k)
		}
		m[k] = v
	}
	return m, b, nil
}

// AppendStringUint64Map appends m with its keys in sorted order, so replicas encode equal maps
// to equal bytes.
func AppendStringUint64Map(b []byte, m map[string]uint64) []byte {
	b = msgp.AppendMapHeader(b, uint32(len(m)))
	if len(m) == 0 {
		return b
	}
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	slices.Sort(keys)
	for _, k := range keys {
		b = msgp.AppendString(b, k)
		b = msgp.AppendUint64(b, m[k])
	}
	return b
}

// StringUint64MapSize is an upper bound on the encoded size of m.
func StringUint64MapSize(m map[string]uint64) int {
	n := msgp.MapHeaderSize
	for k := range m {
		n += msgp.StringPrefixSize + len(k) + msgp.Uint64Size
	}
	return n
}

// readCount reads a header and checks its count against max and against the input left, where
// every entry needs at least minEntry bytes. It never allocates for a refused count.
func readCount(read func([]byte) (uint32, []byte, error), b []byte, max, minEntry int) (int, []byte, error) {
	n, rest, err := read(b)
	if err != nil {
		return 0, b, msgp.WrapError(err)
	}
	if max < 0 || uint64(n) > uint64(max) {
		return 0, b, msgp.ErrLimitExceeded
	}
	if uint64(n)*uint64(minEntry) > uint64(len(rest)) {
		return 0, b, msgp.ErrShortBytes
	}
	return int(n), rest, nil
}
