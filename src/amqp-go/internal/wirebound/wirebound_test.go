package wirebound

import (
	"bytes"
	"errors"
	"math"
	"runtime"
	"slices"
	"testing"

	"github.com/tinylib/msgp/msgp"
)

// elem is a hand-written stand-in for a generated wire struct.
type elem struct {
	ID   uint64
	Name string
}

func (e *elem) MarshalMsg(b []byte) ([]byte, error) {
	b = msgp.AppendMapHeader(b, 2)
	b = msgp.AppendString(b, "i")
	b = msgp.AppendUint64(b, e.ID)
	b = msgp.AppendString(b, "n")
	b = msgp.AppendString(b, e.Name)
	return b, nil
}

func (e *elem) UnmarshalMsg(b []byte) ([]byte, error) {
	n, b, err := msgp.ReadMapHeaderBytes(b)
	if err != nil {
		return b, err
	}
	for ; n > 0; n-- {
		var key []byte
		key, b, err = msgp.ReadMapKeyZC(b)
		if err != nil {
			return b, err
		}
		switch string(key) {
		case "i":
			e.ID, b, err = msgp.ReadUint64Bytes(b)
		case "n":
			e.Name, b, err = msgp.ReadStringBytes(b)
		default:
			b, err = msgp.Skip(b)
		}
		if err != nil {
			return b, err
		}
	}
	return b, nil
}

func (e *elem) Msgsize() int {
	return msgp.MapHeaderSize + 2*msgp.StringPrefixSize + 2 + msgp.Uint64Size + msgp.StringPrefixSize + len(e.Name)
}

var (
	_ msgp.Marshaler   = (*elem)(nil)
	_ msgp.Unmarshaler = (*elem)(nil)
	_ msgp.Sizer       = (*elem)(nil)
)

// bomb is an array32 header claiming 2^32-1 entries followed by 10 filler bytes: 15 bytes in all.
func bomb(prefix byte) []byte {
	b := []byte{prefix, 0xff, 0xff, 0xff, 0xff}
	for len(b) < 15 {
		b = append(b, 0xc0)
	}
	return b
}

// minAlloc returns the smallest TotalAlloc delta of f over a few runs, so a stray runtime
// allocation on another goroutine doesn't fail the test.
func minAlloc(f func()) uint64 {
	prev := runtime.GOMAXPROCS(1)
	defer runtime.GOMAXPROCS(prev)
	best := uint64(math.MaxUint64)
	for i := 0; i < 5; i++ {
		runtime.GC()
		var before, after runtime.MemStats
		runtime.ReadMemStats(&before)
		f()
		runtime.ReadMemStats(&after)
		best = min(best, after.TotalAlloc-before.TotalAlloc)
	}
	return best
}

func TestIO8WireboundRefusesOverCountBeforeAlloc(t *testing.T) {
	arr := bomb(0xdd)
	m := bomb(0xdf)
	const cap1KiB = 1024

	cases := []struct {
		name    string
		wantErr error
		run     func() error
	}{
		{"slice over max", msgp.ErrLimitExceeded, func() error { _, _, err := ReadSlice[elem](arr, 4096); return err }},
		{"slice over remaining", msgp.ErrShortBytes, func() error { _, _, err := ReadSlice[elem](arr, math.MaxInt); return err }},
		{"strings over max", msgp.ErrLimitExceeded, func() error { _, _, err := ReadStrings(arr, 4096); return err }},
		{"strings over remaining", msgp.ErrShortBytes, func() error { _, _, err := ReadStrings(arr, math.MaxInt); return err }},
		{"map over max", msgp.ErrLimitExceeded, func() error { _, _, err := ReadStringUint64Map(m, 4096); return err }},
		{"map over remaining", msgp.ErrShortBytes, func() error { _, _, err := ReadStringUint64Map(m, math.MaxInt); return err }},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			if len(arr) != 15 || len(m) != 15 {
				t.Fatalf("bomb inputs are %d and %d bytes, want 15", len(arr), len(m))
			}
			if err := c.run(); !errors.Is(err, c.wantErr) {
				t.Fatalf("err = %v, want %v", err, c.wantErr)
			}
			if got := minAlloc(func() { _ = c.run() }); got >= cap1KiB {
				t.Fatalf("allocated %d bytes refusing a 15-byte input, want < %d", got, cap1KiB)
			}
		})
	}
}

func TestIO8WireboundRoundTrip(t *testing.T) {
	t.Run("slice", func(t *testing.T) {
		in := []elem{{1, "a"}, {math.MaxUint64, ""}, {7, "seven"}}
		b, err := AppendSlice[elem](nil, in)
		if err != nil {
			t.Fatal(err)
		}
		if SliceSize[elem](in) < len(b) {
			t.Fatalf("SliceSize %d is below the encoded %d", SliceSize[elem](in), len(b))
		}
		out, rest, err := ReadSlice[elem](append(b, 0xc3), len(in))
		if err != nil || !slices.Equal(in, out) || !bytes.Equal(rest, []byte{0xc3}) {
			t.Fatalf("out=%v rest=%x err=%v", out, rest, err)
		}
	})
	t.Run("strings", func(t *testing.T) {
		in := []string{"x", "", "héllo"}
		b := AppendStrings(nil, in)
		if StringsSize(in) < len(b) {
			t.Fatalf("StringsSize %d is below the encoded %d", StringsSize(in), len(b))
		}
		out, rest, err := ReadStrings(append(b, 0xc3), len(in))
		if err != nil || !slices.Equal(in, out) || !bytes.Equal(rest, []byte{0xc3}) {
			t.Fatalf("out=%v rest=%x err=%v", out, rest, err)
		}
	})
	t.Run("map", func(t *testing.T) {
		in := map[string]uint64{"b": 2, "a": 1, "": math.MaxUint64}
		b := AppendStringUint64Map(nil, in)
		if StringUint64MapSize(in) < len(b) {
			t.Fatalf("StringUint64MapSize %d is below the encoded %d", StringUint64MapSize(in), len(b))
		}
		out, rest, err := ReadStringUint64Map(append(b, 0xc3), len(in))
		if err != nil || len(rest) != 1 || len(out) != len(in) {
			t.Fatalf("out=%v rest=%x err=%v", out, rest, err)
		}
		for k, v := range in {
			if out[k] != v {
				t.Fatalf("key %q = %d, want %d", k, out[k], v)
			}
		}
	})
	t.Run("empty and nil", func(t *testing.T) {
		b, err := AppendSlice[elem](nil, nil)
		if err != nil || !bytes.Equal(b, []byte{0x90}) {
			t.Fatalf("nil slice encodes to %x, err=%v", b, err)
		}
		if s, rest, err := ReadSlice[elem](b, 0); err != nil || s != nil || len(rest) != 0 {
			t.Fatalf("s=%v rest=%x err=%v", s, rest, err)
		}
		if got := AppendStrings(nil, nil); !bytes.Equal(got, []byte{0x90}) {
			t.Fatalf("nil strings encode to %x", got)
		}
		if s, _, err := ReadStrings([]byte{0x90}, 0); err != nil || s != nil {
			t.Fatalf("s=%v err=%v", s, err)
		}
		if got := AppendStringUint64Map(nil, nil); !bytes.Equal(got, []byte{0x80}) {
			t.Fatalf("nil map encodes to %x", got)
		}
		if m, _, err := ReadStringUint64Map([]byte{0x80}, 0); err != nil || m != nil {
			t.Fatalf("m=%v err=%v", m, err)
		}
		if StringUint64MapSize(nil) != msgp.MapHeaderSize || StringsSize(nil) != msgp.ArrayHeaderSize || SliceSize[elem](nil) != msgp.ArrayHeaderSize {
			t.Fatal("empty sizes must be the bare header size")
		}
	})
	t.Run("count at max is accepted", func(t *testing.T) {
		in := []string{"a", "b", "c"}
		if _, _, err := ReadStrings(AppendStrings(nil, in), 3); err != nil {
			t.Fatalf("n == max: %v", err)
		}
		if _, _, err := ReadStrings(AppendStrings(nil, in), 2); !errors.Is(err, msgp.ErrLimitExceeded) {
			t.Fatalf("n == max+1: err = %v", err)
		}
	})
}

func TestIO8WireboundMapKeysSorted(t *testing.T) {
	in := map[string]uint64{}
	for _, k := range []string{"zeta", "alpha", "mid", "beta", "omega", "a", "b", "c"} {
		in[k] = uint64(len(k))
	}
	first := AppendStringUint64Map(nil, in)
	for i := 0; i < 50; i++ {
		if got := AppendStringUint64Map(nil, in); !bytes.Equal(first, got) {
			t.Fatalf("encoding changed between runs:\n%x\n%x", first, got)
		}
	}
	n, b, err := msgp.ReadMapHeaderBytes(first)
	if err != nil || int(n) != len(in) {
		t.Fatalf("header n=%d err=%v", n, err)
	}
	var keys []string
	for ; n > 0; n-- {
		var k string
		k, b, err = msgp.ReadStringBytes(b)
		if err != nil {
			t.Fatal(err)
		}
		_, b, err = msgp.ReadUint64Bytes(b)
		if err != nil {
			t.Fatal(err)
		}
		keys = append(keys, k)
	}
	if !slices.IsSorted(keys) {
		t.Fatalf("keys on the wire are not sorted: %v", keys)
	}
}

func TestIO8WireboundDecodeErrors(t *testing.T) {
	good, _ := AppendSlice[elem](nil, []elem{{1, "a"}, {2, "b"}})
	for i := 0; i < len(good); i++ {
		if _, _, err := ReadSlice[elem](good[:i], 10); err == nil {
			t.Fatalf("slice truncated to %d bytes decoded without error", i)
		}
	}
	strs := AppendStrings(nil, []string{"ab", "cd"})
	for i := 0; i < len(strs); i++ {
		if _, _, err := ReadStrings(strs[:i], 10); err == nil {
			t.Fatalf("strings truncated to %d bytes decoded without error", i)
		}
	}
	m := AppendStringUint64Map(nil, map[string]uint64{"a": 1, "b": 2})
	for i := 0; i < len(m); i++ {
		if _, _, err := ReadStringUint64Map(m[:i], 10); err == nil {
			t.Fatalf("map truncated to %d bytes decoded without error", i)
		}
	}

	// right header, wrong element or value type
	if _, _, err := ReadStrings([]byte{0x91, 0x01}, 10); err == nil {
		t.Fatal("int element read as a string")
	}
	if _, _, err := ReadStringUint64Map([]byte{0x81, 0xa1, 'a', 0xa1, 'b'}, 10); err == nil {
		t.Fatal("string value read as uint64")
	}
	if _, _, err := ReadStringUint64Map([]byte{0x81, 0x01, 0x01}, 10); err == nil {
		t.Fatal("int key read as a string")
	}
	// array where a map is expected and the reverse
	if _, _, err := ReadStringUint64Map([]byte{0x90}, 10); err == nil {
		t.Fatal("array header read as a map")
	}
	if _, _, err := ReadSlice[elem]([]byte{0x80}, 10); err == nil {
		t.Fatal("map header read as an array")
	}
	if _, _, err := ReadStrings([]byte{0x80}, 10); err == nil {
		t.Fatal("map header read as an array of strings")
	}
}

func TestIO8WireboundCheckedSlice(t *testing.T) {
	errOrder := errors.New("order")
	increasing := func(prev, cur *elem) error {
		if prev != nil && prev.ID >= cur.ID || prev == nil && cur.ID == 0 {
			return errOrder
		}
		return nil
	}
	t.Run("round trip", func(t *testing.T) {
		var in []elem
		for i := range 1000 {
			in = append(in, elem{uint64(i + 1), "x"})
		}
		b, err := AppendSlice[elem](nil, in)
		if err != nil {
			t.Fatal(err)
		}
		out, rest, err := ReadSliceChecked[elem](append(b, 0xc3), len(in), increasing)
		if err != nil || !slices.Equal(in, out) || !bytes.Equal(rest, []byte{0xc3}) || cap(out) != len(in) {
			t.Fatalf("len=%d cap=%d rest=%x err=%v", len(out), cap(out), rest, err)
		}
	})
	t.Run("empty array is nil", func(t *testing.T) {
		out, _, err := ReadSliceChecked[elem]([]byte{0x90}, 4, increasing)
		if err != nil || out != nil {
			t.Fatalf("out=%v err=%v", out, err)
		}
	})
	t.Run("refusals", func(t *testing.T) {
		for name, tc := range map[string]struct {
			in   []elem
			want error
		}{
			"zero first":   {[]elem{{0, ""}, {1, ""}}, errOrder},
			"duplicate":    {[]elem{{1, ""}, {1, ""}}, errOrder},
			"descending":   {[]elem{{2, ""}, {1, ""}}, errOrder},
			"fine":         {[]elem{{1, ""}, {2, ""}}, nil},
			"over the max": {[]elem{{1, ""}, {2, ""}, {3, ""}}, msgp.ErrLimitExceeded},
		} {
			b, _ := AppendSlice[elem](nil, tc.in)
			_, _, err := ReadSliceChecked[elem](b, 2, increasing)
			if tc.want == nil && err != nil || tc.want != nil && !errors.Is(err, tc.want) {
				t.Fatalf("%s: err=%v, want %v", name, err, tc.want)
			}
		}
	})
	t.Run("allocation follows decoded elements", func(t *testing.T) {
		// A million empty maps claim a million elements. The first fails the check.
		bomb := append([]byte{0xdd, 0, 0x0f, 0x42, 0x40}, bytes.Repeat([]byte{0x80}, 1_000_000)...)
		var err error
		got := minAlloc(func() { _, _, err = ReadSliceChecked[elem](bomb, 1_000_000, increasing) })
		if err == nil || got > 64<<10 {
			t.Fatalf("err=%v allocated %d", err, got)
		}
	})
}
