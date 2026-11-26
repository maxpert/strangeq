package clusterpayload

import (
	"bytes"
	"encoding/binary"
	"hash/crc32"
	"reflect"
	"testing"
)

const testMaxStored = 1 << 20

// frame builds ex/rk/props-length framing: kind | exLen | rkLen | u32 hdrLen | ex | rk | props(hdrLen).
func frame(kind byte, ex, rk string, propsLen int, fill byte) []byte {
	b := []byte{kind, byte(len(ex)), byte(len(rk)), 0, 0, 0, 0}
	binary.BigEndian.PutUint32(b[3:7], uint32(propsLen))
	b = append(b, ex...)
	b = append(b, rk...)
	return append(b, bytes.Repeat([]byte{fill}, propsLen)...)
}

type fixture struct {
	header []byte // new header, byte 0 = 4
	stored []byte
	ref    BorrowRef
	tail   []byte
}

func newFixture(storedKind byte) fixture {
	tail := bytes.Repeat([]byte("payload-"), 20)
	stored := append(frame(storedKind, "src-ex", "src.rk", 30, 0xAA), tail...)
	skip := len(stored) - len(tail)
	return fixture{
		header: frame(BorrowedEnvelope, "dlx", "dead.rk", 22, 0xBB),
		stored: stored,
		tail:   tail,
		ref: BorrowRef{
			Custodian: 7, DeadLetter: 99,
			Skip: uint32(skip), StoredSize: uint32(len(stored)),
			StoredCRC:  crc32.Checksum(tail, crc32.MakeTable(crc32.Castagnoli)),
			StoredKind: storedKind, Queue: "source.queue",
		},
	}
}

func (f fixture) env(t *testing.T) []byte {
	t.Helper()
	env, err := AppendBorrowedEnvelope(nil, f.header, f.ref, testMaxStored)
	if err != nil {
		t.Fatalf("append: %v", err)
	}
	return env
}

func TestBorrowedRoundTrip(t *testing.T) {
	for _, kind := range []byte{RawEnvelope, PackedEnvelope, SmallPackedEnvelope} {
		f := newFixture(kind)
		prefix := []byte("keep")
		env, err := AppendBorrowedEnvelope(prefix, f.header, f.ref, testMaxStored)
		if err != nil {
			t.Fatal(err)
		}
		if !bytes.HasPrefix(env, prefix) {
			t.Fatal("append must extend dst")
		}
		env = env[len(prefix):]
		if env[0] != BorrowedEnvelope {
			t.Fatalf("byte 0 = %d", env[0])
		}
		header, ref, err := ParseBorrowedEnvelope(env, testMaxStored)
		if err != nil {
			t.Fatal(err)
		}
		if !bytes.Equal(header, f.header) || !reflect.DeepEqual(ref, f.ref) {
			t.Fatalf("round trip mismatch: %v %+v", header, ref)
		}
		out, packed, err := ResolveBorrowed(env, f.stored, testMaxStored)
		if err != nil {
			t.Fatal(err)
		}
		if packed != (kind != RawEnvelope) {
			t.Fatalf("packed = %v for kind %d", packed, kind)
		}
		want := append(bytes.Clone(f.header), f.tail...)
		want[0] = kind
		if !bytes.Equal(out, want) {
			t.Fatal("resolved envelope differs")
		}
		if &out[0] == &env[0] || &out[0] == &f.stored[0] {
			t.Fatal("resolved envelope must be a fresh copy")
		}
	}
}

func TestBorrowedAppendOverwritesHeaderKind(t *testing.T) {
	f := newFixture(RawEnvelope)
	f.header[0] = RawEnvelope
	hdr := bytes.Clone(f.header)
	env := f.env(t)
	if env[0] != BorrowedEnvelope || hdr[0] != RawEnvelope {
		t.Fatal("kind byte must be 4 in output and the caller's header untouched")
	}
}

func TestBorrowedAppendRejects(t *testing.T) {
	good := newFixture(RawEnvelope)
	cases := map[string]func(f *fixture){
		"header too short":      func(f *fixture) { f.header = f.header[:6] },
		"header trailing bytes": func(f *fixture) { f.header = append(f.header, 0) },
		"header truncated":      func(f *fixture) { f.header = f.header[:len(f.header)-1] },
		"hdrLen below 14":       func(f *fixture) { f.header = frame(4, "a", "b", 13, 0) },
		"hdrLen overflow":       func(f *fixture) { binary.BigEndian.PutUint32(f.header[3:7], 0xffffffff) },
		"custodian zero":        func(f *fixture) { f.ref.Custodian = 0 },
		"deadLetter zero":       func(f *fixture) { f.ref.DeadLetter = 0 },
		"skip below 7":          func(f *fixture) { f.ref.Skip = 6 },
		"skip above size":       func(f *fixture) { f.ref.Skip = f.ref.StoredSize + 1 },
		"size above max":        func(f *fixture) { f.ref.StoredSize = testMaxStored + 1 },
		"kind zero":             func(f *fixture) { f.ref.StoredKind = 0 },
		"kind four":             func(f *fixture) { f.ref.StoredKind = 4 },
		"queue empty":           func(f *fixture) { f.ref.Queue = "" },
		"queue 256":             func(f *fixture) { f.ref.Queue = string(bytes.Repeat([]byte("q"), 256)) },
	}
	for name, mutate := range cases {
		t.Run(name, func(t *testing.T) {
			f := good
			f.header = bytes.Clone(good.header)
			mutate(&f)
			if out, err := AppendBorrowedEnvelope([]byte("x"), f.header, f.ref, testMaxStored); err == nil || out != nil {
				t.Fatalf("want reject, got %v %v", out, err)
			}
		})
	}
	t.Run("queue 255 and exact boundaries are valid", func(t *testing.T) {
		f := good
		f.ref.Queue = string(bytes.Repeat([]byte("q"), 255))
		f.ref.Skip = 7
		f.ref.StoredSize = testMaxStored
		f.header = frame(4, "", "", 14, 1)
		env, err := AppendBorrowedEnvelope(nil, f.header, f.ref, testMaxStored)
		if err != nil {
			t.Fatal(err)
		}
		if _, ref, err := ParseBorrowedEnvelope(env, testMaxStored); err != nil || ref != f.ref {
			t.Fatalf("%v %+v", err, ref)
		}
	})
}

func TestBorrowedParseRejects(t *testing.T) {
	f := newFixture(PackedEnvelope)
	good := f.env(t)
	hdrEnd := len(f.header)
	cases := map[string]func(e []byte) []byte{
		"empty":            func(e []byte) []byte { return nil },
		"short":            func(e []byte) []byte { return e[:6] },
		"wrong kind":       func(e []byte) []byte { e[0] = RawEnvelope; return e },
		"header cut":       func(e []byte) []byte { return e[:hdrEnd-1] },
		"hdrLen below 14":  func(e []byte) []byte { binary.BigEndian.PutUint32(e[3:7], 13); return e },
		"hdrLen overflow":  func(e []byte) []byte { binary.BigEndian.PutUint32(e[3:7], 0xffffffff); return e },
		"no trailer":       func(e []byte) []byte { return e[:hdrEnd] },
		"trailer short":    func(e []byte) []byte { return e[:hdrEnd+29] },
		"extra byte":       func(e []byte) []byte { return append(e, 0) },
		"byte before qlen": func(e []byte) []byte { return append(e[:len(e)-1:len(e)-1], 'x', e[len(e)-1]) },
		"missing byte":     func(e []byte) []byte { return e[:len(e)-1] },
		"queueLen zero":    func(e []byte) []byte { e[len(e)-1] = 0; return e },
		"queueLen too big": func(e []byte) []byte { e[len(e)-1]++; return e },
		"custodian zero":   func(e []byte) []byte { clear(e[hdrEnd : hdrEnd+8]); return e },
		"deadLetter zero":  func(e []byte) []byte { clear(e[hdrEnd+8 : hdrEnd+16]); return e },
		"skip below 7":     func(e []byte) []byte { binary.BigEndian.PutUint32(e[hdrEnd+16:], 6); return e },
		"skip above size":  func(e []byte) []byte { binary.BigEndian.PutUint32(e[hdrEnd+16:], f.ref.StoredSize+1); return e },
		"size above max":   func(e []byte) []byte { binary.BigEndian.PutUint32(e[hdrEnd+20:], testMaxStored+1); return e },
		"kind zero":        func(e []byte) []byte { e[hdrEnd+28] = 0; return e },
		"kind four":        func(e []byte) []byte { e[hdrEnd+28] = 4; return e },
	}
	for name, mutate := range cases {
		t.Run(name, func(t *testing.T) {
			e := mutate(bytes.Clone(good))
			if _, _, err := ParseBorrowedEnvelope(e, testMaxStored); err == nil {
				t.Fatal("want reject")
			}
			if _, _, err := ResolveBorrowed(e, f.stored, testMaxStored); err == nil {
				t.Fatal("resolve must reject an invalid envelope")
			}
		})
	}
	if _, _, err := ParseBorrowedEnvelope(good, int(f.ref.StoredSize)-1); err == nil {
		t.Fatal("maxStored below storedSize must reject")
	}
	if _, _, err := ParseBorrowedEnvelope(good, int(f.ref.StoredSize)); err != nil {
		t.Fatal(err)
	}
}

func TestBorrowedResolveRejects(t *testing.T) {
	f := newFixture(PackedEnvelope)
	env := f.env(t)
	skip := int(f.ref.Skip)
	cases := map[string]func(s []byte) []byte{
		"size short":       func(s []byte) []byte { return s[:len(s)-1] },
		"size long":        func(s []byte) []byte { return append(s, 0) },
		"empty":            func(s []byte) []byte { return nil },
		"kind mismatch":    func(s []byte) []byte { s[0] = RawEnvelope; return s },
		"header byte flip": func(s []byte) []byte { s[3] ^= 1; return s }, // hdrLen changes, so skip no longer matches
		"exLen flip":       func(s []byte) []byte { s[1]++; return s },
		"rkLen flip":       func(s []byte) []byte { s[2]++; return s },
		"tail byte flip":   func(s []byte) []byte { s[skip] ^= 1; return s },
		"tail last flip":   func(s []byte) []byte { s[len(s)-1] ^= 1; return s },
	}
	for name, mutate := range cases {
		t.Run(name, func(t *testing.T) {
			out, packed, err := ResolveBorrowed(env, mutate(bytes.Clone(f.stored)), testMaxStored)
			if err == nil || out != nil || packed {
				t.Fatalf("want reject, got %v %v %v", out, packed, err)
			}
		})
	}
	t.Run("trailer byte flip", func(t *testing.T) {
		hdrEnd := len(f.header)
		for _, off := range []int{19, 23, 27, 28} { // last byte of skip, storedSize, storedCRC; storedKind
			e := bytes.Clone(env)
			e[hdrEnd+off] ^= 1
			if _, _, err := ResolveBorrowed(e, f.stored, testMaxStored); err == nil {
				t.Fatalf("trailer offset %d flip accepted", off)
			}
		}
	})
	t.Run("stored header too short", func(t *testing.T) {
		// A stored blob whose declared skip is 7 but whose own header says otherwise.
		g := newFixture(RawEnvelope)
		g.ref.Skip = 7
		short := g.stored[:7]
		g.ref.StoredSize = 7
		g.ref.StoredCRC = crc32.Checksum(nil, crc32.MakeTable(crc32.Castagnoli))
		if _, _, err := ResolveBorrowed(g.env(t), short, testMaxStored); err == nil {
			t.Fatal("skip != stored header length must reject")
		}
	})
}

func FuzzBorrowedEnvelope(f *testing.F) {
	for _, kind := range []byte{1, 2, 3} {
		fx := newFixture(kind)
		env, _ := AppendBorrowedEnvelope(nil, fx.header, fx.ref, testMaxStored)
		f.Add(env, fx.stored, 0)
	}
	f.Add([]byte{}, []byte{}, 0)
	f.Add([]byte{4, 0, 0, 0, 0, 0, 14}, []byte{1, 0, 0, 0, 0, 0, 14}, 0)
	f.Fuzz(func(t *testing.T, env, stored []byte, _ int) {
		header, ref, err := ParseBorrowedEnvelope(env, testMaxStored)
		if err == nil {
			again, err := AppendBorrowedEnvelope(nil, header, ref, testMaxStored)
			if err != nil || !bytes.Equal(again, env) {
				t.Fatalf("append(parse(env)) != env: %v", err)
			}
			out, packed, rerr := ResolveBorrowed(env, stored, testMaxStored)
			if rerr == nil {
				if out[0] != ref.StoredKind || packed != (ref.StoredKind != RawEnvelope) || len(out) != len(header)+len(stored)-int(ref.Skip) {
					t.Fatal("resolve output inconsistent")
				}
			}
		}
		// Arbitrary header/ref pairs: append either rejects or yields a parseable envelope.
		if len(env) > 0 {
			r := BorrowRef{Custodian: 1, DeadLetter: 1, Skip: 7, StoredSize: 7, StoredKind: 1, Queue: "q"}
			if out, err := AppendBorrowedEnvelope(nil, env, r, testMaxStored); err == nil {
				h, r2, err := ParseBorrowedEnvelope(out, testMaxStored)
				if err != nil || r2 != r || !bytes.Equal(h[1:], env[1:]) {
					t.Fatalf("append then parse failed: %v", err)
				}
			}
		}
	})
}
