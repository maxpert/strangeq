package mqtt

import (
	"bytes"
	"math/rand"
	"testing"
)

// refUnmask is the RFC 6455 §5.3 definition: octet i of the payload is XORed
// with octet (i MOD 4) of the masking key, i counted from the frame start.
func refUnmask(b []byte, key [4]byte, phase int) {
	for i := range b {
		b[i] ^= key[(phase+i)&3]
	}
}

var unmaskLengths = func() []int {
	ls := make([]int, 0, 132)
	for n := 0; n <= 130; n++ {
		ls = append(ls, n)
	}
	return append(ls, 64<<10+3)
}()

// TestUnmaskBytesMatchesReference cross-checks unmaskBytes against the
// byte-wise definition for every length 0..130 and 64 KiB+3, every incoming
// mask phase 0..3, and slice starts 0..7 bytes off the backing array.
func TestUnmaskBytesMatchesReference(t *testing.T) {
	rng := rand.New(rand.NewSource(6455))
	key := [4]byte{0x9a, 0x3c, 0x51, 0xe7}
	for _, n := range unmaskLengths {
		src := make([]byte, n)
		rng.Read(src)
		for phase := 0; phase < 4; phase++ {
			for off := 0; off < 8; off++ {
				backing := make([]byte, off+n)
				got := backing[off : off+n]
				copy(got, src)
				pos := phase
				unmaskBytes(got, key, &pos)

				want := append([]byte(nil), src...)
				refUnmask(want, key, phase)
				if i := firstDiff(got, want); i >= 0 {
					t.Fatalf("unmask bytes wrong: n=%d phase=%d off=%d first diff at byte %d: got %#02x want %#02x",
						n, phase, off, i, got[i], want[i])
				}
				if wantPos := (phase + n) & 3; pos != wantPos {
					t.Fatalf("unmask phase after call wrong: n=%d phase=%d off=%d: pos=%d want %d",
						n, phase, off, pos, wantPos)
				}
			}
		}
	}
}

// TestUnmaskBytesSplitKeepsPhase unmasks one frame payload in two calls cut at
// every point, the way wsConn.Read does when a frame spans Read calls, and
// requires the result to equal unmasking it in one pass.
func TestUnmaskBytesSplitKeepsPhase(t *testing.T) {
	rng := rand.New(rand.NewSource(76))
	key := [4]byte{0x01, 0x23, 0x45, 0x67}
	for _, n := range []int{0, 1, 7, 8, 9, 15, 16, 17, 31, 33, 64, 67, 130} {
		src := make([]byte, n)
		rng.Read(src)
		want := append([]byte(nil), src...)
		refUnmask(want, key, 0)
		for cut := 0; cut <= n; cut++ {
			got := append([]byte(nil), src...)
			pos := 0
			unmaskBytes(got[:cut], key, &pos)
			unmaskBytes(got[cut:], key, &pos)
			if i := firstDiff(got, want); i >= 0 {
				t.Fatalf("split unmask lost phase: n=%d cut=%d first diff at byte %d: got %#02x want %#02x",
					n, cut, i, got[i], want[i])
			}
		}
	}
}

func firstDiff(a, b []byte) int {
	if bytes.Equal(a, b) {
		return -1
	}
	for i := range a {
		if a[i] != b[i] {
			return i
		}
	}
	return len(a)
}

func BenchmarkUnmaskBytes64K(b *testing.B) {
	buf := make([]byte, 64<<10)
	key := [4]byte{0x9a, 0x3c, 0x51, 0xe7}
	b.SetBytes(int64(len(buf)))
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		pos := 1
		unmaskBytes(buf, key, &pos)
	}
}
