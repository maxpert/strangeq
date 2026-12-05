package clusterraft

import (
	"bytes"
	"fmt"
	"hash/crc32"
	"math/rand/v2"
	"testing"

	"github.com/maxpert/amqp-go/internal/clusterproposal"
	"github.com/stretchr/testify/require"
)

// journalCRC32CUpdate must equal hash/crc32 Castagnoli for every length that
// crosses the long/short block boundaries, any start alignment and any seed.
func TestJournalCRC32CUpdateMatchesStdlibForEverySize(t *testing.T) {
	const maxExhaustive = 2*3*4096 + 2*3*256 + 48
	rng := rand.New(rand.NewPCG(0xc3c, 0xd1))
	data := make([]byte, 2<<20+64)
	for i := range data {
		data[i] = byte(rng.Uint32())
	}
	check := func(crc uint32, start, size int) {
		p := data[start : start+size]
		if want, got := crc32.Update(crc, journalChecksum, p), journalCRC32CUpdate(crc, p); want != got {
			require.Failf(t, "CRC32C mismatch", "crc=%#x start=%d size=%d want=%#x got=%#x", crc, start, size, want, got)
		}
	}
	for size := 0; size <= maxExhaustive; size++ {
		check(uint32(size)*0x9e3779b9, size%16, size)
	}
	for _, size := range []int{3*4096 - 1, 3 * 4096, 3*4096 + 1, 3*256 - 1, 3 * 256, 3*256 + 1, 65536, 65537, 1 << 20, 1<<20 + 7, 2 << 20} {
		for start := range 16 {
			check(rng.Uint32(), start, size)
		}
	}
	for range 300 {
		size := rng.IntN(2<<20 + 1)
		check(rng.Uint32(), rng.IntN(64), size)
	}
}

// A journal record whose bodies take the split path decodes through the real
// frame scan, and every body proof equals the stdlib CRC of that body.
func TestJournalCRC32CPreparedRecordRoundTrip(t *testing.T) {
	op := preparedRecordOp(65537, 32<<10+64, 100003, 1<<20+5)
	op.bodyCRCRanges = func(command []byte) []clusterproposal.BodyRange {
		return []clusterproposal.BodyRange{{Offset: 1, Length: uint32(len(command) - 2)}}
	}
	size, err := op.size()
	require.NoError(t, err)
	raw := make([]byte, size)
	_, err = op.encode(raw)
	require.NoError(t, err)
	prepared, delta, err := prepareJournalRecord(op, size)
	require.NoError(t, err)
	require.Equal(t, crc32.Checksum(raw, journalChecksum), prepared.checksum)
	actual, _, err := encodeJournalFrame(nil, 3, []journalRecord{{group: 11, prepared: prepared}})
	require.NoError(t, err)
	oracle, _, err := encodeJournalFrameRawCRCReference(nil, 3, []journalRecord{{group: 11, body: raw}})
	require.NoError(t, err)
	require.Equal(t, oracle, actual)
	decoded := 0
	_, err = scanJournal(bytes.NewReader(actual), int64(len(actual)), -1, 3, func(records []journalRecord) error {
		decoded += len(records)
		require.Equal(t, raw, records[0].body)
		_, err := decodeJournalGroupOp(records[0])
		return err
	})
	require.NoError(t, err)
	require.Equal(t, 1, decoded)
	require.Len(t, delta.bodyChecksums, len(op.entries))
	for i, proof := range delta.bodyChecksums {
		require.Len(t, proof, 1, "entry %d", i)
		at := clusterproposal.PrefixBytes + int(proof[0].Offset)
		body := op.entries[i].Data[at : at+int(proof[0].Length)]
		require.Equal(t, crc32.Checksum(body, journalChecksum), proof[0].CRC32C, "entry %d", i)
	}
}

// Bit-exact fuzzing against hash/crc32: size is spread over 0..2 MiB so the
// long and short block loops and the tail all get mutated lengths and starts.
func FuzzJournalCRC32CUpdate(f *testing.F) {
	for _, seed := range []struct {
		crc   uint32
		start uint8
		size  uint32
		fill  []byte
	}{{0, 0, 0, nil}, {1, 3, 767, []byte{1}}, {0xffffffff, 7, 768, []byte{0xaa, 0x55}}, {0x1234, 0, 12287, []byte("abc")},
		{0x5678, 15, 12288 + 769, []byte("crc32c")}, {42, 1, 65537, []byte{0}}, {7, 9, 1<<20 + 5, []byte("strangeq")}} {
		f.Add(seed.crc, seed.start, seed.size, seed.fill)
	}
	f.Fuzz(func(t *testing.T, crc uint32, start uint8, size uint32, fill []byte) {
		if len(fill) == 0 {
			fill = []byte{0}
		}
		size %= 2<<20 + 1
		buf := make([]byte, int(start%64)+int(size))
		for i := range buf {
			buf[i] = fill[i%len(fill)] ^ byte(i*131+i>>9)
		}
		p := buf[start%64:]
		if want, got := crc32.Update(crc, journalChecksum, p), journalCRC32CUpdate(crc, p); want != got {
			t.Fatalf("crc=%#x start=%d size=%d want=%#x got=%#x", crc, start%64, size, want, got)
		}
	})
}

func BenchmarkJournalCRC32C(b *testing.B) {
	for _, size := range []int{64, 4 << 10, 64 << 10, 1 << 20} {
		p := make([]byte, size)
		for i := range p {
			p[i] = byte(i * 131)
		}
		b.Run(fmt.Sprintf("size=%d", size), func(b *testing.B) {
			b.SetBytes(int64(size))
			b.ReportAllocs()
			var sink uint32
			for b.Loop() {
				sink ^= journalCRC32CUpdate(0, p)
			}
			_ = sink
		})
	}
}
