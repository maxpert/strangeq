//go:build darwin || linux

package clusterraft

import (
	"bytes"
	"errors"
	"io"
	"math/rand"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

const (
	punchTestMiB = int64(1) << 20
)

func punchTestFile(t testing.TB, dir string, size int64) *os.File {
	t.Helper()
	f, err := os.OpenFile(filepath.Join(dir, "extent"), os.O_RDWR|os.O_CREATE|os.O_TRUNC, 0o600)
	require.NoError(t, err)
	t.Cleanup(func() { _ = f.Close() })
	chunk := make([]byte, punchTestMiB)
	rng := rand.New(rand.NewSource(7))
	for written := int64(0); written < size; written += int64(len(chunk)) {
		_, _ = rng.Read(chunk)
		n := min(int64(len(chunk)), size-written)
		_, err := f.WriteAt(chunk[:n], written)
		require.NoError(t, err)
	}
	require.NoError(t, f.Sync())
	return f
}

func punchTestRead(t testing.TB, f *os.File, off, n int64) []byte {
	t.Helper()
	buf := make([]byte, n)
	_, err := f.ReadAt(buf, off)
	if err != nil {
		require.ErrorIs(t, err, io.EOF)
	}
	return buf
}

func requirePunchSupported(t testing.TB, err error) {
	t.Helper()
	if errors.Is(err, errJournalPunchUnsupported) {
		t.Skipf("hole punching unsupported on this filesystem: %v", err)
	}
	require.NoError(t, err)
}

func TestJournalPunchFreesAllocationKeepsSize(t *testing.T) {
	const size = 8 * punchTestMiB
	f := punchTestFile(t, t.TempDir(), size)
	before := punchTestRead(t, f, 0, size)
	allocatedBefore, err := journalAllocatedBytes(f)
	require.NoError(t, err)
	require.GreaterOrEqual(t, allocatedBefore, size)

	off, n := 1*punchTestMiB, 4*punchTestMiB
	requirePunchSupported(t, punchJournalFile(f, off, n))

	info, err := f.Stat()
	require.NoError(t, err)
	require.Equal(t, size, info.Size())
	wantDrop := n - 2*journalPunchAlign
	afterPunch, err := journalAllocatedBytes(f)
	require.NoError(t, err)
	t.Logf("allocated before=%d after punch=%d", allocatedBefore, afterPunch)
	require.GreaterOrEqual(t, allocatedBefore-afterPunch, wantDrop)

	require.NoError(t, syncPunchedFile(f))
	afterSync, err := journalAllocatedBytes(f)
	require.NoError(t, err)
	t.Logf("allocated after sync=%d", afterSync)
	require.GreaterOrEqual(t, allocatedBefore-afterSync, wantDrop)

	after := punchTestRead(t, f, 0, size)
	require.True(t, bytes.Equal(before[:off], after[:off]), "bytes before the hole changed")
	require.True(t, bytes.Equal(before[off+n:], after[off+n:]), "bytes after the hole changed")
	require.Equal(t, make([]byte, n), after[off:off+n], "punched bytes must read as zero")
}

func TestJournalPunchRejectsUnaligned(t *testing.T) {
	const size = 2 * punchTestMiB
	f := punchTestFile(t, t.TempDir(), size)
	before := punchTestRead(t, f, 0, size)
	for _, tc := range []struct {
		name   string
		off, n int64
	}{
		{"unaligned offset", 1, journalPunchAlign},
		{"unaligned length", journalPunchAlign, journalPunchAlign + 1},
		{"zero length", journalPunchAlign, 0},
		{"negative length", journalPunchAlign, -journalPunchAlign},
		{"negative offset", -journalPunchAlign, journalPunchAlign},
	} {
		t.Run(tc.name, func(t *testing.T) {
			err := punchJournalFile(f, tc.off, tc.n)
			require.ErrorContains(t, err, "invalid")
			require.NotErrorIs(t, err, errJournalPunchUnsupported)
		})
	}
	require.True(t, bytes.Equal(before, punchTestRead(t, f, 0, size)), "a rejected punch must not touch the file")
	requirePunchSupported(t, punchJournalFile(f, journalPunchAlign, journalPunchAlign))
	require.Equal(t, make([]byte, journalPunchAlign), punchTestRead(t, f, journalPunchAlign, journalPunchAlign))
}

func TestJournalAllocatedBytesCapsAtSize(t *testing.T) {
	dir := t.TempDir()
	small, err := os.Create(filepath.Join(dir, "small"))
	require.NoError(t, err)
	t.Cleanup(func() { _ = small.Close() })
	_, err = small.Write(make([]byte, 100))
	require.NoError(t, err)
	require.NoError(t, small.Sync())
	got, err := journalAllocatedBytes(small)
	require.NoError(t, err)
	require.Equal(t, int64(100), got)

	sparse, err := os.Create(filepath.Join(dir, "sparse"))
	require.NoError(t, err)
	t.Cleanup(func() { _ = sparse.Close() })
	require.NoError(t, sparse.Truncate(256*punchTestMiB))
	got, err = journalAllocatedBytes(sparse)
	require.NoError(t, err)
	require.Less(t, got, 256*punchTestMiB)
}

func TestJournalPunchWholeAndAdjacentRanges(t *testing.T) {
	const size = 2 * punchTestMiB
	f := punchTestFile(t, t.TempDir(), size)
	requirePunchSupported(t, punchJournalFile(f, 0, punchTestMiB))
	require.NoError(t, punchJournalFile(f, punchTestMiB, punchTestMiB))
	require.NoError(t, syncPunchedFile(f))
	require.NoError(t, punchJournalFile(f, 0, punchTestMiB), "punching a hole again is idempotent")
	require.Equal(t, make([]byte, size), punchTestRead(t, f, 0, size))
	allocated, err := journalAllocatedBytes(f)
	require.NoError(t, err)
	require.Less(t, allocated, size/8)
}

func BenchmarkJournalPunch25Ranges256MiB(b *testing.B) {
	const (
		size   = 256 * punchTestMiB
		ranges = 25
		stride = 10 * punchTestMiB
		length = 2 * punchTestMiB
	)
	var punchTotal, syncTotal time.Duration
	var freedPunch, freedSync int64
	for range b.N {
		b.StopTimer()
		f := punchTestFile(b, b.TempDir(), size)
		allocated, err := journalAllocatedBytes(f)
		require.NoError(b, err)
		b.StartTimer()

		start := time.Now()
		for i := range int64(ranges) {
			requirePunchSupported(b, punchJournalFile(f, i*stride+punchTestMiB, length))
		}
		punchTotal += time.Since(start)
		b.StopTimer()
		afterPunch, err := journalAllocatedBytes(f)
		require.NoError(b, err)
		freedPunch += allocated - afterPunch
		b.StartTimer()

		start = time.Now()
		require.NoError(b, syncPunchedFile(f))
		syncTotal += time.Since(start)
		b.StopTimer()
		afterSync, err := journalAllocatedBytes(f)
		require.NoError(b, err)
		freedSync += allocated - afterSync
		require.NoError(b, f.Close())
		b.StartTimer()
	}
	n := float64(b.N)
	b.ReportMetric(float64(punchTotal.Microseconds())/1000/n, "punch25-ms/op")
	b.ReportMetric(float64(syncTotal.Microseconds())/1000/n, "sync-ms/op")
	b.ReportMetric(float64(freedPunch)/n/float64(punchTestMiB), "freed-after-punch-MiB")
	b.ReportMetric(float64(freedSync)/n/float64(punchTestMiB), "freed-after-sync-MiB")
}
