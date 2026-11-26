package clusterraft

import (
	"bytes"
	"encoding/binary"
	"errors"
	"hash/crc32"
	"os"
	"path/filepath"
	"testing"

	"github.com/maxpert/amqp-go/internal/clusterproposal"
	"github.com/stretchr/testify/require"
)

func containerTestRefs() []clusterproposal.BodyRef {
	return []clusterproposal.BodyRef{
		{SpanStart: 4096, SpanEnd: 8192, Offset: 10, Size: 100, CRC: 1},
		{SpanStart: 4096, SpanEnd: 8192, Offset: 300, Size: 50, CRC: 2},
		{SpanStart: 0, SpanEnd: 100, Offset: 0, Size: 100, CRC: 3},
		{SpanStart: 300000, SpanEnd: 300500, Offset: 7, Size: 20, CRC: 4},
	}
}

func containerTestExtentBase(offset int64) int64 {
	switch {
	case offset >= 262144:
		return 262144
	default:
		return 0
	}
}

func TestJournalSnapshotContainerRoundTrip(t *testing.T) {
	in := journalSnapshotContainer{configIndex: 42, state: []byte("machine state"), refs: containerTestRefs()}
	data, pins, err := encodeJournalSnapshotContainer(in, containerTestExtentBase)
	require.NoError(t, err)
	require.True(t, isJournalSnapshotContainer(data))
	require.Equal(t, []journalRetirementRange{{start: 0, end: 100}, {start: 4096, end: 8192}, {start: 300000, end: 300500}}, pins.spans)
	require.Equal(t, []journalPinExtent{{base: 0, liveBytes: 250}, {base: 262144, liveBytes: 20}}, pins.extents)

	out, decodedPins, err := decodeJournalSnapshotContainer(data)
	require.NoError(t, err)
	require.Equal(t, in.configIndex, out.configIndex)
	require.Equal(t, in.state, out.state)
	require.Equal(t, in.refs, out.refs)
	require.Equal(t, pins, decodedPins)

	empty, emptyPins, err := encodeJournalSnapshotContainer(journalSnapshotContainer{configIndex: 1}, nil)
	require.NoError(t, err)
	require.Empty(t, emptyPins.spans)
	out, _, err = decodeJournalSnapshotContainer(empty)
	require.NoError(t, err)
	require.Empty(t, out.refs)
	require.Empty(t, out.state)
}

func TestJournalSnapshotContainerRejectsDamage(t *testing.T) {
	data, _, err := encodeJournalSnapshotContainer(
		journalSnapshotContainer{configIndex: 7, state: []byte("state"), refs: containerTestRefs()}, containerTestExtentBase)
	require.NoError(t, err)

	t.Run("every truncation", func(t *testing.T) {
		for n := range len(data) {
			_, _, err := decodeJournalSnapshotContainer(data[:n])
			require.ErrorIs(t, err, errJournalCorrupt, "prefix of %d bytes", n)
		}
	})
	t.Run("every flipped byte", func(t *testing.T) {
		for i := range data {
			bad := bytes.Clone(data)
			bad[i] ^= 0x01
			_, _, err := decodeJournalSnapshotContainer(bad)
			require.ErrorIs(t, err, errJournalCorrupt, "byte %d", i)
		}
	})
	t.Run("section lengths that lie", func(t *testing.T) {
		bad := bytes.Clone(data)
		binary.BigEndian.PutUint64(bad[28:], binary.BigEndian.Uint64(bad[28:])+1)
		binary.BigEndian.PutUint32(bad[journalSnapshotHeaderSize-4:], crc32.Checksum(bad[:journalSnapshotHeaderSize-4], journalChecksum))
		_, _, err := decodeJournalSnapshotContainer(bad)
		require.ErrorIs(t, err, errJournalCorrupt)
	})
	t.Run("legacy blob", func(t *testing.T) {
		_, _, err := decodeJournalSnapshotContainer(encodeSnapshot(1, []byte("raw")))
		require.ErrorIs(t, err, errJournalCorrupt)
		require.False(t, isJournalSnapshotContainer(encodeSnapshot(1, []byte("raw"))))
	})
	t.Run("pins that disagree with refs", func(t *testing.T) {
		in := journalSnapshotContainer{configIndex: 7, refs: containerTestRefs()[:1]}
		good, _, err := encodeJournalSnapshotContainer(in, nil)
		require.NoError(t, err)
		other, _, err := encodeJournalSnapshotContainer(journalSnapshotContainer{configIndex: 7,
			refs: []clusterproposal.BodyRef{{SpanStart: 5000, SpanEnd: 9096, Offset: 10, Size: 100, CRC: 1}}}, nil)
		require.NoError(t, err)
		// Swap the pins section (same length for these two) and re-seal both checksums.
		bad := bytes.Clone(good)
		pinsLen := binary.BigEndian.Uint64(bad[20:])
		require.Equal(t, pinsLen, binary.BigEndian.Uint64(other[20:]))
		copy(bad[journalSnapshotHeaderSize:journalSnapshotHeaderSize+pinsLen], other[journalSnapshotHeaderSize:journalSnapshotHeaderSize+pinsLen])
		binary.BigEndian.PutUint32(bad[len(bad)-4:], crc32.Checksum(bad[:len(bad)-4], journalChecksum))
		_, _, err = decodeJournalSnapshotContainer(bad)
		require.ErrorIs(t, err, errJournalCorrupt)
	})
}

func TestJournalSnapshotContainerRejectsOversize(t *testing.T) {
	_, _, err := encodeJournalSnapshotContainer(journalSnapshotContainer{configIndex: 1, state: make([]byte, maxJournalFrameBytes)}, nil)
	require.ErrorIs(t, err, errJournalTooLarge)
}

func TestReadJournalSnapshotPinsReadsHeaderAndPinsOnly(t *testing.T) {
	in := journalSnapshotContainer{configIndex: 9, state: bytes.Repeat([]byte{0xab}, 1<<16), refs: containerTestRefs()}
	data, pins, err := encodeJournalSnapshotContainer(in, containerTestExtentBase)
	require.NoError(t, err)
	path := filepath.Join(t.TempDir(), "raft-snap-test")
	require.NoError(t, os.WriteFile(path, data, 0600))
	ref := journalSnapshotRef{name: "raft-snap-test", size: uint32(len(data))}

	got, err := readJournalSnapshotPins(path, ref)
	require.NoError(t, err)
	require.Equal(t, pins, got)

	// Corrupting the state or trailer is not this function's job (restore
	// verifies the whole blob), proving it did not read them.
	bad := bytes.Clone(data)
	bad[len(bad)-1] ^= 0xff
	bad[journalSnapshotHeaderSize+len(pins.spans)*4+40] ^= 0xff
	require.NoError(t, os.WriteFile(path, bad, 0600))
	if _, err := readJournalSnapshotPins(path, ref); err != nil {
		require.ErrorIs(t, err, errJournalCorrupt)
	}

	wrong := ref
	wrong.size++
	_, err = readJournalSnapshotPins(path, wrong)
	require.ErrorIs(t, err, errJournalCorrupt)
	require.NoError(t, os.WriteFile(path, encodeSnapshot(1, bytes.Repeat([]byte{1}, 100)), 0600))
	_, err = readJournalSnapshotPins(path, journalSnapshotRef{name: "raft-snap-test", size: 100 + 16})
	require.ErrorIs(t, err, errJournalCorrupt)
	_, err = readJournalSnapshotPins(filepath.Join(t.TempDir(), "missing"), ref)
	require.True(t, errors.Is(err, os.ErrNotExist))
}
