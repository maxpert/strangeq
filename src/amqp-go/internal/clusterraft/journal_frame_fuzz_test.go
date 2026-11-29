package clusterraft

import (
	"bytes"
	"slices"
	"testing"

	"github.com/stretchr/testify/require"
)

func FuzzDecodeJournalSnapshotContainer(f *testing.F) {
	empty, _, err := encodeJournalSnapshotContainer(journalSnapshotContainer{configIndex: 1}, nil)
	require.NoError(f, err)
	withRefs, _, err := encodeJournalSnapshotContainer(
		journalSnapshotContainer{configIndex: 42, state: []byte("machine state"), refs: containerTestRefs()},
		containerTestExtentBase,
	)
	require.NoError(f, err)
	legacy := encodeSnapshot(1, []byte("raw"))

	f.Add([]byte(nil))
	f.Add(empty)
	f.Add(withRefs)
	f.Add(withRefs[:len(withRefs)/2])
	f.Add(legacy)

	flipped := bytes.Clone(withRefs)
	flipped[len(flipped)-1] ^= 0x01
	f.Add(flipped)

	f.Fuzz(func(t *testing.T, data []byte) {
		_ = isJournalSnapshotContainer(data)
		_, _ = parseJournalSnapshotHeader(data, int64(len(data)))

		if pins, err := decodeJournalPins(data); err == nil {
			reencodedPins := appendJournalPins(nil, pins)
			pins2, err2 := decodeJournalPins(reencodedPins)
			require.NoError(t, err2)
			require.Equal(t, pins, pins2)
		}

		c, pins, err := decodeJournalSnapshotContainer(data)
		if err != nil {
			return
		}
		reencoded, _, encErr := encodeJournalSnapshotContainer(c, nil)
		require.NoError(t, encErr)
		c2, pins2, err2 := decodeJournalSnapshotContainer(reencoded)
		require.NoError(t, err2)
		require.Equal(t, c.configIndex, c2.configIndex)
		require.True(t, bytes.Equal(c.state, c2.state))
		require.True(t, slices.Equal(c.refs, c2.refs))
		require.True(t, slices.Equal(pins.spans, pins2.spans))
	})
}

func FuzzScanJournal(f *testing.F) {
	frame1, _, err := encodeJournalFrame(nil, 1, []journalRecord{
		{group: 7, body: []byte("retained")},
	})
	require.NoError(f, err)
	frame2, _, err := encodeJournalFrame(nil, 2, []journalRecord{
		{group: 8, body: []byte("pending")},
		{group: 9, body: []byte("compound")},
	})
	require.NoError(f, err)
	multi := append(bytes.Clone(frame1), frame2...)
	partial := append(bytes.Clone(frame1), frame2[:len(frame2)/2]...)
	corrupt := bytes.Clone(frame1)
	corrupt[len(corrupt)-1] ^= 0x01

	f.Add([]byte(nil))
	f.Add(frame1)
	f.Add(multi)
	f.Add(partial)
	f.Add(corrupt)

	f.Fuzz(func(t *testing.T, data []byte) {
		type visitedRecord struct {
			group uint64
			body  []byte
		}
		var activeRecords []visitedRecord
		active, err := scanJournal(bytes.NewReader(data), int64(len(data)), -1, 1, func(batch []journalRecord) error {
			for _, rec := range batch {
				activeRecords = append(activeRecords, visitedRecord{
					group: rec.group,
					body:  bytes.Clone(rec.body),
				})
			}
			return nil
		})
		if err == nil {
			require.GreaterOrEqual(t, active.end, int64(0))
			require.LessOrEqual(t, active.end, int64(len(data)))
			require.Equal(t, active.end != int64(len(data)), active.partialTail)
			require.GreaterOrEqual(t, active.nextSequence, uint64(1))

			var sealedRecords []visitedRecord
			sealed, sealedErr := scanJournal(bytes.NewReader(data), int64(len(data)), int64(len(data)), 1, func(batch []journalRecord) error {
				for _, rec := range batch {
					sealedRecords = append(sealedRecords, visitedRecord{
						group: rec.group,
						body:  bytes.Clone(rec.body),
					})
				}
				return nil
			})
			if active.partialTail {
				require.ErrorIs(t, sealedErr, errJournalCorrupt)
			} else {
				require.NoError(t, sealedErr)
				require.Equal(t, active, sealed)
				require.Equal(t, activeRecords, sealedRecords)
			}
		}

		// Also exercise record-level decoding with bounded record counts directly.
		maxCount := min(maxJournalFrameRecords, len(data)/(journalRecordHeaderSize+1))
		if maxCount >= 1 {
			_, _ = decodeJournalRecords(nil, data, 1, 0, 1)
			if maxCount > 1 {
				_, _ = decodeJournalRecords(nil, data, maxCount, 0, 1)
			}
		}
	})
}
