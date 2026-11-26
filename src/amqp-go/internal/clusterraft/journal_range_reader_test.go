package clusterraft

import (
	"bytes"
	"context"
	"io"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

type journalRangeReaderSource interface {
	JournalRangeReader() io.ReaderAt
}

func TestJournalRangeReaderMatchesCommandSource(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 8*time.Second)
	defer cancel()
	dir := t.TempDir()
	machine := &commandSourceFixture{}
	node, err := openSegmentedGroupNode(dir, true, false, 4<<20, 128<<20, nil, journalSegmentHooks{})
	require.NoError(t, err)
	t.Cleanup(func() { _ = node.close() })
	group := openTestJournalGroup(t, node, Config{
		ID: 1, GroupID: 11, Dir: filepath.Join(dir, "group-11"),
		Peers: []uint64{1}, Machine: machine, TickInterval: -1,
	})
	require.NoError(t, group.Campaign(ctx))
	commands := [][]byte{
		bytes.Repeat([]byte("first command "), 300),
		bytes.Repeat([]byte("second, longer command "), 700),
	}
	for _, command := range commands {
		_, err = group.Propose(ctx, command)
		require.NoError(t, err)
	}
	require.NoError(t, waitTestLocalWrites(ctx, group))
	require.Len(t, machine.sources, len(commands))

	var readers []io.ReaderAt
	for i, command := range commands {
		source := machine.sources[i]
		if cold, ok := source.(interface{ ColdJournalSource() io.ReaderAt }); ok {
			source = cold.ColdJournalSource()
		}
		withRange, ok := source.(journalRangeReaderSource)
		require.True(t, ok, "a segmented command source must expose its journal reader")
		reader := withRange.JournalRangeReader()
		require.NotNil(t, reader)
		readers = append(readers, reader)
		_, _, base := source.(interface{ JournalSpan() (int64, int64, int64) }).JournalSpan()
		for _, x := range []int64{0, 1, int64(len(command) / 3), int64(len(command) - 7)} {
			fromSource, fromReader := make([]byte, 7), make([]byte, 7)
			n, err := source.ReadAt(fromSource, x)
			require.NoError(t, err)
			require.Equal(t, 7, n)
			n, err = reader.ReadAt(fromReader, base+x)
			require.NoError(t, err)
			require.Equal(t, 7, n)
			require.Equal(t, fromSource, fromReader, "command %d offset %d", i, x)
			require.Equal(t, command[x:x+7], fromReader)
		}
		section := source.(journalCommandReader)
		require.Same(t, node.reader, reader, "the reader must be the node's segment reader")
		for _, wrapped := range []journalRangeReaderSource{
			mustJournalRangeReader(t, &immutableJournalCommandSource{journalCommandReader: section}),
			mustJournalRangeReader(t, &assignmentJournalSource{journalCommandReader: section}),
		} {
			require.Same(t, reader, wrapped.JournalRangeReader(), "wrappers must forward the identical reader")
		}
	}
	require.Same(t, readers[0], readers[1], "every command of a node shares one reader")

	plain := io.NewSectionReader(bytes.NewReader(commands[0]), 0, int64(len(commands[0])))
	require.Nil(t, mustJournalRangeReader(t, &immutableJournalCommandSource{journalCommandReader: plain}).JournalRangeReader())
	require.Nil(t, mustJournalRangeReader(t, &assignmentJournalSource{journalCommandReader: plain}).JournalRangeReader())
	_, plainHasRange := any(plain).(journalRangeReaderSource)
	require.False(t, plainHasRange)
	require.Nil(t, forwardJournalRangeReader(plain))
	require.Nil(t, forwardJournalRangeReader(struct{}{}))
}

func mustJournalRangeReader(t *testing.T, source any) journalRangeReaderSource {
	t.Helper()
	withRange, ok := source.(journalRangeReaderSource)
	require.True(t, ok, "%T must forward JournalRangeReader", source)
	return withRange
}
