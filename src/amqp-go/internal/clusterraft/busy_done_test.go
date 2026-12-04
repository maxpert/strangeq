package clusterraft

import (
	"context"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// heldSyncJournalFile runs held inside the first Sync after it is armed.
type heldSyncJournalFile struct {
	*os.File
	armed atomic.Bool
	held  func()
}

func (f *heldSyncJournalFile) Sync() error {
	if f.armed.CompareAndSwap(true, false) {
		f.held()
	}
	return f.File.Sync()
}

// BusyDone on a real group: nil while nothing is in flight, one open channel
// for the life of a journal write, closed when that write ends.
func TestGroupBusyDoneClosesWhenTheWriteInFlightEnds(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 8*time.Second)
	defer cancel()
	dir := t.TempDir()
	started, release := make(chan struct{}), make(chan struct{})
	unblock := sync.OnceFunc(func() { close(release) })
	defer unblock()
	file := &heldSyncJournalFile{held: func() {
		close(started)
		<-release
	}}
	node := openTestJournalGroupNode(t, dir, func(underlying *os.File) journalFile {
		file.File = underlying
		return file
	})
	group := openTestJournalGroup(t, node, Config{
		ID: 1, GroupID: 11, Dir: filepath.Join(dir, "group-11"),
		Peers: []uint64{1}, Machine: &testMachine{}, TickInterval: -1,
	})
	require.NoError(t, group.Campaign(ctx))
	require.NoError(t, waitTestLocalWrites(ctx, group))
	require.Nil(t, group.BusyDone(), "nothing is in flight")

	file.armed.Store(true)
	proposed := make(chan error, 1)
	go func() {
		_, err := group.Propose(ctx, []byte("held"))
		proposed <- err
	}()
	select {
	case <-started:
	case <-ctx.Done():
		require.FailNow(t, "the proposal never reached the journal sync")
	}
	passed := group.BusyDone()
	require.NotNil(t, passed, "a write is in flight")
	require.Equal(t, passed, group.BusyDone(), "one channel serves every waiter of the same write")
	select {
	case <-passed:
		require.FailNow(t, "closed while the write was still in flight")
	default:
	}
	unblock()
	select {
	case <-passed:
	case <-ctx.Done():
		require.FailNow(t, "the write ended and BusyDone stayed open")
	}
	require.NoError(t, <-proposed)
	require.NoError(t, waitTestLocalWrites(ctx, group))
	require.Nil(t, group.BusyDone())
}
