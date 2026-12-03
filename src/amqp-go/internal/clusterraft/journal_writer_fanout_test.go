package clusterraft

import (
	"os"
	"runtime"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

type heldJournalSync struct {
	file *os.File
	// size is the file's size when the sync was issued: the bytes it covers.
	size    int64
	release chan error
}

// heldJournalSyncs holds every armed sync until the test releases it.
// Closing stop releases every held sync, so a failed assertion cannot leave
// close waiting on a sync that is never released.
type heldJournalSyncs struct {
	calls chan heldJournalSync
	stop  chan struct{}
	armed atomic.Bool
}

func newHeldJournalSyncs() *heldJournalSyncs {
	return &heldJournalSyncs{calls: make(chan heldJournalSync, 8), stop: make(chan struct{})}
}

func (h *heldJournalSyncs) hooks() journalSegmentHooks {
	return journalSegmentHooks{
		syncDir: func(string) error { return nil },
		syncFile: func(file *os.File) error {
			if !h.armed.Load() {
				return nil
			}
			held := heldJournalSync{file: file, size: -1, release: make(chan error, 1)}
			if info, err := file.Stat(); err == nil {
				held.size = info.Size()
			}
			h.calls <- held
			select {
			case err := <-held.release:
				return err
			case <-h.stop:
				return nil
			}
		},
		syncDepth: 2,
	}
}

func (h *heldJournalSyncs) close(t *testing.T, node *journalGroupNode) {
	h.armed.Store(false)
	close(h.stop)
	if err := node.close(); err != nil {
		t.Error(err)
	}
}

func (h *heldJournalSyncs) held(t *testing.T, what string) heldJournalSync {
	t.Helper()
	select {
	case call := <-h.calls:
		return call
	case <-time.After(5 * time.Second):
		t.Fatalf("%s: no sync issued while the first sync is in flight", what)
		return heldJournalSync{}
	}
}

func awaitJournalCompletions(t *testing.T, results ...<-chan journalCompletion) {
	t.Helper()
	for i, result := range results {
		select {
		case completion := <-result:
			if completion.err != nil {
				t.Fatalf("request %d: %v", i+1, completion.err)
			}
		case <-time.After(5 * time.Second):
			t.Fatalf("request %d never completed after its sync", i+1)
		}
	}
}

// TestJournalSyncFanout pins the sync-ring ruling's rule-1 property for K=2:
// two fdatasync calls are in flight at once, each on its own file
// description, and no request is reported durable before the sync that
// began after its write, and every earlier one, completed.
func TestJournalSyncFanout(t *testing.T) {
	h := newHeldJournalSyncs()
	node, err := openSegmentedGroupNode(t.TempDir(), true, false, 4<<20, 128<<20, nil, h.hooks())
	if err != nil {
		t.Fatal(err)
	}
	defer h.close(t, node)
	store := node.writer.file.(*journalSegmentOutput).store
	durableEnd := func() (int64, int64) {
		store.mu.Lock()
		defer store.mu.Unlock()
		return store.durableEnd, store.end
	}
	h.armed.Store(true)
	first, err := node.writer.enqueue(1, []byte("first"), true)
	if err != nil {
		t.Fatal(err)
	}
	sync1 := h.held(t, "first request")
	_, end1 := durableEnd()
	second, err := node.writer.enqueue(1, []byte("second"), true)
	if err != nil {
		t.Fatal(err)
	}
	sync2 := h.held(t, "second request")
	// The writer published nothing before issuing the second sync. Checked
	// before the descriptors: an early publish frees the first slot for reuse.
	select {
	case <-first:
		t.Fatal("first request reported durable before its covering sync completed")
	default:
	}
	if sync1.file.Fd() == sync2.file.Fd() {
		t.Fatalf("two syncs in flight share one file description %d", sync1.file.Fd())
	}
	if durable, _ := durableEnd(); durable >= end1 {
		t.Fatalf("durable end %d covers the first frame (end %d) before its sync completed", durable, end1)
	}
	// The second sync returns first. Durable progress is a prefix: neither
	// request may complete while the first sync is still held.
	sync2.release <- nil
	select {
	case <-first:
		t.Fatal("first request reported durable before its covering sync completed")
	case <-second:
		t.Fatal("second request reported durable before the earlier sync completed")
	case <-time.After(50 * time.Millisecond):
	}
	sync1.release <- nil
	awaitJournalCompletions(t, first, second)
	if durable, end := durableEnd(); durable != end {
		t.Fatalf("durable end %d after both syncs, want store end %d", durable, end)
	}
}

// TestJournalSyncFanoutPublishesUnsyncedBatch pins that a batch needing no
// sync completes with no sync in flight to wake the writer.
func TestJournalSyncFanoutPublishesUnsyncedBatch(t *testing.T) {
	hooks := journalSegmentHooks{
		syncDir:   func(string) error { return nil },
		syncFile:  func(*os.File) error { return nil },
		syncDepth: 2,
	}
	node, err := openSegmentedGroupNode(t.TempDir(), true, false, 4<<20, 128<<20, nil, hooks)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := node.close(); err != nil {
			t.Error(err)
		}
	}()
	result, err := node.writer.enqueue(1, []byte("body"), false)
	if err != nil {
		t.Fatal(err)
	}
	select {
	case completion := <-result:
		if completion.err != nil {
			t.Fatal(completion.err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("unsynced batch never completed: no sync in flight to wake the writer")
	}
}

// TestJournalSyncFanoutDrainsAtByteBound pins that the fan-out drains for
// maintenance once journalFanoutMaintainBytes are written since the last
// drained pass, well before the frame bound, so a pressure pass is postponed
// by at most that many bytes and one frame.
func TestJournalSyncFanoutDrainsAtByteBound(t *testing.T) {
	h := newHeldJournalSyncs()
	node, err := openSegmentedGroupNode(t.TempDir(), true, false, 64<<20, 128<<20, nil, h.hooks())
	if err != nil {
		t.Fatal(err)
	}
	defer h.close(t, node)
	bound := journalFanoutMaintainBytes(128 << 20)
	h.armed.Store(true)
	first, err := node.writer.enqueue(1, make([]byte, bound), true)
	if err != nil {
		t.Fatal(err)
	}
	sync1 := h.held(t, "first request")
	second, err := node.writer.enqueue(1, []byte("second"), true)
	if err != nil {
		t.Fatal(err)
	}
	select {
	case call := <-h.calls:
		call.release <- nil
		t.Fatalf("second sync issued after %d bytes in one frame: the writer must drain for maintenance at %d bytes", bound, bound)
	case <-time.After(100 * time.Millisecond):
	}
	sync1.release <- nil
	h.held(t, "second request after the drain").release <- nil
	awaitJournalCompletions(t, first, second)
}

// journalSyncerGoroutines counts goroutines running a fan-out syncer.
func journalSyncerGoroutines() int {
	buf := make([]byte, 1<<20)
	for {
		n := runtime.Stack(buf, true)
		if n < len(buf) {
			return strings.Count(string(buf[:n]), ").runSyncer(")
		}
		buf = make([]byte, 2*len(buf))
	}
}

// TestJournalSyncFanoutStopsSyncers pins that the K long-lived syncer
// goroutines run while the writer is open and none outlives its close.
func TestJournalSyncFanoutStopsSyncers(t *testing.T) {
	before := journalSyncerGoroutines()
	h := newHeldJournalSyncs()
	node, err := openSegmentedGroupNode(t.TempDir(), true, false, 4<<20, 128<<20, nil, h.hooks())
	if err != nil {
		t.Fatal(err)
	}
	result, err := node.writer.enqueue(1, []byte("synced"), true)
	if err != nil {
		t.Fatal(err)
	}
	awaitJournalCompletions(t, result)
	if got := journalSyncerGoroutines() - before; got != 2 {
		t.Fatalf("%d syncer goroutines while the writer is open, want 2", got)
	}
	closed := make(chan struct{})
	go func() {
		defer close(closed)
		h.close(t, node)
	}()
	select {
	case <-closed:
	case <-time.After(5 * time.Second):
		t.Fatal("close never returned: the writer is waiting on its syncers")
	}
	// A stopped syncer is still on its frame until its deferred Done returns.
	deadline := time.Now().Add(time.Second)
	for journalSyncerGoroutines() != before && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	if got := journalSyncerGoroutines() - before; got != 0 {
		t.Fatalf("%d syncer goroutines outlived the writer's close", got)
	}
}
