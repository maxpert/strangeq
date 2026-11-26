package server

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/maxpert/amqp-go/internal/clusterqueue"
	"github.com/maxpert/amqp-go/protocol"
	"github.com/stretchr/testify/require"
)

var (
	_ clusterOrderedSubmitter = (*windowFake)(nil)
	_ clusterMachineVersion   = (*windowFake)(nil)
)

// versionless has SubmitOrdered but cannot say which machine version runs.
type versionless struct{ ClusterSubmitter }

func (versionless) SubmitOrdered(context.Context, string, []byte) (func(context.Context) ([]byte, error), error) {
	return nil, errors.New("unused")
}

func TestPublishWindowLimitNeedsOrderedSubmitAndVersion5(t *testing.T) {
	var none *ClusterBroker
	require.Equal(t, 1, none.publishWindowLimit())
	require.Equal(t, 1, NewClusterBroker(&localClusterMachine{}).publishWindowLimit(), "a cluster that submits synchronously keeps one batch in flight")
	require.Equal(t, 1, NewClusterBroker(versionless{&localClusterMachine{}}).publishWindowLimit(), "an unknown machine version is not trusted")
	for version, want := range map[uint32]int{0: 1, 4: 1, 5: clusterWindowBatches} {
		require.Equal(t, want, NewClusterBroker(&windowFake{uncertainSubmitter: &uncertainSubmitter{}, version: version}).publishWindowLimit(), "version %d", version)
	}
}

// localWindowFake is a version 5 cluster on a lone process-durability node,
// which takes owned publishes.
type localWindowFake struct{ *windowFake }

func (localWindowFake) SupportsOwnedPublishes() bool { return true }

func TestPublishWindowShutOnALocalProcessNode(t *testing.T) {
	fake := &windowFake{uncertainSubmitter: &uncertainSubmitter{}, version: uint32(clusterqueue.MachineVersionPipelines)}
	require.Equal(t, clusterWindowBatches, NewClusterBroker(fake).publishWindowLimit())
	require.Equal(t, 1, NewClusterBroker(localWindowFake{fake}).publishWindowLimit(),
		"a commit that waits for no sync and no peer has nothing for a window to overlap")
}

// roomWindowFake is a version 5 cluster whose node reports how many bytes its
// publish windows may keep in flight.
type roomWindowFake struct {
	*windowFake
	room *atomic.Int64
}

func (f roomWindowFake) PublishWindowRoom() int64 { return f.room.Load() }

func TestPublishWindowRoomCountsEveryConnectionsBatches(t *testing.T) {
	var room atomic.Int64
	room.Store(100)
	b := NewClusterBroker(roomWindowFake{windowFake: &windowFake{uncertainSubmitter: &uncertainSubmitter{}}, room: &room})
	require.False(t, b.windowOverRoom(100), "a batch that exactly fills the room fits")
	require.True(t, b.windowOverRoom(101))
	b.addWindowBytes(60)
	require.True(t, b.windowOverRoom(41), "other connections' batches use the same room")
	require.False(t, b.windowOverRoom(40))
	b.addWindowBytes(-60)
	room.Store(-5)
	require.True(t, b.windowOverRoom(0), "past the pressure line nothing more fits")
	require.False(t, NewClusterBroker(&localClusterMachine{}).windowOverRoom(1<<30), "a cluster that reports no room sets no limit")
	require.False(t, (*ClusterBroker)(nil).windowOverRoom(1))
	(*ClusterBroker)(nil).addWindowBytes(1)
}

func windowEntry(pub *protocol.PublisherIdentity, queue string, seq uint64, items, wire int) *clusterPublishBurst {
	return &clusterPublishBurst{
		publisher: pub, items: make([]clusterPublishItem, items), wireBytes: wire,
		flight: clusterFlight{target: clusterTarget{Queue: queue}, tag: clusterqueue.PublishTag{Seq: seq}, done: make(chan struct{})},
	}
}

func TestPublishWindowPredecessorIsTheNewestBatchToTheSameQueue(t *testing.T) {
	a, b := &protocol.PublisherIdentity{}, &protocol.PublisherIdentity{}
	w := newClusterPublishWindow()
	w.entries = []*clusterPublishBurst{
		windowEntry(a, "q", 10, 3, 0),
		windowEntry(b, "q", 13, 5, 0),
		windowEntry(a, "r", 18, 2, 0),
		windowEntry(a, "q", 20, 4, 0),
	}
	require.EqualValues(t, 23, w.predecessor(a, "q"), "the newest batch of this channel to q ends at its last sequence")
	require.EqualValues(t, 19, w.predecessor(a, "r"))
	require.EqualValues(t, 17, w.predecessor(b, "q"), "another channel is its own chain")
	require.Zero(t, w.predecessor(b, "r"))
	require.Zero(t, w.predecessor(a, "none"))
	require.Zero(t, newClusterPublishWindow().predecessor(a, "q"))
}

func TestPublishWindowFullByBatchesBytesAndSequences(t *testing.T) {
	pub := &protocol.PublisherIdentity{}
	w := newClusterPublishWindow()
	require.False(t, w.full(pub, 1<<20, 64))
	require.False(t, w.full(pub, clusterWindowBytes, 64), "a batch that exactly fills the bytes fits")
	require.True(t, w.full(pub, clusterWindowBytes+1, 64))

	for i := range clusterWindowBatches {
		w.entries = append(w.entries, windowEntry(pub, "q", uint64(1+i), 1, 0))
	}
	require.True(t, w.full(pub, 1, 1), "a full window of batches")
	w.entries = w.entries[:1]
	w.bytes = clusterWindowBytes - 10
	require.True(t, w.full(pub, 11, 1))
	require.False(t, w.full(pub, 10, 1))

	w.bytes = 0
	w.entries = []*clusterPublishBurst{windowEntry(pub, "q", 1, 64, 0)}
	pub.Seq = 960
	require.False(t, w.full(pub, 0, 64), "16 batches of 64 span exactly the dedup window")
	require.True(t, w.full(pub, 0, 65))
	pub.Seq = 961
	require.True(t, w.full(pub, 0, 64), "a repair that took sequences leaves less room")
	other := &protocol.PublisherIdentity{Seq: 5000}
	require.False(t, w.full(other, 0, 64), "sequences are counted per channel")
}

func TestPublishWindowAbandonsWhenTheConnectionCloses(t *testing.T) {
	conn, _ := newPipeConnWithFrames(t)
	w := newClusterPublishWindow()
	entry := windowEntry(&protocol.PublisherIdentity{}, "q", 1, 2, 100)
	entry.items = []clusterPublishItem{{}, {}}
	w.entries = []*clusterPublishBurst{entry}
	w.bytes = 100

	done := make(chan error, 1)
	go func() { done <- w.drain(conn) }()
	select {
	case <-done:
		t.Fatal("drain returned with a batch whose reply never came")
	case <-time.After(50 * time.Millisecond):
	}
	close(conn.Done)
	require.NoError(t, <-done)
	require.Zero(t, w.pending())
	require.Zero(t, w.bytes)
	require.Error(t, w.ctx.Err(), "waiting goroutines are told to stop")

	ok, err := (&clusterPublishWindow{}).room(&clusterPublishBurst{conn: conn})
	require.NoError(t, err)
	require.True(t, ok, "an empty window always has room")
}

func TestPublishWindowRoomEndsWithTheConnection(t *testing.T) {
	conn, _ := newPipeConnWithFrames(t)
	pub := &protocol.PublisherIdentity{}
	w := newClusterPublishWindow()
	for i := range clusterWindowBatches {
		w.entries = append(w.entries, windowEntry(pub, "q", uint64(1+i), 1, 0))
	}
	p := &clusterPublishBurst{conn: conn, publisher: pub, items: make([]clusterPublishItem, 1)}
	result := make(chan bool, 1)
	go func() {
		ok, err := w.room(p)
		require.NoError(t, err)
		result <- ok
	}()
	select {
	case <-result:
		t.Fatal("room returned with a full window")
	case <-time.After(50 * time.Millisecond):
	}
	close(conn.Done)
	require.False(t, <-result)
}

func TestPublishWindowSettleReadyStopsAtAnUnfinishedHead(t *testing.T) {
	w := newClusterPublishWindow()
	require.NoError(t, w.settleReady())
	require.NoError(t, (*clusterPublishWindow)(nil).drain(nil))
	require.Zero(t, (*clusterPublishWindow)(nil).pending())
	(*clusterPublishWindow)(nil).abandon()
	(*clusterPublishBurst)(nil).closeWindow()
	require.Nil(t, (*clusterPublishBurst)(nil).completed())
	require.Nil(t, (&clusterPublishBurst{}).completed())

	head := windowEntry(&protocol.PublisherIdentity{}, "q", 1, 2, 10)
	w.entries = []*clusterPublishBurst{head}
	require.NoError(t, w.settleReady())
	require.Equal(t, 1, w.pending(), "the head has no reply yet")
}

func TestPublishWindowIssueIgnoresEmptyAndClosedBursts(t *testing.T) {
	require.NoError(t, (*clusterPublishBurst)(nil).issue())
	require.NoError(t, (&clusterPublishBurst{}).issue())

	w := newWindowRig(t, 5, nil)
	w.conn.Closed.Store(true)
	w.add("", w.queue, "a", "b")
	require.NoError(t, w.burst.issue())
	require.Empty(t, w.burst.items, "a closed connection drops the burst")
	require.Zero(t, w.wf.submits)
}

func TestPublishWindowIssueFallsBackToTheSynchronousPath(t *testing.T) {
	t.Run("one message", func(t *testing.T) {
		w := newWindowRig(t, 5, nil)
		w.add("", w.queue, "a")
		require.NoError(t, w.burst.issue())
		w.requireAcked(1)
		_, _, _, submits := w.wf.stats()
		require.Zero(t, submits, "a lone message is not a batch")
	})
	t.Run("capacity hint", func(t *testing.T) {
		w := newWindowRig(t, 5, nil)
		w.b.capacity.refused(w.b.capacityKey(w.queue), false)
		w.add("", w.queue, "a", "b")
		require.NoError(t, w.burst.issue())
		w.requireAcked(2)
		_, _, _, submits := w.wf.stats()
		require.Zero(t, submits, "a shard that refused for room is probed one batch at a time")
	})
	t.Run("no channel", func(t *testing.T) {
		w := newWindowRig(t, 5, nil)
		w.add("", w.queue, "a", "b")
		w.conn.Channels.Delete(w.ch.ID)
		require.NoError(t, w.burst.issue())
		_, _, _, submits := w.wf.stats()
		require.Zero(t, submits)
	})
	t.Run("fanout and unroutable", func(t *testing.T) {
		w := newWindowRig(t, 5, withCatalog)
		_, err := w.b.DeclareQueue("other", true, false, false, nil)
		require.NoError(t, err)
		require.NoError(t, w.b.DeclareExchange("fan", "fanout", true, false, false, nil))
		require.NoError(t, w.b.BindQueue(w.queue, "fan", "", nil))
		require.NoError(t, w.b.BindQueue("other", "fan", "", nil))
		require.NoError(t, w.b.DeclareExchange("lonely", "direct", true, false, false, nil))
		w.add("fan", "", "a", "b")
		require.NoError(t, w.burst.issue())
		w.add("lonely", "k", "c", "d")
		require.NoError(t, w.burst.issue())
		w.requireAcked(4)
		_, _, _, submits := w.wf.stats()
		require.Zero(t, submits)
		require.EqualValues(t, 2, w.describe(), "the fanout stores its message in the one queue it reaches; the other has no copy yet")
	})
}

// A synchronous publish settles every batch issued before it.
func TestPublishWindowFlushSettlesIssuedBatchesFirst(t *testing.T) {
	w := newWindowRig(t, 5, nil)
	w.wf.holdCommits()
	w.add("", w.queue, "a", "b")
	require.NoError(t, w.burst.issue())
	require.Equal(t, 1, w.wf.inFlight())
	require.Equal(t, 1, w.burst.window.pending())

	go func() {
		time.Sleep(20 * time.Millisecond)
		w.wf.release()
	}()
	require.NoError(t, w.burst.flush())
	require.Zero(t, w.burst.window.pending())
	w.requireAcked(2)
}

// A batch that cannot be encoded fails like any other publish error, and the
// batches issued before it still settle.
func TestPublishWindowFailsABatchItCannotEncode(t *testing.T) {
	w := newWindowRig(t, 5, nil)
	w.wf.holdCommits()
	w.add("", w.queue, "a", "b")
	require.NoError(t, w.burst.issue())
	w.add("", "\xff", "c", "d")
	require.ErrorIs(t, w.burst.issue(), clusterqueue.ErrInvalidCommand)
	require.Empty(t, w.burst.items)
	w.wf.release()
	require.NoError(t, w.burst.flush())
	w.requireAcked(2)
}

func TestPublishWindowSettlesAfterWakeWithoutFrames(t *testing.T) {
	w := newWindowRig(t, 5, nil)
	w.wf.holdCommits()
	w.add("", w.queue, "a", "b")
	require.NoError(t, w.burst.issue())
	require.False(t, w.srv.settleClusterPublishes(w.srv.runtimeFor(w.conn), w.burst))
	require.Equal(t, 1, w.burst.window.pending(), "nothing settles before the commit")

	w.wf.release()
	select {
	case <-w.burst.completed():
	case <-time.After(2 * time.Second):
		t.Fatal("no wake after the reply")
	}
	require.False(t, w.srv.settleClusterPublishes(w.srv.runtimeFor(w.conn), w.burst))
	require.Zero(t, w.burst.window.pending())
	w.requireAcked(2)
	require.False(t, w.srv.drainClusterPublishes(w.srv.runtimeFor(w.conn), w.burst))
	require.False(t, w.srv.settleClusterPublishes(nil, nil))
	require.False(t, w.srv.drainClusterPublishes(nil, nil))
}

func TestPublishWindowWakeIsNeverLost(t *testing.T) {
	w := newClusterPublishWindow()
	var woken atomic.Int32
	for range 3 {
		b := windowEntry(&protocol.PublisherIdentity{}, "q", 1, 2, 0)
		go w.run(b, func(context.Context) ([]byte, error) { return nil, nil }, context.Background(), func() { woken.Add(1) })
	}
	require.Eventually(t, func() bool { return woken.Load() == 3 }, 2*time.Second, time.Millisecond)
	select {
	case <-w.wake:
	case <-time.After(time.Second):
		t.Fatal("the head's wake was dropped")
	}
}
