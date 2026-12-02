package server

import (
	"testing"
	"time"

	"github.com/maxpert/amqp-go/protocol"
	"github.com/stretchr/testify/require"
)

func (t *clusterDepthTracker) reserve(queue string, count, bytes int, force bool) bool {
	ok, _, _ := t.reserveOrWait(queue, count, bytes, force, nil)
	return ok
}

func TestClusterDepthReserveRefusesACrossingBatchWhileConsumersDrain(t *testing.T) {
	cases := []struct {
		name            string
		depth           uint64
		consumers       uint64
		count, bytes    int
		inflightMsgs    int
		inflightBytes   int
		force, wantFits bool
	}{
		{"room left", 100, 1, 16, 16 << 10, 0, 0, false, true},
		{"message mark crossed by the batch", clusterDepthHWMMessages - 8, 1, 16, 16, 0, 0, false, false},
		{"message mark crossed by what is in flight", 100, 1, 16, 16, clusterDepthHWMMessages, 0, false, false},
		{"byte mark crossed by what is in flight", 10, 1, 1, 64 << 10, 0, clusterDepthHWMBytes, false, false},
		{"byte mark crossed by the batch", 100, 1, 16, clusterDepthHWMBytes, 0, 0, false, false},
		{"a forced batch is always taken", clusterDepthHWMMessages * 2, 1, 16, 16, 0, 0, true, true},
		{"no consumers", clusterDepthHWMMessages * 2, 0, 16, 16, 0, 0, false, true},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			tracker, _ := newDepthTracker()
			tracker.observePublish("q", depthOf(c.depth, c.consumers), 100, 1)
			if c.inflightMsgs > 0 || c.inflightBytes > 0 {
				require.True(t, tracker.reserve("q", c.inflightMsgs, c.inflightBytes, true))
			}
			require.Equal(t, c.wantFits, tracker.reserve("q", c.count, c.bytes, c.force))
		})
	}
}

func TestClusterDepthReserveOpensOnUnknownStalledAndFailedQueues(t *testing.T) {
	tracker, clock := newDepthTracker()
	require.True(t, tracker.reserve("unseen", clusterDepthHWMMessages*2, 1, false), "no estimate, no hold")

	require.True(t, tracker.observePublish("q", depthOf(clusterDepthHWMMessages*2, 1), 100, 1))
	require.False(t, tracker.reserve("q", 1, 1, false))
	clock.advance(clusterDepthStall)
	require.True(t, tracker.reserve("q", 1, 1, false), "no drain for the stall window releases the hold")

	tracker.mu.Lock()
	tracker.queues["q"].progressAt = clock.now()
	tracker.queues["q"].failed = true
	tracker.mu.Unlock()
	require.True(t, tracker.reserve("q", 1, 1, false), "a failed refresh fails open")
}

func TestClusterDepthUnreserveGivesTheShareBack(t *testing.T) {
	tracker, _ := newDepthTracker()
	require.False(t, tracker.observePublish("q", depthOf(clusterDepthHWMMessages-20, 1), 100, 1))
	require.True(t, tracker.reserve("q", 10, 10, false))
	require.False(t, tracker.reserve("q", 10, 10, false), "ready plus in flight plus the batch reaches the mark")
	tracker.unreserve("q", 10, 10)
	require.True(t, tracker.reserve("q", 10, 10, false))
	tracker.unreserve("q", 10, 10)
	tracker.unreserve("q", 10, 10)
	tracker.unreserve("none", 1, 1)
	require.Empty(t, tracker.inflight)
}

func TestPublishBurstHeldBehindWindowOnlyWhileItCarriesHoldBytes(t *testing.T) {
	p := &clusterPublishBurst{broker: &ClusterBroker{publishHoldMax: clusterPublishHoldMax}, window: newClusterPublishWindow()}
	require.False(t, p.heldBehindWindow(), "an empty burst waits for nothing")
	p.items = make([]clusterPublishItem, 3)
	p.wireBytes = 3 << 10
	require.False(t, p.heldBehindWindow(), "an empty window never delays a burst")
	require.False(t, p.waitAtIdle())

	small := clusterPublishHoldBytes - 1
	p.window.entries = []*clusterPublishBurst{windowEntry(nil, "q", 1, 2, small)}
	p.window.bytes = small
	require.False(t, p.heldBehindWindow(), "a slow publisher's batches in flight do not delay the next: it is pipelined")
	require.False(t, p.waitAtIdle())

	p.window.entries = append(p.window.entries, windowEntry(nil, "q", 3, 1, 1))
	p.window.bytes = clusterPublishHoldBytes
	require.True(t, p.heldBehindWindow())
	require.True(t, p.waitAtIdle(), "arms the hold")
	require.NotNil(t, p.gatherSignal())
	require.True(t, p.waitAtIdle(), "still within the hold")
	p.resetGather()

	p.wireBytes = 1 << 20
	require.False(t, p.heldBehindWindow(), "a burst that cannot take one more message goes out")
	p.wireBytes = 3 << 10
	p.items = make([]clusterPublishItem, 64)
	require.False(t, p.heldBehindWindow(), "a full burst goes out")
}

func TestPublishWindowReserveDepthEndsWithTheConnection(t *testing.T) {
	conn, _ := newPipeConnWithFrames(t)
	b := NewClusterBroker(&localClusterMachine{})
	b.depth.clock = (&depthClock{}).now
	srv := &Server{Broker: b}
	require.True(t, b.depth.observePublish("q", depthOf(clusterDepthHWMMessages*2, 1), 100, 1))
	w := newClusterPublishWindow()
	w.entries = []*clusterPublishBurst{windowEntry(&protocol.PublisherIdentity{}, "q", 1, 1, 10)}
	p := &clusterPublishBurst{server: srv, broker: b, conn: conn, items: make([]clusterPublishItem, 2), wireBytes: 20}
	result := make(chan bool, 1)
	go func() {
		ok, err := w.reserveDepth(p, "q")
		require.NoError(t, err)
		result <- ok
	}()
	require.Eventually(t, conn.DepthBackpressure.Load, time.Second, time.Millisecond,
		"a batch over the mark must wait for room while another is in flight")
	close(conn.Done)
	require.False(t, <-result)
	require.True(t, b.depth.idle(), "a refused batch holds nothing")
}
