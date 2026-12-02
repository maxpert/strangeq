package server

import (
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// Ten producers with 64 KiB messages, each to its own queue with a consumer, and
// a log that is slow to commit. The depth gate learns a queue's depth from
// replies, so a window must count what it has in flight or ten of them overrun
// the mark before any reply lands.
func TestPublishWindowHoldsQueueDepthUntilTheConsumerStalls(t *testing.T) {
	const producers, prime, burst = 10, 16, 200
	body := make([]byte, 64<<10)
	f := newFleet(t, producers, true)
	frozen := time.Unix(1_000_000, 0)
	var resumed atomic.Pointer[time.Time]
	f.b.depth.clock = func() time.Time {
		if start := resumed.Load(); start != nil {
			return frozen.Add(time.Since(*start))
		}
		return frozen
	}

	// Replies from a first round teach the gateway each queue's depth and consumers.
	for _, c := range f.conns {
		c.publishAll(prime, body)
	}
	f.requireAcked(10 * time.Second)

	f.ff.holdCommits()
	var senders sync.WaitGroup
	for _, c := range f.conns {
		senders.Add(1)
		go func() {
			defer senders.Done()
			c.publishAll(burst, body)
		}()
	}
	f.stable()
	for _, c := range f.conns {
		inFlight := f.ff.peak(c.queue)
		// What the first round stored, plus everything accepted and uncommitted.
		depth := prime*(64<<10) + inFlight
		require.LessOrEqual(t, depth, clusterDepthHWMBytes+(1<<20),
			"%s: the window may not carry the queue past the mark by more than one batch (%d bytes in flight)", c.queue, inFlight)
	}

	// The fake consumer only advertises its presence. It never claims a
	// message, so after checking the bound let the stall deadline advance.
	now := time.Now()
	resumed.Store(&now)
	f.ff.release()
	senders.Wait()
	f.requireAcked(20 * time.Second)
}

// A producer that is slower than the gateway sends its messages in bursts of a
// few, and the gateway idles between them. While a batch is in flight the
// window must collect those bursts behind it, as the synchronous path did while
// it waited for the reply, and send them as one batch when the reply lands, not
// each burst as a batch of its own. The hold's own deadline is pushed out of
// reach so that only the completion can release the held burst. The first
// burst alone carries clusterPublishHoldBytes, so the window holds the rest.
func TestPublishWindowCoalescesSlowBurstsBehindBatchesInFlight(t *testing.T) {
	const clump, held = 4, 3 // 12 held 64 KiB messages fit one 1 MiB batch.
	f := newFleet(t, 1, false)
	f.b.publishHoldMax = time.Hour
	c := f.conns[0]
	body := make([]byte, 64<<10)
	require.GreaterOrEqual(t, clump*len(body), clusterPublishHoldBytes)
	f.ff.holdCommits()
	c.publishAll(clump, body)
	require.Eventually(t, func() bool { return f.ff.inFlight() == 1 }, 5*time.Second, time.Millisecond,
		"a burst that finds the window empty goes out at once")
	for range held {
		c.publishAll(clump, body)
		require.Eventually(t, func() bool { return c.conn.FrameQueueBytes.Load() == 0 }, 5*time.Second, time.Millisecond,
			"the gateway reads the burst and idles")
	}
	require.Equal(t, 1, f.ff.inFlight(), "bursts behind a batch in flight are held, not sent as batches of their own")
	f.ff.release()
	f.requireAcked(10 * time.Second)
	frames, entries, _, submits := f.ff.stats()
	require.Equal(t, 2, submits, "the held bursts go out together on the completion")
	require.Equal(t, 2, frames)
	require.Equal(t, clump*(1+held), entries)
}

// Queue two windows of large publishes and hold the journal until each window
// has filled. The gateway must keep filling subsequent commits after the
// first barrier releases its slots.
func TestPublishWindowRefillsBatchesAcrossBarriersForAFastProducer(t *testing.T) {
	const commits, messagesPerBatch = 2, 15 // A 1 MiB batch fits 15 bodies plus envelope headers.
	const messages = commits * clusterWindowBatches * messagesPerBatch
	w := newWindowRig(t, nil)
	w.wf.holdCommits()
	require.GreaterOrEqual(t, cap(w.conn.FrameQueue), 3*messages)
	body := strings.Repeat("x", 64<<10)
	for range messages {
		w.send("", w.queue, body, false)
	}
	w.start()
	for range commits {
		require.Eventually(t, func() bool { return w.wf.inFlight() == clusterWindowBatches }, 5*time.Second, time.Millisecond)
		w.wf.wmu.Lock()
		w.wf.commitLocked(clusterWindowBatches)
		w.wf.wmu.Unlock()
	}
	w.requireAcked(messages)
	frames, entries, peak, submits := w.wf.stats()
	require.Equal(t, commits, frames)
	require.Equal(t, messages, entries)
	require.Equal(t, clusterWindowBatches, peak)
	require.Equal(t, commits*clusterWindowBatches, submits)
}

// With consumers draining and the queue shallow, the depth hold does not cut
// the window: it still keeps a full window of batches in flight.
func TestPublishWindowStillFillsWhenDepthIsLow(t *testing.T) {
	f := newFleet(t, 1, true)
	c := f.conns[0]
	small := make([]byte, 128)
	c.publishAll(8, small)
	f.requireAcked(10 * time.Second)

	f.ff.holdCommits()
	f.publishBatch(c, 1, 1, small)
	for i := 1; i < clusterWindowBatches; i++ {
		f.publishBatch(c, i+1, 2, small)
	}
	require.Equal(t, clusterWindowBatches, f.ff.inFlight())
	f.ff.release()
	f.requireAcked(10 * time.Second)
	require.Eventually(t, f.b.depth.idle, 5*time.Second, time.Millisecond, "settled batches give their depth share back")
}

// A batch the connection abandons gives its depth share back too.
func TestPublishWindowAbandonReleasesDepth(t *testing.T) {
	f := newFleet(t, 1, true)
	c := f.conns[0]
	f.ff.holdCommits()
	f.publishBatch(c, 1, 2, []byte("a"))
	f.b.depth.mu.Lock()
	require.Equal(t, 2, f.b.depth.inflight[c.queue].messages)
	f.b.depth.mu.Unlock()
	c.close()
	select {
	case <-c.done:
	case <-time.After(5 * time.Second):
		t.Fatal("frame processor did not exit")
	}
	require.True(t, f.b.depth.idle())
}

// idle reports that no window holds any depth.
func (t *clusterDepthTracker) idle() bool {
	t.mu.Lock()
	defer t.mu.Unlock()
	return len(t.inflight) == 0
}
