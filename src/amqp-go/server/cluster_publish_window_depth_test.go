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

// A producer slower than the gateway sends its messages in clumps of a few, so
// the gateway idles between them. Clumps that arrive while a batch is in flight
// must wait behind it and go out together on its completion: one batch per
// commit, as the synchronous path sent everything that arrived during a sync,
// and not a batch per clump. The test makes the commits, so the count does not
// depend on how fast anything runs. A round is judged only if it ended before
// clusterPublishHoldMax, after which a held clump goes out by design.
func TestPublishWindowCoalescesSlowBurstsBehindBatchesInFlight(t *testing.T) {
	const rounds, clumps, clump = 8, 3, 4 // 12 bodies of 64 KiB fill most of one 1 MiB batch
	body := make([]byte, 64<<10)
	f := newFleet(t, 1, false)
	c := f.conns[0]
	// The hold must outlast a journal sync, or the clumps that arrive during
	// one are cut into batches of their own.
	require.Greater(t, clusterPublishHoldMax, 2*f.ff.syncDelay)
	f.ff.holdCommits()
	c.publishAll(clump, body)
	require.Eventually(t, func() bool { return f.ff.inFlight() == 1 }, 5*time.Second, time.Millisecond,
		"a clump that finds the window empty goes out at once")
	judged := 0
	for round := range rounds {
		start := time.Now()
		for range clumps {
			c.publishAll(clump, body)
			c.waitProcessed(t)
		}
		held := f.ff.inFlight()
		f.ff.wmu.Lock()
		f.ff.commitLocked(len(f.ff.pending))
		f.ff.wmu.Unlock()
		if time.Since(start) >= clusterPublishHoldMax {
			t.Logf("round %d outlasted the hold, not judged", round)
			break
		}
		require.Equal(t, 1, held, "round %d: clumps that arrive behind a batch in flight wait for it", round)
		require.Eventually(t, func() bool { return f.ff.inFlight() == 1 }, 5*time.Second, time.Millisecond,
			"round %d: the held clumps go out on the completion", round)
		_, _, _, submits := f.ff.stats()
		require.Equal(t, 2+round, submits, "round %d: all %d held messages go out as one batch", round, clumps*clump)
		judged++
	}
	t.Logf("judged %d of %d rounds", judged, rounds)
	require.NotZero(t, judged, "no round ended inside the hold")
	f.ff.release()
	f.requireAcked(10 * time.Second)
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
	for i := range clusterWindowBatches {
		c.publishAll(2, small)
		require.Eventually(t, func() bool { return f.ff.inFlight() == i+1 }, 5*time.Second, time.Millisecond)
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
	c.publishAll(2, []byte("a"))
	require.Eventually(t, func() bool { return f.ff.inFlight() == 1 }, 5*time.Second, time.Millisecond)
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
