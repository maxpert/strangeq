package server

import (
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// Ten producers with 64 KiB messages, each to its own queue with a consumer, and
// a log that is slow to commit. The depth gate learns a queue's depth from
// replies, so a window must count what it has in flight or ten of them overrun
// the mark before any reply lands.
func TestPublishWindowHoldsQueueDepthAtTheMarkWhileConsumersDrain(t *testing.T) {
	const producers, prime, burst = 10, 16, 200
	body := make([]byte, 64<<10)
	f := newFleet(t, producers, true, true)
	frozen := time.Unix(1_000_000, 0)
	f.b.depth.clock = func() time.Time { return frozen }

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

	f.ff.release()
	senders.Wait()
	f.requireAcked(20 * time.Second)
}

// recordsPerMessage publishes messages 64 KiB messages, in clumps, to one
// connection over a journal that syncs for 2 ms, and returns the batches the
// journal saw per message and, when the connection used its window, how many
// batches each commit carried.
func recordsPerMessage(t *testing.T, windowed bool, messages, clump int, gap time.Duration) (perMessage, perCommit float64) {
	t.Helper()
	f := newFleet(t, 1, windowed, false)
	f.ff.groupCommits(t)
	f.conns[0].publishPaced(messages, clump, make([]byte, 64<<10), gap)
	f.requireAcked(30 * time.Second)
	commits, _, _, submits := f.ff.stats()
	records := float64(submits) + float64(f.ff.syncBatches.Load())
	if commits == 0 {
		return records / float64(messages), 0
	}
	return records / float64(messages), float64(submits) / float64(commits)
}

// A producer that is slower than the gateway sends its messages in bursts of a
// few. The window must collect them behind the batch in flight, as the
// synchronous path did while it waited for the reply, and not send each burst
// as a batch of its own.
func TestPublishWindowCoalescesSlowBurstsBehindBatchesInFlight(t *testing.T) {
	const messages, clump = 400, 4
	const gap = 250 * time.Microsecond
	sync, _ := recordsPerMessage(t, false, messages, clump, gap)
	windowed, _ := recordsPerMessage(t, true, messages, clump, gap)
	t.Logf("batches per message: synchronous %.4f, windowed %.4f", sync, windowed)
	require.LessOrEqual(t, windowed, sync*1.25, "the window may not cut bursts smaller than the synchronous path did")
}

// A producer faster than the journal fills batches, and the window still puts
// several in each commit.
func TestPublishWindowKeepsSeveralBatchesPerCommitForAFastProducer(t *testing.T) {
	const messages = 640
	sync, _ := recordsPerMessage(t, false, messages, 1, 0)
	windowed, perCommit := recordsPerMessage(t, true, messages, 1, 0)
	t.Logf("batches per message: synchronous %.4f, windowed %.4f; windowed batches per commit %.2f", sync, windowed, perCommit)
	require.LessOrEqual(t, windowed, sync*1.1)
	require.GreaterOrEqual(t, perCommit, 1.8, "a commit carries several batches")
}

// With consumers draining and the queue shallow, the depth hold does not cut
// the window: it still keeps a full window of batches in flight.
func TestPublishWindowStillFillsWhenDepthIsLow(t *testing.T) {
	f := newFleet(t, 1, true, true)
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
	f := newFleet(t, 1, true, true)
	c := f.conns[0]
	f.ff.holdCommits()
	c.publishAll(2, []byte("a"))
	require.Eventually(t, func() bool { return f.ff.inFlight() == 1 }, 5*time.Second, time.Millisecond)
	f.b.depth.mu.Lock()
	require.Equal(t, 2, f.b.depth.inflight[c.queue].messages)
	f.b.depth.mu.Unlock()
	close(c.conn.Done)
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
