package server

import (
	"context"
	"fmt"
	"slices"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/maxpert/amqp-go/internal/clusterqueue"
	"github.com/maxpert/amqp-go/protocol"
	"github.com/stretchr/testify/require"
)

// noAckRuntime wraps the recording runtime so a test can fail or hold a
// command, and so a readiness wait can be woken by a publish.
type noAckRuntime struct {
	*settleRuntime
	// before runs ahead of every session command and may fail it.
	before func(ctx context.Context, c clusterqueue.QueueCommand) error

	mu   sync.Mutex
	wake chan struct{}
	b    *ClusterBroker
}

func newNoAckRuntime(applies bool) *noAckRuntime {
	return &noAckRuntime{settleRuntime: &settleRuntime{applies: applies}, wake: make(chan struct{})}
}

func (r *noAckRuntime) Submit(ctx context.Context, queue string, request []byte) ([]byte, error) {
	command, err := clusterqueue.DecodeCommand(request)
	if err == nil && r.before != nil {
		if err := r.before(ctx, command); err != nil {
			return nil, err
		}
	}
	reply, err := r.settleRuntime.Submit(ctx, queue, request)
	if err == nil && (command.Kind == clusterqueue.PublishMessage || command.Kind == clusterqueue.PublishBatch) {
		r.mu.Lock()
		close(r.wake)
		r.wake = make(chan struct{})
		r.mu.Unlock()
	}
	return reply, err
}

func (r *noAckRuntime) WaitQueueReady(ctx context.Context, queue string, _ clusterqueue.QueueID) error {
	for {
		r.mu.Lock()
		wake := r.wake
		r.mu.Unlock()
		if info, err := r.b.describe(ctx, queue); err == nil && info.Ready != 0 {
			return nil
		}
		select {
		case <-wake:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
}

func newNoAckBroker(t *testing.T, submitter ClusterSubmitter, bodies int) *ClusterBroker {
	t.Helper()
	b := NewClusterBroker(submitter)
	_, err := b.DeclareQueue("jobs", true, false, false, nil)
	require.NoError(t, err)
	for i := range bodies {
		require.NoError(t, b.PublishMessage("", "jobs", &protocol.Message{Body: fmt.Appendf(nil, "m%03d", i)}))
	}
	return b
}

func newNoAckConsumer(capacity int) *protocol.Consumer {
	return &protocol.Consumer{ID: "noack", NoAck: true, Messages: make(chan *protocol.Delivery, capacity), Cancel: make(chan struct{}, 1)}
}

func startNoAckConsumer(t *testing.T, b *ClusterBroker, c *protocol.Consumer) {
	t.Helper()
	require.NoError(t, b.registerConsumer("jobs", c.ID, c))
	t.Cleanup(func() { _ = b.UnregisterConsumer(c.ID) })
	b.startConsumer(c.ID)
}

func receiveNoAck(t *testing.T, c *protocol.Consumer, n int, within time.Duration) []*protocol.Delivery {
	t.Helper()
	var got []*protocol.Delivery
	deadline := time.After(within)
	for len(got) < n {
		select {
		case d := <-c.Messages:
			got = append(got, d)
		case <-deadline:
			t.Fatalf("received %d of %d deliveries within %s", len(got), n, within)
		}
	}
	return got
}

func noAckCommands(r *settleRuntime) int {
	return r.count(clusterqueue.ClaimMessage, clusterqueue.ClaimBatch, clusterqueue.AckMessage, clusterqueue.SettleBatch,
		clusterqueue.AckAndClaim, clusterqueue.DropMessage, clusterqueue.RequeueMessage)
}

func requireQueueCounts(t *testing.T, b *ClusterBroker, ready, unacked uint64) {
	t.Helper()
	require.Eventually(t, func() bool {
		info, err := b.describe(context.Background(), "jobs")
		return err == nil && info.Ready == ready && info.Unacknowledged == unacked
	}, 5*time.Second, 5*time.Millisecond, "want ready %d unacked %d", ready, unacked)
}

func TestNoAckBatchesPerPage(t *testing.T) {
	const total = 320
	rt := newNoAckRuntime(true)
	b := newNoAckBroker(t, rt, total)
	rt.b = b
	c := newNoAckConsumer(100)
	startNoAckConsumer(t, b, c)

	got := receiveNoAck(t, c, total, 10*time.Second)
	for i, d := range got {
		require.True(t, d.NoAck)
		require.Zero(t, d.DeliveryTag)
		require.Equal(t, fmt.Sprintf("m%03d", i), string(d.Message.Body), "each message once, in order")
	}
	requireQueueCounts(t, b, 0, 0)
	require.LessOrEqual(t, noAckCommands(rt.settleRuntime), 12, "%d session commands", len(rt.log()))
	require.Zero(t, rt.count(clusterqueue.ClaimMessage, clusterqueue.AckMessage))
	requireSequencesConsecutive(t, rt.log())
}

func TestNoAckAckCommitsBeforeHandoff(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		rt := newNoAckRuntime(true)
		b := newNoAckBroker(t, rt, 5)
		rt.b = b
		entered, release := make(chan clusterqueue.QueueCommand, 1), make(chan struct{})
		var once sync.Once
		t.Cleanup(func() { once.Do(func() { close(release) }) })
		rt.before = func(ctx context.Context, c clusterqueue.QueueCommand) error {
			if c.Kind == clusterqueue.AckAndClaim {
				entered <- c
				<-release
			}
			return nil
		}
		c := newNoAckConsumer(10)
		startNoAckConsumer(t, b, c)

		var command clusterqueue.QueueCommand
		select {
		case command = <-entered:
		case <-time.After(5 * time.Second):
			t.Fatal("the page was never acked")
		}
		require.Len(t, command.Attempts, 5, "one command acks the whole page")
		synctest.Wait() // the dispatcher is blocked on the held ack
		require.Empty(t, c.Messages, "nothing is handed off before the ack commits")
		once.Do(func() { close(release) })

		got := receiveNoAck(t, c, 5, 5*time.Second)
		info, err := b.describe(context.Background(), "jobs")
		require.NoError(t, err)
		require.Zero(t, info.Unacknowledged, "the page was acked when it was handed off")
		require.Equal(t, "m000", string(got[0].Message.Body))
	})
}

func TestNoAckFailureBeforeAckLosesNothing(t *testing.T) {
	const total = 40
	rt := newNoAckRuntime(true)
	b := newNoAckBroker(t, rt, total)
	rt.b = b
	entered := make(chan struct{})
	var once sync.Once
	rt.before = func(ctx context.Context, c clusterqueue.QueueCommand) error {
		if c.Kind == clusterqueue.AckAndClaim {
			once.Do(func() { close(entered) })
			<-ctx.Done()
			return ctx.Err()
		}
		return nil
	}
	c := newNoAckConsumer(100)
	require.NoError(t, b.registerConsumer("jobs", c.ID, c))
	entry := b.consumers[c.ID]
	t.Cleanup(func() { _ = b.UnregisterConsumer(c.ID) })
	b.startConsumer(c.ID)

	select {
	case <-entered:
	case <-time.After(5 * time.Second):
		t.Fatal("the ack command never started")
	}
	entry.session.cancel()
	require.Eventually(t, func() bool {
		b.mu.Lock()
		defer b.mu.Unlock()
		return b.consumers[c.ID] == nil
	}, 5*time.Second, 5*time.Millisecond, "the failed consumer exits")
	require.Empty(t, c.Messages, "a page whose ack did not commit is never sent")
	requireQueueCounts(t, b, total, 0)

	seen, redelivered := map[string]bool{}, 0
	for range total {
		message, _, _, err := b.GetMessageForGetOwned("jobs", true, "verifier")
		require.NoError(t, err)
		seen[string(message.Body)] = true
		if message.Redelivered {
			redelivered++
		}
	}
	require.Len(t, seen, total, "every message is still in the queue")
	// A flight is flagged redelivered iff its client received it, as a
	// RabbitMQ queue only flags a message it delivered before. The claimed
	// page was never sent, so it comes back unflagged.
	require.Zero(t, redelivered, "the claimed page was never handed to the client")
}

func TestNoAckEmptyQueueUsesReadinessWait(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		rt := newNoAckRuntime(true)
		b := newNoAckBroker(t, rt, 0)
		rt.b = b
		c := newNoAckConsumer(10)
		startNoAckConsumer(t, b, c)

		const n = 20
		var published [n]time.Time
		latency := make([]time.Duration, 0, n)
		done := make(chan struct{})
		go func() {
			defer close(done)
			for range n {
				d := <-c.Messages
				var i int
				_, _ = fmt.Sscanf(string(d.Message.Body), "m%d", &i)
				latency = append(latency, time.Since(published[i]))
			}
		}()
		for i := range n {
			time.Sleep(37 * time.Millisecond)
			published[i] = time.Now()
			require.NoError(t, b.PublishMessage("", "jobs", &protocol.Message{Body: fmt.Appendf(nil, "m%d", i)}))
		}
		select {
		case <-done:
		case <-time.After(5 * time.Second):
			t.Fatal("not every publish was delivered")
		}
		slices.Sort(latency)
		require.Less(t, latency[n/2], 20*time.Millisecond, "p50 publish to receive, latencies %v", latency)
	})
}

func TestNoAckBorrowedPageResolvedBeforeAck(t *testing.T) {
	r := newBorrowRig(t, 2, 1<<10, packRaw, false)
	r.publish(r.orphan(), r.envs[0], r.envs[1])
	var outboxAtRead []bool
	r.df.qmu.Lock()
	r.df.onRead = func() { outboxAtRead = append(outboxAtRead, r.df.hasReleases()) }
	r.df.qmu.Unlock()
	c := r.consumer(10, true)

	for i := range 2 {
		message := nextDelivery(t, c, 3*time.Second)
		require.NotNil(t, message)
		requireSameMessage(t, r.want[i], message)
	}
	require.Equal(t, []bool{false}, outboxAtRead,
		"the page is read once, before any of its acks queue a release for the custodian")
	require.EqualValues(t, 1, r.db.BorrowedOrphans())
	require.True(t, r.df.hasReleases())
	ready, unacked := r.counts()
	require.Zero(t, ready)
	require.Zero(t, unacked)
}

func TestNoAckHandoffNeverBlocks(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const capacity, held = 10, 7
		rt := newNoAckRuntime(true)
		b := newNoAckBroker(t, rt, 5)
		rt.b = b
		c := newNoAckConsumer(capacity)
		for range held {
			c.Messages <- &protocol.Delivery{ConsumerID: c.ID, NoAck: true}
		}
		startNoAckConsumer(t, b, c)

		require.Eventually(t, func() bool { return rt.count(clusterqueue.ClaimBatch) == 1 }, 5*time.Second, time.Millisecond)
		synctest.Wait() // the dispatcher is parked on the full handoff
		require.Zero(t, rt.count(clusterqueue.AckAndClaim, clusterqueue.AckMessage, clusterqueue.SettleBatch),
			"no room for the 5-item page: it must stay unacked")
		requireQueueCounts(t, b, 0, 5)

		for range 3 {
			<-c.Messages
		}
		require.Eventually(t, func() bool { return rt.count(clusterqueue.AckAndClaim) == 1 }, 5*time.Second, time.Millisecond)
		got := receiveNoAck(t, c, held-3+5, 5*time.Second)
		require.Equal(t, "m000", string(got[held-3].Message.Body))
		requireQueueCounts(t, b, 0, 0)
	})
}

func TestNoAckDecodeFailureLeavesPageUnacked(t *testing.T) {
	rt := newNoAckRuntime(true)
	b := newNoAckBroker(t, rt, 2)
	rt.b = b
	// A stored envelope that doesn't parse.
	require.NoError(t, b.publishMessage("", "jobs", &protocol.Message{Body: []byte("x")}, []byte{9, 0, 0, 0, 0, 0, 0},
		newCapacityWaiter(nil), nil))
	c := newNoAckConsumer(10)
	require.NoError(t, b.registerConsumer("jobs", c.ID, c))
	t.Cleanup(func() { _ = b.UnregisterConsumer(c.ID) })
	b.startConsumer(c.ID)

	require.Eventually(t, func() bool {
		b.mu.Lock()
		defer b.mu.Unlock()
		return b.consumers[c.ID] == nil
	}, 5*time.Second, 5*time.Millisecond, "a message that can't be decoded ends the consumer")
	require.Empty(t, c.Messages, "the good messages of that page are not sent either")
	require.Zero(t, rt.count(clusterqueue.AckMessage, clusterqueue.SettleBatch, clusterqueue.AckAndClaim))
	requireQueueCounts(t, b, 3, 0)
}

func TestNoAckWithoutAckClaimCapability(t *testing.T) {
	const total = 70
	rt := &settleRuntime{}
	b := newNoAckBroker(t, rt.noCapabilities(), total)
	c := newNoAckConsumer(100)
	startNoAckConsumer(t, b, c)

	got := receiveNoAck(t, c, total, 10*time.Second)
	for i, d := range got {
		require.Equal(t, fmt.Sprintf("m%03d", i), string(d.Message.Body))
	}
	requireQueueCounts(t, b, 0, 0)
	require.Zero(t, rt.count(clusterqueue.AckAndClaim), "%d session commands", len(rt.log()))
	require.Zero(t, rt.count(clusterqueue.ClaimMessage, clusterqueue.AckMessage), "%d session commands", len(rt.log()))
	require.LessOrEqual(t, noAckCommands(rt), 10, "%d session commands", len(rt.log()))
	require.NotZero(t, rt.count(clusterqueue.SettleBatch))
	requireSequencesConsecutive(t, rt.log())
}

// A one-message page for a consumer whose channel has no buffer: the ack comes
// first and the send waits for the reader.
func TestNoAckUnbufferedChannelDeliversOnePerPage(t *testing.T) {
	rt := newNoAckRuntime(true)
	b := newNoAckBroker(t, rt, 4)
	rt.b = b
	c := newNoAckConsumer(0)
	startNoAckConsumer(t, b, c)

	for i := range 4 {
		select {
		case d := <-c.Messages:
			require.Equal(t, fmt.Sprintf("m%03d", i), string(d.Message.Body))
		case <-time.After(5 * time.Second):
			t.Fatalf("delivery %d never arrived", i)
		}
	}
	requireQueueCounts(t, b, 0, 0)
	for _, command := range rt.log() {
		if command.Kind == clusterqueue.ClaimBatch || command.Kind == clusterqueue.AckAndClaim {
			require.EqualValues(t, 1, command.ClaimLimit)
		}
	}
}

// A cancel while the page waits for room leaves it unacked, and the release
// requeues it.
func TestNoAckCancelWhileWaitingForRoom(t *testing.T) {
	rt := newNoAckRuntime(true)
	b := newNoAckBroker(t, rt, 3)
	rt.b = b
	c := newNoAckConsumer(4)
	for range 3 {
		c.Messages <- &protocol.Delivery{ConsumerID: c.ID, NoAck: true}
	}
	startNoAckConsumer(t, b, c)
	require.Eventually(t, func() bool { return rt.count(clusterqueue.ClaimBatch) == 1 }, 5*time.Second, time.Millisecond)
	// As basic.cancel does: close Cancel, wait for the dispatcher, then release.
	close(c.Cancel)
	b.awaitDispatcherExit(c.ID)
	require.NoError(t, b.UnregisterConsumer(c.ID), "the cancel handler releases the session")
	require.Zero(t, rt.count(clusterqueue.AckAndClaim, clusterqueue.AckMessage, clusterqueue.SettleBatch))
	requireQueueCounts(t, b, 3, 0)
}

// A basic.cancel that lands while a page's ack is in flight lets that ack
// finish and hands the acked page off, but the dispatcher issues no further
// command: the next page is never acked, and the release requeues it.
func TestNoAckCancelStopsBeforeNextCommand(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const total = 100
		rt := newNoAckRuntime(true)
		b := newNoAckBroker(t, rt, total)
		rt.b = b
		entered, release := make(chan struct{}), make(chan struct{})
		var enteredOnce, releaseOnce sync.Once
		t.Cleanup(func() { releaseOnce.Do(func() { close(release) }) })
		rt.before = func(ctx context.Context, c clusterqueue.QueueCommand) error {
			if c.Kind == clusterqueue.AckAndClaim {
				enteredOnce.Do(func() { close(entered); <-release })
			}
			return nil
		}
		c := newNoAckConsumer(total)
		startNoAckConsumer(t, b, c)

		select {
		case <-entered:
		case <-time.After(5 * time.Second):
			t.Fatal("the first ack never started")
		}
		close(c.Cancel)
		releaseOnce.Do(func() { close(release) })
		synctest.Wait() // the dispatcher has stopped
		require.Equal(t, 1, rt.count(clusterqueue.AckAndClaim), "no command after the cancel")
		require.NoError(t, b.UnregisterConsumer(c.ID), "the cancel handler releases the session")
		require.Len(t, c.Messages, 32, "the page acked before the cancel is handed off")
		requireQueueCounts(t, b, total-32, 0)
	})
}

// An ack that the machine only partly applies hands off the settled prefix and
// ends the consumer; the rest of the page requeues.
func TestNoAckPartialAckHandsOffSettledPrefix(t *testing.T) {
	rt := newNoAckRuntime(true)
	b := newNoAckBroker(t, rt, 4)
	rt.b = b
	rt.edit = func(c *clusterqueue.QueueCommand) {
		if c.Kind == clusterqueue.AckAndClaim {
			c.Attempts = []clusterqueue.AttemptID{c.Attempts[0], c.Attempts[1], 1 << 40, c.Attempts[3]}
		}
	}
	c := newNoAckConsumer(10)
	require.NoError(t, b.registerConsumer("jobs", c.ID, c))
	t.Cleanup(func() { _ = b.UnregisterConsumer(c.ID) })
	b.startConsumer(c.ID)

	got := receiveNoAck(t, c, 2, 5*time.Second)
	require.Equal(t, "m000", string(got[0].Message.Body))
	require.Equal(t, "m001", string(got[1].Message.Body))
	require.Eventually(t, func() bool {
		b.mu.Lock()
		defer b.mu.Unlock()
		return b.consumers[c.ID] == nil
	}, 5*time.Second, 5*time.Millisecond)
	require.Empty(t, c.Messages)
	requireQueueCounts(t, b, 2, 0)
}

// An orphan whose ack can't commit is pursued, as RabbitMQ resends a pending
// settlement until it applies: the consumer is not ended and gets nothing
// meanwhile. Once acks commit again, the orphan is acked once and the next
// message is delivered.
func TestNoAckOrphanAckIsPursuedUntilItCommits(t *testing.T) {
	r := newBorrowRig(t, 1, 1<<10, packRaw, false)
	r.db.settleAttemptBound.Store(int64(20 * time.Millisecond))
	r.publish(r.orphan(), r.envs[0])
	r.df.setFailAck(true)
	c := r.consumer(10, true)
	require.Nil(t, nextDelivery(t, c, 300*time.Millisecond))
	r.db.mu.Lock()
	require.NotNil(t, r.db.consumers[c.ID], "a lost ack does not end the consumer")
	r.db.mu.Unlock()
	r.df.setFailAck(false)
	got := nextDelivery(t, c, 5*time.Second)
	require.NotNil(t, got)
	requireSameMessage(t, r.want[0], got)
	require.EqualValues(t, 1, r.db.BorrowedOrphans())
	ready, unacked := r.counts()
	require.Zero(t, ready)
	require.Zero(t, unacked)
}

// A borrowed read that can't succeed ends the consumer with the page unacked.
func TestNoAckPermanentBorrowedFailureEndsConsumer(t *testing.T) {
	r := newBorrowRig(t, 1, 1<<10, packRaw, false)
	r.publish(r.envs[0])
	r.db.cluster = struct{ ClusterSubmitter }{r.df}
	c := r.consumer(10, true)
	require.Nil(t, nextDelivery(t, c, 300*time.Millisecond))
	require.Eventually(t, func() bool {
		r.db.mu.Lock()
		defer r.db.mu.Unlock()
		return r.db.consumers[c.ID] == nil
	}, 5*time.Second, 5*time.Millisecond)
	ready, unacked := r.counts()
	require.EqualValues(t, 1, ready)
	require.Zero(t, unacked)
}
