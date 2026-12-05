package server

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/maxpert/amqp-go/internal/clusterqueue"
	"github.com/maxpert/amqp-go/protocol"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap"
)

type depthClock struct{ offset atomic.Int64 }

func (c *depthClock) now() time.Time          { return time.Unix(1_000_000, c.offset.Load()) }
func (c *depthClock) advance(d time.Duration) { c.offset.Add(int64(d)) }

type depthDescribe struct {
	mu    sync.Mutex
	info  clusterqueue.QueueInfo
	err   error
	calls atomic.Int64
	block chan struct{}
}

func (d *depthDescribe) describe(_ context.Context, _ string) (clusterqueue.QueueInfo, error) {
	d.calls.Add(1)
	if d.block != nil {
		<-d.block
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.info, d.err
}

func (d *depthDescribe) set(ready, consumers uint64, err error) {
	d.mu.Lock()
	d.info, d.err = clusterqueue.QueueInfo{Ready: ready, Consumers: consumers}, err
	d.mu.Unlock()
}

func newDepthTracker() (*clusterDepthTracker, *depthClock) {
	clock := &depthClock{}
	return &clusterDepthTracker{clock: clock.now}, clock
}

func waitDepthRefreshed(t *testing.T, tracker *clusterDepthTracker) {
	t.Helper()
	require.Eventually(t, func() bool {
		tracker.mu.Lock()
		defer tracker.mu.Unlock()
		return !tracker.queues["q"].refreshing
	}, time.Second, time.Millisecond)
}

func depthOf(ready, consumers uint64) clusterqueue.QueueInfo {
	return clusterqueue.QueueInfo{Ready: ready, Consumers: consumers}
}

func TestClusterDepthGateArmsOnlyOverTheMarkWithConsumers(t *testing.T) {
	cases := []struct {
		name      string
		depth     clusterqueue.QueueInfo
		bytes     int
		wantArmed bool
	}{
		{"over the message mark", depthOf(clusterDepthHWMMessages, 1), 100, true},
		{"under the message mark", depthOf(clusterDepthHWMMessages-1, 1), 100, false},
		{"byte arm binds before the message mark", depthOf(clusterDepthHWMBytes/(64<<10), 1), 64 << 10, true},
		{"the same depth of small bodies is under the byte mark", depthOf(clusterDepthHWMBytes/(64<<10), 1), 1 << 10, false},
		{"no consumers", depthOf(clusterDepthHWMMessages*4, 0), 100, false},
		{"a reply without depth", depthOf(0, 0), 100, false},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			tracker, _ := newDepthTracker()
			require.Equal(t, c.wantArmed, tracker.observePublish("q", c.depth, c.bytes, 1))
		})
	}
}

// A session that claims in batches consumes its queue even when the machine
// counts no consumer for it, as a lone node's MQTT session does through its
// get session. The queue is unconsumed again, and paces nobody, once that
// session ends or has claimed nothing for the stall window.
func TestClusterDepthGateCountsABatchClaimingReaderAsAConsumer(t *testing.T) {
	over := depthOf(clusterDepthHWMMessages*2, 0)
	read := func(t *testing.T) (*clusterDepthTracker, *depthClock, *clusterDepthGate, context.CancelFunc) {
		tracker, clock := newDepthTracker()
		describe := &depthDescribe{}
		describe.set(over.Ready, 0, nil)
		require.False(t, tracker.observePublish("q", over, 100, 1), "nobody consumes the queue")
		reader, closeReader := context.WithCancel(context.Background())
		t.Cleanup(closeReader)
		tracker.observeDrain("q", over.Ready)
		tracker.observeReader("q", reader)
		require.True(t, tracker.observePublish("q", over, 100, 1), "a reader claiming batches is a consumer draining")
		gate := tracker.newGate("q", describe.describe)
		require.True(t, gate.AtHighWaterMark())
		reserved, _, _ := tracker.reserveOrWait("q", 1, 100, false, nil)
		require.False(t, reserved, "a publish window waits on the same estimate")
		// A refresh that reports no consumer does not open the gate.
		clock.advance(clusterDepthStale)
		require.True(t, gate.AtHighWaterMark())
		waitDepthRefreshed(t, tracker)
		require.True(t, gate.AtHighWaterMark(), "the machine's consumer count is not the only evidence")
		return tracker, clock, gate, closeReader
	}
	t.Run("until the reader ends", func(t *testing.T) {
		tracker, _, gate, closeReader := read(t)
		closeReader()
		require.False(t, gate.AtHighWaterMark(), "a closed reader consumes nothing")
		require.False(t, tracker.observePublish("q", over, 100, 1))
	})
	t.Run("until the reader stops claiming", func(t *testing.T) {
		tracker, clock, gate, _ := read(t)
		clock.advance(clusterDepthStall)
		require.False(t, gate.AtHighWaterMark(), "no claim for the stall window: the reader is stalled")
		require.False(t, tracker.observePublish("q", over, 100, 1))
	})
}

func TestClusterDepthGateClearsWithinOneProbeOnceDrained(t *testing.T) {
	tracker, clock := newDepthTracker()
	describe := &depthDescribe{}
	require.True(t, tracker.observePublish("q", depthOf(clusterDepthHWMMessages+100, 2), 100, 1))
	gate := tracker.newGate("q", describe.describe)
	require.True(t, gate.AtHighWaterMark())

	describe.set(clusterDepthLowMessages, 2, nil)
	clock.advance(clusterDepthStale)
	require.True(t, gate.AtHighWaterMark(), "the first probe past the stale mark refreshes and still holds")
	require.Eventually(t, func() bool { return !gate.AtHighWaterMark() }, 2*time.Second, time.Millisecond)
	require.False(t, gate.AtHighWaterMark(), "an open gate stays open")
}

func TestClusterDepthGateHoldsWhileDrainIsAboveLowMark(t *testing.T) {
	tracker, clock := newDepthTracker()
	describe := &depthDescribe{}
	require.True(t, tracker.observePublish("q", depthOf(clusterDepthHWMMessages, 1), 100, 1))
	gate := tracker.newGate("q", describe.describe)
	describe.set(clusterDepthLowMessages+1, 1, nil)
	for range 3 {
		clock.advance(clusterDepthStale)
		require.True(t, gate.AtHighWaterMark())
		waitDepthRefreshed(t, tracker)
	}
	require.EqualValues(t, 3, describe.calls.Load())
}

func TestClusterDepthGateByteMarkClearsAtHalfTheBytes(t *testing.T) {
	tracker, clock := newDepthTracker()
	describe := &depthDescribe{}
	full := uint64(clusterDepthHWMBytes / (64 << 10))
	require.True(t, tracker.observePublish("q", depthOf(full, 1), 64<<10, 1))
	gate := tracker.newGate("q", describe.describe)

	describe.set(full/2+1, 1, nil)
	clock.advance(clusterDepthStale)
	require.True(t, gate.AtHighWaterMark())
	waitDepthRefreshed(t, tracker)
	require.True(t, gate.AtHighWaterMark(), "just over half the byte mark holds")

	describe.set(full/2, 1, nil)
	clock.advance(clusterDepthStale)
	require.True(t, gate.AtHighWaterMark())
	require.Eventually(t, func() bool { return !gate.AtHighWaterMark() }, 2*time.Second, time.Millisecond)
}

func TestClusterDepthGateOpensWhenConsumersLeave(t *testing.T) {
	tracker, clock := newDepthTracker()
	describe := &depthDescribe{}
	require.True(t, tracker.observePublish("q", depthOf(clusterDepthHWMMessages*2, 1), 100, 1))
	gate := tracker.newGate("q", describe.describe)
	describe.set(clusterDepthHWMMessages*2, 0, nil)
	clock.advance(clusterDepthStale)
	require.True(t, gate.AtHighWaterMark())
	require.Eventually(t, func() bool { return !gate.AtHighWaterMark() }, 2*time.Second, time.Millisecond)
}

func TestClusterDepthGateReleasesAStalledConsumerAndStaysReleased(t *testing.T) {
	tracker, clock := newDepthTracker()
	describe := &depthDescribe{}
	require.True(t, tracker.observePublish("q", depthOf(clusterDepthHWMMessages*2, 1), 100, 1))
	gate := tracker.newGate("q", describe.describe)
	// The probe before the stall mark starts a refresh of the stale estimate
	// on its own goroutine. It never returns, so the release cannot be
	// waiting for it.
	describe.block = make(chan struct{})
	t.Cleanup(func() { close(describe.block) })
	clock.advance(clusterDepthStall - time.Millisecond)
	require.True(t, gate.AtHighWaterMark())
	clock.advance(time.Millisecond)
	require.False(t, gate.AtHighWaterMark(), "no drain progress for the stall window releases the gate")
	require.LessOrEqual(t, describe.calls.Load(), int64(1), "the release starts no refresh of its own")
	require.False(t, tracker.observePublish("q", depthOf(clusterDepthHWMMessages*2, 1), 100, 1),
		"a stalled queue is not gated again until it drains")
}

func TestClusterDepthGateShallowReplyRestartsTheStallClock(t *testing.T) {
	tracker, clock := newDepthTracker()
	require.True(t, tracker.observePublish("q", depthOf(clusterDepthHWMMessages*2, 1), 100, 1))
	clock.advance(10 * clusterDepthStall)
	require.False(t, tracker.observePublish("q", depthOf(clusterDepthHWMMessages*2, 1), 100, 1), "no drain seen for a long time")

	require.False(t, tracker.observePublish("q", clusterqueue.QueueInfo{}, 100, 1), "a reply without depth reports a drained queue")
	clock.advance(clusterDepthStale)
	require.True(t, tracker.observePublish("q", depthOf(clusterDepthHWMMessages*2, 1), 100, 1), "the queue filled again after draining")
	require.False(t, tracker.observePublish("unseen", clusterqueue.QueueInfo{}, 100, 1))
	tracker.mu.Lock()
	defer tracker.mu.Unlock()
	require.NotContains(t, tracker.queues, "unseen", "a shallow queue costs no entry")
}

func TestClusterDepthGateDrainProgressRestartsTheStallClock(t *testing.T) {
	tracker, clock := newDepthTracker()
	describe := &depthDescribe{}
	describe.set(clusterDepthHWMMessages*2, 1, nil)
	require.True(t, tracker.observePublish("q", depthOf(clusterDepthHWMMessages*2, 1), 100, 1))
	gate := tracker.newGate("q", describe.describe)
	for range 5 {
		clock.advance(clusterDepthStall / 2)
		tracker.observeDrain("q", clusterDepthHWMMessages*2)
		require.True(t, gate.AtHighWaterMark(), "a consumer that keeps claiming is not stalled")
	}
}

func TestClusterDepthGateRefreshErrorFailsOpen(t *testing.T) {
	tracker, clock := newDepthTracker()
	describe := &depthDescribe{}
	require.True(t, tracker.observePublish("q", depthOf(clusterDepthHWMMessages*2, 1), 100, 1))
	gate := tracker.newGate("q", describe.describe)
	describe.set(0, 0, errors.New("no leader"))
	clock.advance(clusterDepthStale)
	require.True(t, gate.AtHighWaterMark())
	require.Eventually(t, func() bool { return !gate.AtHighWaterMark() }, 2*time.Second, time.Millisecond)
	require.False(t, tracker.observePublish("q", depthOf(clusterDepthHWMMessages*2, 1), 100, 1),
		"a queue whose refresh just failed is not gated again at once")
	clock.advance(clusterDepthStall)
	tracker.observeDrain("q", clusterDepthHWMMessages*2)
	require.True(t, tracker.observePublish("q", depthOf(clusterDepthHWMMessages*2, 1), 100, 1))
}

func TestClusterDepthGateRefreshIsSingleFlight(t *testing.T) {
	tracker, clock := newDepthTracker()
	describe := &depthDescribe{block: make(chan struct{})}
	describe.set(clusterDepthHWMMessages*2, 1, nil)
	require.True(t, tracker.observePublish("q", depthOf(clusterDepthHWMMessages*2, 1), 100, 1))
	gate := tracker.newGate("q", describe.describe)
	clock.advance(clusterDepthStale)
	for range 50 {
		require.True(t, gate.AtHighWaterMark())
	}
	require.Eventually(t, func() bool { return describe.calls.Load() == 1 }, time.Second, time.Millisecond)
	close(describe.block)
	waitDepthRefreshed(t, tracker)
	require.EqualValues(t, 1, describe.calls.Load())
}

func TestClusterDepthGateForgottenQueueOpens(t *testing.T) {
	tracker, _ := newDepthTracker()
	require.True(t, tracker.observePublish("q", depthOf(clusterDepthHWMMessages*2, 1), 100, 1))
	gate := tracker.newGate("q", (&depthDescribe{}).describe)
	tracker.forget("q")
	require.False(t, gate.AtHighWaterMark())
}

func TestArmClusterDepthGateSkipsConsumingAndGatedConnections(t *testing.T) {
	b := NewClusterBroker(&localClusterMachine{})
	srv := &Server{Broker: b, Log: zap.NewNop(), Config: testConfig()}

	producer, _ := newPipeConnWithFrames(t)
	srv.armClusterDepthGate(producer, b, "q")
	require.True(t, producer.DepthBackpressure.Load())
	require.EqualValues(t, 1, srv.DepthGatedCurrent())
	first := producer.DepthGateValue()
	srv.armClusterDepthGate(producer, b, "q")
	require.Same(t, first, producer.DepthGateValue(), "a gated connection keeps its gate")
	require.EqualValues(t, 1, srv.DepthGatedCurrent())

	mixed, _ := newPipeConnWithFrames(t)
	channel := protocol.NewChannel(1, mixed)
	channel.Mutex.Lock()
	channel.Consumers["c"] = &protocol.Consumer{ID: "c", Tag: "c", Queue: "q", Messages: make(chan *protocol.Delivery, 1)}
	channel.Mutex.Unlock()
	mixed.Channels.Store(channel.ID, channel)
	srv.armClusterDepthGate(mixed, b, "q")
	require.False(t, mixed.DepthBackpressure.Load(), "a connection with a consumer is never gated")
	require.EqualValues(t, 1, srv.DepthGatedCurrent())
}

// The page reader of a queue (an MQTT session's on a lone node) opens no
// consumer in the machine, yet its publishers are paced to it once it claims.
// A basic.get reader is not a consumer: its queue paces nobody, as before.
func TestClusterQueuePublishBatchGatesOnAPageReaderAndNeverOnBasicGet(t *testing.T) {
	publish := func(b *ClusterBroker, queue string) (gate protocol.DepthGate) {
		messages := make([]*protocol.Message, clusterqueue.MaxPublishBatchMessages)
		for i := range messages {
			messages[i] = &protocol.Message{DeliveryMode: 2, Body: make([]byte, 64<<10)}
		}
		b.PublishMessageBatchResults(queue, messages, nil, 0, func(_ int, err error) { require.NoError(t, err) },
			func(g protocol.DepthGate) { gate = g })
		return gate
	}
	over := 2 * clusterDepthHWMBytes / (64 << 10) / clusterqueue.MaxPublishBatchMessages

	b, _ := depthFixture(t, "paged", false)
	for range over {
		require.Nil(t, publish(b, "paged"), "nobody reads the queue yet")
	}
	page, _, err := b.GetMessagesForGetWithIdentity(context.Background(), "paged", 4, clusterqueue.MaxClaimBatchBytes)
	require.NoError(t, err)
	require.Len(t, page, 4)
	gate := publish(b, "paged")
	require.NotNil(t, gate, "a queue over its mark whose reader claims pages gates its publisher")
	require.True(t, gate.AtHighWaterMark())

	b, _ = depthFixture(t, "polled", false)
	for range over {
		require.Nil(t, publish(b, "polled"))
		message, _, _, err := b.GetMessageForGet("polled", false)
		require.NoError(t, err)
		require.NotNil(t, message)
		message.ReleaseBody()
	}
	require.Nil(t, publish(b, "polled"), "basic.get is no consumer")
}

// When the last consumer of a queue over its mark cancels, nobody consumes it
// and its held publisher is released on the next refresh of the estimate, not
// after the stall window: that consumer's claims do not outlive it.
func TestClusterDepthGateOpensAtOnceWhenTheLastConsumerCancels(t *testing.T) {
	const queue = "canceled"
	b, _ := depthFixture(t, queue, false)
	publish := func() (gate protocol.DepthGate) {
		messages := make([]*protocol.Message, clusterqueue.MaxPublishBatchMessages)
		for i := range messages {
			messages[i] = &protocol.Message{DeliveryMode: 2, Body: make([]byte, 64<<10)}
		}
		b.PublishMessageBatchResults(queue, messages, nil, 0, func(_ int, err error) { require.NoError(t, err) },
			func(g protocol.DepthGate) { gate = g })
		return gate
	}
	for range 2 * clusterDepthHWMBytes / (64 << 10) / clusterqueue.MaxPublishBatchMessages {
		require.Nil(t, publish())
	}
	consumer, err := b.openSession(context.Background(), queue, true, 100, false)
	require.NoError(t, err)
	command := consumer.command(clusterqueue.ClaimBatch)
	command.ClaimLimit, command.ClaimBytes = 3, clusterqueue.MaxClaimBatchBytes
	reply, err := consumer.runCommand(context.Background(), command)
	require.NoError(t, err)
	require.EqualValues(t, 3, reply.Count)
	clusterqueue.ReleaseDeliveryBodies(reply.Deliveries)
	gate := publish()
	require.NotNil(t, gate, "a consumed queue over its mark gates its publisher")
	require.True(t, gate.AtHighWaterMark())

	require.NoError(t, consumer.release())
	require.Eventually(t, func() bool { return !gate.AtHighWaterMark() }, 50*time.Millisecond, time.Millisecond,
		"the publisher is released once its queue has no consumer")
}

// depthFixture is a cluster broker over the real queue machine with one
// registered consumer session, so replies carry real depth and Consumers.
func depthFixture(t *testing.T, queue string, consumers bool) (*ClusterBroker, *Server) {
	t.Helper()
	state := &localClusterMachine{}
	b := NewClusterBroker(state)
	declared, err := b.DeclareQueue(queue, true, false, false, nil)
	require.NoError(t, err)
	if consumers {
		open, err := clusterqueue.EncodeCommand(clusterqueue.QueueCommand{
			Kind: clusterqueue.OpenQueueSession, Queue: queue, Incarnation: clusterqueue.QueueID(declared.Ordinal),
			Session: 1, Owner: "consumer", Prefetch: 1, Consumer: true, Deadline: 1 << 40,
		})
		require.NoError(t, err)
		reply, err := state.Submit(context.Background(), queue, open)
		require.NoError(t, err)
		response, err := clusterqueue.DecodeResponse(reply)
		require.NoError(t, err)
		require.NoError(t, response.Err())
	}
	return b, &Server{Broker: b, Log: zap.NewNop(), Config: testConfig()}
}

func publishBurst(t *testing.T, srv *Server, b *ClusterBroker, conn *protocol.Connection, channel uint16, queue string, count int, body string) {
	t.Helper()
	burst := &clusterPublishBurst{server: srv, broker: b, conn: conn}
	for range count {
		require.NoError(t, srv.processCompleteMessageWithBurst(conn, channel, makeDurablePendingMessage("", queue, body), burst))
	}
	require.NoError(t, burst.flush())
}

func TestClusterBurstPublishGatesTheReaderOverTheMarkAndClearsOnDrain(t *testing.T) {
	const queue = "gated"
	b, srv := depthFixture(t, queue, true)
	conn, _ := newPipeConnWithFrames(t)
	publisher := protocol.NewChannel(1, conn)
	conn.Channels.Store(publisher.ID, publisher)
	publisher.ConfirmMode.Store(true)

	for range clusterDepthHWMMessages/clusterqueue.MaxPublishBatchMessages - 1 {
		publishBurst(t, srv, b, conn, publisher.ID, queue, clusterqueue.MaxPublishBatchMessages, "x")
	}
	require.False(t, conn.DepthBackpressure.Load(), "under the mark the reader is not gated")
	publishBurst(t, srv, b, conn, publisher.ID, queue, clusterqueue.MaxPublishBatchMessages, "x")
	require.True(t, conn.DepthBackpressure.Load(), "the burst that reaches the mark gates the reader")
	require.EqualValues(t, 1, srv.DepthGatedCurrent())
	gate := conn.DepthGateValue()
	require.True(t, gate.AtHighWaterMark())

	_, err := b.PurgeQueue(queue)
	require.NoError(t, err)
	require.Eventually(t, func() bool { return !gate.AtHighWaterMark() }, 2*time.Second, time.Millisecond,
		"the gate reads the drain from its own refresh")

	parked := make(chan bool, 1)
	go func() { parked <- srv.parkReaderWhileDepthBackpressured(conn) }()
	select {
	case probing := <-parked:
		require.False(t, probing)
	case <-time.After(2 * time.Second):
		t.Fatal("the reader stayed parked on an open gate")
	}
	require.False(t, conn.DepthBackpressure.Load())
	require.EqualValues(t, 0, srv.DepthGatedCurrent())
}

func TestClusterBurstPublishGatesOnBytesBeforeMessages(t *testing.T) {
	const queue = "gated-bytes"
	b, srv := depthFixture(t, queue, true)
	conn, _ := newPipeConnWithFrames(t)
	publisher := protocol.NewChannel(1, conn)
	conn.Channels.Store(publisher.ID, publisher)
	publisher.ConfirmMode.Store(true)

	body := strings.Repeat("b", 64<<10)
	const marks = clusterDepthHWMBytes / (64 << 10)
	for i := 0; i < marks; i += 8 {
		require.False(t, conn.DepthBackpressure.Load(), "gated early at %d messages", i)
		publishBurst(t, srv, b, conn, publisher.ID, queue, 8, body)
	}
	require.True(t, conn.DepthBackpressure.Load(), "%d messages of 64 KiB reach the byte mark long before the message mark", marks)
}

func TestClusterBurstPublishNeverGatesWithoutConsumers(t *testing.T) {
	const queue = "no-consumers"
	b, srv := depthFixture(t, queue, false)
	conn, _ := newPipeConnWithFrames(t)
	publisher := protocol.NewChannel(1, conn)
	conn.Channels.Store(publisher.ID, publisher)
	publisher.ConfirmMode.Store(true)
	for range 2 * clusterDepthHWMMessages / clusterqueue.MaxPublishBatchMessages {
		publishBurst(t, srv, b, conn, publisher.ID, queue, clusterqueue.MaxPublishBatchMessages, "x")
	}
	require.False(t, conn.DepthBackpressure.Load())
}

func TestClusterSinglePublishGatesAndAsyncConfirmReturnsTheGate(t *testing.T) {
	const queue = "singles"
	b, srv := depthFixture(t, queue, true)
	conn, _ := newPipeConnWithFrames(t)
	for i := range clusterDepthHWMMessages {
		gated, err := b.publishMessageDepth("", queue, &protocol.Message{Body: []byte("x")}, nil, newCapacityWaiter(nil), nil)
		require.NoError(t, err)
		if i < clusterDepthHWMMessages-1 {
			require.Empty(t, gated)
			continue
		}
		require.Equal(t, queue, gated)
		srv.armClusterDepthGate(conn, b, gated)
	}
	require.True(t, conn.DepthBackpressure.Load())

	_, gate, err := b.PublishMessageAsyncConfirm("", queue, &protocol.Message{Body: []byte("x")}, nil, protocol.PublishLeaseToken{})
	require.NoError(t, err)
	require.NotNil(t, gate)
	require.True(t, gate.AtHighWaterMark())

	gate, err = b.PublishMessageAdmitted("", queue, &protocol.Message{Body: []byte("x")})
	require.NoError(t, err)
	require.Nil(t, gate, "a management publish never parks")
}

func TestClusterDepthTrackerForgetsDeletedQueues(t *testing.T) {
	const queue = "doomed"
	b, _ := depthFixture(t, queue, true)
	for range 2 {
		require.NoError(t, b.PublishMessage("", queue, &protocol.Message{Body: []byte("x")}))
	}
	b.depth.mu.Lock()
	require.Contains(t, b.depth.queues, queue)
	b.depth.mu.Unlock()
	_, err := b.DeleteQueue(queue, false, false)
	require.NoError(t, err)
	b.depth.mu.Lock()
	defer b.depth.mu.Unlock()
	require.NotContains(t, b.depth.queues, queue, fmt.Sprint(b.depth.queues))
}

func TestClusterClaimRepliesFeedDrainProgress(t *testing.T) {
	const queue = "drained"
	b, _ := depthFixture(t, queue, true)
	clock := &depthClock{}
	b.depth.clock = clock.now
	for range 4 {
		require.NoError(t, b.PublishMessage("", queue, &protocol.Message{Body: []byte("x")}))
	}
	session, err := b.openSession(context.Background(), queue, true, 100, false)
	require.NoError(t, err)
	clock.advance(10 * clusterDepthStall)

	command := session.command(clusterqueue.ClaimBatch)
	command.ClaimLimit, command.ClaimBytes = 3, clusterqueue.MaxClaimBatchBytes
	reply, err := session.runCommand(context.Background(), command)
	require.NoError(t, err)
	require.EqualValues(t, 3, reply.Count)

	b.depth.mu.Lock()
	defer b.depth.mu.Unlock()
	entry := b.depth.queues[queue]
	require.EqualValues(t, 1, entry.ready, "the claim reply carries the depth after the claim")
	require.Equal(t, clock.now(), entry.progressAt, "delivered messages are drain progress")
}
