package server

import (
	"context"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/maxpert/amqp-go/internal/clusterqueue"
	"github.com/maxpert/amqp-go/protocol"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap"
)

const depthBody = 64 << 10

func (d *depthDescribe) setBacklog(ready, deadLettering, consumers uint64) {
	d.mu.Lock()
	d.info, d.err = clusterqueue.QueueInfo{Ready: ready, DeadLettering: deadLettering, Consumers: consumers}, nil
	d.mu.Unlock()
}

func backlogOf(ready, deadLettering, consumers uint64) clusterqueue.QueueInfo {
	return clusterqueue.QueueInfo{Ready: ready, DeadLettering: deadLettering, Consumers: consumers}
}

func TestClusterDepthGateArmsOnPendingDeadLetters(t *testing.T) {
	const byteMark = clusterDepthDeadLetterHWMBytes / depthBody
	cases := []struct {
		name      string
		depth     clusterqueue.QueueInfo
		bytes     int
		wantArmed bool
	}{
		{"an empty source with 600 dead letters of 64 KiB", backlogOf(0, 600, 1), depthBody, true},
		{"the byte mark exactly", backlogOf(0, byteMark, 1), depthBody, true},
		{"one under the byte mark", backlogOf(0, byteMark-1, 1), depthBody, false},
		{"the message mark of small bodies", backlogOf(0, clusterDepthDeadLetterHWMMessages, 1), 100, true},
		{"one under the message mark", backlogOf(0, clusterDepthDeadLetterHWMMessages-1, 1), 100, false},
		{"small bodies hold far more than large ones", backlogOf(0, 4*byteMark, 1), 1 << 10, false},
		{"no consumers", backlogOf(0, 4*byteMark, 0), depthBody, false},
		{"a ready queue under its own marks is not a backlog", backlogOf(10, 0, 1), depthBody, false},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			tracker, _ := newDepthTracker()
			require.Equal(t, c.wantArmed, tracker.observePublish("q", c.depth, c.bytes, 1))
		})
	}
}

func TestClusterDepthGateDeadLetterBacklogReleasesAtHalfTheMark(t *testing.T) {
	tracker, clock := newDepthTracker()
	describe := &depthDescribe{}
	require.True(t, tracker.observePublish("q", backlogOf(0, 600, 1), depthBody, 1))
	gate := tracker.newGate("q", describe.describe)
	require.True(t, gate.AtHighWaterMark())

	half := uint64(clusterDepthDeadLetterHWMBytes / depthBody / 2)
	describe.setBacklog(0, half+1, 1)
	clock.advance(clusterDepthDeadLetterStale)
	require.True(t, gate.AtHighWaterMark())
	waitDepthRefreshed(t, tracker)
	require.True(t, gate.AtHighWaterMark(), "just over half the mark holds")

	describe.setBacklog(0, half, 1)
	clock.advance(clusterDepthDeadLetterStale)
	require.True(t, gate.AtHighWaterMark())
	require.Eventually(t, func() bool { return !gate.AtHighWaterMark() }, 2*time.Second, time.Millisecond,
		"%d pending of 64 KiB is half the mark, so the gate releases", half)
}

func TestClusterDepthGateReadyArmStillHoldsWhenDeadLettersFell(t *testing.T) {
	tracker, clock := newDepthTracker()
	describe := &depthDescribe{}
	require.True(t, tracker.observePublish("q", backlogOf(clusterDepthHWMMessages, 600, 1), depthBody, 1))
	gate := tracker.newGate("q", describe.describe)
	describe.setBacklog(clusterDepthHWMMessages, 0, 1)
	clock.advance(clusterDepthDeadLetterStale)
	require.True(t, gate.AtHighWaterMark())
	waitDepthRefreshed(t, tracker)
	require.True(t, gate.AtHighWaterMark(), "both arms must be low to release")
}

func TestClusterDepthGateDeadLetterProgressRestartsTheStallClock(t *testing.T) {
	tracker, clock := newDepthTracker()
	describe := &depthDescribe{}
	require.True(t, tracker.observePublish("q", backlogOf(0, 4000, 1), depthBody, 1))
	gate := tracker.newGate("q", describe.describe)
	pending := uint64(4000)
	for range 5 {
		clock.advance(clusterDepthStall / 2)
		pending -= 100
		describe.setBacklog(0, pending, 1)
		require.True(t, gate.AtHighWaterMark())
		waitDepthRefreshed(t, tracker)
		require.True(t, gate.AtHighWaterMark(), "a falling backlog is progress")
	}
	clock.advance(clusterDepthStall)
	describe.setBacklog(0, pending, 1)
	require.False(t, gate.AtHighWaterMark(), "a backlog that stopped falling is a stalled consumer")
}

func TestClusterDepthGateReserveRefusesWhileDeadLettersAreOver(t *testing.T) {
	tracker, clock := newDepthTracker()
	require.True(t, tracker.observePublish("q", backlogOf(0, 600, 1), depthBody, 1))
	require.False(t, tracker.reserve("q", 1, depthBody, false), "an over backlog refuses an unforced batch")
	require.True(t, tracker.reserve("q", 1, depthBody, true), "a forced batch is always taken")
	tracker.unreserve("q", 1, depthBody)

	require.False(t, tracker.observePublish("q", backlogOf(0, 600, 0), depthBody, 1))
	require.True(t, tracker.reserve("q", 1, depthBody, false), "a queue with no consumer is never held")

	tracker.observePublish("q", backlogOf(0, 100, 1), depthBody, 1)
	require.True(t, tracker.reserve("q", 1, depthBody, false), "a backlog under the mark is taken")
	clock.advance(clusterDepthStall)
	tracker.observePublish("q", backlogOf(0, 600, 1), depthBody, 1)
	clock.advance(clusterDepthStall)
	require.True(t, tracker.reserve("q", 1, depthBody, false), "a stalled backlog opens the window as before")
}

func TestClusterDepthGateAssignmentDrainCarriesDeadLettering(t *testing.T) {
	tracker, _ := newDepthTracker()
	describe := &depthDescribe{}
	require.True(t, tracker.observePublish("q", backlogOf(0, 600, 1), depthBody, 1))
	gate := tracker.newGate("q", describe.describe)

	tracker.observeDrain("q", 3)
	tracker.mu.Lock()
	require.EqualValues(t, 600, tracker.queues["q"].deadLettering, "a claim reply doesn't know the backlog and keeps it")
	tracker.mu.Unlock()
	require.True(t, gate.AtHighWaterMark())

	tracker.observeAssignmentDrain("q", clusterqueue.AssignmentDepth{Ready: 3, DeadLettering: 200})
	tracker.mu.Lock()
	require.EqualValues(t, 200, tracker.queues["q"].deadLettering)
	require.EqualValues(t, 3, tracker.queues["q"].ready)
	tracker.mu.Unlock()
	require.False(t, gate.AtHighWaterMark(), "a push page that shows the backlog under half the mark releases the gate")
}

// depthDeadLetterFixture is a cluster broker over the real queue machine with
// a dead-lettering queue that has one consumer, so the gate applies to it.
type depthDeadLetterFixture struct {
	t           *testing.T
	b           *ClusterBroker
	srv         *Server
	state       *localClusterMachine
	queue       string
	incarnation clusterqueue.QueueID
	rejecter    clusterqueue.QueueCommand
}

func (f *depthDeadLetterFixture) submit(c clusterqueue.QueueCommand) clusterqueue.QueueResponse {
	f.t.Helper()
	data, err := clusterqueue.EncodeCommand(c)
	require.NoError(f.t, err)
	return f.send(data)
}

func (f *depthDeadLetterFixture) send(data []byte) clusterqueue.QueueResponse {
	f.t.Helper()
	reply, err := f.state.Submit(context.Background(), f.queue, data)
	require.NoError(f.t, err)
	response, err := clusterqueue.DecodeResponse(reply)
	require.NoError(f.t, err)
	require.NoError(f.t, response.Err())
	return response
}

func newDepthDeadLetterFixture(t *testing.T, queue string) *depthDeadLetterFixture {
	t.Helper()
	state := &localClusterMachine{}
	b := NewClusterBroker(state)
	f := &depthDeadLetterFixture{t: t, b: b, state: state, queue: queue,
		srv: &Server{Broker: b, Log: zap.NewNop(), Config: testConfig()}}
	declared := f.submit(clusterqueue.QueueCommand{Kind: clusterqueue.DeclareQueue, Queue: queue,
		QueueSpec: clusterqueue.QueueSpec{Durable: true, DeadLetter: &clusterqueue.DeadLetterPolicy{Exchange: "dlx"}}})
	f.incarnation = declared.Queue.Incarnation
	for session, owner := range []string{"consumer", "rejecter"} {
		f.submit(clusterqueue.QueueCommand{Kind: clusterqueue.OpenQueueSession, Queue: queue, Incarnation: f.incarnation,
			Session: clusterqueue.SessionID(session + 1), Owner: owner, Prefetch: 1, Consumer: true, Deadline: 1 << 40})
	}
	f.rejecter = clusterqueue.QueueCommand{Queue: queue, Incarnation: f.incarnation, Session: 2, Owner: "rejecter", Prefetch: 1,
		Consumer: true, Deadline: 1 << 40}
	return f
}

// reject publishes n small messages and rejects each without requeue, so n
// dead letters wait for a plan while the queue stays empty. The unjournaled test
// machine holds 48 MiB of bodies, so the backlog itself is small; the gate
// weighs it by the size of what publishers send. It publishes to the machine
// directly, so staging doesn't move the gate's average body size.
func (f *depthDeadLetterFixture) reject(n int) {
	f.t.Helper()
	body := []byte(strings.Repeat("d", 1<<10))
	r := &f.rejecter
	for range n {
		f.submit(clusterqueue.QueueCommand{Kind: clusterqueue.PublishMessage, Queue: f.queue, Incarnation: f.incarnation, Body: body})
		r.Kind, r.Sequence, r.Attempt, r.RejectedAt = clusterqueue.ClaimMessage, r.Sequence+1, 0, 0
		claimed := f.submit(*r)
		r.Kind, r.Sequence = clusterqueue.DropMessage, r.Sequence+1
		r.Attempt, r.RejectedAt = claimed.Result.Delivery.Attempt, 1700000000000000000
		f.submit(*r)
	}
}

// deliver completes dead letters first..last: each gets a destination plan and
// then the destination's copy, which frees it.
func (f *depthDeadLetterFixture) deliver(first, last uint64) {
	f.t.Helper()
	for _, step := range []func(id uint64) clusterqueue.DeadLetterUpdate{
		func(id uint64) clusterqueue.DeadLetterUpdate {
			return clusterqueue.DeadLetterUpdate{ID: id, Plan: []string{"dlq"}}
		},
		func(id uint64) clusterqueue.DeadLetterUpdate {
			return clusterqueue.DeadLetterUpdate{ID: id, Completed: "dlq"}
		},
	} {
		for id := first; id <= last; id += 32 {
			var updates []clusterqueue.DeadLetterUpdate
			for len(updates) < 32 && id+uint64(len(updates)) <= last {
				updates = append(updates, step(id+uint64(len(updates))))
			}
			data, err := clusterqueue.EncodeDeadLetterUpdates(updates)
			require.NoError(f.t, err)
			f.send(data)
		}
	}
}

func TestClusterBurstPublishGatesOnDeadLettersWhileTheQueueIsEmpty(t *testing.T) {
	f := newDepthDeadLetterFixture(t, "dl-gated")
	conn, _ := newPipeConnWithFrames(t)
	publisher := protocol.NewChannel(1, conn)
	conn.Channels.Store(publisher.ID, publisher)
	publisher.ConfirmMode.Store(true)
	body := strings.Repeat("p", depthBody)

	f.reject(300)
	// The gate weighs the backlog by a moving average of what publishers send.
	for range 40 {
		publishBurst(t, f.srv, f.b, conn, publisher.ID, f.queue, 1, body)
	}
	require.False(t, conn.DepthBackpressure.Load(), "300 pending dead letters are under the mark at 64 KiB a message")

	f.reject(300)
	publishBurst(t, f.srv, f.b, conn, publisher.ID, f.queue, 1, body)
	require.True(t, conn.DepthBackpressure.Load(), "600 pending dead letters at 64 KiB a message gate the reader while the queue itself is shallow")
	gate := conn.DepthGateValue()
	require.True(t, gate.AtHighWaterMark())

	// Deliver 344 of the 600 and the backlog is at half the mark.
	f.deliver(1, 343)
	require.True(t, gate.AtHighWaterMark(), "257 pending is above half the mark")
	f.deliver(344, 344)
	require.Eventually(t, func() bool { return !gate.AtHighWaterMark() }, 2*time.Second, time.Millisecond,
		"the gate reads the backlog from its own refresh and releases at 256 pending")
}

// Dead letters hold the gate only while they drain, and only a fall in their
// own count shows that: the source's consumers draining its Ready queue say
// nothing about them.
func TestClusterDepthGateStalledDeadLettersStopHoldingWhileTheSourceDrains(t *testing.T) {
	tracker, clock := newDepthTracker()
	describe := &depthDescribe{}
	describe.setBacklog(0, 600, 1)
	require.True(t, tracker.observePublish("q", backlogOf(0, 600, 1), depthBody, 1))
	gate := tracker.newGate("q", describe.describe)
	require.True(t, tracker.reserve("q", 1, depthBody, true))
	tracker.unreserve("q", 1, depthBody)

	clock.advance(clusterDepthStall / 2)
	tracker.observeDrain("q", 0)
	require.True(t, gate.AtHighWaterMark(), "dead letters that were just over the mark hold for the stall window")
	require.False(t, tracker.reserve("q", 1, depthBody, false))

	clock.advance(clusterDepthStall/2 + time.Millisecond)
	tracker.observeDrain("q", 0)
	require.False(t, gate.AtHighWaterMark(), "source drain is not dead-letter drain: a backlog that stopped falling stops holding")
	require.True(t, tracker.reserve("q", 1, depthBody, false), "the window opens with it")
	require.False(t, tracker.observePublish("q", backlogOf(0, 700, 1), depthBody, 1), "and a stalled backlog is not armed again")
}

func TestClusterDepthGateStalledDeadLettersLeaveTheReadyArmGating(t *testing.T) {
	tracker, clock := newDepthTracker()
	describe := &depthDescribe{}
	describe.setBacklog(clusterDepthHWMMessages*2, 600, 1)
	require.True(t, tracker.observePublish("q", backlogOf(clusterDepthHWMMessages*2, 600, 1), depthBody, 1))
	gate := tracker.newGate("q", describe.describe)
	for range 4 {
		clock.advance(clusterDepthStall / 2)
		tracker.observeDrain("q", clusterDepthHWMMessages*2)
		require.True(t, gate.AtHighWaterMark(), "a ready queue that keeps draining keeps holding, whatever the dead letters do")
		require.False(t, tracker.reserve("q", 1, 1, false))
	}
}

func TestClusterDepthGateFallingDeadLettersKeepHoldingWhileSourceIsIdle(t *testing.T) {
	tracker, clock := newDepthTracker()
	describe := &depthDescribe{}
	require.True(t, tracker.observePublish("q", backlogOf(0, 4000, 1), depthBody, 1))
	gate := tracker.newGate("q", describe.describe)
	pending := uint64(4000)
	for range 6 {
		clock.advance(clusterDepthStall / 2)
		pending -= 10
		describe.setBacklog(0, pending, 1)
		tracker.observeDrain("q", 0)
		require.True(t, gate.AtHighWaterMark())
		waitDepthRefreshed(t, tracker)
		require.True(t, gate.AtHighWaterMark(), "a backlog that keeps falling holds past the stall window")
		require.False(t, tracker.reserve("q", 1, depthBody, false))
	}
	clock.advance(clusterDepthStall * 3 / 4)
	tracker.observeAssignmentDrain("q", clusterqueue.AssignmentDepth{DeadLettering: pending - 1})
	clock.advance(clusterDepthStall / 2)
	require.True(t, gate.AtHighWaterMark(), "a push page that shows a fall is progress too")
}

// Concurrent publishers' replies reach the gateway out of order, so a reply can
// show fewer pending dead letters than one applied before it. In a backlog that
// only grows, that is noise, not dead letters leaving.
func TestClusterDepthGateReorderedRepliesOfAGrowingBacklogAreNotProgress(t *testing.T) {
	tracker, clock := newDepthTracker()
	require.True(t, tracker.observePublish("q", backlogOf(0, 600, 1), depthBody, 1))
	gate := tracker.newGate("q", (&depthDescribe{}).describe)
	pending := uint64(600)
	for range 40 {
		clock.advance(clusterDepthDeadLetterCheck / 10)
		pending += 100
		tracker.observePublish("q", backlogOf(0, pending, 1), depthBody, 1)
		tracker.observePublish("q", backlogOf(0, pending-30, 1), depthBody, 1)
	}
	require.False(t, gate.AtHighWaterMark(), "a backlog that grew for a whole stall window stops holding")
	require.False(t, tracker.observePublish("q", backlogOf(0, pending, 1), depthBody, 1))
}

// While dead letters are pending a claim reply cannot refresh the estimate, so a
// held gate describes the queue. That must not run once per millisecond.
func TestClusterDepthGateDeadLetterRefreshIsPaced(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		tracker, clock := newDepthTracker()
		describe := &depthDescribe{}
		pending := uint64(600)
		describe.setBacklog(0, pending, 1)
		require.True(t, tracker.observePublish("q", backlogOf(0, pending, 1), depthBody, 1))
		gate := tracker.newGate("q", describe.describe)

		for range clusterDepthDeadLetterStale/clusterDepthStale - 1 {
			clock.advance(clusterDepthStale)
			tracker.observeDrain("q", 0)
			require.True(t, gate.AtHighWaterMark())
		}
		synctest.Wait() // any refresh the drains started has run
		require.Zero(t, describe.calls.Load(),
			"claim replies every %s must not make a describe per %s", clusterDepthStale, clusterDepthStale)

		clock.advance(clusterDepthDeadLetterStale)
		require.True(t, gate.AtHighWaterMark())
		require.Eventually(t, func() bool { return describe.calls.Load() == 1 }, time.Second, time.Millisecond)
	})
}
