package server

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"runtime"
	"runtime/debug"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/maxpert/amqp-go/internal/cluster"
	"github.com/maxpert/amqp-go/internal/clusterproposal"
	"github.com/maxpert/amqp-go/internal/clusterqueue"
	"github.com/maxpert/amqp-go/protocol"
	"github.com/stretchr/testify/require"
)

// pushCore is a fake leader's side of a push poll over a real assignment
// machine: a poll parks until the machine has an assignment past its cursor, a
// command applied by the runtime wakes it, and an idle poll ends with ErrEmpty.
type pushCore struct {
	state *localClusterMachine

	pmu     sync.Mutex
	changed chan struct{}
	reqs    []clusterqueue.AssignmentRequest
	at      []time.Time

	idle time.Duration // how long a poll parks before ErrEmpty; 0 parks until its context ends
	// ready, when set, replaces the queue's depth in the poll's reply.
	ready atomic.Int64
	// deadLettering is the dead-letter backlog the poll's reply reports.
	deadLettering atomic.Uint64
	// pollErr, when set, fails the poll numbered n (from 1) with its error.
	pollErr atomic.Pointer[func(n int) error]
	polls   atomic.Int32
}

func (c *pushCore) init(state *localClusterMachine) {
	c.state = state
	c.changed = make(chan struct{})
	c.ready.Store(-1)
}

func (c *pushCore) notify() {
	c.pmu.Lock()
	close(c.changed)
	c.changed = make(chan struct{})
	c.pmu.Unlock()
}

func (c *pushCore) SupportsPushAssignments() bool { return true }

func (c *pushCore) requests() []clusterqueue.AssignmentRequest {
	c.pmu.Lock()
	defer c.pmu.Unlock()
	return append([]clusterqueue.AssignmentRequest(nil), c.reqs...)
}

func (c *pushCore) PollAssignmentPage(ctx context.Context, request clusterqueue.AssignmentRequest) ([]clusterqueue.Delivery, clusterqueue.AttemptID, clusterqueue.AssignmentDepth, error) {
	n := int(c.polls.Add(1))
	c.pmu.Lock()
	c.reqs = append(c.reqs, request)
	c.at = append(c.at, time.Now())
	c.pmu.Unlock()
	if fail := c.pollErr.Load(); fail != nil {
		if err := (*fail)(n); err != nil {
			return nil, request.After, clusterqueue.AssignmentDepth{}, err
		}
	}
	var idle <-chan time.Time
	if c.idle > 0 {
		timer := time.NewTimer(c.idle)
		defer timer.Stop()
		idle = timer.C
	}
	for {
		c.pmu.Lock()
		changed := c.changed
		c.pmu.Unlock()
		c.state.mu.Lock()
		ready, err := c.state.machine.AssignmentReady(request)
		var encode func() ([]byte, error)
		if err == nil && ready {
			encode, _, err = c.state.machine.CaptureAssignmentPage(request)
		}
		c.state.mu.Unlock()
		if err != nil {
			return nil, request.After, clusterqueue.AssignmentDepth{}, err
		}
		if ready {
			data, err := encode()
			if err != nil {
				return nil, request.After, clusterqueue.AssignmentDepth{}, err
			}
			deliveries, through, err := clusterqueue.DecodeAssignmentPage(data, request)
			if err != nil {
				return nil, request.After, clusterqueue.AssignmentDepth{}, err
			}
			if len(deliveries) == 0 {
				return nil, request.After, clusterqueue.AssignmentDepth{}, clusterqueue.ErrEmpty
			}
			return deliveries, through, clusterqueue.AssignmentDepth{Ready: c.queueReady(request.Queue), DeadLettering: c.deadLettering.Load()}, nil
		}
		select {
		case <-changed:
		case <-ctx.Done():
			return nil, request.After, clusterqueue.AssignmentDepth{}, ctx.Err()
		case <-idle:
			return nil, request.After, clusterqueue.AssignmentDepth{}, clusterqueue.ErrEmpty
		}
	}
}

func (c *pushCore) queueReady(queue string) uint64 {
	if v := c.ready.Load(); v >= 0 {
		return uint64(v)
	}
	data, err := clusterqueue.EncodeCommand(clusterqueue.QueueCommand{Kind: clusterqueue.DescribeQueue, Queue: queue})
	if err != nil {
		return 0
	}
	reply, err := c.state.Submit(context.Background(), queue, data)
	if err != nil {
		return 0
	}
	result, err := clusterqueue.DecodeResponse(reply)
	if err != nil {
		return 0
	}
	return result.Queue.Ready
}

var _ clusterPushRuntime = (*pushCore)(nil)

// pushRuntime is a windowed runtime (ordered submit) that
// also answers push polls, and logs every command it sees in order.
type pushRuntime struct {
	*windowRuntime
	pushCore

	logMu sync.Mutex
	all   []clusterqueue.QueueCommand
	// openErr is returned for an AutoAssign open instead of the command being sent.
	openErr atomic.Pointer[error]
	// refusal, once set, is the reply to an AutoAssign open, which the machine
	// answers as invalid and applies nothing.
	refusal atomic.Pointer[[]byte]
}

func (p *pushRuntime) refuseOpens(t *testing.T) {
	t.Helper()
	reply := fakeRefReply(t, clusterqueue.QueueResponse{Code: "invalid-command"})
	p.refusal.Store(&reply)
}

// newPushRuntime's machine is the assignment machine when assignments is true,
// and the plain one otherwise.
func newPushRuntime(t *testing.T, assignments bool) *pushRuntime {
	t.Helper()
	r := newWindowRuntime()
	if assignments {
		r.state.machine = *NewClusterMachine()
	}
	p := &pushRuntime{windowRuntime: r}
	p.init(&r.state)
	return p
}

func (p *pushRuntime) record(request []byte) (clusterqueue.QueueCommand, bool) {
	command, err := clusterqueue.DecodeCommand(request)
	if err != nil {
		return command, false
	}
	p.logMu.Lock()
	p.all = append(p.all, command)
	p.logMu.Unlock()
	return command, true
}

func (p *pushRuntime) refusedOpen(command clusterqueue.QueueCommand) error {
	if command.Kind == clusterqueue.OpenQueueSession && command.AutoAssign {
		if err := p.openErr.Load(); err != nil {
			return *err
		}
	}
	return nil
}

func (p *pushRuntime) Submit(ctx context.Context, queue string, request []byte) ([]byte, error) {
	if command, ok := p.record(request); ok {
		if err := p.refusedOpen(command); err != nil {
			return nil, err
		}
		if reply := p.refusal.Load(); reply != nil && command.Kind == clusterqueue.OpenQueueSession && command.AutoAssign {
			return *reply, nil
		}
	}
	data, err := p.windowRuntime.Submit(ctx, queue, request)
	p.notify()
	return data, err
}

func (p *pushRuntime) SubmitOrdered(ctx context.Context, queue string, request []byte) (func(context.Context) ([]byte, error), error) {
	p.record(request)
	wait, err := p.windowRuntime.SubmitOrdered(ctx, queue, request)
	p.notify()
	return wait, err
}

func (p *pushRuntime) commands() []clusterqueue.QueueCommand {
	p.logMu.Lock()
	defer p.logMu.Unlock()
	return append([]clusterqueue.QueueCommand(nil), p.all...)
}

func (p *pushRuntime) kinds() []clusterqueue.QueueCommandKind {
	var kinds []clusterqueue.QueueCommandKind
	for _, c := range p.commands() {
		kinds = append(kinds, c.Kind)
	}
	return kinds
}

func (p *pushRuntime) countAll(kinds ...clusterqueue.QueueCommandKind) int {
	n := 0
	for _, c := range p.commands() {
		for _, k := range kinds {
			if c.Kind == k {
				n++
			}
		}
	}
	return n
}

// localPushRuntime is the push runtime of a lone process node, whose consumers
// run inline.
type localPushRuntime struct{ *pushRuntime }

func (localPushRuntime) SupportsOwnedPublishes() bool { return true }

func (r localPushRuntime) SubmitOwned(ctx context.Context, queue string, command *clusterproposal.Owned) ([]byte, error) {
	owned, err := command.Begin()
	if err != nil {
		return nil, err
	}
	defer owned.Discard()
	return r.Submit(ctx, queue, owned.Command())
}

func goroutineStacks() string {
	buf := make([]byte, 1<<22)
	return string(buf[:runtime.Stack(buf, true)])
}

var claimKinds = []clusterqueue.QueueCommandKind{clusterqueue.ClaimMessage, clusterqueue.ClaimBatch, clusterqueue.AckAndClaim}

// consumeAll consumes n messages from queue, acking each as it arrives.
func consumeAllAcked(t *testing.T, h *frameHarness, n int) []string {
	t.Helper()
	var bodies []string
	for i := 0; i < n; i++ {
		tag, body, _ := h.delivery()
		bodies = append(bodies, body)
		h.push(encodeAckFrame(t, h.ch.ID, tag, false))
	}
	return bodies
}

func pushBodies(n int) []string {
	bodies := make([]string, n)
	for i := range bodies {
		bodies[i] = fmt.Sprintf("m%02d", i)
	}
	return bodies
}

func TestPushConsumerIssuesNoClaimCommands(t *testing.T) {
	for _, tc := range []struct {
		name  string
		build func(*pushRuntime) ClusterSubmitter
	}{
		{"multi_node", func(p *pushRuntime) ClusterSubmitter { return p }},
		{"inline", func(p *pushRuntime) ClusterSubmitter { return localPushRuntime{p} }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rt := newPushRuntime(t, true)
			h := newFrameHarness(t, tc.build(rt), 4)
			h.declare("jobs", nil)
			want := pushBodies(14)
			h.publish("jobs", want...)
			h.start()
			h.consume("jobs", "reader")

			require.Equal(t, want, consumeAllAcked(t, h, len(want)), "every message once, in order")
			require.Eventually(t, func() bool {
				ready, unacked := h.counts("jobs")
				return ready == 0 && unacked == 0
			}, 2*time.Second, time.Millisecond)
			require.Zero(t, h.b.ConsumerClaimCommands())
			require.Zero(t, rt.countAll(claimKinds...), "no claim reaches the runtime: %v", rt.kinds())
			require.Positive(t, h.b.PushPages())
			require.Zero(t, h.b.QueuedSettlementsDropped())
			opens := 0
			for _, c := range rt.commands() {
				if c.Kind == clusterqueue.OpenQueueSession && c.AutoAssign {
					opens++
					require.EqualValues(t, 4, c.Prefetch, "the session registers the consumer's credit")
				}
			}
			require.Equal(t, 1, opens)
		})
	}
}

// With every settle reply held, the pump keeps at most the window's size in
// flight, and nothing past the credit reaches the client until a reply lands.
func TestPushSettlesStayInsideTheWindowAndCredit(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		rt := newPushRuntime(t, true)
		const credit = 8
		h := newFrameHarness(t, rt, credit)
		h.declare("jobs", nil)
		h.publish("jobs", pushBodies(20)...)
		h.start()
		h.consume("jobs", "reader")
		tags := h.deliveries(credit)
		h.expectQuiet(30*time.Millisecond, "the credit is spent")
		release := rt.holdReplies()
		t.Cleanup(release)

		for _, tag := range tags {
			h.push(encodeAckFrame(t, h.ch.ID, tag, false))
			time.Sleep(3 * time.Millisecond) // past the settle gather: each ack is its own command
		}
		require.Eventually(t, func() bool { return rt.inflight.Load() == clusterSessionWindow }, 2*time.Second, time.Millisecond,
			"the pump fills the window")
		h.expectQuiet(100*time.Millisecond, "the machine freed its credit, but the held settles keep the gateway's credit spent")
		require.EqualValues(t, clusterSessionWindow, rt.maxInflight.Load(), "and the window is never exceeded")
		require.Zero(t, rt.countAll(claimKinds...))

		release()
		h.deliveries(credit)
		require.Zero(t, h.b.ConsumerClaimCommands())
	})
}

// An ack frees the machine's credit, so the next page comes while a poll is
// parked, on the queue's last message too.
func TestPushAckFreesCreditWhileAPollIsParked(t *testing.T) {
	for _, tc := range []struct {
		name  string
		build func(*pushRuntime) ClusterSubmitter
	}{
		{"multi_node", func(p *pushRuntime) ClusterSubmitter { return p }},
		{"inline", func(p *pushRuntime) ClusterSubmitter { return localPushRuntime{p} }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				rt := newPushRuntime(t, true)
				h := newFrameHarness(t, tc.build(rt), 1)
				h.declare("jobs", nil)
				h.publish("jobs", "a", "b", "c")
				h.start()
				h.consume("jobs", "reader")
				for _, want := range []string{"a", "b", "c"} {
					tag, body, _ := h.delivery()
					require.Equal(t, want, body)
					h.expectQuiet(20*time.Millisecond, "prefetch 1 holds the next message back")
					h.push(encodeAckFrame(t, h.ch.ID, tag, false))
				}
				// The queue is empty and the poll is parked: the last ack commits
				// anyway, and a later publish still arrives.
				require.Eventually(t, func() bool {
					ready, unacked := h.counts("jobs")
					return ready == 0 && unacked == 0
				}, 2*time.Second, time.Millisecond, "the ack commits behind a parked poll")
				h.publish("jobs", "d")
				tag, body, _ := h.delivery()
				require.Equal(t, "d", body)
				h.push(encodeAckFrame(t, h.ch.ID, tag, false))
				require.Eventually(t, func() bool {
					ready, unacked := h.counts("jobs")
					return ready == 0 && unacked == 0
				}, 2*time.Second, time.Millisecond)
				require.Zero(t, h.b.ConsumerClaimCommands())
			})
		})
	}
}

func TestPushOpenFallsBackToClaimsOnACertainRefusal(t *testing.T) {
	rt := newPushRuntime(t, false)
	rt.refuseOpens(t) // the shard refuses assignment frames
	h := newFrameHarness(t, rt, 4)
	h.declare("jobs", nil)
	h.publish("jobs", "a", "b", "c")
	h.start()
	h.consume("jobs", "reader")

	require.Equal(t, []string{"a", "b", "c"}, consumeAllAcked(t, h, 3))
	var opens []clusterqueue.QueueCommand
	for _, c := range rt.commands() {
		if c.Kind == clusterqueue.OpenQueueSession && c.Consumer {
			opens = append(opens, c)
		}
	}
	require.Len(t, opens, 2, "the refused push open, then the pull open")
	require.True(t, opens[0].AutoAssign)
	require.EqualValues(t, 4, opens[0].Prefetch)
	require.False(t, opens[1].AutoAssign)
	require.EqualValues(t, clusterDeliveryCredit, opens[1].Prefetch)
	require.Positive(t, h.b.ConsumerClaimCommands())
	require.Zero(t, h.b.PushPages())
	require.Zero(t, rt.polls.Load(), "a pull session never polls")
}

func TestPushOpenDoesNotFallBackOnAnUncertainOutcome(t *testing.T) {
	for name, cause := range map[string]error{
		"uncertain":   fmt.Errorf("proposal lost: %w", cluster.ErrUncertain),
		"unreachable": errors.New("no leader"),
	} {
		t.Run(name, func(t *testing.T) {
			rt := newPushRuntime(t, true)
			h := newFrameHarness(t, rt, 4)
			h.declare("jobs", nil)
			err := error(cause)
			rt.openErr.Store(&err)
			ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
			defer cancel()
			_, openErr := h.b.openSession(ctx, "jobs", true, 4, true)
			require.Error(t, openErr)
			require.False(t, pushRefused(openErr))
			require.Zero(t, h.b.PushPages())
			for _, c := range rt.commands() {
				require.False(t, c.Kind == clusterqueue.OpenQueueSession && !c.AutoAssign,
					"a session whose open may have committed is never reopened with other settings")
			}
		})
	}
}

func TestPushRefusalIsCertainOnlyForTheMachinesAnswer(t *testing.T) {
	require.True(t, pushRefused(clusterqueue.ErrInvalidCommand))
	require.True(t, pushRefused(fmt.Errorf("open: %w", clusterqueue.ErrInvalidCommand)))
	require.False(t, pushRefused(nil))
	require.False(t, pushRefused(errors.New("no leader")))
	require.False(t, pushRefused(errors.Join(clusterqueue.ErrInvalidCommand, cluster.ErrUncertain)))
}

func TestPushPageCarriesReadyToTheDepthGate(t *testing.T) {
	for _, tc := range []struct {
		name  string
		build func(*pushRuntime) ClusterSubmitter
	}{
		{"multi_node", func(p *pushRuntime) ClusterSubmitter { return p }},
		{"inline", func(p *pushRuntime) ClusterSubmitter { return localPushRuntime{p} }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rt := newPushRuntime(t, true)
			rt.ready.Store(777)
			h := newFrameHarness(t, tc.build(rt), 4)
			h.declare("jobs", nil)
			h.publish("jobs", "a")
			// The gate knows the queue from a publish reply, and sees no progress.
			h.b.depth.observePublish("jobs", clusterqueue.QueueInfo{Ready: 5, Consumers: 1}, 100, 1)
			before := time.Now()
			h.start()
			h.consume("jobs", "reader")
			h.delivery()
			h.b.depth.mu.Lock()
			e := h.b.depth.queues["jobs"]
			ready, progress := e.ready, e.progressAt
			h.b.depth.mu.Unlock()
			require.EqualValues(t, 777, ready, "the page's Ready is the queue's depth")
			require.False(t, progress.Before(before), "the page counts as the consumers' progress")
		})
	}
}

// A runtime without the interface keeps the pull path, as it was.
func TestPushInterfaceAbsentKeepsThePullPath(t *testing.T) {
	rt := newPushRuntime(t, false)
	h := newFrameHarness(t, rt.windowRuntime, 4)
	h.declare("jobs", nil)
	h.publish("jobs", "a", "b")
	h.start()
	h.consume("jobs", "reader")
	require.Equal(t, []string{"a", "b"}, consumeAllAcked(t, h, 2))
	require.Positive(t, h.b.ConsumerClaimCommands())
	require.Zero(t, h.b.PushPages())
	for _, c := range rt.windowRuntime.log() {
		require.False(t, c.Kind == clusterqueue.OpenQueueSession && c.AutoAssign)
	}
}

func TestPushWindowLimitAndAssignmentRequests(t *testing.T) {
	rt := newPushRuntime(t, true)
	b := NewClusterBroker(rt)
	push := &clusterSession{broker: b, autoAssign: true, push: newPushSession(false), settles: &settleQueue{}}
	require.Equal(t, clusterSessionWindow, push.windowLimit(), "a push session's window holds settlements")
	require.Equal(t, 1, (&clusterSession{broker: b, autoAssign: true, settles: &settleQueue{}}).windowLimit(),
		"a pulled-assignment session still keeps its page cursor in step")

	command := clusterqueue.QueueCommand{Kind: clusterqueue.AckMessage}
	push.requestAssignmentPage(&command)
	require.Nil(t, command.AssignmentAfter, "a push session never asks a settlement for a page")

	local := &clusterSession{broker: NewClusterBroker(localPushRuntime{rt}), autoAssign: true, push: newPushSession(true), settles: &settleQueue{}}
	require.Equal(t, 1, local.windowLimit(), "a lone process node keeps one command in flight")
}

func TestPushPollerChainsFromTheNewestPageAndBacksOff(t *testing.T) {
	rt := newPushRuntime(t, true)
	var fails atomic.Int32
	fail := func(n int) error {
		if n >= 2 && n <= 8 {
			fails.Add(1)
			return errors.New("peer busy")
		}
		return nil
	}
	rt.pollErr.Store(&fail)
	h := newFrameHarness(t, rt, 100)
	h.declare("jobs", nil)
	h.publish("jobs", pushBodies(40)...)
	h.start()
	h.consume("jobs", "reader")
	require.Equal(t, pushBodies(40), consumeAllAcked(t, h, 40))

	reqs := rt.requests()
	var after clusterqueue.AttemptID
	for _, r := range reqs {
		require.GreaterOrEqual(t, r.After, after, "the cursor never goes back")
		after = r.After
		require.EqualValues(t, clusterqueue.MaxClaimBatchMessages, r.Limit)
		require.EqualValues(t, clusterqueue.MaxClaimBatchBytes, r.Bytes)
	}
	require.EqualValues(t, 40, after, "the last poll starts past every delivered message")

	rt.pmu.Lock()
	at := append([]time.Time(nil), rt.at...)
	rt.pmu.Unlock()
	require.EqualValues(t, 7, fails.Load())
	// Polls 2..8 failed. Poll n+1 waits at least 5 ms, doubling to 100 ms.
	delay := 5 * time.Millisecond
	for i := 2; i <= 8; i++ {
		require.GreaterOrEqual(t, at[i].Sub(at[i-1]), delay, "backoff before poll %d", i+1)
		delay = min(2*delay, 100*time.Millisecond)
	}
}

func TestPushPollEndedByTheQueueEndsTheConsumer(t *testing.T) {
	rt := newPushRuntime(t, true)
	fail := func(int) error { return clusterqueue.ErrQueueNotFound }
	rt.pollErr.Store(&fail)
	h := newFrameHarness(t, rt, 4)
	h.declare("jobs", nil)
	h.publish("jobs", "a")
	h.start()
	h.consume("jobs", "reader")
	require.Eventually(t, func() bool { return len(h.b.GetConsumers()) == 0 }, 2*time.Second, time.Millisecond,
		"an ended assignment cancels the consumer")
}

// Cancel and exit commit the queued settlements before the session stops
// (cancel) or releases (channel close).
func TestPushCancelAndCloseDrainSettlesBeforeRelease(t *testing.T) {
	for _, tc := range []struct {
		name  string
		build func(*pushRuntime) ClusterSubmitter
	}{
		{"multi_node", func(p *pushRuntime) ClusterSubmitter { return p }},
		{"inline", func(p *pushRuntime) ClusterSubmitter { return localPushRuntime{p} }},
	} {
		for _, how := range []string{"cancel", "channel_close"} {
			t.Run(tc.name+"/"+how, func(t *testing.T) {
				rt := newPushRuntime(t, true)
				h := newFrameHarness(t, tc.build(rt), 10)
				h.declare("jobs", nil)
				h.publish("jobs", "m0", "m1", "m2")
				h.start()
				h.consume("jobs", "reader")
				tags := h.deliveries(3)
				release := rt.holdReplies()
				t.Cleanup(release)
				h.push(encodeAckFrame(t, h.ch.ID, tags[0], false))
				h.push(encodeAckFrame(t, h.ch.ID, tags[1], false))
				require.Eventually(t, func() bool { return rt.inflight.Load() > 0 }, 2*time.Second, time.Millisecond)
				if how == "cancel" {
					h.cancelConsumer("reader")
				} else {
					h.closeChannel()
				}
				h.expectQuiet(150*time.Millisecond, "the answer waits for the held commits")
				require.Zero(t, rt.countAll(clusterqueue.ReleaseQueueSession), "no release before the settles commit")
				release()
				if how == "cancel" {
					h.expectMethod(60, protocol.BasicCancelOK)
				} else {
					h.expectMethod(20, 41)
				}
				end := clusterqueue.ReleaseQueueSession
				if how == "cancel" {
					end = clusterqueue.StopConsuming
				}
				kinds := rt.kinds()
				lastSettle, ended := -1, -1
				for i, k := range kinds {
					if isSettleKind(k) {
						lastSettle = i
					}
					if k == end && ended < 0 {
						ended = i
					}
				}
				require.GreaterOrEqual(t, lastSettle, 0)
				require.Greater(t, ended, lastSettle, "every queued settle precedes the %v: %v", end, kinds)
				require.Zero(t, h.b.QueuedSettlementsDropped())
				if how == "cancel" {
					// The unacked message stays with the channel until it closes.
					ready, unacked := h.counts("jobs")
					require.Zero(t, ready)
					require.EqualValues(t, 1, unacked)
					h.closeChannel()
					h.expectMethod(20, 41)
				}
				ready, unacked := h.counts("jobs")
				require.EqualValues(t, 1, ready, "only the unacked message returns")
				require.Zero(t, unacked)
			})
		}
	}
}

// RabbitMQ sets redelivered only on what reached a client. A flight the
// machine assigned that the channel never received (its poll is held here)
// goes back unflagged when the channel closes or the consumer is cancelled,
// and what the channel did receive comes back flagged.
func TestPushReturnFlagsOnlyWhatTheChannelReceived(t *testing.T) {
	for _, how := range []string{"channel_close", "cancel"} {
		t.Run(how, func(t *testing.T) {
			rt := newPushRuntime(t, true)
			h := newFrameHarness(t, rt, 2)
			h.declare("jobs", nil)
			h.publish("jobs", "m0", "m1", "m2", "m3")
			held := func(n int) error {
				if n > 1 {
					return errors.New("poll held")
				}
				return nil
			}
			rt.pollErr.Store(&held)
			h.start()
			h.consume("jobs", "reader")
			tags := h.deliveries(2)
			h.push(encodeAckFrame(t, h.ch.ID, tags[0], false))
			require.Eventually(t, func() bool {
				ready, unacked := h.counts("jobs")
				return ready == 1 && unacked == 2
			}, 2*time.Second, time.Millisecond, "the ack's freed credit assigned m2, which no poll hands over")
			if how == "cancel" {
				h.cancelConsumer("reader")
				h.expectMethod(60, protocol.BasicCancelOK)
			}
			h.closeChannel()
			h.expectMethod(20, 41)

			rt.pollErr.Store(nil)
			r := &queuePushRig{t: t, b: h.b, rt: rt, queue: "jobs"}
			next, ready := r.open(4)
			got := r.read(next, ready, 3)
			require.Equal(t, []string{"m1", "m2", "m3"}, bodiesOf(got), "in place, in order")
			for i, d := range got {
				require.Equal(t, i == 0, d.redelivered, "only what the channel received is redelivered: %s", d.body)
			}
		})
	}
}

// A second cancel folds what its channel holds into the first cancel's
// settlement session: those deliveries reached the channel, so they come
// back redelivered when it closes.
func TestPushFoldedDeliveriesComeBackRedelivered(t *testing.T) {
	rt := newPushRuntime(t, true)
	h := newFrameHarness(t, rt, 1)
	h.declare("jobs", nil)
	h.publish("jobs", "m0", "m1", "m2")
	h.start()
	for _, consumer := range []string{"first", "second"} {
		h.consume("jobs", consumer)
		h.deliveries(1)
		h.cancelConsumer(consumer)
		h.expectMethod(60, protocol.BasicCancelOK)
	}
	h.closeChannel()
	h.expectMethod(20, 41)

	r := &queuePushRig{t: t, b: h.b, rt: rt, queue: "jobs"}
	next, ready := r.open(4)
	got := r.read(next, ready, 3)
	require.Equal(t, []string{"m0", "m1", "m2"}, bodiesOf(got))
	for i, d := range got {
		require.Equal(t, i < 2, d.redelivered, "only what the channel received is redelivered: %s", d.body)
	}
}

// Only a poller and a settle pump are goroutines of a push session, and an
// inline session has neither.
func TestPushInlineModeStartsNoGoroutines(t *testing.T) {
	names := []string{"runPushPoller", "runSettlePump", "runPushResolve"}
	for _, tc := range []struct {
		name   string
		build  func(*pushRuntime) ClusterSubmitter
		inline bool
	}{
		{"multi_node", func(p *pushRuntime) ClusterSubmitter { return p }, false},
		{"inline", func(p *pushRuntime) ClusterSubmitter { return localPushRuntime{p} }, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				rt := newPushRuntime(t, true)
				h := newFrameHarness(t, tc.build(rt), 2)
				h.declare("jobs", nil)
				h.publish("jobs", pushBodies(6)...)
				h.start()
				h.consume("jobs", "reader")
				seen := map[string]bool{}
				rel := rt.holdReplies()
				for i := 0; i < 6; i++ {
					tag, _, _ := h.delivery()
					if i == 1 {
						// A held commit keeps the pump alive long enough to see it.
						h.push(encodeAckFrame(t, h.ch.ID, tag, false))
						synctest.Wait() // the pump is blocked on the held commit
						stacks := goroutineStacks()
						for _, n := range names {
							seen[n] = seen[n] || strings.Contains(stacks, n)
						}
						rel()
						continue
					}
					h.push(encodeAckFrame(t, h.ch.ID, tag, false))
					stacks := goroutineStacks()
					for _, n := range names {
						seen[n] = seen[n] || strings.Contains(stacks, n)
					}
				}
				if tc.inline {
					for _, n := range names {
						require.False(t, seen[n], "inline mode started %s", n)
					}
					return
				}
				require.True(t, seen["runPushPoller"], "a multi-node session polls from its own goroutine")
				require.True(t, seen["runSettlePump"], "and commits its settles from a pump")
			})
		})
	}
}

func TestPushSettlePumpExitsWhenIdle(t *testing.T) {
	rt := newPushRuntime(t, true)
	h := newFrameHarness(t, rt, 4)
	h.declare("jobs", nil)
	h.publish("jobs", pushBodies(4)...)
	h.start()
	h.consume("jobs", "reader")
	consumeAllAcked(t, h, 4)
	require.Eventually(t, func() bool { return !strings.Contains(goroutineStacks(), "runSettlePump") },
		2*time.Second, time.Millisecond, "the pump is on demand")
	require.Zero(t, rt.countAll(clusterqueue.AckAndClaim), "and settles only")
	h.publish("jobs", "again")
	tag, body, _ := h.delivery()
	require.Equal(t, "again", body)
	h.push(encodeAckFrame(t, h.ch.ID, tag, false))
	require.Eventually(t, func() bool {
		ready, unacked := h.counts("jobs")
		return ready == 0 && unacked == 0
	}, 2*time.Second, time.Millisecond, "a settle after the pump exited starts it again")
}

// A rejected message is dropped through the same settle pump, and a requeue is
// redelivered with the flag set and assigned again.
func TestPushRejectAndRequeueUseSettleCommands(t *testing.T) {
	rt := newPushRuntime(t, true)
	h := newFrameHarness(t, rt, 4)
	h.declare("jobs", nil)
	h.publish("jobs", "a", "b")
	h.start()
	h.consume("jobs", "reader")
	tagA, _, _ := h.delivery()
	tagB, _, _ := h.delivery()
	h.push(encodeRejectFrame(t, h.ch.ID, tagA, false))
	h.push(encodeNackFrame(t, h.ch.ID, tagB, false, true))
	tag, body, redelivered := h.delivery()
	require.Equal(t, "b", body)
	require.True(t, redelivered)
	h.push(encodeAckFrame(t, h.ch.ID, tag, false))
	require.Eventually(t, func() bool {
		ready, unacked := h.counts("jobs")
		return ready == 0 && unacked == 0
	}, 2*time.Second, time.Millisecond)
	require.Zero(t, h.b.ConsumerClaimCommands())
}

// A settle the machine can't commit ends the session, counts the loss and
// stops the pump: the message is redelivered after the release.
func TestPushSettleThatDoesNotCommitEndsTheSession(t *testing.T) {
	rt := newPushRuntime(t, true)
	h := newFrameHarness(t, rt, 4)
	h.declare("jobs", nil)
	h.publish("jobs", "a")
	h.start()
	h.consume("jobs", "reader")
	tag, _, _ := h.delivery()
	ref, ok := h.ch.ResolveWireTag(tag)
	require.True(t, ok)
	h.b.mu.Lock()
	entry := h.b.deliveries[ref.MsgID]
	entry.Attempt = 9999 // an attempt the machine never assigned
	h.b.deliveries[ref.MsgID] = entry
	h.b.mu.Unlock()
	h.push(encodeAckFrame(t, h.ch.ID, tag, false))
	require.Eventually(t, func() bool { return len(h.b.GetConsumers()) == 0 }, 2*time.Second, time.Millisecond)
	require.EqualValues(t, 1, h.b.QueuedSettlementsDropped())
	require.Eventually(t, func() bool { return !strings.Contains(goroutineStacks(), "runSettlePump") },
		2*time.Second, time.Millisecond, "a failed pump stops")
	ready, unacked := h.counts("jobs")
	require.EqualValues(t, 1, ready+unacked, "the message is not lost")
}

// RabbitMQ never cancels a consumer because its settlement was slow to commit.
// An ack whose reply outlasts several attempt bounds, and then lands, leaves the
// consumer serving: no basic.cancel, nothing counted as dropped, the ack was
// replayed with its sequence, the acked message is not delivered again and the
// next one reaches the same consumer.
func TestPushSettleSlowerThanTheRPCDeadlineKeepsTheConsumer(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const bound = 50 * time.Millisecond
		rt := newPushRuntime(t, true)
		h := newFrameHarness(t, rt, 4)
		h.b.settleAttemptBound.Store(int64(bound))
		h.declare("jobs", nil)
		h.publish("jobs", "a")
		h.start()
		h.consume("jobs", "reader")
		tag, body, _ := h.delivery()
		require.Equal(t, "a", body)

		release := rt.holdReplies()
		t.Cleanup(release)
		h.push(encodeAckFrame(t, h.ch.ID, tag, false))
		require.Eventually(t, func() bool { return rt.inflight.Load() == 1 }, 2*time.Second, time.Millisecond,
			"the ack is committed and its reply held")
		h.expectQuiet(6*bound, "a slow commit sends the client nothing, no basic.cancel")
		release()
		require.Eventually(t, func() bool { return len(rt.replayed()) >= 1 }, 2*time.Second, time.Millisecond,
			"the ack whose reply was late was sent again with its sequence")

		h.publish("jobs", "b")
		tag, body, redelivered := h.delivery()
		require.Equal(t, "b", body, "the acked message is not delivered again")
		require.False(t, redelivered)
		h.push(encodeAckFrame(t, h.ch.ID, tag, false))
		require.Eventually(t, func() bool {
			ready, unacked := h.counts("jobs")
			return ready == 0 && unacked == 0
		}, 2*time.Second, time.Millisecond)
		require.Zero(t, h.b.QueuedSettlementsDropped())
		require.Len(t, h.b.GetConsumers(), 1)
	})
}

func pushTestPage(after, through clusterqueue.AttemptID) bufferedAssignmentPage {
	page := bufferedAssignmentPage{after: after, through: through, wireBytes: 64}
	for a := after + 1; a <= through; a++ {
		page.deliveries = append(page.deliveries, clusterqueue.Delivery{Attempt: a})
	}
	return page
}

// A page that can't join the one the dispatcher hasn't taken waits for it,
// and gives up, released, once the session ends.
func TestPushHandoverWaitsForTheDispatcher(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	b := NewClusterBroker(newPushRuntime(t, true))
	s := &clusterSession{broker: b, ctx: ctx, cancel: cancel, creditWake: make(chan struct{}, 1), push: newPushSession(false)}

	require.True(t, b.handoverPushPage(s.ctx, s, pushTestPage(0, 20)))
	require.True(t, b.handoverPushPage(s.ctx, s, pushTestPage(20, 32)), "a page that fits joins the buffered one")
	require.Len(t, s.assignmentPage.deliveries, 32)

	placed := make(chan bool, 1)
	go func() { placed <- b.handoverPushPage(s.ctx, s, pushTestPage(32, 64)) }()
	select {
	case <-placed:
		t.Fatal("a full buffer took another page")
	case <-time.After(50 * time.Millisecond):
	}

	b.mu.Lock()
	page := s.takeBufferedAssignmentPage()
	require.Len(t, page.deliveries, 32)
	s.assignmentCursor = page.through
	b.mu.Unlock()
	s.push.pageTaken <- struct{}{}
	require.True(t, <-placed)
	require.EqualValues(t, 64, s.assignmentPage.through)
	require.EqualValues(t, 32, s.assignmentPage.after)

	go func() { placed <- b.handoverPushPage(s.ctx, s, pushTestPage(64, 96)) }()
	select {
	case <-placed:
		t.Fatal("a full buffer took another page")
	case <-time.After(50 * time.Millisecond):
	}
	cancel()
	require.False(t, <-placed, "an ended session takes no page")
	require.False(t, b.handoverPushPage(s.ctx, s, pushTestPage(96, 100)))
}

// basic.qos sets the prefetch of consumers created after it and leaves every
// existing consumer's prefetch unchanged.
// RabbitMQ: rabbit_channel.erl handle_method(#'basic.qos'{global = false}) only
// stores conf.consumer_prefetch, which basic.consume reads; global = true is the
// deprecated global_qos feature, disabled by default from 4.3, and then takes the
// global = false clause. https://www.rabbitmq.com/docs/consumer-prefetch, Overview:
// prefetch_count is "applied separately to each new consumer on the channel".
func TestPushQosAppliesToNewConsumersOnly(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		rt := newPushRuntime(t, true)
		h := newFrameHarness(t, rt, 1)
		h.declare("jobs", nil)
		h.publish("jobs", pushBodies(6)...)
		h.start()
		h.consume("jobs", "reader")
		h.delivery()
		h.qos(4)
		h.expectQosOK(time.Second)
		h.expectQuiet(30*time.Millisecond, "the existing consumer keeps prefetch 1")
		h.consume("jobs", "later")
		h.deliveries(4)
		h.expectQuiet(30*time.Millisecond, "the new consumer has prefetch 4")
		require.Zero(t, h.b.ConsumerClaimCommands())
	})
}

// borrowedPushRuntime serves scripted push pages of borrowed envelopes from a
// borrow rig's destination shard: page k holds attempts 32k+1..32k+32, the
// rig's envelopes rotated by k so that every page's custodian read differs, and
// a poll past the last page parks. The read of page 0 waits for gate.
type borrowedPushRuntime struct {
	*borrowerFixture
	pushCore
	rig   *borrowRig
	pages int
	first []byte
	gate  *holdGate

	concurrent, peak, reads atomic.Int32
	smu                     sync.Mutex
	stacks                  []string
}

func (r *borrowedPushRuntime) rotated(page int) []int {
	order := make([]int, len(r.rig.envs))
	for i := range order {
		order[i] = (i + page) % len(order)
	}
	return order
}

func (r *borrowedPushRuntime) PollAssignmentPage(ctx context.Context, request clusterqueue.AssignmentRequest) ([]clusterqueue.Delivery, clusterqueue.AttemptID, clusterqueue.AssignmentDepth, error) {
	r.polls.Add(1)
	r.pmu.Lock()
	r.reqs = append(r.reqs, request)
	r.pmu.Unlock()
	size := len(r.rig.envs)
	if int(request.After) >= r.pages*size {
		<-ctx.Done()
		return nil, request.After, clusterqueue.AssignmentDepth{}, ctx.Err()
	}
	ds := make([]clusterqueue.Delivery, size)
	for i, env := range r.rotated(int(request.After) / size) {
		ds[i] = clusterqueue.Delivery{Attempt: request.After + clusterqueue.AttemptID(i) + 1, Body: bytes.Clone(r.rig.envs[env])}
	}
	return ds, request.After + clusterqueue.AttemptID(size), clusterqueue.AssignmentDepth{}, nil
}

func (r *borrowedPushRuntime) QueryShard(ctx context.Context, id uint64, data []byte) ([]byte, error) {
	n := r.concurrent.Add(1)
	defer r.concurrent.Add(-1)
	for {
		p := r.peak.Load()
		if n <= p || r.peak.CompareAndSwap(p, n) {
			break
		}
	}
	r.reads.Add(1)
	r.smu.Lock()
	r.stacks = append(r.stacks, string(debug.Stack()))
	r.smu.Unlock()
	if bytes.Equal(data, r.first) {
		r.gate.wait()
	}
	return r.borrowerFixture.QueryShard(ctx, id, data)
}

// A push page's borrowed bodies are read off the dispatcher, two pages at a
// time at most, and handed over in cursor order even when a later page
// resolves first.
func TestPushBorrowedResolutionIsOffTheDispatcherBoundedAndOrdered(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const pages = 4
		rig := newBorrowRigMachine(t, 32, 64, packRaw, false, true)
		pushRuntime := &borrowedPushRuntime{borrowerFixture: rig.df, rig: rig, pages: pages, gate: newHoldGate()}
		pushRuntime.init(&rig.df.localClusterMachine)
		rig.db.cluster = pushRuntime
		t.Cleanup(pushRuntime.gate.release)
		items := make([]clusterqueue.BorrowedBodyItem, len(rig.ids))
		for i, id := range rig.ids {
			items[i] = clusterqueue.BorrowedBodyItem{DeadLetter: id, Queue: borrowedDLQ}
		}
		var err error
		pushRuntime.first, err = clusterqueue.EncodeBorrowedBodyRequest(items)
		require.NoError(t, err)

		consumer := rig.consumer(0, false)
		require.Eventually(t, func() bool { return pushRuntime.reads.Load() == 2 }, 2*time.Second, time.Millisecond,
			"two pages resolve at once")
		synctest.Wait() // both resolves are blocked on the gate
		require.EqualValues(t, 2, pushRuntime.reads.Load(), "a third page is not polled while two are in flight")
		require.EqualValues(t, 2, pushRuntime.polls.Load())
		require.Nil(t, nextDelivery(t, consumer, 50*time.Millisecond), "page 1 resolved but waits behind page 0")
		pushRuntime.smu.Lock()
		for _, stack := range pushRuntime.stacks {
			require.Contains(t, stack, "runPushResolve")
			require.NotContains(t, stack, "consumeManualBatch", "the dispatcher never reads a prefetched page's bodies")
		}
		pushRuntime.smu.Unlock()

		pushRuntime.gate.release()
		for p := 0; p < pages; p++ {
			for i, env := range pushRuntime.rotated(p) {
				message := nextDelivery(t, consumer, 5*time.Second)
				require.NotNil(t, message, "page %d delivery %d", p, i)
				require.Equal(t, rig.want[env].Body, message.Body, "page %d delivery %d is in cursor order", p, i)
			}
		}
		require.LessOrEqual(t, pushRuntime.peak.Load(), int32(clusterPushPagesInFlight))
		require.Zero(t, rig.db.ConsumerClaimCommands())
		require.EqualValues(t, pages, rig.db.PushPages())
		var after clusterqueue.AttemptID
		for _, r := range pushRuntime.requests() {
			require.GreaterOrEqual(t, r.After, after)
			after = r.After
		}
	})
}

// A settle committed by another goroutine while the dispatcher's poll is parked
// cancels that poll without leaving anything for the dispatcher to commit. The
// dispatcher polls again; it must not read the cancel as the end of the queue.
func TestPushInlinePollCancelledByAnotherGoroutinesSettleRetries(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		rt := newPushRuntime(t, true)
		h := newFrameHarness(t, localPushRuntime{rt}, 2)
		h.declare("jobs", nil)
		h.publish("jobs", pushBodies(40)...)
		h.start()
		h.consume("jobs", "reader")
		for round := 0; round < 10; round++ {
			first, _, _ := h.delivery()
			second, _, _ := h.delivery()
			h.expectQuiet(5*time.Millisecond, "prefetch 2 holds the next message back")
			h.push(encodeAckFrame(t, h.ch.ID, first, false))
			h.push(encodeNackFrame(t, h.ch.ID, second, false, true))
		}
		require.Len(t, h.b.GetConsumers(), 1, "the consumer is still registered")
		h.delivery()
	})
}

// openThenRefuse loses the first AutoAssign open with an uncertain outcome and
// answers the replay from the machine.
type openThenRefuse struct {
	*pushRuntime
	lost atomic.Bool
}

func (r *openThenRefuse) Submit(ctx context.Context, queue string, request []byte) ([]byte, error) {
	if command, err := clusterqueue.DecodeCommand(request); err == nil &&
		command.Kind == clusterqueue.OpenQueueSession && command.AutoAssign && r.lost.CompareAndSwap(false, true) {
		r.record(request)
		return nil, fmt.Errorf("proposal lost: %w", cluster.ErrUncertain)
	}
	return r.pushRuntime.Submit(ctx, queue, request)
}

// The replay of an open whose first attempt was lost can be refused by a machine
// that never saw the first one, or by one that applied it. Either way the
// session may exist, so the refusal is not certain and the gateway must not open
// a pull session next to it.
func TestPushRefusalAfterAnUncertainAttemptIsNotCertain(t *testing.T) {
	rt := &openThenRefuse{pushRuntime: newPushRuntime(t, false)}
	rt.refuseOpens(t)
	h := newFrameHarness(t, rt, 4)
	h.declare("jobs", nil)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_, err := h.b.openSession(ctx, "jobs", true, 4, true)
	require.ErrorIs(t, err, clusterqueue.ErrInvalidCommand, "the machine's answer is kept")
	require.ErrorIs(t, err, cluster.ErrUncertain)
	require.False(t, pushRefused(err))

	consumer := &protocol.Consumer{ID: "c", Tag: "c", Channel: h.ch, Queue: "jobs", PrefetchCount: 4,
		Messages: make(chan *protocol.Delivery, 4), Cancel: make(chan struct{}, 1)}
	rt.lost.Store(false)
	require.Error(t, h.b.registerConsumer("jobs", consumer.ID, consumer), "no pull session replaces a push open that may exist")
	for _, c := range rt.commands() {
		require.False(t, c.Kind == clusterqueue.OpenQueueSession && !c.AutoAssign, "a pull session was opened beside the push open")
	}
}

// A leader that trails the cluster answers a poll with ErrUnknownAttempt. The
// session is healthy, so the consumer must survive it and get its messages.
func TestPushPollStaleAnswerDoesNotEndTheConsumer(t *testing.T) {
	for _, tc := range []struct {
		name  string
		build func(*pushRuntime) ClusterSubmitter
	}{
		{"multi_node", func(p *pushRuntime) ClusterSubmitter { return p }},
		{"inline", func(p *pushRuntime) ClusterSubmitter { return localPushRuntime{p} }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rt := newPushRuntime(t, true)
			fail := func(n int) error {
				if n <= 3 {
					return clusterqueue.ErrUnknownAttempt
				}
				return nil
			}
			rt.pollErr.Store(&fail)
			h := newFrameHarness(t, tc.build(rt), 4)
			h.declare("jobs", nil)
			want := pushBodies(6)
			h.publish("jobs", want...)
			h.start()
			h.consume("jobs", "reader")
			require.Equal(t, want, consumeAllAcked(t, h, len(want)))
			require.Len(t, h.b.GetConsumers(), 1)
		})
	}
}
