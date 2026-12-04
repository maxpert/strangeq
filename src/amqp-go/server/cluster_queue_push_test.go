package server

import (
	"context"
	"testing"
	"testing/synctest"
	"time"

	"github.com/maxpert/amqp-go/internal/clusterqueue"
	"github.com/maxpert/amqp-go/protocol"
	"github.com/stretchr/testify/require"
)

type queuePushRig struct {
	t     *testing.T
	b     *ClusterBroker
	rt    *pushRuntime
	queue string
}

func newQueuePushRig(t *testing.T, bodies ...string) *queuePushRig {
	t.Helper()
	rt := newPushRuntime(t, true)
	r := &queuePushRig{t: t, b: NewClusterBroker(rt), rt: rt, queue: "\x00mqtt.push-test"}
	_, err := r.b.DeclareQueue(r.queue, true, false, false, nil)
	require.NoError(t, err)
	for _, body := range bodies {
		require.NoError(t, r.b.PublishMessage("", r.queue, &protocol.Message{Body: []byte(body), DeliveryMode: 2}))
	}
	return r
}

// open opens a push session whose ready hook signals the returned channel.
func (r *queuePushRig) open(credit uint32) (*ClusterQueuePush, <-chan struct{}) {
	r.t.Helper()
	ready := make(chan struct{}, 1)
	push, err := r.b.OpenQueuePush(r.t.Context(), r.queue, credit, func() {
		select {
		case ready <- struct{}{}:
		default:
		}
	})
	require.NoError(r.t, err)
	r.t.Cleanup(func() {
		ctx, cancel := clusterContext()
		defer cancel()
		_ = push.Close(ctx)
	})
	return push, ready
}

type pushRead struct {
	tag         uint64
	body        string
	redelivered bool
}

// read reads until it has n deliveries, waiting on the ready hook between
// reads, and fails if they don't come within a second.
func (r *queuePushRig) read(push *ClusterQueuePush, ready <-chan struct{}, n int) []pushRead {
	r.t.Helper()
	var out []pushRead
	deadline := time.After(time.Second)
	for len(out) < n {
		page, err := push.Read(r.t.Context(), 1000, clusterqueue.MaxClaimBatchBytes)
		require.NoError(r.t, err)
		for _, m := range page {
			out = append(out, pushRead{tag: m.Message.DeliveryTag, body: string(m.Message.Body), redelivered: m.Message.Redelivered})
			m.Message.ReleaseBody()
		}
		if len(page) != 0 {
			continue
		}
		select {
		case <-ready:
		case <-deadline:
			r.t.Fatalf("read %d of %d deliveries", len(out), n)
		}
	}
	require.Len(r.t, out, n, "a read never returns more than was asked for here")
	return out
}

// quiet asserts that nothing more can be read for d.
func (r *queuePushRig) quiet(push *ClusterQueuePush, d time.Duration, why string) {
	r.t.Helper()
	deadline := time.Now().Add(d)
	for time.Now().Before(deadline) {
		page, err := push.Read(r.t.Context(), 1000, clusterqueue.MaxClaimBatchBytes)
		require.NoError(r.t, err)
		require.Empty(r.t, page, why)
		time.Sleep(time.Millisecond)
	}
}

func (r *queuePushRig) counts() (ready, unacked uint64) {
	r.t.Helper()
	info, err := r.b.describe(context.Background(), r.queue)
	require.NoError(r.t, err)
	return info.Ready, info.Unacknowledged
}

func tagsOf(reads []pushRead) []uint64 {
	tags := make([]uint64, len(reads))
	for i, d := range reads {
		tags[i] = d.tag
	}
	return tags
}

func bodiesOf(reads []pushRead) []string {
	bodies := make([]string, len(reads))
	for i, d := range reads {
		bodies[i] = d.body
	}
	return bodies
}

// The session never holds more than its credit unsettled, every message comes
// exactly once and in order, and no claim command reaches the runtime.
func TestQueuePushHoldsAtMostItsCreditAndNeverClaims(t *testing.T) {
	const credit = 4
	want := pushBodies(14)
	r := newQueuePushRig(t, want...)
	push, ready := r.open(credit)

	var got []string
	for len(got) < len(want) {
		page := r.read(push, ready, min(credit, len(want)-len(got)))
		r.quiet(push, 20*time.Millisecond, "the credit is spent until a settlement commits")
		got = append(got, bodiesOf(page)...)
		require.NoError(t, push.Settle(clusterqueue.AckMessage, tagsOf(page)))
	}
	require.Equal(t, want, got, "every message once, in order")
	r.quiet(push, 20*time.Millisecond, "nothing is delivered twice")
	require.Eventually(t, func() bool {
		ready, unacked := r.counts()
		return ready == 0 && unacked == 0
	}, 2*time.Second, time.Millisecond)

	require.Zero(t, r.rt.countAll(claimKinds...), "no claim reaches the runtime: %v", r.rt.kinds())
	opens := 0
	for _, c := range r.rt.commands() {
		if c.Kind == clusterqueue.OpenQueueSession {
			opens++
			require.True(t, c.AutoAssign)
			require.EqualValues(t, credit, c.Prefetch, "the machine's credit is the session's")
		}
	}
	require.Equal(t, 1, opens)
	require.Zero(t, r.b.QueuedSettlementsDropped())
}

// Settle queues and returns: with every settle reply held, the settlements
// still apply and the freed credit brings the next page.
func TestQueuePushSettleDoesNotWaitForTheReply(t *testing.T) {
	const credit = 2
	r := newQueuePushRig(t, "a", "b", "c", "d")
	push, ready := r.open(credit)
	first := r.read(push, ready, credit)
	release := r.rt.holdReplies()
	t.Cleanup(release)

	settled := make(chan error, 1)
	go func() { settled <- push.Settle(clusterqueue.AckMessage, tagsOf(first)) }()
	select {
	case err := <-settled:
		require.NoError(t, err)
	case <-time.After(time.Second):
		t.Fatal("Settle waited for a held reply")
	}
	require.Equal(t, []string{"c", "d"}, bodiesOf(r.read(push, ready, credit)), "the applied settlement freed the credit")
	release()
}

// Close commits the settlements already queued and returns the rest: what was
// read and not settled comes back, redelivered and in place, to the next
// session of the queue.
func TestQueuePushCloseCommitsQueuedSettlesAndReturnsTheRest(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const credit = 8
		want := pushBodies(10)
		r := newQueuePushRig(t, want...)
		push, ready := r.open(credit)
		page := r.read(push, ready, credit)

		// Fill the pump's window with held commands, one delivery each, so the
		// next settlements stay queued behind it.
		release := r.rt.holdReplies()
		t.Cleanup(release)
		for i := range clusterSessionWindow {
			require.NoError(t, push.Settle(clusterqueue.AckMessage, tagsOf(page[i:i+1])))
			require.Eventually(t, func() bool { return int(r.rt.inflight.Load()) == i+1 }, time.Second, time.Millisecond)
		}
		queued := page[clusterSessionWindow : clusterSessionWindow+2]
		require.NoError(t, push.Settle(clusterqueue.AckMessage, tagsOf(queued)))
		synctest.Wait() // the pump is blocked on the full window
		require.EqualValues(t, clusterSessionWindow, r.rt.inflight.Load(), "the queued settlements wait for the window")

		go func() {
			time.Sleep(30 * time.Millisecond)
			release()
		}()
		ctx, cancel := clusterContext()
		defer cancel()
		require.NoError(t, push.Close(ctx))
		ready0, unacked := r.counts()
		acked := clusterSessionWindow + len(queued)
		require.EqualValues(t, len(want)-acked, ready0, "Close committed the queued settlements")
		require.Zero(t, unacked)
		require.Zero(t, r.b.QueuedSettlementsDropped())
		_, err := push.Read(t.Context(), 1, 1)
		require.Error(t, err, "a closed session reads nothing")

		next, nextReady := r.open(credit)
		again := r.read(next, nextReady, len(want)-acked)
		require.Equal(t, want[acked:], bodiesOf(again), "in place, in order")
		for i, d := range again {
			require.Equal(t, i < credit-acked, d.redelivered, "only what the closed session held is redelivered: %s", d.body)
		}
	})
}

// A lone voter has no poll to save: it keeps claims.
func TestQueuePushIsUnavailableWithoutPushAssignments(t *testing.T) {
	b := NewClusterBroker(newWindowRuntime())
	require.False(t, b.SupportsQueuePush())
	_, err := b.OpenQueuePush(t.Context(), "jobs", 4, func() {})
	require.ErrorIs(t, err, errClusterQueuePushUnavailable)

	require.True(t, NewClusterBroker(newPushRuntime(t, true)).SupportsQueuePush())
}

// gatewayRuntime is a push runtime that names its gateway process.
type gatewayRuntime struct {
	*pushRuntime
	node, boot uint64
}

func (g gatewayRuntime) Gateway() (node, boot uint64) { return g.node, g.boot }

// Every session a gateway opens carries the runtime's (node, boot), so the
// queue can release exactly that process's sessions when it is proven dead:
// a push consumer, a pull (no-ack claim) consumer, and a basic.get session.
func TestSessionOpenCarriesTheGateway(t *testing.T) {
	rt := newPushRuntime(t, true)
	b := NewClusterBroker(gatewayRuntime{pushRuntime: rt, node: 7, boot: 1_700_000_000_123_456_789})
	queue := "\x00mqtt.gateway-test"
	_, err := b.DeclareQueue(queue, true, false, false, nil)
	require.NoError(t, err)
	require.NoError(t, b.PublishMessage("", queue, &protocol.Message{Body: []byte("m0"), DeliveryMode: 2}))

	push, err := b.OpenQueuePush(t.Context(), queue, 4, func() {})
	require.NoError(t, err)
	t.Cleanup(func() {
		ctx, cancel := clusterContext()
		defer cancel()
		_ = push.Close(ctx)
	})
	pull := &protocol.Consumer{ID: "pull", NoAck: true, Messages: make(chan *protocol.Delivery, 1), Cancel: make(chan struct{}, 1)}
	require.NoError(t, b.registerConsumer(queue, pull.ID, pull))
	t.Cleanup(func() { _ = b.UnregisterConsumer(pull.ID) })
	_, _, _, err = b.GetMessageForGet(queue, false)
	require.NoError(t, err)

	want := clusterqueue.GatewayBody(clusterqueue.Gateway{Node: 7, Boot: 1_700_000_000_123_456_789})
	type open struct{ consumer, autoAssign bool }
	var opens []open
	for _, command := range rt.commands() {
		if command.Kind != clusterqueue.OpenQueueSession {
			continue
		}
		require.Equal(t, want, command.Body, "open %+v carries the gateway", command)
		opens = append(opens, open{command.Consumer, command.AutoAssign})
	}
	require.ElementsMatch(t, []open{{true, true}, {true, false}, {false, false}}, opens,
		"one push, one pull and one get session were opened")
}
