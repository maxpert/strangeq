package server

import (
	"context"
	"fmt"
	"math/rand"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/maxpert/amqp-go/internal/clusterqueue"
	"github.com/maxpert/amqp-go/protocol"
	"github.com/stretchr/testify/require"
)

// The prefetch count is a hard cap on a consumer's unacknowledged deliveries.
// RabbitMQ: https://www.rabbitmq.com/docs/consumer-prefetch, "Overview": the
// prefetch_count limits the unacknowledged deliveries of each consumer, and
// AMQP 0-9-1 basic.qos prefetch-count: "the server will send a message in
// advance if it is equal to or smaller in size than the available prefetch".
//
// Two things keep the cap. Every claim is sized from credit - holds - projected,
// and offerBatchDelivery's fence (cluster_delivery.go) refuses a handoff while
// the sent deliveries fill the credit. The fence would hide a claim-sizing bug
// from the per-delivery cap check, so the pull modes also check the gateway's
// own count: a consumer's holds never exceed its credit.
//
// This test drives several consumers through the real frame processor,
// dispatchers and state machine with interleaved ack, multiple ack, nack and
// reject (requeue and drop), ack-and-claim refills and cancel/re-consume, and
// checks the cap on every single delivery. Modes: "ackclaim" piggybacks queued
// acks on claims (ackClaimRunLimit), "frame" also settles cumulative acks with a
// claim on the frame path (ackClaimLimitLocked), "window" keeps several session
// commands in flight (issueRefillClaimLocked), and "push" has the machine assign
// pages. Push mode does not prove the fence: TestPushSettlesStayInsideTheWindowAndCredit
// is the fence's guard.
func TestPrefetchCapsUnackedDeliveriesUnderConcurrency(t *testing.T) {
	const seeds = 3
	for _, mode := range []string{"ackclaim", "frame", "window", "push"} {
		t.Run(mode, func(t *testing.T) {
			completed := 0
			for seed := int64(1); seed <= seeds; seed++ {
				t.Run(fmt.Sprintf("seed_%d", seed), func(t *testing.T) {
					runPrefetchCap(t, mode, seed)
					completed++
				})
			}
			// A skipped seed does not fail its subtest, so count the seeds that
			// reached the end of their checks.
			require.Equal(t, seeds, completed, "every seed of %s ran to completion", mode)
		})
	}
}

// frameAckClaim advertises frame-path ack-and-claim.
type frameAckClaim struct{}

func (frameAckClaim) SupportsAckAndClaim() bool { return true }

type capConsumer struct {
	tag      string
	prefetch int
	out      map[uint64]bool // wire tags delivered and not yet settled by the client
}

type capEvent struct {
	kind  uint16 // the method ID within class 60
	tag   string // consumer tag (deliver, consume-ok, cancel-ok)
	wire  uint64 // delivery tag (deliver)
	frame string
}

func runPrefetchCap(t *testing.T, mode string, seed int64) {
	const messages, consumers = 1500, 4
	var settle *settleRuntime
	var window *windowRuntime
	var push *pushRuntime
	var submitter ClusterSubmitter
	var frameAckClaims atomic.Int32 // AckAndClaim commands issued by the frame path
	switch mode {
	case "push":
		push = newPushRuntime(t, true)
		submitter = push
	case "window":
		window = newWindowRuntime()
		window.latency = 200 * time.Microsecond
		submitter = window
	default:
		settle = &settleRuntime{applies: true, latency: 100 * time.Microsecond}
		submitter = struct {
			ClusterSubmitter
			clusterAckClaimCommand
		}{clusterSubmitFunc(settle.Submit), settle}
		if mode == "frame" {
			submitter = struct {
				ClusterSubmitter
				clusterAckClaimCommand
				clusterAckClaimSupport
			}{clusterSubmitFunc(func(ctx context.Context, queue string, request []byte) ([]byte, error) {
				if command, err := clusterqueue.DecodeCommand(request); err == nil &&
					command.Kind == clusterqueue.AckAndClaim && onStack("(*ClusterBroker).settleWireRun") {
					frameAckClaims.Add(1)
				}
				return settle.Submit(ctx, queue, request)
			}), settle, frameAckClaim{}}
		}
	}
	h := newFrameHarness(t, submitter, 1)
	h.declare("cap", nil)
	h.start()

	events := make(chan capEvent, 64)
	go func() {
		defer close(events)
		for frame := range h.out {
			class, method, ok := methodIDs(frame)
			if !ok || class != 60 {
				if ok {
					events <- capEvent{frame: fmt.Sprintf("unexpected method %d.%d", class, method)}
				}
				continue
			}
			ev := capEvent{kind: method}
			switch method {
			case 60: // basic.deliver, then its header and body
				deliver := &protocol.BasicDeliverMethod{}
				if err := deliver.Deserialize(frame.Payload[4:]); err != nil {
					ev.frame = err.Error()
					break
				}
				ev.tag, ev.wire = deliver.ConsumerTag, deliver.DeliveryTag
				<-h.out
				<-h.out
			case 21, protocol.BasicCancelOK: // consumer-tag shortstr
				if n := int(frame.Payload[4]); len(frame.Payload) >= 5+n {
					ev.tag = string(frame.Payload[5 : 5+n])
				}
			}
			events <- ev
		}
	}()

	rng := rand.New(rand.NewSource(seed))
	live := map[string]*capConsumer{}
	owner := map[uint64]*capConsumer{}
	next := 0
	await := func(kind uint16, tag string, onDeliver func(capEvent)) {
		t.Helper()
		for {
			select {
			case ev := <-events:
				require.Empty(t, ev.frame)
				if ev.kind == 60 {
					onDeliver(ev)
					continue
				}
				if ev.kind == kind && (tag == "" || ev.tag == tag) {
					return
				}
			case <-time.After(10 * time.Second):
				t.Fatalf("no 60.%d for %q", kind, tag)
			}
		}
	}
	send := func(method uint16, m interface{ Serialize() ([]byte, error) }) {
		payload, err := m.Serialize()
		require.NoError(t, err)
		h.push(protocol.EncodeMethodFrameForChannel(h.ch.ID, 60, method, payload))
	}

	var delivered, requeued, cancels, maxBusy int
	var onDeliver func(capEvent)
	settleOne := func(c *capConsumer) {
		tags := make([]uint64, 0, len(c.out))
		for tag := range c.out {
			tags = append(tags, tag)
		}
		slices.Sort(tags)
		oldest := tags[0]
		switch op := rng.Intn(10); {
		case op < 4:
			send(protocol.BasicAck, &protocol.BasicAckMethod{DeliveryTag: oldest})
		case op < 6:
			// multiple=true settles every outstanding tag up to this one on the
			// channel, whichever consumer it belongs to.
			newest := tags[len(tags)-1]
			for tag, holder := range owner {
				if tag <= newest {
					delete(holder.out, tag)
					delete(owner, tag)
				}
			}
			send(protocol.BasicAck, &protocol.BasicAckMethod{DeliveryTag: newest, Multiple: true})
			return
		case op < 8:
			requeued++
			send(protocol.BasicNack, &protocol.BasicNackMethod{DeliveryTag: oldest, Requeue: true})
		case op < 9:
			send(protocol.BasicReject, &protocol.BasicRejectMethod{DeliveryTag: oldest, Requeue: true})
			requeued++
		default:
			send(protocol.BasicReject, &protocol.BasicRejectMethod{DeliveryTag: oldest})
		}
		delete(c.out, oldest)
		delete(owner, oldest)
	}
	consume := func() {
		next++
		c := &capConsumer{tag: "c" + strconv.Itoa(next), prefetch: 1 + rng.Intn(3), out: map[uint64]bool{}}
		live[c.tag] = c
		send(protocol.BasicQos, &protocol.BasicQosMethod{PrefetchCount: uint16(c.prefetch)})
		await(11, "", onDeliver)
		send(protocol.BasicConsume, &protocol.BasicConsumeMethod{Queue: "cap", ConsumerTag: c.tag})
		await(21, c.tag, onDeliver)
	}
	cancel := func(c *capConsumer) {
		send(protocol.BasicCancel, &protocol.BasicCancelMethod{ConsumerTag: c.tag})
		await(protocol.BasicCancelOK, c.tag, onDeliver)
		// The server requeued what this consumer held and ignores its late acks.
		for tag := range c.out {
			delete(owner, tag)
		}
		delete(live, c.tag)
		cancels++
	}
	onDeliver = func(ev capEvent) {
		c := live[ev.tag]
		require.NotNil(t, c, "delivery %d to unknown or cancelled consumer %q", ev.wire, ev.tag)
		c.out[ev.wire] = true
		owner[ev.wire] = c
		delivered++
		require.LessOrEqual(t, len(c.out), c.prefetch,
			"consumer %s holds %d unacked deliveries with prefetch %d (delivery %d, mode %s seed %d)",
			c.tag, len(c.out), c.prefetch, delivered, mode, seed)
		if push == nil {
			requireHoldsWithinCredit(t, h.b, mode, seed)
		}
		busy := 0
		for _, other := range live {
			if len(other.out) > 0 {
				busy++
			}
		}
		maxBusy = max(maxBusy, busy)
	}

	for range consumers {
		consume()
	}
	var published atomic.Int32
	go func() {
		for i := range messages {
			if h.b.PublishMessage("", "cap", &protocol.Message{Body: []byte("m" + strconv.Itoa(i))}) != nil {
				return
			}
			published.Add(1)
		}
	}()

	deadline := time.After(60 * time.Second)
	for delivered < messages {
		select {
		case ev := <-events:
			require.Empty(t, ev.frame)
			require.EqualValues(t, 60, ev.kind, "only deliveries are unsolicited")
			onDeliver(ev)
			c := live[ev.tag]
			// Settle at once when the window is full, otherwise sometimes keep
			// the delivery so windows stay partly occupied across consumers.
			if len(c.out) == c.prefetch || rng.Intn(3) != 0 {
				settleOne(c)
			}
			if rng.Intn(150) == 0 {
				victims := make([]string, 0, len(live))
				for tag := range live {
					victims = append(victims, tag)
				}
				slices.Sort(victims)
				cancel(live[victims[rng.Intn(len(victims))]])
				consume()
			}
		case <-deadline:
			t.Fatalf("stalled after %d deliveries (%d published)", delivered, published.Load())
		}
	}
	for _, c := range live {
		for len(c.out) > 0 {
			settleOne(c)
		}
	}

	// The premise: several consumers held deliveries at the same time, and the
	// workload reached the claim paths that keep holds + projected <= credit.
	require.GreaterOrEqual(t, maxBusy, 3, "at least three consumers held unacked deliveries at once")
	require.GreaterOrEqual(t, delivered, messages)
	require.Positive(t, requeued, "requeues ran")
	require.Positive(t, cancels, "cancel and re-consume ran")
	switch {
	case push != nil:
		require.Positive(t, h.b.PushPages(), "the machine pushed assignment pages")
	case window != nil:
		require.GreaterOrEqual(t, window.maxInflight.Load(), int32(2), "session windows kept several commands in flight")
		require.Positive(t, window.count(clusterqueue.ClaimBatch), "windowed claims ran")
	default:
		require.Positive(t, settle.count(clusterqueue.AckAndClaim), "ack-and-claim refills ran")
	}
	if mode == "frame" {
		require.Positive(t, frameAckClaims.Load(), "the frame path settled cumulative acks with a claim")
	}
}

// requireHoldsWithinCredit checks the gateway's count for every pull consumer:
// the deliveries a session holds (claimed, sent or waiting at the fence) never
// exceed the consumer's credit. The fence would keep an over-claim off the
// wire, so this is what catches a claim-sizing bug.
func requireHoldsWithinCredit(t *testing.T, b *ClusterBroker, mode string, seed int64) {
	t.Helper()
	b.mu.Lock()
	defer b.mu.Unlock()
	for id, entry := range b.consumers {
		holds, credit := entry.session.holds.Load(), entry.credit.Load()
		require.LessOrEqual(t, int64(holds), int64(credit),
			"consumer %s session holds %d deliveries with credit %d (mode %s seed %d)", id, holds, credit, mode, seed)
	}
}

// onStack reports whether a function whose name ends in suffix is on the
// calling goroutine's stack.
func onStack(suffix string) bool {
	pcs := make([]uintptr, 64)
	frames := runtime.CallersFrames(pcs[:runtime.Callers(2, pcs)])
	for {
		frame, more := frames.Next()
		if strings.HasSuffix(frame.Function, suffix) {
			return true
		}
		if !more {
			return false
		}
	}
}
