package main

import (
	"context"
	"encoding/binary"
	"fmt"
	"net"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"
	"github.com/stretchr/testify/require"

	"github.com/maxpert/amqp-go/config"
	"github.com/maxpert/amqp-go/server"
)

// ============================================================================
// Multi-queue delivery liveness and the invariants that per-queue dense
// sequencing must keep.
//
// The failure mode (reproduced by TestConcurrentMultiQueueDelivery*): internal
// delivery tags are minted from one broker-global counter, but every queue's
// dispatch plane assumes its own tag space is dense. Claim walks tail one
// integer at a time up to head. With two or more queues publishing concurrently
// the tags interleave, so for each queue every tag minted by another queue is a
// permanent hole below its head. Each hole is only recognised as a hole after a
// full cold-read miss (ring miss -> read-ahead miss -> WAL ReadBatch -> WAL Read
// -> queue-name mismatch -> segment miss). Hole-crawl throughput can never
// outrun tag-mint throughput, so consumers fall permanently behind and delivery
// collapses to ~0 msg/s on every queue. Single queue is unaffected, which is why
// every published benchmark (all single-queue) missed it.
//
// Measured on a broker with the defect, using the standalone perftest harness,
// 2 queues x 3 producers/3 consumers, durable+confirm, 1 KB bodies, 12s:
// 1,668,046 published, 558 consumed (99.97% never delivered).
//
// Why the existing multi-queue tests miss it: they publish sequentially or at
// low volume, so a queue's hole count stays small enough to crawl. Holes accrue
// faster than they can be crawled only under sustained concurrent publishing to
// two or more queues, and the queue falls behind for as long as that load runs.
// So delivery is checked while every queue is still being published to, not
// after the load stops.
//
// Every wait here is a hang guard around an exact state; none bounds a rate.
// The exact drain can run indefinitely while expected identities continue to
// make progress, and fails only after inactivity.
// ============================================================================

// brokerStartupPolls, together with brokerStartupPollInterval, bounds how
// long every embedded-broker helper in this package waits for the listener
// to come up (6000 polls x 10ms, 60s). This is a listener-readiness poll
// budget, not a behavioural deadline: every behavioural deadline in these
// tests is a separate constant.
//
// A too-tight budget does not make a test fail late, it makes the test fail
// before its subject has started, and the test then reports as covered while
// never having run. Under `go test -race` or a loaded shared runner, broker
// startup takes anywhere from under 1s to over 20s, so 60s leaves a wide margin
// while a genuine hang still fails, just later.
//
// aggressiveServer (consumer_aggressive_test.go), starvationServer
// (consumer_starvation_test.go) and confBroker.startEmbedded
// (conformance_harness_test.go) share this budget, so tightening it re-arms the
// same failure for every site that reads it.
const (
	brokerStartupPolls        = 6000
	brokerStartupPollInterval = 10 * time.Millisecond
)

// mqServer starts an embedded broker rooted at dir and returns it with its URI.
// dir is persistent across a Stop/restart so durable recovery can be exercised.
func mqServer(t *testing.T, dir string) (*server.Server, string) {
	t.Helper()
	addr := freeAddr(t)
	cfg := config.DefaultConfig()
	cfg.Network.Address = addr
	cfg.Storage.Path = dir
	cfg.Server.LogLevel = "silent"

	srv, err := server.NewServerBuilder().WithConfig(cfg).Build()
	require.NoError(t, err, "server build")
	waitForListening(t, srv)
	// These tests drive hundreds of thousands of messages through an embedded
	// broker. Leaving one running would let a finished (or failed) test's load
	// bleed into the next one and distort it, so every server is torn down here
	// with a bounded Shutdown. Shutdown is idempotent and safe after a mid-test
	// Shutdown, the restart tests close srv themselves first.
	t.Cleanup(func() { testShutdownServer(t, srv) })
	return srv, fmt.Sprintf("amqp://guest:guest@%s/", addr)
}

// mqBody builds a body whose first 8 bytes carry seq so a consumer can
// recover the publish sequence from the delivered bytes alone.
func mqBody(seq uint64, n int) []byte {
	if n < 8 {
		n = 8
	}
	b := make([]byte, n)
	binary.BigEndian.PutUint64(b[0:8], seq)
	return b
}

func mqSeq(body []byte) uint64 { return binary.BigEndian.Uint64(body[0:8]) }

// ----------------------------------------------------------------------------
// 1. The original repro: sustained concurrent publishing to N queues.
// ----------------------------------------------------------------------------

// mqLoadResult is the per-queue tally of one concurrent-load run.
type mqLoadResult struct {
	published atomic.Int64 // Publish() calls that returned nil
	consumed  atomic.Int64 // deliveries received and acked
	observed  *mqObservedIdentities
}

// TestConcurrentMultiQueueDelivery* is the original repro.
//
// Spec basis: AMQP 0-9-1 §1.1 (a queue delivers to its consumers) and §2.1.1 (the
// broker is a shared service across queues). A queue's delivery liveness must not
// depend on whether other, unrelated queues are being published to. Two queues
// each under an identical load that one queue alone sustains at ~137K msg/s must
// both keep delivering.
//
// Shape (proven repro): 2 queues x 3 producers / 3 consumers each,
// sustained concurrent publishing. The first assertion is delivery under load,
// without a clock: each queue must deliver the first mqLiveSet sequences of
// every one of its producers while every producer of every queue is still
// publishing (mqAwaitLiveSets). The starving broker delivered ~0.06% of what
// was published and never caught up while the load ran, so it fails that wait
// by name. How fast a queue delivers is not asserted: rates belong to the
// benchmarks, not to a pass/fail gate.
//
// The second assertion (every identity whose Publish call returned nil is
// observed after a successful Ack) is the correctness half. Exact target
// inclusion proves safety; reset-on-exact-target-progress inactivity is a hang
// guard around that exact state, not a drain deadline.
//
// Three shapes, because the transient failure mode is conditional. Gap-crawling
// a foreign tag costs a full cold-read miss only when the WAL actually has
// content to read: on an all-transient broker with an empty WAL the miss returns
// almost immediately, so hole-crawl can outrun tag-mint and the queues stay
// healthy until the ring fills past the spill threshold and transient
// publishes start writing to the WAL, at which point it collapses. The mixed
// shape (one durable queue populating the WAL, one transient queue beside it) is
// the realistic transient failure and is deployed everywhere; all-transient is
// carried as a guard that must stay healthy.
//
// Each shape is its own top-level test so sqtest's shards run them in parallel.
func TestConcurrentMultiQueueDeliveryDurable(t *testing.T) {
	mqRunConcurrentMultiQueue(t, "durable", []bool{true, true})
}

func TestConcurrentMultiQueueDeliveryMixed(t *testing.T) {
	mqRunConcurrentMultiQueue(t, "mixed", []bool{true, false})
}

func TestConcurrentMultiQueueDeliveryTransient(t *testing.T) {
	mqRunConcurrentMultiQueue(t, "transient", []bool{false, false})
}

// Load shape. The drain inactivity value is a one-sided mechanism liveness
// guard, not a throughput budget. The selection run after exact identity wiring used
// 3.306079959s as its worst observed healthy inter-expected-progress gap across
// normal, -race, exact-ci, and constrained-cpu runs. The 60s window has more
// than 18x headroom over that selection sample. Focused runs keep logging the
// gap so premise drift remains visible and forces re-derivation rather than a
// silent threshold change.
const (
	mqQueues            = 2
	mqProducersPerQueue = 3
	mqConsumersPerQueue = 3
	mqBodySize          = 128
	// mqLiveSet is how many leading sequences of each producer a queue must
	// deliver while every queue is still being published to.
	mqLiveSet               = 2000
	mqLiveSetGuard          = 60 * time.Second
	mqDrainInactivityWindow = 60 * time.Second
	mqPublisherStopGuard    = 60 * time.Second
	mqPrefetch              = 100
	// Publish returns after writing an AMQP frame to the client socket, not
	// after the broker has read it. Autotuned TCP buffers can make tens of
	// thousands of locally buffered frames look "published". Bound this
	// no-confirm load fixture's publisher sockets so its producers stay coupled
	// to the broker and the backlog drained after they stop stays small.
	mqPublisherWriteBuffer = 4 << 10
)

func mqDialPublisher(uri string) (*amqp.Connection, error) {
	dial := amqp.DefaultDial(30 * time.Second)
	return amqp.DialConfig(uri, amqp.Config{
		Locale: "en_US",
		Dial: func(network, address string) (net.Conn, error) {
			conn, err := dial(network, address)
			if err != nil {
				return nil, err
			}
			tcp, ok := conn.(*net.TCPConn)
			if !ok {
				_ = conn.Close()
				return nil, fmt.Errorf("publisher connection is %T, want *net.TCPConn", conn)
			}
			if err := tcp.SetWriteBuffer(mqPublisherWriteBuffer); err != nil {
				_ = conn.Close()
				return nil, fmt.Errorf("set publisher write buffer: %w", err)
			}
			return conn, nil
		},
	})
}

// mqStartBarrier releases producer goroutines together and always releases:
// t.Cleanup (which runs on runtime.Goexit/FailNow) plus a sync.Once make both
// the normal path and the require-Goexit path in a launch loop safe.
// Without it, q0's producers are dialled and launched before q1's, so both
// queues are measured over different intervals and the bias is systematically
// against the later queue.
type mqStartBarrier struct {
	ch   chan struct{}
	once sync.Once
}

func mqNewStartBarrier(t *testing.T) *mqStartBarrier {
	b := &mqStartBarrier{ch: make(chan struct{})}
	t.Cleanup(b.Release) // registered before any require in the launch loop
	return b
}

// Wait blocks until Release, or returns false if stop is closed first.
func (b *mqStartBarrier) Wait(stop <-chan struct{}) bool {
	select {
	case <-b.ch:
		return true
	case <-stop:
		return false
	}
}

// Release closes the gate exactly once, so the second and later calls are safe.
func (b *mqStartBarrier) Release() { b.once.Do(func() { close(b.ch) }) }

// TestStartBarrierReleasesIdempotently: Release twice must not panic and
// the gate must be closed.
func TestStartBarrierReleasesIdempotently(t *testing.T) {
	b := mqNewStartBarrier(t)
	b.Release()
	b.Release() // must not panic

	select {
	case <-b.ch:
	default:
		t.Fatal("Release must close the gate")
	}

	done := make(chan struct{})
	go func() {
		defer close(done)
		if !b.Wait(make(chan struct{})) {
			t.Error("Wait returned false after Release")
		}
	}()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("Wait did not unblock after Release")
	}
}

// TestStartBarrierWaitHonoursStop: Wait must return false when stop is
// already closed, so a producer cannot block forever on an unreleased barrier.
func TestStartBarrierWaitHonoursStop(t *testing.T) {
	b := mqNewStartBarrier(t)
	stop := make(chan struct{})
	close(stop)
	if b.Wait(stop) {
		t.Fatal("Wait must return false when stop is closed first")
	}
}

// TestStartBarrierCleanupReleases: a producer blocked on Wait must be
// released by cleanup even when the test/subtest returns (Goexit) without an
// explicit Release.
func TestStartBarrierCleanupReleases(t *testing.T) {
	var b *mqStartBarrier
	t.Run("returns without releasing", func(t *testing.T) {
		b = mqNewStartBarrier(t)
		// No Release: the registered cleanup must do it.
	})
	select {
	case <-b.ch:
	case <-time.After(2 * time.Second):
		t.Fatal("cleanup did not release the barrier")
	}
}

// mqConsumerDeathHint renders consumer-death evidence for a starvation
// failure, so a queue that stopped delivering because its consumers died says
// so instead of reading as a broker stall.
func mqConsumerDeathHint(closed []int64, names []string) string {
	var b strings.Builder
	for i, n := range closed {
		if n > 0 {
			fmt.Fprintf(&b, " consumer(s) on %s had their delivery channel closed %d time(s);", names[i], n)
		}
	}
	return b.String()
}

// mqClosedCounts snapshots the per-queue closed-delivery counts.
func mqClosedCounts(closed []*atomic.Int64) []int64 {
	out := make([]int64, len(closed))
	for i, c := range closed {
		out[i] = c.Load()
	}
	return out
}

// mqTotalClosed sums the per-queue closed-delivery counts.
func mqTotalClosed(closed []*atomic.Int64) int64 {
	var n int64
	for _, c := range closed {
		n += c.Load()
	}
	return n
}

// TestConsumerDeathHintNamesClosedConsumers is the deterministic proof that a
// consumer death is named in the starvation failure message.
func TestConsumerDeathHintNamesClosedConsumers(t *testing.T) {
	names := []string{"q1", "q2"}
	require.Empty(t, mqConsumerDeathHint([]int64{0, 0}, names), "no deaths must render nothing")
	got := mqConsumerDeathHint([]int64{0, 1}, names)
	require.Contains(t, got, "q2")
	require.Contains(t, got, "delivery channel closed 1 time(s)")
	require.NotContains(t, got, "q1")
}

// mqAwaitLiveSets waits until every queue's consumers acked the first
// mqLiveSet sequences of each of its producers, with every producer still
// publishing. drainChanged wakes it on each new identity. The timer is a hang
// guard around that exact state, not a rate bound: it ends a run that would
// otherwise wait forever on a starved queue.
func mqAwaitLiveSets(t *testing.T, results []*mqLoadResult, names []string, drainChanged <-chan struct{},
	ackErrors <-chan error, closed []*atomic.Int64, publishFailed *atomic.Int64) {
	t.Helper()
	guard := time.NewTimer(mqLiveSetGuard)
	defer guard.Stop()
	live := func() bool {
		for _, res := range results {
			if !res.observed.ObservedPrefixes(mqProducersPerQueue, mqLiveSet) {
				return false
			}
		}
		return true
	}
	for !live() {
		select {
		case <-drainChanged:
		case err := <-ackErrors:
			t.Fatal(err)
		case <-guard.C:
			var b strings.Builder
			for i, res := range results {
				fmt.Fprintf(&b, " %s: published=%d acked=%d;", names[i], res.published.Load(), res.consumed.Load())
			}
			t.Fatalf("QUEUE STARVED UNDER LOAD: not every queue delivered the first %d sequences of each producer "+
				"while all queues were being published to:%s%s", mqLiveSet, b.String(),
				mqConsumerDeathHint(mqClosedCounts(closed), names))
		}
	}
	// Producers only stop on a failed publish before stopPub closes, so none
	// failing means every queue was still being published to when the last
	// set completed.
	require.Zero(t, publishFailed.Load(), "a producer stopped publishing before every queue delivered its set")
}

// mqRunConcurrentMultiQueue drives the multi-queue load shape used by the original
// repro and the durable/transient variants.
func mqRunConcurrentMultiQueue(t *testing.T, shape string, durable []bool) {
	require.Len(t, durable, mqQueues)
	// The transient shapes share a transient non-exclusive queue across connections, permitted as in RabbitMQ via deprecated_features.permit.transient_nonexcl_queues.
	_, uri := mqServerWithConfig(t, t.TempDir(), func(cfg *config.AMQPConfig) {
		cfg.DeprecatedFeatures.Permit.TransientNonexclQueues = true
	})

	drainChanged := make(chan struct{}, 1)
	results := make([]*mqLoadResult, mqQueues)
	queueNames := make([]string, mqQueues)
	// one closed-delivery counter per queue, so a delivery channel that
	// closes during the run is no longer invisible.
	closed := make([]*atomic.Int64, mqQueues)
	for i := range results {
		results[i] = &mqLoadResult{observed: newMQObservedIdentities(drainChanged)}
		queueNames[i] = fmt.Sprintf("mq-load-%s-q%d", shape, i+1)
		closed[i] = &atomic.Int64{}
	}
	ackErrors := make(chan error, 1)

	// Connections are tracked so the cleanup can force-close them: a producer
	// blocked in Publish against a wedged broker is only released by closing its
	// connection. This is what keeps a failing run bounded instead of hung.
	var connMu sync.Mutex
	var conns []*amqp.Connection
	track := func(c *amqp.Connection) *amqp.Connection {
		connMu.Lock()
		conns = append(conns, c)
		connMu.Unlock()
		return c
	}
	// CloseDeadline, not Close: a starved broker's reader is parked at the queue
	// depth high-water mark and never answers connection.close-ok, so a plain
	// Close blocks forever and would turn a failing run into a hung one. The
	// closes also run concurrently and are bounded as a group.
	closeAll := func() {
		connMu.Lock()
		pending := conns
		conns = nil
		connMu.Unlock()

		var wg sync.WaitGroup
		for _, c := range pending {
			wg.Add(1)
			go func(c *amqp.Connection) {
				defer wg.Done()
				_ = c.CloseDeadline(time.Now().Add(2 * time.Second))
			}(c)
		}
		done := make(chan struct{})
		go func() { wg.Wait(); close(done) }()
		select {
		case <-done:
		case <-time.After(10 * time.Second):
			t.Logf("warning: %d connections did not close within 10s", len(pending))
		}
	}
	t.Cleanup(closeAll)

	stopPub := make(chan struct{})
	stopCon := make(chan struct{})
	var stopPubOnce, stopConOnce sync.Once
	t.Cleanup(func() {
		stopPubOnce.Do(func() { close(stopPub) })
		stopConOnce.Do(func() { close(stopCon) })
	})

	// producers must all start publishing at the same instant, so the two
	// queues are measured over the same interval. The gate is registered
	// here, before any require in the launch loops, so a launch-loop failure
	// still releases it via t.Cleanup.
	barrier := mqNewStartBarrier(t)

	// --- consumers first, so they are registered before any publish ---
	var conWG sync.WaitGroup
	for qi := 0; qi < mqQueues; qi++ {
		for c := 0; c < mqConsumersPerQueue; c++ {
			conn, err := amqp.Dial(uri)
			require.NoError(t, err)
			track(conn)
			ch, err := conn.Channel()
			require.NoError(t, err)
			_, err = ch.QueueDeclare(queueNames[qi], durable[qi], false, false, false, nil)
			require.NoError(t, err)
			require.NoError(t, ch.Qos(mqPrefetch, 0, false))
			deliveries, err := ch.Consume(queueNames[qi], "", false, false, false, false, nil)
			require.NoError(t, err)

			res := results[qi]
			queueIndex := uint16(qi)
			closedCount := closed[qi]
			conWG.Add(1)
			go func() {
				defer conWG.Done()
				for {
					select {
					case <-stopCon:
						return
					case d, ok := <-deliveries:
						if !ok {
							closedCount.Add(1)
							return
						}
						if err := mqAckAndObserve(func() error { return d.Ack(false) }, res.observed,
							queueIndex, mqProducersPerQueue, d.Body); err != nil {
							select {
							case ackErrors <- fmt.Errorf("queue %s: delivery Ack failed: %w", queueNames[queueIndex], err):
							default:
							}
							return
						}
						res.consumed.Add(1)
					}
				}
			}()
		}
	}

	// --- producers ---
	// All consumers above are registered before any producer starts: ch.Consume
	// returns only after the server has RegisterConsumer'd, so no fixed "let
	// consumer registration land" sleep is needed.
	successCounts := make([][]*atomic.Uint64, mqQueues)
	// A producer stops only when stopPub closes or a publish fails, and it
	// counts the failure here.
	var publishFailed atomic.Int64
	var pubWG sync.WaitGroup
	for qi := 0; qi < mqQueues; qi++ {
		successCounts[qi] = make([]*atomic.Uint64, mqProducersPerQueue)
		mode := amqp.Transient
		if durable[qi] {
			mode = amqp.Persistent
		}
		for p := 0; p < mqProducersPerQueue; p++ {
			successCounts[qi][p] = &atomic.Uint64{}
			conn, err := mqDialPublisher(uri)
			require.NoError(t, err)
			track(conn)
			ch, err := conn.Channel()
			require.NoError(t, err)

			res := results[qi]
			qName := queueNames[qi]
			queueIndex, producerIndex := uint16(qi), uint16(p)
			successCount := successCounts[qi][p]
			pubWG.Add(1)
			go func() {
				defer pubWG.Done()
				if !barrier.Wait(stopPub) {
					return
				}
				pub := amqp.Publishing{DeliveryMode: mode, Body: make([]byte, mqBodySize)}
				var seq uint64
				for {
					select {
					case <-stopPub:
						return
					default:
					}
					mqEncodeDrainIdentity(pub.Body, mqDrainIdentity{
						queue: queueIndex, producer: producerIndex, seq: seq,
					})
					if err := ch.PublishWithContext(context.Background(), "", qName, false, false, pub); err != nil {
						publishFailed.Add(1)
						return
					}
					seq++
					successCount.Store(seq)
					res.published.Add(1)
				}
			}()
		}
	}

	// nothing may have published before the gate opens. If this fires,
	// a producer was launched outside the barrier.
	var preRelease int64
	for _, res := range results {
		preRelease += res.published.Load()
	}
	require.Zero(t, preRelease, "a producer published before the start barrier was released")
	barrier.Release()

	// --- delivery under load ---
	// Each queue must deliver a fixed set, the first mqLiveSet sequences of
	// every one of its producers, while every producer of every queue keeps
	// publishing: no producer stops before both sets are in. This is the
	// deterministic form of "a queue's delivery must not depend on whether
	// other queues are being published to". A broker that starves one queue
	// under the other's load never completes that queue's set while the load
	// runs, and fails the hang guard below by name. No rate is asserted.
	mqAwaitLiveSets(t, results, queueNames, drainChanged, ackErrors, closed, &publishFailed)
	stopPubOnce.Do(func() { close(stopPub) })

	publishersDone := make(chan struct{})
	go func() {
		pubWG.Wait()
		close(publishersDone)
	}()
	select {
	case <-publishersDone:
	case <-time.After(mqPublisherStopGuard):
		// PublishWithContext checks cancellation before publishing. Closing
		// the connection releases a publish already blocked in a write.
		closeAll()
		t.Fatalf("publisher goroutines did not stop within %s; targets were not frozen", mqPublisherStopGuard)
	}
	targets := mqFreezePublisherTargets(func() { <-publishersDone }, mqQueues,
		mqProducersPerQueue, func(queue, producer int) uint64 {
			return successCounts[queue][producer].Load()
		})
	publishedTotals := make([]int64, mqQueues)
	for qi, res := range results {
		publishedTotals[qi] = res.published.Load()
	}
	require.NoError(t, mqValidatePublisherTargets(targets, publishedTotals, mqProducersPerQueue),
		"publisher target wiring premise failed after publisher join")

	if n := mqTotalClosed(closed); n > 0 {
		t.Fatalf("consumer death while publishing: %d delivery channel(s) closed", n)
	}

	// --- exact zero-loss assertion: no total drain deadline ---
	states := make([]*mqDrainState, mqQueues)
	for qi := range states {
		states[qi] = newMQDrainState(targets[qi], results[qi].observed, mqDrainInactivityWindow)
	}
	drainStart := time.Now() // explicit inactivity baseline: after publisher join and target freeze
	finalSnapshots := make([]mqDrainSnapshot, mqQueues)
	for {
		elapsed := time.Since(drainStart)
		allDone := true
		waitFor := mqDrainInactivityWindow
		for qi, state := range states {
			snapshot := state.Observe(elapsed) // fresh snapshot also closes queued-timer/progress races
			finalSnapshots[qi] = snapshot
			switch snapshot.verdict {
			case mqDrainDone:
				continue
			case mqDrainStalled:
				t.Fatal(mqDrainDiagnostic(queueNames[qi], snapshot))
			default:
				allDone = false
				if remaining := state.RemainingInactivity(elapsed); remaining < waitFor {
					waitFor = remaining
				}
			}
		}
		if allDone {
			break
		}

		timer := time.NewTimer(waitFor)
		select {
		case <-drainChanged:
			if !timer.Stop() {
				select {
				case <-timer.C:
				default:
				}
			}
		case err := <-ackErrors:
			if !timer.Stop() {
				select {
				case <-timer.C:
				default:
				}
			}
			t.Fatal(err)
		case <-timer.C:
			// Loop and take a fresh exact missing-set snapshot before deciding.
		}
	}
	for qi, snapshot := range finalSnapshots {
		t.Logf("queue %s exact drain: observed=%d target=%d max healthy inter-expected-progress gap=%s",
			queueNames[qi], snapshot.observed, snapshot.target, snapshot.maxExpectedGap)
	}
}

// ----------------------------------------------------------------------------
// 3-5. Invariants that per-queue sequencing must keep.
// ----------------------------------------------------------------------------

// TestMultiQueueFIFOOrder asserts AMQP 0-9-1 §4.7's ordering guarantee
// still holds once the dispatch plane is re-sequenced: messages published to one
// queue on one channel, with no requeue and no priority, are delivered to a
// single consumer in publication order. Publishes are interleaved across two
// queues so each queue's internal sequence is exercised while another queue is
// concurrently minting, the exact condition per-queue sequencing changes.
func TestMultiQueueFIFOOrder(t *testing.T) {
	const perQueue = 4000
	_, uri := mqServer(t, t.TempDir())

	conn, err := amqp.Dial(uri)
	require.NoError(t, err)
	defer conn.Close()

	names := []string{"mq-fifo-q1", "mq-fifo-q2"}
	pubChans := make([]*amqp.Channel, len(names))
	conChans := make([]<-chan amqp.Delivery, len(names))
	for i, n := range names {
		pch, err := conn.Channel()
		require.NoError(t, err)
		_, err = pch.QueueDeclare(n, true, false, false, false, nil)
		require.NoError(t, err)
		pubChans[i] = pch

		cch, err := conn.Channel()
		require.NoError(t, err)
		require.NoError(t, cch.Qos(mqPrefetch, 0, false))
		d, err := cch.Consume(n, "", true, false, false, false, nil)
		require.NoError(t, err)
		conChans[i] = d
	}

	// One publisher per queue, interleaved round-robin: tags alternate between
	// the two queues, which is precisely what makes each queue's tag space
	// sparse under the global-counter design.
	for seq := uint64(0); seq < perQueue; seq++ {
		for i := range names {
			require.NoError(t, pubChans[i].PublishWithContext(context.Background(), "", names[i], false, false,
				amqp.Publishing{DeliveryMode: amqp.Persistent, Body: mqBody(seq, mqBodySize)}))
		}
	}

	for i, n := range names {
		var want uint64
		deadline := time.After(60 * time.Second)
		for want < perQueue {
			select {
			case d, ok := <-conChans[i]:
				require.True(t, ok, "queue %s: delivery channel closed at seq %d", n, want)
				got := mqSeq(d.Body)
				require.Equalf(t, want, got,
					"FIFO VIOLATION on queue %s: expected publish sequence %d, got %d "+
						"(AMQP 0-9-1 §4.7: messages published on one channel to one queue are "+
						"delivered to a single consumer in publication order)", n, want, got)
				want++
			case <-deadline:
				t.Fatalf("queue %s: only %d/%d messages delivered before deadline", n, want, perQueue)
			}
		}
	}
}

// TestMultiQueueConfirmImpliesRecoverable asserts the durability invariant
// across a restart with multiple queues: once basic.ack (publisher confirm) is
// received, the message is fsynced and recoverable. Per-queue sequences must be
// rebuilt from the WAL on recovery: a queue whose recovered cursor does not
// match its recovered messages either loses them or wedges. The
// existing durable-recovery coverage is single-queue, so it cannot see a
// per-queue sequence rebuild that is only wrong when queues interleave.
//
// Spec basis: AMQP 0-9-1 + RabbitMQ publisher-confirms extension: basic.ack for
// a persistent message on a durable queue means the broker has taken
// responsibility for it.
func TestMultiQueueConfirmImpliesRecoverable(t *testing.T) {
	const perQueue = 2000
	dir := t.TempDir()
	srv, uri := mqServer(t, dir)

	names := []string{"mq-recover-q1", "mq-recover-q2"}

	func() {
		conn, err := amqp.Dial(uri)
		require.NoError(t, err)
		defer conn.Close()

		chans := make([]*amqp.Channel, len(names))
		confirms := make([]chan amqp.Confirmation, len(names))
		for i, n := range names {
			ch, err := conn.Channel()
			require.NoError(t, err)
			_, err = ch.QueueDeclare(n, true, false, false, false, nil)
			require.NoError(t, err)
			require.NoError(t, ch.Confirm(false))
			confirms[i] = ch.NotifyPublish(make(chan amqp.Confirmation, perQueue+16))
			chans[i] = ch
		}

		// Interleaved publishing across both durable queues.
		for seq := uint64(0); seq < perQueue; seq++ {
			for i, n := range names {
				require.NoError(t, chans[i].PublishWithContext(context.Background(), "", n, false, false,
					amqp.Publishing{DeliveryMode: amqp.Persistent, Body: mqBody(seq, mqBodySize)}))
			}
		}

		// Every publish must be positively confirmed before we pull the plug.
		for i, n := range names {
			for got := 0; got < perQueue; got++ {
				select {
				case c := <-confirms[i]:
					require.Truef(t, c.Ack, "queue %s: publish %d was nacked", n, c.DeliveryTag)
				case <-time.After(60 * time.Second):
					t.Fatalf("queue %s: only %d/%d publishes confirmed", n, got, perQueue)
				}
			}
		}
	}()

	testShutdownServer(t, srv)
	_, uri2 := mqServer(t, dir)

	conn2, err := amqp.Dial(uri2)
	require.NoError(t, err)
	defer conn2.Close()

	for _, n := range names {
		ch, err := conn2.Channel()
		require.NoError(t, err)
		_, err = ch.QueueDeclare(n, true, false, false, false, nil)
		require.NoError(t, err)
		require.NoError(t, ch.Qos(mqPrefetch, 0, false))
		deliveries, err := ch.Consume(n, "", true, false, false, false, nil)
		require.NoError(t, err)

		seen := make(map[uint64]int, perQueue)
		var want uint64
		deadline := time.After(60 * time.Second)
		for len(seen) < perQueue {
			select {
			case d, ok := <-deliveries:
				require.Truef(t, ok, "queue %s: delivery channel closed after %d recovered", n, len(seen))
				got := mqSeq(d.Body)
				seen[got]++
				require.Equalf(t, 1, seen[got], "queue %s: sequence %d recovered more than once", n, got)
				// Recovery must also preserve per-queue publication order.
				require.Equalf(t, want, got,
					"queue %s: recovered out of publication order; expected %d, got %d", n, want, got)
				want++
			case <-deadline:
				t.Fatalf("CONFIRMED-BUT-NOT-RECOVERABLE: queue %s recovered only %d/%d "+
					"confirmed persistent messages after restart", n, len(seen), perQueue)
			}
		}
		require.Len(t, seen, perQueue, "queue %s: recovered message count", n)
		t.Logf("queue %s: recovered %d/%d confirmed persistent messages in publication order",
			n, len(seen), perQueue)
		_ = ch.Close()
	}
}

// TestRequeueRedeliveredUnderMultiQueueLoad asserts requeue semantics
// survive the re-sequencing: a basic.nack/basic.reject with requeue=true returns
// the message to the queue, and the redelivery carries redelivered=true, with no
// loss and no duplicate settle. Requeued messages sit outside the dense sequence
// (they are already-claimed sequences returning), which is exactly where dense
// sequencing can go wrong, so a second queue publishes concurrently to keep the
// sequence spaces interleaving.
//
// Spec basis: AMQP 0-9-1 §1.8.3.13 (basic.deliver redelivered flag): the flag
// must be set on any delivery that has been delivered before.
func TestRequeueRedeliveredUnderMultiQueueLoad(t *testing.T) {
	const total = 500
	_, uri := mqServer(t, t.TempDir())

	conn, err := amqp.Dial(uri)
	require.NoError(t, err)
	defer conn.Close()

	const mainQ = "mq-requeue-q1"
	const noiseQ = "mq-requeue-q2"

	// Background noise on a second queue so the two sequence spaces interleave.
	noiseCh, err := conn.Channel()
	require.NoError(t, err)
	_, err = noiseCh.QueueDeclare(noiseQ, true, false, false, false, nil)
	require.NoError(t, err)
	noiseConCh, err := conn.Channel()
	require.NoError(t, err)
	noiseDeliveries, err := noiseConCh.Consume(noiseQ, "", true, false, false, false, nil)
	require.NoError(t, err)
	noiseStop := make(chan struct{})
	var noiseStopOnce sync.Once
	defer noiseStopOnce.Do(func() { close(noiseStop) })
	go func() {
		for {
			select {
			case <-noiseStop:
				return
			case <-noiseDeliveries:
			}
		}
	}()
	go func() {
		pub := amqp.Publishing{DeliveryMode: amqp.Persistent, Body: mqBody(0, mqBodySize)}
		for {
			select {
			case <-noiseStop:
				return
			default:
			}
			if err := noiseCh.PublishWithContext(context.Background(), "", noiseQ, false, false, pub); err != nil {
				return
			}
			time.Sleep(time.Millisecond)
		}
	}()

	pubCh, err := conn.Channel()
	require.NoError(t, err)
	_, err = pubCh.QueueDeclare(mainQ, true, false, false, false, nil)
	require.NoError(t, err)

	conCh, err := conn.Channel()
	require.NoError(t, err)
	require.NoError(t, conCh.Qos(mqPrefetch, 0, false))
	deliveries, err := conCh.Consume(mainQ, "", false, false, false, false, nil)
	require.NoError(t, err)

	for seq := uint64(0); seq < total; seq++ {
		require.NoError(t, pubCh.PublishWithContext(context.Background(), "", mainQ, false, false,
			amqp.Publishing{DeliveryMode: amqp.Persistent, Body: mqBody(seq, mqBodySize)}))
	}

	// Nack-requeue every message exactly once, ack it on its redelivery.
	firstSeen := make(map[uint64]bool, total)
	acked := make(map[uint64]bool, total)
	deadline := time.After(60 * time.Second)
	for len(acked) < total {
		select {
		case d, ok := <-deliveries:
			require.True(t, ok, "delivery channel closed early")
			seq := mqSeq(d.Body)
			if !firstSeen[seq] {
				firstSeen[seq] = true
				require.Falsef(t, d.Redelivered,
					"first delivery of sequence %d must have redelivered=false", seq)
				require.NoError(t, d.Nack(false, true))
				continue
			}
			require.Truef(t, d.Redelivered,
				"REDELIVERED FLAG NOT SET: sequence %d was requeued and re-delivered, so "+
					"basic.deliver MUST carry redelivered=true (AMQP 0-9-1 §1.8.3.13)", seq)
			require.Falsef(t, acked[seq], "sequence %d delivered again after being acked", seq)
			acked[seq] = true
			require.NoError(t, d.Ack(false))
		case <-deadline:
			t.Fatalf("requeue round-trip incomplete: %d/%d acked (%d seen once); "+
				"requeued messages must be redelivered", len(acked), total, len(firstSeen))
		}
	}
	require.Len(t, acked, total)
}

// TestSparseMultiQueueRecovery is the sharpest recovery test in this file
// and the one most likely to catch a per-queue-sequence rebuild that is subtly
// wrong.
//
// A queue's dispatch cursor is recovered as the range [minTag, maxTag] of its
// surviving global tags, and holes inside that range (tags acked before the
// restart) are discovered lazily at delivery time. Because sequencing is
// per-queue and dense, the surviving messages of each queue are renumbered into
// a dense sequence at recovery, and the delivery tag is not persisted in the WAL
// record (it is derived on read-back), so that renumbering is genuinely
// reconstructed rather than read back. Renumbering is easy to get right when the
// survivors are a contiguous suffix and easy to get wrong when they are
// scattered, so this test acks every even sequence and leaves every odd one
// outstanding, producing a maximally sparse survivor set on two interleaved
// queues at once.
//
// Invariants asserted after restart, per queue:
//   - every unacked (odd) message is redelivered, none lost;
//   - nothing is delivered twice within the post-restart pass;
//   - everything recovered arrives in ascending publication order.
//
// Deliberately not asserted: that an already-acked message never comes back.
// AMQP 0-9-1 is an at-least-once protocol, and Server.Stop() closes the listener
// without checkpointing the ack state, so a restart is crash-equivalent and
// redelivering an acked message is permitted. (Acked messages do resurface
// here. That is a real durability observation, but it is spec-legal and out of
// scope for this test, so it is not asserted.) Acked messages that resurface are
// tolerated and counted, not failed on; the loss and ordering invariants above
// are what a bad per-queue renumbering would break, and they remain strict.
func TestSparseMultiQueueRecovery(t *testing.T) {
	const perQueue = 1000 // 500 acked (even), 500 surviving (odd)
	dir := t.TempDir()
	srv, uri := mqServer(t, dir)

	names := []string{"mq-sparse-q1", "mq-sparse-q2"}

	func() {
		conn, err := amqp.Dial(uri)
		require.NoError(t, err)
		defer conn.Close()

		chans := make([]*amqp.Channel, len(names))
		confirms := make([]chan amqp.Confirmation, len(names))
		for i, n := range names {
			ch, err := conn.Channel()
			require.NoError(t, err)
			_, err = ch.QueueDeclare(n, true, false, false, false, nil)
			require.NoError(t, err)
			require.NoError(t, ch.Confirm(false))
			confirms[i] = ch.NotifyPublish(make(chan amqp.Confirmation, perQueue+16))
			chans[i] = ch
		}
		// Interleaved across both durable queues, so neither queue's surviving
		// sequence is contiguous in the global tag space.
		for seq := uint64(0); seq < perQueue; seq++ {
			for i, n := range names {
				require.NoError(t, chans[i].PublishWithContext(context.Background(), "", n, false, false,
					amqp.Publishing{DeliveryMode: amqp.Persistent, Body: mqBody(seq, mqBodySize)}))
			}
		}
		for i, n := range names {
			for got := 0; got < perQueue; got++ {
				select {
				case c := <-confirms[i]:
					require.Truef(t, c.Ack, "queue %s: publish %d nacked", n, c.DeliveryTag)
				case <-time.After(60 * time.Second):
					t.Fatalf("queue %s: only %d/%d confirmed", n, got, perQueue)
				}
			}
		}

		// Deliver everything with manual ack; ack only the even sequences.
		// Prefetch 0 (unlimited, broker-capped at UnlimitedPrefetchCap=2000) is
		// required here: half the messages are deliberately left unacked, so any
		// finite prefetch below perQueue/2 would fill with unacked odd sequences
		// and stall delivery before the queue is fully drained.
		for _, n := range names {
			ch, err := conn.Channel()
			require.NoError(t, err)
			require.NoError(t, ch.Qos(0, 0, false))
			deliveries, err := ch.Consume(n, "", false, false, false, false, nil)
			require.NoError(t, err)

			seen := make(map[uint64]bool, perQueue)
			deadline := time.After(60 * time.Second)
			for len(seen) < perQueue {
				select {
				case d, ok := <-deliveries:
					require.Truef(t, ok, "queue %s: channel closed after %d", n, len(seen))
					seq := mqSeq(d.Body)
					if seen[seq] {
						continue
					}
					seen[seq] = true
					if seq%2 == 0 {
						require.NoError(t, d.Ack(false))
					}
				case <-deadline:
					t.Fatalf("queue %s: only %d/%d delivered before the ack phase finished", n, len(seen), perQueue)
				}
			}
		}
	}()

	testShutdownServer(t, srv)
	_, uri2 := mqServer(t, dir)

	conn2, err := amqp.Dial(uri2)
	require.NoError(t, err)
	defer conn2.Close()

	for _, n := range names {
		ch, err := conn2.Channel()
		require.NoError(t, err)
		_, err = ch.QueueDeclare(n, true, false, false, false, nil)
		require.NoError(t, err)
		require.NoError(t, ch.Qos(mqPrefetch, 0, false))
		deliveries, err := ch.Consume(n, "", true, false, false, false, nil)
		require.NoError(t, err)

		want := perQueue / 2 // the odd sequences, which were never acked
		survivors := make(map[uint64]bool, want)
		seen := make(map[uint64]int, perQueue)
		resurfaced := 0
		var lastSeq uint64
		var haveLast bool
		deadline := time.After(60 * time.Second)
		for len(survivors) < want {
			select {
			case d, ok := <-deliveries:
				require.Truef(t, ok, "queue %s: channel closed after %d/%d unacked messages recovered",
					n, len(survivors), want)
				seq := mqSeq(d.Body)
				seen[seq]++
				require.Equalf(t, 1, seen[seq],
					"queue %s: sequence %d delivered more than once in the post-restart pass", n, seq)
				if haveLast {
					require.Greaterf(t, seq, lastSeq,
						"queue %s: recovery must preserve publication order; got %d after %d",
						n, seq, lastSeq)
				}
				lastSeq, haveLast = seq, true
				if seq%2 == 1 {
					survivors[seq] = true
				} else {
					resurfaced++ // spec-legal at-least-once redelivery; see doc comment
				}
			case <-deadline:
				t.Fatalf("SPARSE RECOVERY LOSS: queue %s redelivered only %d/%d messages that "+
					"were still unacked at restart", n, len(survivors), want)
			}
		}
		t.Logf("queue %s: recovered all %d unacked messages in order (%d already-acked messages also resurfaced, permitted)",
			n, len(survivors), resurfaced)
		_ = ch.Close()
	}
}

// mqServerWithConfig is mqServer with a hook to tweak the config before the
// server is built (used to force fast checkpoint/compaction cycles).
func mqServerWithConfig(t *testing.T, dir string, tweak func(*config.AMQPConfig)) (*server.Server, string) {
	t.Helper()
	addr := freeAddr(t)
	cfg := config.DefaultConfig()
	cfg.Network.Address = addr
	cfg.Storage.Path = dir
	cfg.Server.LogLevel = "silent"
	if tweak != nil {
		tweak(cfg)
	}

	srv, err := server.NewServerBuilder().WithConfig(cfg).Build()
	require.NoError(t, err, "server build")
	waitForListening(t, srv)
	t.Cleanup(func() { testShutdownServer(t, srv) })
	return srv, fmt.Sprintf("amqp://guest:guest@%s/", addr)
}

// TestFreshQueueFirstDeliveryIsImmediate guards the single easiest way to
// get per-queue sequencing catastrophically wrong.
//
// If the dispatch tag carries a per-queue component in its high bits, a queue's
// tags no longer start near zero, queue number N mints its first tag at some
// base far above 0. QueueState.tail/head are atomic.Uint64 whose
// zero value is 0, so if the fresh-queue path leaves them at 0 while head is set
// from the first minted tag, Claim's one-integer-at-a-time walk has to cross the
// entire base before it can deliver anything: a hang strictly worse than the
// multi-queue starvation itself. (Recovery sets both cursors from recovered
// tags, so it is the fresh queue path that is exposed.)
//
// Several queues are declared in sequence on one broker so that they take
// different per-queue identities, and each must deliver its very first
// message. The failure mode is unbounded, so firstMsgWait is a hang guard
// around that first delivery, not a latency bound: it turns the hang into a
// named failure.
func TestFreshQueueFirstDeliveryIsImmediate(t *testing.T) {
	const (
		queues       = 8
		firstMsgWait = 10 * time.Second
	)
	_, uri := mqServer(t, t.TempDir())

	conn, err := amqp.Dial(uri)
	require.NoError(t, err)
	defer conn.Close()

	for i := 0; i < queues; i++ {
		// Durable and transient alternately: both publish paths mint tags.
		durable := i%2 == 0
		qName := fmt.Sprintf("mq-fresh-q%d", i)

		ch, err := conn.Channel()
		require.NoError(t, err)
		_, err = ch.QueueDeclare(qName, durable, false, !durable, false, nil)
		require.NoError(t, err)
		deliveries, err := ch.Consume(qName, "", true, false, false, false, nil)
		require.NoError(t, err)

		mode := amqp.Transient
		if durable {
			mode = amqp.Persistent
		}
		start := time.Now()
		require.NoError(t, ch.PublishWithContext(context.Background(), "", qName, false, false,
			amqp.Publishing{DeliveryMode: mode, Body: mqBody(uint64(i), mqBodySize)}))

		select {
		case d, ok := <-deliveries:
			require.Truef(t, ok, "queue %s: delivery channel closed", qName)
			require.Equal(t, uint64(i), mqSeq(d.Body))
			t.Logf("queue %s (durable=%v): first delivery in %v", qName, durable, time.Since(start))
		case <-time.After(firstMsgWait):
			t.Fatalf("FRESH QUEUE NEVER DELIVERED: queue %s (durable=%v, the %d-th queue declared "+
				"on this broker) did not deliver its first message within %s. A newly declared "+
				"queue's dispatch cursors must start at that queue's own sequence origin; if they "+
				"start at zero while the queue's first tag is minted far above zero, the claim walk "+
				"has to cross the whole gap before delivering anything.",
				qName, durable, i, firstMsgWait)
		}
		_ = ch.Close()
	}
}

// TestCrossQueueAckIsolationAcrossCheckpoint asserts the hazard that makes
// the shared WAL dangerous under per-queue sequencing: acking messages on one
// queue must never affect another queue's durable state.
//
// There is one WAL shared by every queue, and its offsetIndex, ackBitmap and
// currentFileOffsets are keyed by a bare uint64 with no queue discriminator,
// while the WAL stamps the delivery tag from that same offset on read-back. So
// the delivery tag is the WAL key. If two queues can ever produce the same tag, an ack on queue A marks
// queue B's record acked, and the checkpoint/compaction pass then reclaims a
// live message, silent, durable data loss that no liveness test would notice.
//
// This test drives exactly that: queue A is fully consumed and acked while queue
// B is published and left entirely untouched, and then the broker is
// restarted. The journal checkpoints by entry count, not on a timer, so no
// wait would make a reclaim pass more likely; whether one ran is not asserted. Every one of queue B's messages must
// survive, in order. It passes today (tags are globally unique via one counter)
// and must keep passing once tags are per-queue, it is the regression gate on
// tag uniqueness.
func TestCrossQueueAckIsolationAcrossCheckpoint(t *testing.T) {
	const perQueue = 1500
	dir := t.TempDir()

	srv, uri := mqServer(t, dir)

	const ackedQ = "mq-xack-acked"   // fully consumed and acked
	const intactQ = "mq-xack-intact" // published, never consumed

	func() {
		conn, err := amqp.Dial(uri)
		require.NoError(t, err)
		defer conn.Close()

		names := []string{ackedQ, intactQ}
		chans := make([]*amqp.Channel, len(names))
		confirms := make([]chan amqp.Confirmation, len(names))
		for i, n := range names {
			ch, err := conn.Channel()
			require.NoError(t, err)
			_, err = ch.QueueDeclare(n, true, false, false, false, nil)
			require.NoError(t, err)
			require.NoError(t, ch.Confirm(false))
			confirms[i] = ch.NotifyPublish(make(chan amqp.Confirmation, perQueue+16))
			chans[i] = ch
		}
		// Interleaved, so the two queues' records are adjacent in the shared WAL
		// and a mis-keyed ack lands on a neighbouring record rather than a
		// conveniently distant one.
		for seq := uint64(0); seq < perQueue; seq++ {
			for i, n := range names {
				require.NoError(t, chans[i].PublishWithContext(context.Background(), "", n, false, false,
					amqp.Publishing{DeliveryMode: amqp.Persistent, Body: mqBody(seq, mqBodySize)}))
			}
		}
		for i, n := range names {
			for got := 0; got < perQueue; got++ {
				select {
				case c := <-confirms[i]:
					require.Truef(t, c.Ack, "queue %s: publish %d nacked", n, c.DeliveryTag)
				case <-time.After(60 * time.Second):
					t.Fatalf("queue %s: only %d/%d confirmed", n, got, perQueue)
				}
			}
		}

		// Drain and ack all of ackedQ. intactQ is never consumed at all.
		ch, err := conn.Channel()
		require.NoError(t, err)
		require.NoError(t, ch.Qos(mqPrefetch, 0, false))
		deliveries, err := ch.Consume(ackedQ, "", false, false, false, false, nil)
		require.NoError(t, err)
		acked := make(map[uint64]bool, perQueue)
		deadline := time.After(60 * time.Second)
		for len(acked) < perQueue {
			select {
			case d, ok := <-deliveries:
				require.Truef(t, ok, "queue %s: channel closed after %d acks", ackedQ, len(acked))
				require.NoError(t, d.Ack(false))
				acked[mqSeq(d.Body)] = true
			case <-deadline:
				t.Fatalf("queue %s: only acked %d/%d", ackedQ, len(acked), perQueue)
			}
		}
		_ = ch.Close()
	}()

	testShutdownServer(t, srv)
	_, uri2 := mqServer(t, dir)

	conn2, err := amqp.Dial(uri2)
	require.NoError(t, err)
	defer conn2.Close()
	ch2, err := conn2.Channel()
	require.NoError(t, err)
	_, err = ch2.QueueDeclare(intactQ, true, false, false, false, nil)
	require.NoError(t, err)
	require.NoError(t, ch2.Qos(mqPrefetch, 0, false))
	deliveries, err := ch2.Consume(intactQ, "", true, false, false, false, nil)
	require.NoError(t, err)

	got := make(map[uint64]int, perQueue)
	var want uint64
	deadline := time.After(90 * time.Second)
	for len(got) < perQueue {
		select {
		case d, ok := <-deliveries:
			require.Truef(t, ok, "queue %s: channel closed after %d/%d", intactQ, len(got), perQueue)
			seq := mqSeq(d.Body)
			got[seq]++
			require.Equalf(t, 1, got[seq], "queue %s: message %d delivered more than once", intactQ, seq)
			require.Equalf(t, want, seq,
				"queue %s: recovered out of publication order; expected %d, got %d", intactQ, want, seq)
			want++
		case <-deadline:
			missing := make([]uint64, 0, 8)
			for s := uint64(0); s < perQueue && len(missing) < 8; s++ {
				if got[s] == 0 {
					missing = append(missing, s)
				}
			}
			t.Fatalf("CROSS-QUEUE ACK CORRUPTION: queue %q was never consumed, yet only %d/%d of its "+
				"messages survived a checkpoint/compaction cycle during which a DIFFERENT queue (%q) "+
				"was fully acked. Acking one queue must never reclaim another queue's records from the "+
				"shared WAL. First missing sequences: %v",
				intactQ, len(got), perQueue, ackedQ, missing)
		}
	}
	t.Logf("queue %s: all %d messages survived intact across checkpoint/compaction + restart while %s was fully acked",
		intactQ, len(got), ackedQ)
}

// TestPublishAfterRestartDoesNotReuseSequences closes the hole that every
// other recovery test in this file leaves open: they all restart and then only
// consume. None of them publishes after the restart, so none of them can see a
// per-queue sequence counter that failed to be restored.
//
// The invariant: after a restart, a queue must never mint a delivery tag it has
// already used. The delivery tag is the shared WAL's key (`offsetIndex` is
// written as `qw.offsetIndex[rec.Offset]` and read back by the same key, and the
// WAL stamps `DeliveryTag: off` on read-back), so a reissued tag overwrites a
// live index entry. It also lands below the queue's recovered claim cursor,
// where no consumer will ever reach it.
// Either way the message is silently lost, and no liveness test would notice.
//
// The sharpest case is a queue that was fully consumed and acked before the
// restart: nothing is recovered as unacked, so a sequence counter restored only
// from recovered messages has nothing to restore from and rewinds to zero, while
// the WAL records of those acked messages are still physically present. This
// test builds exactly that state on two interleaved durable queues, restarts,
// then publishes a fresh batch and requires every one of the new messages to be
// delivered, in order, with confirms honoured.
//
// Scope: this test asserts only that every post-restart confirmed message is
// delivered exactly once and in order. It does not assert that already-acked
// pre-restart messages stay gone, even though they demonstrably resurface:
// Server.Stop() does not checkpoint ack state, so a restart is
// crash-equivalent, and AMQP 0-9-1 is at-least-once, which makes that
// redelivery spec-legal. TestSparseMultiQueueRecovery in this file makes the
// same choice. Resurrected messages are counted and reported, not failed on.
//
// The resurrection itself is a separate durability defect (acked records in
// the not-yet-rolled WAL file are never reclaimed, so they recover forever).
// Keeping the two apart is what lets this test gate sequence reuse without
// being a hostage to the other bug.
func TestPublishAfterRestartDoesNotReuseSequences(t *testing.T) {
	const (
		beforeRestart = 500
		afterRestart  = 500
	)
	dir := t.TempDir()
	srv, uri := mqServer(t, dir)

	names := []string{"mq-reseq-q1", "mq-reseq-q2"}

	// Step 1: publish, confirm, then fully consume and ack both queues, so the
	// post-restart recovered set is empty while the WAL still holds the records.
	func() {
		conn, err := amqp.Dial(uri)
		require.NoError(t, err)
		defer conn.Close()

		chans := make([]*amqp.Channel, len(names))
		confirms := make([]chan amqp.Confirmation, len(names))
		for i, n := range names {
			ch, err := conn.Channel()
			require.NoError(t, err)
			_, err = ch.QueueDeclare(n, true, false, false, false, nil)
			require.NoError(t, err)
			require.NoError(t, ch.Confirm(false))
			confirms[i] = ch.NotifyPublish(make(chan amqp.Confirmation, beforeRestart+16))
			chans[i] = ch
		}
		for seq := uint64(0); seq < beforeRestart; seq++ {
			for i, n := range names {
				require.NoError(t, chans[i].PublishWithContext(context.Background(), "", n, false, false,
					amqp.Publishing{DeliveryMode: amqp.Persistent, Body: mqBody(seq, mqBodySize)}))
			}
		}
		for i, n := range names {
			for got := 0; got < beforeRestart; got++ {
				select {
				case c := <-confirms[i]:
					require.Truef(t, c.Ack, "queue %s: pre-restart publish %d nacked", n, c.DeliveryTag)
				case <-time.After(60 * time.Second):
					t.Fatalf("queue %s: only %d/%d pre-restart publishes confirmed", n, got, beforeRestart)
				}
			}
		}
		for _, n := range names {
			ch, err := conn.Channel()
			require.NoError(t, err)
			require.NoError(t, ch.Qos(mqPrefetch, 0, false))
			deliveries, err := ch.Consume(n, "", false, false, false, false, nil)
			require.NoError(t, err)
			acked := 0
			deadline := time.After(60 * time.Second)
			for acked < beforeRestart {
				select {
				case d, ok := <-deliveries:
					require.Truef(t, ok, "queue %s: channel closed after %d acks", n, acked)
					require.NoError(t, d.Ack(false))
					acked++
				case <-deadline:
					t.Fatalf("queue %s: only acked %d/%d before restart", n, acked, beforeRestart)
				}
			}
			_ = ch.Close()
		}
	}()

	testShutdownServer(t, srv)
	_, uri2 := mqServer(t, dir)

	// Step 2: publish a fresh batch to each queue and require all of it back.
	conn2, err := amqp.Dial(uri2)
	require.NoError(t, err)
	defer conn2.Close()

	for _, n := range names {
		pubCh, err := conn2.Channel()
		require.NoError(t, err)
		_, err = pubCh.QueueDeclare(n, true, false, false, false, nil)
		require.NoError(t, err)
		require.NoError(t, pubCh.Confirm(false))
		confirms := pubCh.NotifyPublish(make(chan amqp.Confirmation, afterRestart+16))

		conCh, err := conn2.Channel()
		require.NoError(t, err)
		require.NoError(t, conCh.Qos(mqPrefetch, 0, false))
		deliveries, err := conCh.Consume(n, "", true, false, false, false, nil)
		require.NoError(t, err)

		// Sequences are offset well clear of the pre-restart ones so a delivered
		// body identifies unambiguously which era it came from.
		const era = uint64(1_000_000)
		for i := uint64(0); i < afterRestart; i++ {
			require.NoError(t, pubCh.PublishWithContext(context.Background(), "", n, false, false,
				amqp.Publishing{DeliveryMode: amqp.Persistent, Body: mqBody(era+i, mqBodySize)}))
		}
		for got := 0; got < afterRestart; got++ {
			select {
			case c := <-confirms:
				require.Truef(t, c.Ack, "queue %s: post-restart publish %d nacked", n, c.DeliveryTag)
			case <-time.After(60 * time.Second):
				t.Fatalf("queue %s: only %d/%d post-restart publishes confirmed", n, got, afterRestart)
			}
		}

		// Every post-restart confirmed message must arrive exactly once. Whether
		// already-acked pre-restart messages resurface is deliberately not
		// asserted here, see the doc comment: that is spec-legal at-least-once
		// redelivery after a crash-equivalent restart, and asserting against it
		// would contradict the ruling already recorded on
		// TestSparseMultiQueueRecovery in this same file. Resurrected
		// messages are counted and reported, not failed on.
		seen := make(map[uint64]int, afterRestart)
		var want uint64
		resurrected := 0
		deadline := time.After(60 * time.Second)
		for len(seen) < afterRestart {
			select {
			case d, ok := <-deliveries:
				require.Truef(t, ok, "queue %s: channel closed after %d/%d", n, len(seen), afterRestart)
				seq := mqSeq(d.Body)
				if seq < era {
					resurrected++ // pre-restart, already acked; permitted
					continue
				}
				seen[seq]++
				require.Equalf(t, 1, seen[seq], "queue %s: post-restart message %d delivered twice", n, seq)
				require.Equalf(t, era+want, seq,
					"queue %s: post-restart messages must be delivered in publication order; "+
						"expected %d, got %d", n, era+want, seq)
				want++
			case <-deadline:
				missing := make([]uint64, 0, 8)
				for i := uint64(0); i < afterRestart && len(missing) < 8; i++ {
					if seen[era+i] == 0 {
						missing = append(missing, era+i)
					}
				}
				t.Fatalf("POST-RESTART SEQUENCE REUSE: queue %s confirmed all %d post-restart "+
					"publishes but only %d were ever delivered (%d resurrected pre-restart "+
					"messages also arrived). After a restart a queue must not mint a delivery tag "+
					"it has already used: the reissued tag collides with the still-resident WAL "+
					"record at that offset, so the newly confirmed message is either shadowed by "+
					"the old record or lands below the recovered claim cursor; lost either way, "+
					"despite having been confirmed. First missing: %v",
					n, afterRestart, len(seen), resurrected, missing)
			}
		}
		t.Logf("queue %s: all %d post-restart confirmed messages delivered in order (%d already-acked "+
			"pre-restart messages also resurfaced, permitted)", n, len(seen), resurrected)
		_ = pubCh.Close()
		_ = conCh.Close()
	}
}

// TestConcurrentDeclareSurvivesRestart guards the queue-identity record
// against concurrent declares.
//
// Idempotent "declare the queue, then use it" is the single most common AMQP
// client pattern, and several connections doing it at once for the same
// brand-new queue is completely ordinary. If a queue's persisted identity (the
// record that tells a restarted broker which delivery-tag space the queue's
// existing messages live in) can be established by one declarer and then
// clobbered by a slower concurrent declarer writing a default record, the queue
// comes back after a restart believing it owns a different tag space from the
// one its own durable messages were written in. Its claim cursor and its
// minting then sit in different regions of the tag space, and the dispatch
// plane, which advances one integer at a time, can never bridge them.
//
// That failure is invisible until the restart, and then presents as a queue
// that accepts and confirms publishes but delivers nothing, which is why it
// needs a black-box test rather than an assertion on internals.
//
// Shape: many queues, each declared concurrently by several connections, all
// durable and all confirmed, then a restart, then a fresh publish to every
// queue. Every queue must deliver both its recovered messages and its new one.
// Deliberately many queues, because the race window is narrow and one queue
// hitting it is enough to fail the test.
//
// This is A race detector, not A deterministic test. A single run does not
// prove absence. Measured against the known-bad build it caught the defect in
// roughly 1 run in 3 (30 queues x 12 declarers), so a clean single run is weak
// evidence. Run it with -count=5 or more when using it as a gate:
//
//	go test -run TestConcurrentDeclareSurvivesRestart -count=5 .
//
// A failure is never a flake, the queue identity either survived the restart
// or it did not, and the assertion only fires when it did not.
func TestConcurrentDeclareSurvivesRestart(t *testing.T) {
	const (
		queues         = 30
		declarersEach  = 12
		msgsPerQueue   = 20
		deliveryBudget = 20 * time.Second
	)
	dir := t.TempDir()
	srv, uri := mqServer(t, dir)

	qName := func(i int) string { return fmt.Sprintf("mq-cdecl-q%d", i) }

	// Step 1: race the declares, then publish and confirm.
	func() {
		conns := make([]*amqp.Connection, declarersEach)
		for i := range conns {
			c, err := amqp.Dial(uri)
			require.NoError(t, err)
			conns[i] = c
			defer c.Close()
		}

		// All declarers hit every queue name at the same instant.
		var wg sync.WaitGroup
		start := make(chan struct{})
		errs := make(chan error, queues*declarersEach)
		for d := 0; d < declarersEach; d++ {
			for q := 0; q < queues; q++ {
				wg.Add(1)
				go func(conn *amqp.Connection, q int) {
					defer wg.Done()
					ch, err := conn.Channel()
					if err != nil {
						errs <- err
						return
					}
					defer ch.Close()
					<-start
					if _, err := ch.QueueDeclare(qName(q), true, false, false, false, nil); err != nil {
						errs <- err
					}
				}(conns[d], q)
			}
		}
		close(start)
		wg.Wait()
		close(errs)
		for err := range errs {
			require.NoError(t, err, "concurrent declare must succeed")
		}

		pubConn, err := amqp.Dial(uri)
		require.NoError(t, err)
		defer pubConn.Close()
		ch, err := pubConn.Channel()
		require.NoError(t, err)
		require.NoError(t, ch.Confirm(false))
		confirms := ch.NotifyPublish(make(chan amqp.Confirmation, queues*msgsPerQueue+16))
		for q := 0; q < queues; q++ {
			for m := uint64(0); m < msgsPerQueue; m++ {
				require.NoError(t, ch.PublishWithContext(context.Background(), "", qName(q), false, false,
					amqp.Publishing{DeliveryMode: amqp.Persistent, Body: mqBody(m, mqBodySize)}))
			}
		}
		for got := 0; got < queues*msgsPerQueue; got++ {
			select {
			case c := <-confirms:
				require.Truef(t, c.Ack, "publish %d nacked", c.DeliveryTag)
			case <-time.After(60 * time.Second):
				t.Fatalf("only %d/%d publishes confirmed", got, queues*msgsPerQueue)
			}
		}
	}()

	testShutdownServer(t, srv)
	_, uri2 := mqServerWithConfig(t, dir, nil)

	// Step 2: every queue must still work, recovered messages and a new one.
	conn2, err := amqp.Dial(uri2)
	require.NoError(t, err)
	defer conn2.Close()

	const marker = uint64(999_999)
	for q := 0; q < queues; q++ {
		ch, err := conn2.Channel()
		require.NoError(t, err)
		_, err = ch.QueueDeclare(qName(q), true, false, false, false, nil)
		require.NoError(t, err)
		require.NoError(t, ch.Qos(mqPrefetch, 0, false))
		deliveries, err := ch.Consume(qName(q), "", true, false, false, false, nil)
		require.NoError(t, err)

		require.NoError(t, ch.PublishWithContext(context.Background(), "", qName(q), false, false,
			amqp.Publishing{DeliveryMode: amqp.Persistent, Body: mqBody(marker, mqBodySize)}))

		// Expect the msgsPerQueue recovered messages plus the new marker.
		wantTotal := msgsPerQueue + 1
		seen := make(map[uint64]int, wantTotal)
		deadline := time.After(deliveryBudget)
		for len(seen) < wantTotal {
			select {
			case d, ok := <-deliveries:
				require.Truef(t, ok, "queue %s: channel closed after %d/%d", qName(q), len(seen), wantTotal)
				seq := mqSeq(d.Body)
				seen[seq]++
				require.Equalf(t, 1, seen[seq], "queue %s: message %d delivered twice", qName(q), seq)
			case <-deadline:
				_, gotMarker := seen[marker]
				t.Fatalf("QUEUE IDENTITY LOST ACROSS RESTART: queue %s delivered only %d of %d "+
					"expected messages within %s after a restart (new post-restart publish "+
					"delivered: %v). It was declared concurrently by %d connections before the "+
					"restart; if a concurrent declare overwrote the queue's persisted identity, the "+
					"queue now believes it owns a different delivery-tag space than its own durable "+
					"messages occupy, and its dispatch cursor can never reach them.",
					qName(q), len(seen), wantTotal, deliveryBudget, gotMarker, declarersEach)
			}
		}
		require.Contains(t, seen, marker, "queue %s: post-restart publish must be delivered", qName(q))
		_ = ch.Close()
	}
	t.Logf("all %d concurrently-declared queues recovered and accepted new publishes after restart", queues)
}

// TestRestartWithBacklogThenPublish is permanent coverage for the exact
// shape that let a silent-message-loss regression get written: a durable queue
// is restarted while it still holds an unacked backlog, and then more messages
// are published to it.
//
// Every other restart test in this suite either only consumes after the restart
// or only restarts an empty/fully-drained queue, so none of them can observe a
// queue whose post-restart minting overlaps tags it already used. That gap is
// why this needs to exist as its own test rather than as a variation of one.
//
// The invariant is the product's core durability promise, a publisher confirm
// means the broker has taken responsibility for the message, so every confirmed
// message must be consumable, whether it was confirmed before or after the
// restart. A queue that resumes minting at a tag it has already issued violates
// this twice over: the new message overwrites the shared WAL's index entry for
// the old one, and it lands below the queue's recovered claim cursor where no
// consumer will ever reach it, while the publisher has already been told it is
// safe.
//
// Deterministic by construction: no races, no timing windows. It either
// preserves every confirmed message or it does not.
func TestRestartWithBacklogThenPublish(t *testing.T) {
	const (
		beforeRestart = 400
		afterRestart  = 400
		era           = uint64(500_000) // post-restart sequences start here
	)
	dir := t.TempDir()
	srv, uri := mqServer(t, dir)

	const qName = "mq-backlog-q"

	// Step 1: publish a durable backlog and confirm it. Deliberately no
	// consumer, the queue must still be holding all of it at restart.
	func() {
		conn, err := amqp.Dial(uri)
		require.NoError(t, err)
		defer conn.Close()
		ch, err := conn.Channel()
		require.NoError(t, err)
		_, err = ch.QueueDeclare(qName, true, false, false, false, nil)
		require.NoError(t, err)
		require.NoError(t, ch.Confirm(false))
		confirms := ch.NotifyPublish(make(chan amqp.Confirmation, beforeRestart+16))

		for seq := uint64(0); seq < beforeRestart; seq++ {
			require.NoError(t, ch.PublishWithContext(context.Background(), "", qName, false, false,
				amqp.Publishing{DeliveryMode: amqp.Persistent, Body: mqBody(seq, mqBodySize)}))
		}
		for got := 0; got < beforeRestart; got++ {
			select {
			case c := <-confirms:
				require.Truef(t, c.Ack, "pre-restart publish %d nacked", c.DeliveryTag)
			case <-time.After(60 * time.Second):
				t.Fatalf("only %d/%d pre-restart publishes confirmed", got, beforeRestart)
			}
		}
	}()

	testShutdownServer(t, srv)
	_, uri2 := mqServer(t, dir)

	// Step 2: publish more to the same queue, on top of the recovered backlog.
	conn2, err := amqp.Dial(uri2)
	require.NoError(t, err)
	defer conn2.Close()
	pubCh, err := conn2.Channel()
	require.NoError(t, err)
	_, err = pubCh.QueueDeclare(qName, true, false, false, false, nil)
	require.NoError(t, err)
	require.NoError(t, pubCh.Confirm(false))
	confirms := pubCh.NotifyPublish(make(chan amqp.Confirmation, afterRestart+16))

	for i := uint64(0); i < afterRestart; i++ {
		require.NoError(t, pubCh.PublishWithContext(context.Background(), "", qName, false, false,
			amqp.Publishing{DeliveryMode: amqp.Persistent, Body: mqBody(era+i, mqBodySize)}))
	}
	for got := 0; got < afterRestart; got++ {
		select {
		case c := <-confirms:
			require.Truef(t, c.Ack, "post-restart publish %d nacked", c.DeliveryTag)
		case <-time.After(60 * time.Second):
			t.Fatalf("only %d/%d post-restart publishes confirmed", got, afterRestart)
		}
	}

	// Step 3: every confirmed message, from both eras, must be consumable.
	conCh, err := conn2.Channel()
	require.NoError(t, err)
	require.NoError(t, conCh.Qos(mqPrefetch, 0, false))
	deliveries, err := conCh.Consume(qName, "", true, false, false, false, nil)
	require.NoError(t, err)

	want := beforeRestart + afterRestart
	seen := make(map[uint64]int, want)
	// A healthy run drains all 800 in well under a second; this bound exists
	// only so the failure mode is a fast, legible assertion instead of a hang.
	deadline := time.After(30 * time.Second)
	for len(seen) < want {
		select {
		case d, ok := <-deliveries:
			require.Truef(t, ok, "delivery channel closed after %d/%d", len(seen), want)
			seq := mqSeq(d.Body)
			seen[seq]++
			require.Equalf(t, 1, seen[seq], "message %d delivered more than once", seq)
		case <-deadline:
			missingOld, missingNew := 0, 0
			for s := uint64(0); s < beforeRestart; s++ {
				if seen[s] == 0 {
					missingOld++
				}
			}
			for i := uint64(0); i < afterRestart; i++ {
				if seen[era+i] == 0 {
					missingNew++
				}
			}
			t.Fatalf("CONFIRMED MESSAGE LOST ACROSS RESTART-WITH-BACKLOG: %d/%d delivered "+
				"(%d of %d pre-restart missing, %d of %d post-restart missing). Every one of "+
				"these was positively confirmed to the publisher, so every one must be "+
				"consumable. A queue that resumes minting at a tag it already issued "+
				"overwrites the earlier message's WAL index entry and lands the new message "+
				"below the recovered claim cursor, losing one or both.",
				len(seen), want, missingOld, beforeRestart, missingNew, afterRestart)
		}
	}
	t.Logf("all %d confirmed messages survived (%d pre-restart backlog + %d published after restart)",
		len(seen), beforeRestart, afterRestart)
}

// TestDeleteRedeclareDoesNotReuseIdentity pins the queue-identity lifecycle
// across delete and re-declare of the same queue name.
//
// Under composite tag = (queueOrdinal, perQueueSequence), a queue's ordinal is
// the only thing separating its tags from every other queue's in a broker-wide,
// bare-uint64-keyed WAL. If an ordinal were ever recycled onto a new incarnation
// of a deleted queue name while the old incarnation still had state on disk,
// unreclaimed WAL records, index entries or ack-bitmap bits, the new queue would
// be minting into a tag space that already has occupants. That is the exact
// cross-queue corruption class the composite tag exists to prevent, reached from
// inside a single queue name instead of across two.
//
// The current policy is monotonic ordinals with no reuse, which makes this test
// pass trivially. That is the point: it pins the policy so that a later ordinal
// reclaim optimisation cannot quietly violate it without failing a test.
//
// Asserted, per cycle: a re-declared queue delivers exactly the messages
// published to this incarnation, and never a message from a previous one. Then
// the whole thing is put through a restart, because recovery is where a
// mis-assigned ordinal actually surfaces.
func TestDeleteRedeclareDoesNotReuseIdentity(t *testing.T) {
	const (
		cycles      = 4
		perCycle    = 100
		cycleStride = uint64(10_000) // incarnation N uses sequences N*stride...
	)
	dir := t.TempDir()
	srv, uri := mqServer(t, dir)

	const qName = "mq-redeclare-q"

	conn, err := amqp.Dial(uri)
	require.NoError(t, err)
	defer conn.Close()

	runCycle := func(t *testing.T, cycle int) {
		base := uint64(cycle) * cycleStride

		ch, err := conn.Channel()
		require.NoError(t, err)
		defer ch.Close()

		_, err = ch.QueueDeclare(qName, true, false, false, false, nil)
		require.NoError(t, err)
		require.NoError(t, ch.Confirm(false))
		confirms := ch.NotifyPublish(make(chan amqp.Confirmation, perCycle+16))

		for i := uint64(0); i < perCycle; i++ {
			require.NoError(t, ch.PublishWithContext(context.Background(), "", qName, false, false,
				amqp.Publishing{DeliveryMode: amqp.Persistent, Body: mqBody(base+i, mqBodySize)}))
		}
		for got := 0; got < perCycle; got++ {
			select {
			case c := <-confirms:
				require.Truef(t, c.Ack, "cycle %d: publish %d nacked", cycle, c.DeliveryTag)
			case <-time.After(30 * time.Second):
				t.Fatalf("cycle %d: only %d/%d confirmed", cycle, got, perCycle)
			}
		}

		conCh, err := conn.Channel()
		require.NoError(t, err)
		defer conCh.Close()
		require.NoError(t, conCh.Qos(mqPrefetch, 0, false))
		deliveries, err := conCh.Consume(qName, "", true, false, false, false, nil)
		require.NoError(t, err)

		seen := make(map[uint64]int, perCycle)
		deadline := time.After(30 * time.Second)
		for len(seen) < perCycle {
			select {
			case d, ok := <-deliveries:
				require.Truef(t, ok, "cycle %d: channel closed after %d/%d", cycle, len(seen), perCycle)
				seq := mqSeq(d.Body)
				require.GreaterOrEqualf(t, seq, base,
					"QUEUE IDENTITY REUSED: cycle %d received sequence %d, which belongs to a "+
						"PREVIOUS incarnation of queue %q. A re-declared queue must never deliver "+
						"messages published to the deleted queue that preceded it; if it does, the "+
						"new incarnation is minting into a tag space that still has occupants.",
					cycle, seq, qName)
				seen[seq]++
				require.Equalf(t, 1, seen[seq], "cycle %d: sequence %d delivered twice", cycle, seq)
			case <-deadline:
				t.Fatalf("cycle %d: only %d/%d of this incarnation's messages delivered",
					cycle, len(seen), perCycle)
			}
		}
		_ = conCh.Close()

		// Tear the queue down so the next cycle is a genuine re-declare.
		delCh, err := conn.Channel()
		require.NoError(t, err)
		_, err = delCh.QueueDelete(qName, false, false, false)
		require.NoError(t, err, "cycle %d: queue delete", cycle)
		_ = delCh.Close()
	}

	for cycle := 1; cycle <= cycles; cycle++ {
		runCycle(t, cycle)
	}

	// Final incarnation left in place with an unconsumed backlog, then restarted:
	// recovery is where a mis-assigned or recycled ordinal actually surfaces.
	finalBase := uint64(cycles+1) * cycleStride
	func() {
		ch, err := conn.Channel()
		require.NoError(t, err)
		defer ch.Close()
		_, err = ch.QueueDeclare(qName, true, false, false, false, nil)
		require.NoError(t, err)
		require.NoError(t, ch.Confirm(false))
		confirms := ch.NotifyPublish(make(chan amqp.Confirmation, perCycle+16))
		for i := uint64(0); i < perCycle; i++ {
			require.NoError(t, ch.PublishWithContext(context.Background(), "", qName, false, false,
				amqp.Publishing{DeliveryMode: amqp.Persistent, Body: mqBody(finalBase+i, mqBodySize)}))
		}
		for got := 0; got < perCycle; got++ {
			select {
			case c := <-confirms:
				require.True(t, c.Ack, "final incarnation publish nacked")
			case <-time.After(30 * time.Second):
				t.Fatalf("final incarnation: only %d/%d confirmed", got, perCycle)
			}
		}
	}()
	testShutdownServer(t, srv)
	_, uri2 := mqServer(t, dir)

	conn2, err := amqp.Dial(uri2)
	require.NoError(t, err)
	defer conn2.Close()
	ch2, err := conn2.Channel()
	require.NoError(t, err)
	_, err = ch2.QueueDeclare(qName, true, false, false, false, nil)
	require.NoError(t, err)
	require.NoError(t, ch2.Qos(mqPrefetch, 0, false))
	deliveries, err := ch2.Consume(qName, "", true, false, false, false, nil)
	require.NoError(t, err)

	seen := make(map[uint64]int, perCycle)
	deadline := time.After(30 * time.Second)
	for len(seen) < perCycle {
		select {
		case d, ok := <-deliveries:
			require.Truef(t, ok, "after restart: channel closed after %d/%d", len(seen), perCycle)
			seq := mqSeq(d.Body)
			require.GreaterOrEqualf(t, seq, finalBase,
				"QUEUE IDENTITY REUSED ACROSS RESTART: recovered sequence %d, which belongs to a "+
					"deleted earlier incarnation of %q. Recovery must not resurrect a previous "+
					"incarnation's messages into the current one.", seq, qName)
			seen[seq]++
			require.Equalf(t, 1, seen[seq], "after restart: sequence %d delivered twice", seq)
		case <-deadline:
			t.Fatalf("after restart: only %d/%d of the final incarnation's messages recovered",
				len(seen), perCycle)
		}
	}
	t.Logf("%d delete/redeclare cycles plus a restart: every incarnation delivered only its own messages", cycles)
}

// TestOrdinalAllocatorHighWaterSurvivesRestart pins the second of the two
// persistence properties that ordinal-aware recovery makes load-bearing.
//
// Property (a), each queue's own ordinal is durably persisted, is exercised by
// TestDeleteRedeclareDoesNotReuseIdentity and by the restart tests.
//
// Property (b), covered here, is the ordinal allocator's high-water mark. When a
// queue is deleted its metadata record goes away, but its durable records stay
// in the shared WAL (there is no purge-by-queue). If the allocator rebuilds its
// high-water only from the metadata of queues that still exist, then after a
// restart it can hand out an ordinal that a deleted queue already used, and the
// new owner of that ordinal starts minting tags that collide, in a broker-wide
// bare-uint64-keyed index, with records that are still physically present. That
// is cross-incarnation bleed reached through the allocator rather than through a
// single queue name, and no per-queue check would catch it.
//
// Two sequences, both requiring a restart to sit between the delete and the next
// declare, which is exactly what none of the other tests do:
//
//  1. same name:  declare A -> publish -> delete A -> restart -> declare A ->
//     publish -> restart -> consume. A's second incarnation must serve only its
//     own messages.
//  2. fresh name: after A is deleted and the broker restarted, a brand-new queue
//     B must not be handed A's retired ordinal. B publishes, restarts, and must
//     get every one of its messages back.
//
// Sequence 2 is the one that isolates the allocator: B has no history of its
// own, so anything it loses can only have come from inheriting a dirty ordinal.
func TestOrdinalAllocatorHighWaterSurvivesRestart(t *testing.T) {
	const (
		firstBatch  = 200
		secondBatch = 200
		eraFirst    = uint64(0)
		eraSecond   = uint64(100_000)
		eraFresh    = uint64(200_000)
	)
	dir := t.TempDir()

	const qA = "mq-hw-a"
	const qB = "mq-hw-b"

	publishConfirmed := func(t *testing.T, uri, queue string, base uint64, n int) {
		t.Helper()
		conn, err := amqp.Dial(uri)
		require.NoError(t, err)
		defer conn.Close()
		ch, err := conn.Channel()
		require.NoError(t, err)
		_, err = ch.QueueDeclare(queue, true, false, false, false, nil)
		require.NoError(t, err)
		require.NoError(t, ch.Confirm(false))
		confirms := ch.NotifyPublish(make(chan amqp.Confirmation, n+16))
		for i := uint64(0); i < uint64(n); i++ {
			require.NoError(t, ch.PublishWithContext(context.Background(), "", queue, false, false,
				amqp.Publishing{DeliveryMode: amqp.Persistent, Body: mqBody(base+i, mqBodySize)}))
		}
		for got := 0; got < n; got++ {
			select {
			case c := <-confirms:
				require.Truef(t, c.Ack, "%s: publish %d nacked", queue, c.DeliveryTag)
			case <-time.After(30 * time.Second):
				t.Fatalf("%s: only %d/%d confirmed", queue, got, n)
			}
		}
	}

	consumeExactly := func(t *testing.T, uri, queue string, base uint64, n int) {
		t.Helper()
		conn, err := amqp.Dial(uri)
		require.NoError(t, err)
		defer conn.Close()
		ch, err := conn.Channel()
		require.NoError(t, err)
		_, err = ch.QueueDeclare(queue, true, false, false, false, nil)
		require.NoError(t, err)
		require.NoError(t, ch.Qos(mqPrefetch, 0, false))
		deliveries, err := ch.Consume(queue, "", true, false, false, false, nil)
		require.NoError(t, err)

		seen := make(map[uint64]int, n)
		deadline := time.After(30 * time.Second)
		for len(seen) < n {
			select {
			case d, ok := <-deliveries:
				require.Truef(t, ok, "%s: channel closed after %d/%d", queue, len(seen), n)
				seq := mqSeq(d.Body)
				require.GreaterOrEqualf(t, seq, base,
					"RETIRED ORDINAL REUSED: queue %q was served sequence %d, which belongs to a "+
						"deleted queue's records still resident in the shared WAL. The ordinal "+
						"allocator's high-water mark must survive restart, or a new queue inherits "+
						"a retired ordinal and mints tags that collide with those records.",
					queue, seq)
				seen[seq]++
				require.Equalf(t, 1, seen[seq], "%s: sequence %d delivered twice", queue, seq)
			case <-deadline:
				t.Fatalf("%s: only %d/%d of its own messages delivered", queue, len(seen), n)
			}
		}
	}

	// --- Sequence 1: same name, restart between delete and redeclare ---
	srv1, uri1 := mqServer(t, dir)
	publishConfirmed(t, uri1, qA, eraFirst, firstBatch)

	func() {
		conn, err := amqp.Dial(uri1)
		require.NoError(t, err)
		defer conn.Close()
		ch, err := conn.Channel()
		require.NoError(t, err)
		_, err = ch.QueueDelete(qA, false, false, false)
		require.NoError(t, err, "delete %s", qA)
	}()
	testShutdownServer(t, srv1)

	// The allocator must come back knowing qA's retired ordinal is spent.
	srv2, uri2 := mqServer(t, dir)
	publishConfirmed(t, uri2, qA, eraSecond, secondBatch)
	testShutdownServer(t, srv2)

	srv3, uri3 := mqServer(t, dir)
	consumeExactly(t, uri3, qA, eraSecond, secondBatch)

	// --- Sequence 2: a brand-new name must not inherit a retired ordinal ---
	func() {
		conn, err := amqp.Dial(uri3)
		require.NoError(t, err)
		defer conn.Close()
		ch, err := conn.Channel()
		require.NoError(t, err)
		_, err = ch.QueueDelete(qA, false, false, false)
		require.NoError(t, err, "second delete of %s", qA)
	}()
	testShutdownServer(t, srv3)

	srv4, uri4 := mqServer(t, dir)
	publishConfirmed(t, uri4, qB, eraFresh, firstBatch)
	testShutdownServer(t, srv4)

	_, uri5 := mqServer(t, dir)
	consumeExactly(t, uri5, qB, eraFresh, firstBatch)

	t.Logf("ordinal allocator high-water survived %d restarts across delete/redeclare and a fresh queue", 4)
}

// TestMultiQueueWithConfirmsDelivers covers the blind spot of
// TestConcurrentMultiQueueDelivery*, which publishes without publisher confirms.
// The real benchmark workload is durable publishes with confirms and a bounded
// outstanding window, and under that shape a starving broker leaves one queue
// receiving essentially nothing while its neighbour runs at full speed.
// Measured with the standalone perftest harness, 2 queues x 3 producers /
// 3 consumers, durable+confirm, 1 KB bodies, 12s: the starved queue consumed
// 304 / 430 / 302 across three runs while its neighbour consumed ~1.72M each
// time, and with confirms turned off and nothing else changed, both queues ran
// healthily at ~199K/s aggregate.
//
// The confirm path matters mechanically, not incidentally: a bounded outstanding
// window couples the producer to the broker's confirm latency, so a queue whose
// confirms or deliveries stall throttles its own publishers. Testing only the
// unbounded no-confirm path cannot observe that coupling at all.
//
// It asserts the same liveness property as the original repro, without a
// clock: each queue must reach a fixed number of acks while every producer of
// every queue is still publishing, so a queue starved by its neighbour's load
// never gets there. How fast is not asserted; rates belong to the benchmarks.
//
// Limitation: this test does not reproduce the perftest starvation, the
// concurrent-declare one described above. Do not read a pass as coverage of
// that defect.
//
// The reason it cannot reproduce the declare race is itself the key diagnostic.
// The trigger is concurrent queue declaration, not load and not confirms alone. Two perftest
// processes declare their queues at the same instant and one queue then starves
// for the life of the process (4/4 runs, including at 1 producer / 1 consumer
// where the healthy queue runs at 101K/s, far below the 145K single-queue
// ceiling, so there is spare capacity the starved queue cannot use). Staggering
// the two declares by three seconds recovers it 3/3. Turning confirms off with
// simultaneous declares is also healthy. It needs both concurrent declare and
// confirms.
//
// This test declares every queue sequentially from one client before publishing,
// which is exactly the staggered-declare case. A test that reproduces the real
// defect must race the declares across independent connections, and should be
// written once the mechanism is understood: guessing at the race shape would
// produce a test that passes for the wrong reason.
func TestMultiQueueWithConfirmsDelivers(t *testing.T) {
	const (
		queues      = 2
		producers   = 3
		consumers   = 3
		outstanding = 200 // per producer; mirrors perftest's bounded window
		bodySize    = 1024
		// liveCount is how many acks each queue must reach while every
		// producer of every queue is still publishing.
		liveCount = producers * mqLiveSet
	)
	_, uri := mqServer(t, t.TempDir())

	names := make([]string, queues)
	published := make([]*atomic.Int64, queues)
	consumed := make([]*atomic.Int64, queues)
	// one closed-delivery counter per queue plus an Ack-error channel, so a
	// consumer death is surfaced rather than silent.
	closed := make([]*atomic.Int64, queues)
	for i := range names {
		names[i] = fmt.Sprintf("mq-cfm-q%d", i+1)
		published[i] = &atomic.Int64{}
		consumed[i] = &atomic.Int64{}
		closed[i] = &atomic.Int64{}
	}
	ackErrors := make(chan error, 1)
	// acked wakes the live wait below on every ack; failed counts producers
	// that stopped on an error before stop closed.
	acked := make(chan struct{}, 1)
	var failed atomic.Int64

	var connMu sync.Mutex
	var conns []*amqp.Connection
	track := func(c *amqp.Connection) *amqp.Connection {
		connMu.Lock()
		conns = append(conns, c)
		connMu.Unlock()
		return c
	}
	t.Cleanup(func() {
		connMu.Lock()
		pending := conns
		conns = nil
		connMu.Unlock()
		var wg sync.WaitGroup
		for _, c := range pending {
			wg.Add(1)
			go func(c *amqp.Connection) { defer wg.Done(); _ = c.CloseDeadline(time.Now().Add(2 * time.Second)) }(c)
		}
		done := make(chan struct{})
		go func() { wg.Wait(); close(done) }()
		select {
		case <-done:
		case <-time.After(10 * time.Second):
		}
	})

	stop := make(chan struct{})
	var stopOnce sync.Once
	t.Cleanup(func() { stopOnce.Do(func() { close(stop) }) })

	// same symmetric start gate as the original repro, so both queues' producers
	// begin publishing at one instant.
	start := mqNewStartBarrier(t)

	// Consumers first so they are registered before any publish.
	for qi := 0; qi < queues; qi++ {
		for c := 0; c < consumers; c++ {
			conn, err := amqp.Dial(uri)
			require.NoError(t, err)
			track(conn)
			ch, err := conn.Channel()
			require.NoError(t, err)
			_, err = ch.QueueDeclare(names[qi], true, false, false, false, nil)
			require.NoError(t, err)
			require.NoError(t, ch.Qos(mqPrefetch, 0, false))
			deliveries, err := ch.Consume(names[qi], "", false, false, false, false, nil)
			require.NoError(t, err)
			cnt := consumed[qi]
			qName := names[qi]
			closedCount := closed[qi]
			go func() {
				for {
					select {
					case <-stop:
						return
					case d, ok := <-deliveries:
						if !ok {
							closedCount.Add(1)
							return
						}
						if err := d.Ack(false); err != nil {
							select {
							case ackErrors <- fmt.Errorf("queue %s: delivery Ack failed: %w", qName, err):
							default:
							}
							return
						}
						cnt.Add(1)
						select {
						case acked <- struct{}{}:
						default:
						}
					}
				}
			}()
		}
	}

	// Producers with publisher confirms and a bounded outstanding window.
	body := make([]byte, bodySize)
	for qi := 0; qi < queues; qi++ {
		for p := 0; p < producers; p++ {
			conn, err := amqp.Dial(uri)
			require.NoError(t, err)
			track(conn)
			ch, err := conn.Channel()
			require.NoError(t, err)
			require.NoError(t, ch.Confirm(false))
			confirms := ch.NotifyPublish(make(chan amqp.Confirmation, outstanding+16))
			qName := names[qi]
			cnt := published[qi]
			go func() {
				if !start.Wait(stop) {
					return
				}
				pub := amqp.Publishing{DeliveryMode: amqp.Persistent, Body: body}
				inFlight := 0
				for {
					select {
					case <-stop:
						return
					default:
					}
					// Bounded outstanding: drain a confirm before exceeding the cap.
					if inFlight >= outstanding {
						select {
						case <-confirms:
							inFlight--
						case <-stop:
							return
						}
						continue
					}
					if err := ch.PublishWithContext(context.Background(), "", qName, false, false, pub); err != nil {
						failed.Add(1)
						return
					}
					inFlight++
					cnt.Add(1)
				}
			}()
		}
	}

	// no producer may have published before the gate opens.
	var preRelease int64
	for _, p := range published {
		preRelease += p.Load()
	}
	require.Zero(t, preRelease, "a producer published before the start barrier was released")
	start.Release()

	// Each queue must reach liveCount acks while every producer of both
	// queues is still publishing: the deterministic form of "a queue keeps
	// delivering while another is published to under confirms". A queue
	// starved by the other's load never gets there while the load runs and
	// fails the hang guard by name. No rate is asserted.
	guard := time.NewTimer(mqLiveSetGuard)
	defer guard.Stop()
	live := func() bool {
		for _, c := range consumed {
			if c.Load() < liveCount {
				return false
			}
		}
		return true
	}
	for !live() {
		select {
		case <-acked:
		case err := <-ackErrors:
			t.Fatal(err)
		case <-guard.C:
			var b strings.Builder
			for i, n := range names {
				fmt.Fprintf(&b, " %s: published=%d acked=%d;", n, published[i].Load(), consumed[i].Load())
			}
			t.Fatalf("QUEUE STARVED UNDER CONFIRMS: not every queue reached %d acks while all queues were being published to:%s%s",
				liveCount, b.String(), mqConsumerDeathHint(mqClosedCounts(closed), names))
		}
	}
	require.Zero(t, failed.Load(), "a producer stopped publishing before every queue reached its acks")
	stopOnce.Do(func() { close(stop) })
	if n := mqTotalClosed(closed); n > 0 {
		t.Fatalf("consumer death while publishing: %d delivery channel(s) closed", n)
	}
}
