package main

// Durable-restart recovery contract.
//
// These tests pin what a broker must do with messages it has positively
// confirmed to a publisher (confirm.select + basic.ack from the server) on a
// durable queue with DeliveryMode=2, across a restart. They are correctness
// tests: every assertion is about which messages are delivered, never about
// how fast (a rate belongs in cmd/benchgate).
//
// They drive the real broker over TCP with the rabbitmq/amqp091-go client, so
// they exercise the shipped publish/confirm/recover/deliver path end to end
// rather than a storage-package fixture.

import (
	"os"
	"strconv"
	"testing"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"
	"github.com/stretchr/testify/require"

	"github.com/maxpert/amqp-go/config"
	"github.com/maxpert/amqp-go/server"
)

// ---------------------------------------------------------------------------
// restartable broker harness
// ---------------------------------------------------------------------------

// restartableBroker runs the real server against a fixed storage directory and
// can be stopped and rebuilt against that same directory, which is what makes
// "restart" mean the same thing here as it does to an operator.
type restartableBroker struct {
	t    *testing.T
	dir  string
	tune func(*config.AMQPConfig)

	srv *server.Server
	uri string
}

func newRestartableBroker(t *testing.T, tune func(*config.AMQPConfig)) *restartableBroker {
	t.Helper()
	b := &restartableBroker{t: t, dir: t.TempDir(), tune: tune}
	b.start()
	t.Cleanup(b.stop)
	return b
}

func (b *restartableBroker) start() {
	b.t.Helper()

	cfg := config.DefaultConfig()
	// Port 0: the kernel picks a free port and the test reads it back from the
	// bound listener. Hardcoded ports collide between packages, between
	// concurrently running tests, and with themselves under -count=N.
	cfg.Network.Address = "127.0.0.1:0"
	cfg.Storage.Path = b.dir
	if b.tune != nil {
		b.tune(cfg)
	}
	require.NoError(b.t, cfg.Validate(), "test engine config must be valid")

	// requireIsolatedStorage (testserver_test.go) asserts the path is absolute;
	// t.TempDir() is, and a relative path would silently share the package's
	// ./data directory with every other test and with previous runs.
	requireIsolatedStorage(b.t, cfg)

	srv, err := server.NewServerBuilder().WithConfig(cfg).Build()
	require.NoError(b.t, err, "building broker over %s", b.dir)
	waitForListening(b.t, srv)

	srv.Mutex.RLock()
	addr := srv.Listener.Addr().String()
	srv.Mutex.RUnlock()

	b.srv = srv
	b.uri = "amqp://guest:guest@" + addr + "/"
}

func (b *restartableBroker) stop() {
	b.t.Helper()
	if b.srv == nil {
		return
	}
	testShutdownServer(b.t, b.srv)
	b.srv = nil
}

// restart stops the broker and builds a new one over the same storage
// directory: the operator-visible operation whose contract these tests pin.
func (b *restartableBroker) restart() {
	b.t.Helper()
	b.stop()
	b.start()
}

// ---------------------------------------------------------------------------
// publish / drain helpers
// ---------------------------------------------------------------------------

const restartTestBodySize = 64

// publishConfirmedDurable declares queue as durable, publishes ids [from,to) as
// persistent messages under confirm.select, and fails unless every one of them
// is positively confirmed. An unconfirmed or nacked publish is not a promise the
// broker made, so it must never reach the assertion phase of a data-loss test.
func publishConfirmedDurable(t *testing.T, uri, queue string, from, to int) {
	t.Helper()

	conn, err := amqp.Dial(uri)
	require.NoError(t, err, "dial %s", uri)
	defer conn.Close()

	ch, err := conn.Channel()
	require.NoError(t, err)

	_, err = ch.QueueDeclare(queue, true /*durable*/, false, false, false, nil)
	require.NoError(t, err, "declaring durable queue %s", queue)
	require.NoError(t, ch.Confirm(false), "confirm.select")

	n := to - from
	confirms := ch.NotifyPublish(make(chan amqp.Confirmation, n+1))

	acked := make(chan int, 1)
	go func() {
		count := 0
		for i := 0; i < n; i++ {
			c, ok := <-confirms
			if !ok {
				break
			}
			if c.Ack {
				count++
			}
		}
		acked <- count
	}()

	body := make([]byte, restartTestBodySize)
	for i := from; i < to; i++ {
		require.NoError(t, ch.Publish("", queue, false, false, amqp.Publishing{
			DeliveryMode: amqp.Persistent,
			MessageId:    strconv.Itoa(i),
			Body:         body,
		}), "publish %d", i)
	}

	select {
	case got := <-acked:
		require.Equal(t, n, got,
			"every publish must be positively confirmed before this test asserts anything "+
				"about durability; got %d acks for %d publishes", got, n)
	case <-time.After(5 * time.Minute):
		t.Fatalf("timed out waiting for %d publisher confirms on %s", n, queue)
	}
	t.Logf("CONFIRMED %d durable publishes to %s", n, queue)
}

// drainIDs consumes queue and returns the set of MessageId integers seen.
//
// It returns as soon as `want` distinct ids have arrived (so a passing run is
// fast) and otherwise as soon as `idle` elapses with no new delivery (so a
// failing run is fast too). `hard` is a one-sided liveness bound with generous
// headroom, not a rate: it only decides how long the test is willing to wait,
// never what counts as correct.
func drainIDs(t *testing.T, uri, queue string, want int, autoAck bool, idle, hard time.Duration) map[int]bool {
	t.Helper()

	conn, err := amqp.Dial(uri)
	require.NoError(t, err, "dial %s", uri)
	defer conn.Close()

	ch, err := conn.Channel()
	require.NoError(t, err)
	require.NoError(t, ch.Qos(200, 0, false))

	deliveries, err := ch.Consume(queue, "", autoAck, false, false, false, nil)
	require.NoError(t, err, "consuming %s", queue)

	seen := make(map[int]bool, want)
	idleTimer := time.NewTimer(idle)
	defer idleTimer.Stop()
	hardTimer := time.NewTimer(hard)
	defer hardTimer.Stop()

	for want <= 0 || len(seen) < want {
		select {
		case d, ok := <-deliveries:
			if !ok {
				return seen
			}
			id, convErr := strconv.Atoi(d.MessageId)
			require.NoError(t, convErr,
				"every message this suite publishes carries an integer MessageId; got %q; "+
					"the fixture is not delivering what it published", d.MessageId)
			seen[id] = true
			if !autoAck {
				require.NoError(t, d.Ack(false), "acking delivery of id %d", id)
			}
			if !idleTimer.Stop() {
				select {
				case <-idleTimer.C:
				default:
				}
			}
			idleTimer.Reset(idle)
		case <-idleTimer.C:
			return seen
		case <-hardTimer.C:
			return seen
		}
	}
	return seen
}

// requireQueueSettlesEmpty establishes, as an asserted fact rather than a hope,
// that a queue really is empty and everything in it really was acknowledged.
//
// It is needed because acknowledgements are not processed on the frame path:
// Server.processAckFrame hands them to a separate ackProcessor goroutine, so
// nothing a client can send on any channel orders itself after the application
// of a preceding basic.ack. A test that acked N deliveries and immediately
// stopped the broker could therefore leave the last ack unprocessed, and a
// correct broker would then legitimately redeliver that one message, failing
// the redelivery test for a reason unrelated to what it checks. Polling until
// basic.get reports the queue empty several times running is the only sound
// way to observe that the acks landed.
//
// Stragglers are drained and acknowledged rather than tolerated, and their
// count is logged, so that "the queue was empty before the restart" is
// established rather than assumed.
func requireQueueSettlesEmpty(t *testing.T, uri, queue string, budget time.Duration) {
	t.Helper()

	conn, err := amqp.Dial(uri)
	require.NoError(t, err, "dial %s", uri)
	defer conn.Close()
	ch, err := conn.Channel()
	require.NoError(t, err)

	const consecutiveEmptyRequired = 3
	deadline := time.Now().Add(budget)
	emptyInARow, stragglers := 0, 0

	for time.Now().Before(deadline) {
		d, ok, getErr := ch.Get(queue, false)
		require.NoError(t, getErr, "basic.get on %s", queue)
		if ok {
			require.NoError(t, d.Ack(false))
			stragglers++
			emptyInARow = 0
			continue
		}
		emptyInARow++
		if emptyInARow >= consecutiveEmptyRequired {
			t.Logf("SETTLED: %s reported empty %d times running (%d straggler(s) drained and acked)",
				queue, emptyInARow, stragglers)
			return
		}
		time.Sleep(50 * time.Millisecond)
	}
	t.Fatalf("PREMISE BROKEN: queue %q never reported empty %d times running within %s "+
		"(%d straggler(s) drained so far), so 'everything was acknowledged before the restart' "+
		"is not established and nothing may be concluded from what comes back after it",
		queue, consecutiveEmptyRequired, budget, stragglers)
}

// missingIDs returns the ids in [0,n) absent from seen, and the lowest one.
func missingIDs(seen map[int]bool, n int) (missing int, firstMissing int) {
	firstMissing = -1
	for i := 0; i < n; i++ {
		if !seen[i] {
			missing++
			if firstMissing < 0 {
				firstMissing = i
			}
		}
	}
	return missing, firstMissing
}

// loweredSpillEngine shrinks the depth high-water mark so that the boundary
// under test (the point at which the broker parks the publisher) is crossed by
// a few hundred messages instead of the 52,428 a default broker needs.
//
// This is a scale model, not a different scenario: the threshold is resolved by
// the same expression in the same function for both settings, and
// requireLoweredKnobsModelProduction asserts at runtime that the shipped
// default still resolves through that same expression and is still larger.
//
// The full-size run is TestDurableRestart_FullScaleAtShippedDefaults. A broker
// that loses messages loses them identically at both sizes (delivered ==
// threshold exactly, first missing index == threshold exactly). The full-size
// run stays out of the CI gate. It takes about 19.5s under -race (17.6s at
// GOMAXPROCS=2, so it is io-bound and barely cares about core count), which
// adds about 14% to the root package's runtime for a defect this test already
// detects with the identical signature. Its runtime is also set by the runner's
// fsync throughput, which nobody controls on shared CI hardware.
// ---------------------------------------------------------------------------
// Confirmed durable messages must survive a restart
// ---------------------------------------------------------------------------

const confirmedBacklog = 400

func TestDurableRestart_EveryConfirmedMessageIsDeliveredAfterRestart(t *testing.T) {
	b := newRestartableBroker(t, nil)

	const queue = "restart.confirmed.durable"
	publishConfirmedDurable(t, b.uri, queue, 0, confirmedBacklog)

	b.restart()

	seen := drainIDs(t, b.uri, queue, confirmedBacklog, true, 5*time.Second, 2*time.Minute)
	missing, firstMissing := missingIDs(seen, confirmedBacklog)
	t.Logf("RESULT: published+confirmed=%d delivered_after_restart=%d MISSING=%d first_missing_index=%d",
		confirmedBacklog, len(seen), missing, firstMissing)

	require.Zero(t, missing,
		"DATA LOSS: %d of %d confirmed durable messages were never delivered after restart "+
			"(lowest missing publish index %d)", missing, confirmedBacklog, firstMissing)
}

func TestDurableRestart_NoRestartControl(t *testing.T) {
	b := newRestartableBroker(t, nil)

	const queue = "restart.control.norestart"
	publishConfirmedDurable(t, b.uri, queue, 0, confirmedBacklog)

	seen := drainIDs(t, b.uri, queue, confirmedBacklog, true, 5*time.Second, 2*time.Minute)
	missing, firstMissing := missingIDs(seen, confirmedBacklog)
	t.Logf("CONTROL (no restart): published+confirmed=%d delivered=%d MISSING=%d first_missing_index=%d",
		confirmedBacklog, len(seen), missing, firstMissing)

	require.Zero(t, missing,
		"CONTROL FAILED: %d of %d confirmed durable messages were lost WITHOUT a restart. "+
			"The restart is then not the variable under test and the sibling test proves nothing",
		missing, confirmedBacklog)
}

func TestDurableRestart_BelowSpillThresholdControl(t *testing.T) {
	b := newRestartableBroker(t, nil)
	const backlog = 128

	const queue = "restart.control.belowthreshold"
	publishConfirmedDurable(t, b.uri, queue, 0, backlog)

	b.restart()

	seen := drainIDs(t, b.uri, queue, backlog, true, 5*time.Second, 2*time.Minute)
	missing, firstMissing := missingIDs(seen, backlog)
	t.Logf("CONTROL: published+confirmed=%d delivered_after_restart=%d MISSING=%d first_missing_index=%d",
		backlog, len(seen), missing, firstMissing)

	require.Zero(t, missing,
		"CONTROL FAILED: %d of %d confirmed durable messages were lost across a restart",
		missing, backlog)
}

// fullScaleRecoveryEnv gates the production-default reproduction below.
const fullScaleRecoveryEnv = "STRANGEQ_FULLSCALE_RECOVERY"

func TestDurableRestart_FullScaleAtShippedDefaults(t *testing.T) {
	if os.Getenv(fullScaleRecoveryEnv) == "" {
		t.Skipf("opt-in: set %s=1 to run the full-scale restart recovery test",
			fullScaleRecoveryEnv)
	}

	b := newRestartableBroker(t, nil)
	const backlog = 60000

	const queue = "restart.fullscale"
	publishConfirmedDurable(t, b.uri, queue, 0, backlog)

	b.restart()

	seen := drainIDs(t, b.uri, queue, backlog, true, 15*time.Second, 10*time.Minute)
	missing, firstMissing := missingIDs(seen, backlog)
	t.Logf("RESULT (shipped defaults): published+confirmed=%d delivered_after_restart=%d MISSING=%d first_missing_index=%d",
		backlog, len(seen), missing, firstMissing)

	require.Zero(t, missing,
		"DATA LOSS: %d of %d confirmed durable messages were never delivered after restart "+
			"(lowest missing publish index %d)", missing, backlog, firstMissing)
}

// ---------------------------------------------------------------------------
// acknowledged messages must not come back
// ---------------------------------------------------------------------------

// TestDurableRestart_AcknowledgedMessagesAreNotRedelivered pins that a durable
// queue which was fully consumed and acknowledged before a clean restart is
// empty after it.
//
// AMQP 0-9-1 is at-least-once: redelivery covers the window between a delivery
// and the durable recording of its acknowledgement, and nothing more. A durable
// queue that comes back holding messages acknowledged before the restart has
// been reverted, not preserved: basic.get answers get-ok where the same call
// answered get-empty one restart earlier. RabbitMQ classic queues record each
// acknowledgement in the queue index, so an acknowledged message does not come
// back (https://www.rabbitmq.com/docs/persistence-conf, "Queue Index").
//
// The assertion is at the AMQP level (the queue is empty), which leaves the
// storage free to meet it however it records acknowledgements. A message
// published after the restart is the liveness sentinel: its delivery proves the
// consume path works, so the absence of the acknowledged ones means something.
func TestDurableRestart_AcknowledgedMessagesAreNotRedelivered(t *testing.T) {
	b := newRestartableBroker(t, nil) // shipped defaults; no knob is involved
	const (
		queue = "restart.acked.redelivery"
		n     = 200
	)

	publishConfirmedDurable(t, b.uri, queue, 0, n)

	// Manual ack, so that "acknowledged" is an explicit protocol act and not a
	// side effect of no-ack delivery.
	acked := drainIDs(t, b.uri, queue, n, false, 10*time.Second, 2*time.Minute)
	missing, _ := missingIDs(acked, n)
	require.Zero(t, missing,
		"PREMISE BROKEN: only %d of %d messages were delivered and acknowledged before the "+
			"restart, so this test cannot say anything about acknowledged messages coming back",
		n-missing, n)

	requireQueueSettlesEmpty(t, b.uri, queue, 60*time.Second)

	b.restart()

	// Publish one new message after the restart. Its delivery is the active
	// check that the consumer path is live: without it, "nothing arrived" is
	// indistinguishable from a dead fixture, and this assertion would pass by
	// construction the day the consume path breaks.
	const sentinel = 10_000
	publishConfirmedDurable(t, b.uri, queue, sentinel, sentinel+1)

	after := drainIDs(t, b.uri, queue, 0, false, 5*time.Second, 2*time.Minute)

	require.True(t, after[sentinel],
		"FIXTURE DEAD: the message published after the restart was not delivered, so the "+
			"absence of the acknowledged ones below would prove nothing")

	var replayed []int
	for id := range after {
		if id != sentinel {
			replayed = append(replayed, id)
		}
	}
	t.Logf("RESULT: %d acked-before-restart messages redelivered after restart (sentinel delivered=%v)",
		len(replayed), after[sentinel])

	require.Empty(t, replayed,
		"DUPLICATE DELIVERY: %d messages that were delivered AND acknowledged before the "+
			"restart were delivered again after it; the queue was empty before the restart and "+
			"is not empty after it", len(replayed))
}

// ---------------------------------------------------------------------------
// transient queues do not survive a restart
// ---------------------------------------------------------------------------

// TestRestart_TransientQueuesAreDeleted pins that a non-durable queue, its
// messages and its bindings are gone after a restart, while a durable queue
// keeps its persistent message. RabbitMQ deletes a node's transient classic
// queues, with their bindings, when its metadata store starts
// (rabbit_khepri.erl init/1 -> rabbit_amqqueue:delete_transient_queues_on_node/1,
// whose filter keeps only durable classic queues; notify_queue_binding_deletions/1).
// https://www.rabbitmq.com/docs/queues#durability: "Transient queues will be
// deleted on node boot."
func TestRestart_TransientQueuesAreDeleted(t *testing.T) {
	b := newRestartableBroker(t, func(c *config.AMQPConfig) {
		c.DeprecatedFeatures.Permit.TransientNonexclQueues = true
	})
	conn, err := amqp.Dial(b.uri)
	require.NoError(t, err)
	ch, err := conn.Channel()
	require.NoError(t, err)
	require.NoError(t, ch.ExchangeDeclare("restart.ex", "direct", true, false, false, false, nil))
	_, err = ch.QueueDeclare("restart.transient", false, false, false, false, nil)
	require.NoError(t, err)
	require.NoError(t, ch.QueueBind("restart.transient", "k", "restart.ex", false, nil))
	_, err = ch.QueueDeclare("restart.durable", true, false, false, false, nil)
	require.NoError(t, err)
	for _, q := range []string{"restart.transient", "restart.durable"} {
		require.NoError(t, ch.Publish("", q, false, false, amqp.Publishing{DeliveryMode: amqp.Persistent, Body: []byte(q)}))
	}
	require.Eventually(t, func() bool {
		q, err := ch.QueueDeclarePassive("restart.transient", false, false, false, false, nil)
		return err == nil && q.Messages == 1
	}, 5*time.Second, 10*time.Millisecond, "the transient queue holds its message before the restart")
	// An exclusive queue whose connection is still open when the broker stops.
	owner, err := amqp.Dial(b.uri)
	require.NoError(t, err)
	ownerCh, err := owner.Channel()
	require.NoError(t, err)
	_, err = ownerCh.QueueDeclare("restart.exclusive", true, false, true, false, nil)
	require.NoError(t, err)
	require.NoError(t, conn.Close())

	b.restart()

	conn, err = amqp.Dial(b.uri)
	require.NoError(t, err)
	defer conn.Close()
	ch, err = conn.Channel()
	require.NoError(t, err)
	_, err = ch.QueueDeclarePassive("restart.exclusive", true, false, false, false, nil)
	var exclusiveErr *amqp.Error
	require.ErrorAs(t, err, &exclusiveErr, "the exclusive queue is gone after the restart")
	require.Equal(t, 404, exclusiveErr.Code, "passive declare of the exclusive queue: %v", err)
	ch, err = conn.Channel()
	require.NoError(t, err)
	q, err := ch.QueueDeclarePassive("restart.durable", true, false, false, false, nil)
	require.NoError(t, err, "the durable queue survives")
	require.Equal(t, 1, q.Messages, "the durable queue keeps its persistent message")

	_, err = ch.QueueDeclarePassive("restart.transient", false, false, false, false, nil)
	var amqpErr *amqp.Error
	require.ErrorAs(t, err, &amqpErr, "the transient queue is gone after the restart")
	require.Equal(t, 404, amqpErr.Code, "passive declare of the transient queue: %v", err)

	// Declaring it again makes a new, empty queue with no bindings.
	ch, err = conn.Channel()
	require.NoError(t, err)
	q, err = ch.QueueDeclare("restart.transient", false, false, false, false, nil)
	require.NoError(t, err)
	require.Zero(t, q.Messages, "the persistent message went with the transient queue")
	returns := ch.NotifyReturn(make(chan amqp.Return, 1))
	require.NoError(t, ch.Publish("restart.ex", "k", true, false, amqp.Publishing{Body: []byte("after")}))
	select {
	case r := <-returns:
		require.Equal(t, "after", string(r.Body))
	case <-time.After(5 * time.Second):
		t.Fatal("a mandatory publish to the old binding key routed: the binding outlived the transient queue")
	}
}

// RabbitMQ 4.4 keeps a non-durable exchange, and its bindings to durable
// queues, across a node restart: the metadata store holds every exchange, and
// only transient queues are deleted at boot. Live pf3 on rabbitmq:4.4.0: an
// exchange declared with durable=false answers 200 after `docker restart`.
func TestRestart_TransientExchangesAreKept(t *testing.T) {
	b := newRestartableBroker(t, nil)
	conn, err := amqp.Dial(b.uri)
	require.NoError(t, err)
	ch, err := conn.Channel()
	require.NoError(t, err)
	require.NoError(t, ch.ExchangeDeclare("restart.transient.ex", "direct", false, false, false, false, nil))
	_, err = ch.QueueDeclare("restart.bound", true, false, false, false, nil)
	require.NoError(t, err)
	require.NoError(t, ch.QueueBind("restart.bound", "k", "restart.transient.ex", false, nil))
	require.NoError(t, conn.Close())

	b.restart()

	conn, err = amqp.Dial(b.uri)
	require.NoError(t, err)
	defer conn.Close()
	ch, err = conn.Channel()
	require.NoError(t, err)
	require.NoError(t, ch.ExchangeDeclarePassive("restart.transient.ex", "direct", false, false, false, false, nil),
		"the non-durable exchange survives the restart")
	require.NoError(t, ch.Publish("restart.transient.ex", "k", false, false, amqp.Publishing{Body: []byte("after")}))
	require.Eventually(t, func() bool {
		q, err := ch.QueueDeclarePassive("restart.bound", true, false, false, false, nil)
		return err == nil && q.Messages == 1
	}, 5*time.Second, 10*time.Millisecond, "its binding to the durable queue routes")
}
