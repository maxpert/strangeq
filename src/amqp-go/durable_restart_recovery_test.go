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

// drainIDs consumes queue until want distinct MessageId integers arrived and
// returns them. drainHangGuard is a hang guard, not a rate: a run that never
// gets all of them returns what it saw, and the caller's exact assertion names
// the missing ones. With autoAck false each delivery is acked; the deferred close
// commits those acks before close-ok (see requireQueueEmpty).
// drainHangGuard ends a drain that would otherwise wait forever.
const drainHangGuard = 2 * time.Minute

func drainIDs(t *testing.T, uri, queue string, want int, autoAck bool) map[int]bool {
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
	hardTimer := time.NewTimer(drainHangGuard)
	defer hardTimer.Stop()

	for len(seen) < want {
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
		case <-hardTimer.C:
			return seen
		}
	}
	return seen
}

// getIDsUntil basic.gets queue (auto-ack) until the message with id marker
// and returns every other id it took on the way. The marker was published
// last, so in FIFO order anything else still in the queue comes before it, and
// once it is taken the queue holds nothing from before it. A missing marker
// fails the test: the queue ran empty without it.
func getIDsUntil(t *testing.T, uri, queue string, marker int) []int {
	t.Helper()
	conn, err := amqp.Dial(uri)
	require.NoError(t, err, "dial %s", uri)
	defer conn.Close()
	ch, err := conn.Channel()
	require.NoError(t, err)
	var before []int
	for {
		d, ok, err := ch.Get(queue, true)
		require.NoError(t, err, "basic.get on %s", queue)
		require.True(t, ok, "FIXTURE DEAD: %s ran empty before the marker %d, so the absence of "+
			"anything before it would prove nothing", queue, marker)
		id, err := strconv.Atoi(d.MessageId)
		require.NoError(t, err, "MessageId %q", d.MessageId)
		if id == marker {
			return before
		}
		before = append(before, id)
	}
}

// requireQueueEmpty asserts the queue holds nothing, with one basic.get. It
// needs no settle loop: in cluster mode the reader keeps acks on the frame
// queue, in order with the close frames, and closing a channel or connection
// commits the acks queued before it, then releases its consumers, before
// close-ok (ClusterBroker.unregisterConsumers). So once the consumer's
// connection is closed, an acked message is gone and an empty get is final.
func requireQueueEmpty(t *testing.T, uri, queue string) {
	t.Helper()
	conn, err := amqp.Dial(uri)
	require.NoError(t, err, "dial %s", uri)
	defer conn.Close()
	ch, err := conn.Channel()
	require.NoError(t, err)
	d, ok, err := ch.Get(queue, false)
	require.NoError(t, err, "basic.get on %s", queue)
	require.False(t, ok, "PREMISE BROKEN: %s still holds message %q after every delivery was acked and "+
		"the consumer closed", queue, d.MessageId)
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

// ---------------------------------------------------------------------------
// Confirmed durable messages must survive a restart
// ---------------------------------------------------------------------------

const confirmedBacklog = 400

func TestDurableRestart_EveryConfirmedMessageIsDeliveredAfterRestart(t *testing.T) {
	b := newRestartableBroker(t, nil)

	const queue = "restart.confirmed.durable"
	publishConfirmedDurable(t, b.uri, queue, 0, confirmedBacklog)

	b.restart()

	seen := drainIDs(t, b.uri, queue, confirmedBacklog, true)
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

	seen := drainIDs(t, b.uri, queue, confirmedBacklog, true)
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

	seen := drainIDs(t, b.uri, queue, backlog, true)
	missing, firstMissing := missingIDs(seen, backlog)
	t.Logf("CONTROL: published+confirmed=%d delivered_after_restart=%d MISSING=%d first_missing_index=%d",
		backlog, len(seen), missing, firstMissing)

	require.Zero(t, missing,
		"CONTROL FAILED: %d of %d confirmed durable messages were lost across a restart",
		missing, backlog)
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
	acked := drainIDs(t, b.uri, queue, n, false)
	missing, _ := missingIDs(acked, n)
	require.Zero(t, missing,
		"PREMISE BROKEN: only %d of %d messages were delivered and acknowledged before the "+
			"restart, so this test cannot say anything about acknowledged messages coming back",
		n-missing, n)

	requireQueueEmpty(t, b.uri, queue)

	b.restart()

	// Publish one new message after the restart. Its delivery is the active
	// check that the consumer path is live: without it, "nothing arrived" is
	// indistinguishable from a dead fixture, and this assertion would pass by
	// construction the day the consume path breaks.
	const sentinel = 10_000
	publishConfirmedDurable(t, b.uri, queue, sentinel, sentinel+1)

	// The sentinel is the newest message: everything the queue still held
	// from before the restart is ahead of it.
	replayed := getIDsUntil(t, b.uri, queue, sentinel)
	t.Logf("RESULT: %d acked-before-restart messages redelivered after restart", len(replayed))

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
