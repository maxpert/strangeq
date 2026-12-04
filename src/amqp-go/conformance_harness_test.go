//go:build conformance

// Package main / conformance suite.
//
// This is the fidelity referee. One set of amqp091-go assertions runs against whichever broker AMQP_TARGET selects, so both are held
// to byte-identical wire expectations:
//
//	# embedded StrangeQ unified Raft engine (default):
//	go test -tags=conformance -run TestConformance . -v
//	# real RabbitMQ 4.x in docker on localhost:5672 (AMQP_RABBIT_URI overrides it):
//	AMQP_TARGET=rabbitmq go test -tags=conformance -run TestConformance . -v
//
// Method: every expected wire value is captured against real RabbitMQ 4.3.2
// first (see the LOCKED-* constants below), then asserted against embedded
// StrangeQ. Where StrangeQ genuinely diverges the assertion is target-aware
// (asserts RabbitMQ's truth on rabbitmq, StrangeQ's documented behaviour on
// strangeq) and the divergence is logged as a documented expected failure,
// never silently passed.
package main

import (
	"context"
	"fmt"
	"os"
	"os/exec"
	"reflect"
	"sync/atomic"
	"testing"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"
	"github.com/stretchr/testify/require"

	"github.com/maxpert/amqp-go/config"
	"github.com/maxpert/amqp-go/interfaces"
	"github.com/maxpert/amqp-go/server"
)

// ----------------------------------------------------------------------------
// LOCKED wire values, captured against real RabbitMQ 4.3.2 (rabbitmq:4-management
// in docker). These are the byte contracts the suite holds both brokers to.
// Re-lock by running `AMQP_TARGET=rabbitmq go test -tags=conformance`
// against a fresh rabbitmq:4.x and reading the divergence / LOCK log lines.
// ----------------------------------------------------------------------------

const (
	// x-death reasons (RabbitMQ rabbit_dead_letter.erl; StrangeQ DeadLetterReason).
	reasonExpired  = "expired"
	reasonRejected = "rejected"
	reasonMaxLen   = "maxlen"

	// connection.blocked reason shortstrs. RabbitMQ builds these from the active
	// alarm set; the disk string is what a `set_disk_free_limit` alarm produces.
	// Locked against RabbitMQ 4.3.2 (rabbitmq:4-management). The combined string
	// "low on disk & memory" is an empirically captured byte value (RabbitMQ joins
	// over the active alarm set; the element order is an internal representation
	// detail, not a guaranteed sort), not "low on memory & low on disk".
	// StrangeQ's alarmReason() produces the same string.
	lockedRMQReasonMem      = "low on memory"
	lockedRMQReasonDisk     = "low on disk"
	lockedRMQReasonMemDisk  = "low on disk & memory"
	strangeQReasonDisk      = "low on disk"
	dockerRabbitContainer   = "sq-conformance-rmq"
	rabbitCtlRestoreMemHigh = "0.4"
	rabbitCtlRestoreDisk    = "50MB"
)

// ----------------------------------------------------------------------------
// Target selection + divergence bookkeeping
// ----------------------------------------------------------------------------

func confTarget() string {
	if os.Getenv("AMQP_TARGET") == "rabbitmq" {
		return "rabbitmq"
	}
	return "strangeq"
}

func targetIsRabbit() bool { return confTarget() == "rabbitmq" }

// rabbitURI is the RabbitMQ target's address: AMQP_RABBIT_URI, or the local
// default broker.
func rabbitURI() string {
	if uri := os.Getenv("AMQP_RABBIT_URI"); uri != "" {
		return uri
	}
	return "amqp://guest:guest@localhost:5672/"
}

// expectByTarget returns the value the active target must produce. When the two
// operands differ, the case is a documented divergence (both values live here in
// source, so the divergence is legible and passes on both brokers); when equal
// it is proven parity. Divergences are logged so a -v run enumerates them.
func expectByTarget[T any](t *testing.T, label string, rabbit, strangeq T) T {
	t.Helper()
	if !reflect.DeepEqual(rabbit, strangeq) {
		t.Logf("DIVERGENCE[%s]: rabbitmq=%v strangeq=%v (target=%s)", label, rabbit, strangeq, confTarget())
	}
	if targetIsRabbit() {
		return rabbit
	}
	return strangeq
}

// lockLog records a value we captured from the active broker for the report.
func lockLog(t *testing.T, label string, v any) {
	t.Helper()
	t.Logf("LOCK[%s target=%s]: %#v", label, confTarget(), v)
}

// ----------------------------------------------------------------------------
// Unique naming: RabbitMQ persists queues/exchanges across a container's life,
// so every case uses collision-proof names and deletes what it declares.
// ----------------------------------------------------------------------------

var confNameCounter atomic.Int64

func uniqueName(prefix string) string {
	return fmt.Sprintf("cf.%s.%d", prefix, confNameCounter.Add(1))
}

// ----------------------------------------------------------------------------
// confBroker: dual-target broker handle. Embedded StrangeQ owns its storage
// explicitly so restart() can Close() and reopen the same path (durable
// round-trip). RabbitMQ is the live container; restart() is a no-op there (a
// durable queue survives in the running broker).
// ----------------------------------------------------------------------------

type confBroker struct {
	t        *testing.T
	target   string
	uri      string
	storeDir string

	// embedded-only
	srv *server.Server
	cfg *config.AMQPConfig
}

// newConfBroker builds a plain dual-target broker (alarms disabled).
func newConfBroker(t *testing.T) *confBroker {
	t.Helper()
	return newConfBrokerCfg(t, nil)
}

// newConfBrokerCfg builds a dual-target broker, letting the caller tweak the
// embedded StrangeQ config before Build() (e.g. to arm resource alarms). The
// mutator is never invoked for the RabbitMQ target.
func newConfBrokerCfg(t *testing.T, mutate func(*config.AMQPConfig)) *confBroker {
	t.Helper()
	b := &confBroker{t: t, target: confTarget()}
	if b.target == "rabbitmq" {
		b.uri = rabbitURI()
		return b
	}
	b.storeDir = t.TempDir()
	b.cfg = config.DefaultConfig()
	b.cfg.Server.LogLevel = "silent"
	b.cfg.Network.Address = "127.0.0.1:0" // OS-assigned free port
	b.cfg.Storage.Path = b.storeDir
	b.cfg.Storage.Durability = interfaces.DurabilityBarrier // strict durability for the round-trip case
	b.cfg.Cluster.Shards = 1
	if mutate != nil {
		mutate(b.cfg)
	}
	t.Cleanup(b.cleanup)
	b.startEmbedded()
	return b
}

func (b *confBroker) startEmbedded() {
	t := b.t
	srv, err := server.NewServerBuilder().WithConfig(b.cfg).Build()
	require.NoError(t, err, "build embedded server")
	b.srv = srv
	waitForListening(t, srv)
	b.uri = fmt.Sprintf("amqp://guest:guest@%s/", srv.Listener.Addr().String())
}

// restart stops the embedded broker, closes its owned local Raft cluster, and
// reopens a fresh server on the same storage path (new OS port). No-op for
// RabbitMQ. The URI is updated.
func (b *confBroker) restart() {
	if b.target == "rabbitmq" {
		return
	}
	if b.srv != nil {
		testShutdownServer(b.t, b.srv)
		b.srv = nil
	}
	// Fresh config sharing the same storage path; recovery runs in Build().
	b.cfg.Network.Address = "127.0.0.1:0"
	b.startEmbedded()
}

func (b *confBroker) cleanup() {
	if b.target == "rabbitmq" {
		return
	}
	if b.srv != nil {
		testShutdownServer(b.t, b.srv)
		b.srv = nil
	}
}

// dial opens a connection + channel with the default (capability-advertising)
// amqp091-go client and registers cleanup.
func (b *confBroker) dial(t *testing.T) (*amqp.Connection, *amqp.Channel) {
	t.Helper()
	conn, err := amqp.Dial(b.uri)
	require.NoError(t, err, "dial %s", b.uri)
	t.Cleanup(func() { _ = conn.Close() })
	ch, err := conn.Channel()
	require.NoError(t, err, "open channel")
	return conn, ch
}

// ----------------------------------------------------------------------------
// Resource-alarm forcing (connection.blocked case)
// ----------------------------------------------------------------------------

// rabbitctl runs `docker exec <container> rabbitmqctl <args...>`; used only when
// the active target is RabbitMQ, to force/clear resource alarms out of band.
func rabbitctl(t *testing.T, args ...string) {
	t.Helper()
	full := append([]string{"exec", dockerRabbitContainer, "rabbitmqctl"}, args...)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	out, err := exec.CommandContext(ctx, "docker", full...).CombinedOutput()
	require.NoError(t, err, "rabbitmqctl %v: %s", args, out)
}

// ----------------------------------------------------------------------------
// Small assertion helpers. These are basic.get-based (synchronous poll) rather
// than basic.consume-based on purpose: a lingering consumer on a shared channel
// re-grabs requeued messages in the multi-hop cases, and StrangeQ's
// queue.declare-ok message-count was historically unreliable, so
// passive-declare depth cannot be trusted for a ready-count assertion. Draining
// what a consumer actually receives is the honest, broker-agnostic check.
// ----------------------------------------------------------------------------

// settleDeadLetters waits until the embedded broker's queue is empty and holds
// no dead letter a destination has not taken yet: every message it dropped was
// delivered or discarded, so whatever a target queue holds now is final.
// StrangeQ routes dead letters from a per-queue outbox after the source drops
// the message, and a basic.reject is not answered, so neither the source's
// depth nor the client knows when routing is done. The wait is a hang guard
// around that exact state (ClusterBroker.QueueDeadLettering, one read). Callers
// use it only on a source that ends empty. RabbitMQ exposes no such count; on
// that reference target it returns at once.
func (b *confBroker) settleDeadLetters(t *testing.T, queue string) {
	t.Helper()
	if b.srv == nil {
		return
	}
	cluster, ok := b.srv.Broker.(*server.ClusterBroker)
	require.True(t, ok, "embedded broker is %T, want *server.ClusterBroker", b.srv.Broker)
	require.Eventually(t, func() bool {
		deadLettering, depth, err := cluster.QueueDeadLettering(queue)
		return err == nil && deadLettering == 0 && depth == 0
	}, 10*time.Second, 10*time.Millisecond, "%s never emptied and settled its dead letters", queue)
}

// consumeOne polls basic.get (autoAck=false) until a delivery arrives, and
// fails if none does within timeout. The poll is a hang guard around a
// delivery that must come; nothing here proves an absence.
func consumeOne(t *testing.T, ch *amqp.Channel, queue string, timeout time.Duration) amqp.Delivery {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for {
		d, ok, err := ch.Get(queue, false)
		require.NoError(t, err, "basic.get %s", queue)
		if ok {
			return d
		}
		if time.Now().After(deadline) {
			t.Fatalf("no delivery from %s within %s", queue, timeout)
		}
		time.Sleep(75 * time.Millisecond)
	}
}

// requireMarkerNext proves that nothing published before it reached queue: it
// publishes a marker through exchange/key (with headers) on ch, which must
// route to queue, and requires the marker to be queue's next message and the
// last. Publishes on one channel reach a queue in order on both brokers, and
// the queue is FIFO, so a message that wrongly routed before the marker would
// be delivered ahead of it.
func requireMarkerNext(t *testing.T, ch *amqp.Channel, exchange, key string, headers amqp.Table, queue, why string) {
	t.Helper()
	marker := []byte("marker-" + uniqueName("m"))
	require.NoError(t, ch.PublishWithContext(t.Context(), exchange, key, false, false,
		amqp.Publishing{Headers: headers, Body: marker}))
	d := consumeOne(t, ch, queue, 10*time.Second)
	require.NoError(t, d.Ack(false))
	require.Equal(t, string(marker), string(d.Body), why)
	_, ok, err := ch.Get(queue, false)
	require.NoError(t, err, "basic.get %s", queue)
	require.False(t, ok, "%s: something followed the marker", why)
}

// drainBodies basic.get(autoAck=true)s every ready message and returns the bodies
// in delivery order. Destructive.
func drainBodies(t *testing.T, ch *amqp.Channel, queue string) [][]byte {
	t.Helper()
	var out [][]byte
	for {
		d, ok, err := ch.Get(queue, true)
		require.NoError(t, err, "basic.get %s", queue)
		if !ok {
			return out
		}
		out = append(out, d.Body)
	}
}

// readyCount drains and counts the ready messages (destructive).
func readyCount(t *testing.T, ch *amqp.Channel, queue string) int {
	t.Helper()
	return len(drainBodies(t, ch, queue))
}

// queueDepth reports the ready-message count via a passive redeclare
// (non-destructive). Used by the cycle cases to confirm a queue drains to zero
// and stays there without consuming the message (a destructive drain would hide
// a re-looping message by removing it between polls). A passive declare on a
// missing queue closes the channel, so callers must only use it on a declared
// queue. Both brokers report an accurate ready count for an idle queue here
// (verified against RabbitMQ 4.x and embedded StrangeQ). The declare-ok count is
// unreliable only for counts taken while messages are in-flight/unacked, which
// these cases avoid.
func queueDepth(t *testing.T, ch *amqp.Channel, queue string) int {
	t.Helper()
	q, err := ch.QueueDeclarePassive(queue, true, false, false, false, nil)
	require.NoError(t, err, "passive declare %s", queue)
	return q.Messages
}

// declareDurable declares a durable queue and schedules its deletion.
func declareDurable(t *testing.T, ch *amqp.Channel, name string, args amqp.Table) {
	t.Helper()
	_, err := ch.QueueDeclare(name, true, false, false, false, args)
	require.NoError(t, err, "declare durable queue %s", name)
	t.Cleanup(func() { _, _ = ch.QueueDelete(name, false, false, false) })
}

// declareFanout declares a durable fanout exchange + schedules delete.
func declareFanout(t *testing.T, ch *amqp.Channel, name string) {
	t.Helper()
	err := ch.ExchangeDeclare(name, "fanout", true, false, false, false, nil)
	require.NoError(t, err, "declare fanout exchange %s", name)
	t.Cleanup(func() { _ = ch.ExchangeDelete(name, false, false) })
}
