package server

import (
	"context"
	"runtime"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"
	"github.com/stretchr/testify/require"
)

// startParkedClusterPublisher parks a confirm-mode publisher on a full shard
// and returns the server, the client connection and its confirm stream.
func startParkedClusterPublisher(t *testing.T) (*Server, *amqp.Connection, <-chan amqp.Confirmation) {
	t.Helper()
	const queue = "park-release"
	b := NewClusterBroker(&localClusterMachine{capMessages: shardTestMessages})
	_, err := b.DeclareQueue(queue, true, false, false, nil)
	require.NoError(t, err)
	fillShard(t, b, queue)

	cfg := testConfig()
	cfg.Network.Address = "127.0.0.1:0"
	cfg.Storage.Path = t.TempDir()
	srv, err := NewServerBuilder().WithConfig(cfg).WithUnifiedBroker(b).Build()
	require.NoError(t, err)
	started := make(chan error, 1)
	go func() { started <- srv.Start() }()
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		_ = srv.Shutdown(ctx)
		<-started
	})
	require.Eventually(t, srv.IsListening, time.Second, 10*time.Millisecond)
	srv.Mutex.RLock()
	endpoint := "amqp://guest:guest@" + srv.Listener.Addr().String() + "/"
	srv.Mutex.RUnlock()

	connection, err := amqp.Dial(endpoint)
	require.NoError(t, err)
	ch, err := connection.Channel()
	require.NoError(t, err)
	require.NoError(t, ch.Confirm(false))
	confirms := ch.NotifyPublish(make(chan amqp.Confirmation, 4))
	body := []byte(strings.Repeat("p", 256<<10))
	go func() {
		for range 300 {
			if ch.PublishWithContext(context.Background(), "", queue, false, false,
				amqp.Publishing{DeliveryMode: amqp.Persistent, Body: body}) != nil {
				return
			}
		}
	}()
	require.Eventually(t, func() bool {
		srv.Mutex.RLock()
		defer srv.Mutex.RUnlock()
		for _, c := range srv.Connections {
			if c.DepthBackpressure.Load() {
				return true
			}
		}
		return false
	}, 10*time.Second, 20*time.Millisecond, "the publisher is parked")
	return srv, connection, confirms
}

func dumpStacks() string {
	buf := make([]byte, 1<<20)
	return string(buf[:runtime.Stack(buf, true)])
}

func requireNoConfirmAck(t *testing.T, confirms <-chan amqp.Confirmation) {
	t.Helper()
	select {
	case c, ok := <-confirms:
		require.False(t, ok && c.Ack, "an unfinished publish is never confirmed")
	case <-time.After(5 * time.Second):
		t.Fatal("client never saw the connection close")
	}
}

// A client that closes its connection while its publish waits for shard room
// gets its close-ok. The close frame queues behind the parked publish, so the
// wait must end when the reader sees the close.
func TestClusterParkedPublisherClientCloseCompletes(t *testing.T) {
	_, connection, confirms := startParkedClusterPublisher(t)
	closed := make(chan error, 1)
	go func() { closed <- connection.Close() }()
	select {
	case <-closed:
	case <-time.After(5 * time.Second):
		t.Fatalf("connection.close never answered while a publish waits for room:\n%s", dumpStacks())
	}
	requireNoConfirmAck(t, confirms)
}

// Broker shutdown does not wait out the close-ok timeout for a connection
// whose publish waits for shard room.
func TestShutdownReleasesParkedClusterPublisher(t *testing.T) {
	srv, connection, confirms := startParkedClusterPublisher(t)
	defer connection.Close()
	shut := make(chan error, 1)
	start := time.Now()
	go func() {
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		shut <- srv.Shutdown(ctx)
	}()
	select {
	case err := <-shut:
		require.NoError(t, err)
	case <-time.After(5 * time.Second):
		t.Fatalf("shutdown hangs with a parked publisher:\n%s", dumpStacks())
	}
	t.Logf("shutdown took %s", time.Since(start))
	requireNoConfirmAck(t, confirms)
}

func TestCapacityWaiterAbortEndsWait(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		abort := make(chan struct{})
		w := newCapacityWaiter(make(chan struct{}))
		w.abort = abort
		close(abort)
		start := time.Now()
		require.ErrorIs(t, w.sleep(time.Minute), errCapacityWaitAborted)
		require.Zero(t, time.Since(start), "the abort ends the minute-long sleep at once")
	})
}

func TestServerCloseSignal(t *testing.T) {
	srv := &Server{}
	conn, _ := newPipeConnWithFrames(t)
	require.Nil(t, srv.closeSignal(conn), "a connection without a runtime never aborts a wait")
	rt := srv.runtimeFor(conn)
	signal := srv.closeSignal(conn)
	select {
	case <-signal:
		t.Fatal("close signalled before it was requested")
	default:
	}
	rt.requestClose()
	rt.requestClose()
	<-signal
}
