package server

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/maxpert/amqp-go/config"
	amqp "github.com/rabbitmq/amqp091-go"
	"github.com/stretchr/testify/require"
)

// startFullShardServer serves a cluster broker whose only queue's shard is
// full, and returns the AMQP endpoint.
func startFullShardServer(t *testing.T, queue string) (*Server, string) {
	t.Helper()
	b := NewClusterBroker(&localClusterMachine{capMessages: shardTestMessages})
	_, err := b.DeclareQueue(queue, true, false, false, nil)
	require.NoError(t, err)
	fillShard(t, b, queue)

	cfg := config.DefaultConfig()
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
	defer srv.Mutex.RUnlock()
	return srv, "amqp://guest:guest@" + srv.Listener.Addr().String() + "/"
}

func anyReaderGated(srv *Server) bool {
	srv.Mutex.RLock()
	defer srv.Mutex.RUnlock()
	for _, c := range srv.Connections {
		if c.DepthBackpressure.Load() {
			return true
		}
	}
	return false
}

// A publish too big to stage in a batch must never park: the reader is not
// gated for it, so a parked publisher would fill the reader's pending buffer
// to its hard cap and lose the connection. It is nacked at once instead.
func TestClusterOversizePublishOnFullShardIsNackedAndConnectionSurvives(t *testing.T) {
	if testing.Short() {
		t.Skip("keeps a connection open for 10 s")
	}
	const queue = "oversize-full"
	_, endpoint := startFullShardServer(t, queue)
	connection, err := amqp.DialConfig(endpoint, amqp.Config{Heartbeat: time.Second})
	require.NoError(t, err)
	defer connection.Close()
	closed := connection.NotifyClose(make(chan *amqp.Error, 1))
	ch, err := connection.Channel()
	require.NoError(t, err)
	require.NoError(t, ch.Confirm(false))
	confirms := ch.NotifyPublish(make(chan amqp.Confirmation, 1024))

	body := []byte(strings.Repeat("o", 2<<20))
	stop := make(chan struct{})
	defer close(stop)
	go func() {
		for {
			select {
			case <-stop:
				return
			default:
			}
			if ch.PublishWithContext(context.Background(), "", queue, false, false,
				amqp.Publishing{DeliveryMode: amqp.Persistent, Body: body}) != nil {
				return
			}
		}
	}()

	var nacks int
	deadline := time.After(10 * time.Second)
	for {
		select {
		case err := <-closed:
			t.Fatalf("connection lost while publishing 2 MiB bodies to a full shard (%d nacks): %v", nacks, err)
		case c := <-confirms:
			require.False(t, c.Ack, "a full shard never accepts")
			nacks++
		case <-deadline:
			require.Positive(t, nacks, "the oversize publishes are nacked, not parked")
			return
		}
	}
}

// Closing a channel whose burst waits for shard room gets its close-ok: the
// close frame queues behind the wait, so the reader must end it. The
// connection stays usable for other channels.
func TestClusterParkedPublisherChannelCloseCompletes(t *testing.T) {
	const queue = "park-chan-close"
	srv, endpoint := startFullShardServer(t, queue)
	connection, err := amqp.Dial(endpoint)
	require.NoError(t, err)
	defer connection.Close()
	ch, err := connection.Channel()
	require.NoError(t, err)
	require.NoError(t, ch.Confirm(false))
	confirms := ch.NotifyPublish(make(chan amqp.Confirmation, 8))
	body := []byte(strings.Repeat("p", 64<<10))
	for range 4 {
		require.NoError(t, ch.PublishWithContext(context.Background(), "", queue, false, false,
			amqp.Publishing{DeliveryMode: amqp.Persistent, Body: body}))
	}
	require.Eventually(t, func() bool { return anyReaderGated(srv) }, 10*time.Second, 20*time.Millisecond, "the publisher is parked")

	closed := make(chan error, 1)
	go func() { closed <- ch.Close() }()
	select {
	case err := <-closed:
		require.NoError(t, err)
	case <-time.After(2 * time.Second):
		t.Fatalf("channel.close never answered while a publish waits for room:\n%s", dumpStacks())
	}
	select {
	case c, ok := <-confirms:
		require.False(t, ok && c.Ack, "an abandoned publish is never confirmed")
	case <-time.After(time.Second):
	}

	// The shard is still full, so a publish on another channel would park
	// too; a declare proves the processor and reader still serve the connection.
	other, err := connection.Channel()
	require.NoError(t, err)
	_, err = other.QueueDeclare("park-chan-other", true, false, false, false, nil)
	require.NoError(t, err)
	_, err = other.QueueDeclarePassive("park-chan-other", true, false, false, false, nil)
	require.NoError(t, err)
	require.NoError(t, other.Close())
}

func TestChannelAbortSignalIsPerChannelAndResetsOnReopen(t *testing.T) {
	srv := &Server{}
	conn, _ := newPipeConnWithFrames(t)
	require.Nil(t, srv.channelAbortSignal(conn, 1), "a connection without a runtime never aborts a wait")
	rt := srv.runtimeFor(conn)
	first, second := srv.channelAbortSignal(conn, 1), srv.channelAbortSignal(conn, 2)
	rt.abortChannel(1)
	rt.abortChannel(1)
	<-first
	select {
	case <-second:
		t.Fatal("closing channel 1 aborted channel 2")
	default:
	}
	require.Equal(t, first, srv.channelAbortSignal(conn, 1), "a close seen before the waiter exists is still seen by it")
	rt.resetChannelAbort(1)
	select {
	case <-srv.channelAbortSignal(conn, 1):
		t.Fatal("a reopened channel inherited the old close")
	default:
	}
}
