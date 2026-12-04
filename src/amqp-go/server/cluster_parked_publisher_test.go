package server

import (
	"bytes"
	"context"
	"net"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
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

	cfg := testConfig()
	cfg.Network.Address = "127.0.0.1:0"
	cfg.Storage.Path = t.TempDir()
	srv, err := NewServerBuilder().WithConfig(cfg).WithUnifiedBroker(b).Build()
	require.NoError(t, err)
	addr := serveWire(t, srv)
	return srv, "amqp://guest:guest@" + addr + "/"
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

// pipeServer builds a server over b that listens on nothing: its clients come
// over net.Pipe (dialPipeAMQP), so a test can run it inside a synctest bubble,
// whose clock a real socket would stall.
func pipeServer(t *testing.T, b *ClusterBroker, mutate func(*config.AMQPConfig)) *Server {
	t.Helper()
	cfg := testConfig()
	cfg.Storage.Path = t.TempDir()
	cfg.Server.LogLevel = "silent"
	if mutate != nil {
		mutate(cfg)
	}
	srv, err := NewServerBuilder().WithConfig(cfg).WithUnifiedBroker(b).Build()
	require.NoError(t, err)
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		_ = srv.Shutdown(ctx)
	})
	return srv
}

// dialPipeAMQP opens an amqp091 connection to srv over net.Pipe, through the
// same handleConnection path an accepted socket takes. The client end sends
// through a socketConn, as a client writes into its kernel's socket buffer.
func dialPipeAMQP(t *testing.T, srv *Server, heartbeat time.Duration) *amqp.Connection {
	t.Helper()
	clientConn, serverConn := net.Pipe()
	require.True(t, srv.tryAcquireHandshakeSlot(), "pending-handshake slot")
	srv.connWG.Add(1)
	go srv.handleConnection(serverConn)
	connection, err := amqp.Open(newSocketConn(clientConn), amqp.Config{
		SASL:      []amqp.Authentication{&amqp.PlainAuth{Username: "guest", Password: "guest"}},
		Vhost:     "/",
		Heartbeat: heartbeat,
		Locale:    "en_US",
	})
	require.NoError(t, err)
	t.Cleanup(func() { _ = connection.Close() })
	return connection
}

// socketConn gives the client end of a net.Pipe a send buffer: a write never
// blocks, and a pump carries the bytes to the pipe in order. Without it, a
// publish blocked on a parked server holds amqp091's send lock, and its
// heartbeater waiting on that lock is not durably blocked, so a synctest
// bubble could never advance its clock.
type socketConn struct {
	net.Conn
	mu     sync.Mutex
	queued [][]byte
	ready  chan struct{}
	closed chan struct{}
	once   sync.Once
}

func newSocketConn(conn net.Conn) *socketConn {
	s := &socketConn{Conn: conn, ready: make(chan struct{}, 1), closed: make(chan struct{})}
	go s.pump()
	return s
}

func (s *socketConn) Write(p []byte) (int, error) {
	select {
	case <-s.closed:
		return 0, net.ErrClosed
	default:
	}
	s.mu.Lock()
	s.queued = append(s.queued, bytes.Clone(p))
	s.mu.Unlock()
	select {
	case s.ready <- struct{}{}:
	default:
	}
	return len(p), nil
}

func (s *socketConn) pump() {
	for {
		select {
		case <-s.ready:
		case <-s.closed:
			return
		}
		s.mu.Lock()
		queued := s.queued
		s.queued = nil
		s.mu.Unlock()
		for _, p := range queued {
			if _, err := s.Conn.Write(p); err != nil {
				return
			}
		}
	}
}

func (s *socketConn) Close() error {
	s.once.Do(func() { close(s.closed) })
	return s.Conn.Close()
}

// A publish too big to stage in a batch must never park: the reader is not
// gated for it, so a parked publisher would fill the reader's pending buffer
// to its hard cap and lose the connection. It is nacked at once instead. The
// test runs in a synctest bubble and sends more 2 MiB bodies than the hard cap
// holds, so a reader that kept them would lose the connection. A parked
// publish is never answered, and a minute of the bubble's clock names it. After
// the nacks, ten heartbeat intervals pass on the bubble's clock with the
// connection up.
func TestClusterOversizePublishOnFullShardIsNackedAndConnectionSurvives(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const queue, heartbeat = "oversize-full", time.Second
		body := []byte(strings.Repeat("o", 2<<20))
		publishes := int(testConfig().Network.ReaderOverflowHardCapBytes)/len(body) + 1
		b := NewClusterBroker(&localClusterMachine{capMessages: shardTestMessages})
		_, err := b.DeclareQueue(queue, true, false, false, nil)
		require.NoError(t, err)
		fillShard(t, b, queue)
		srv := pipeServer(t, b, nil)
		connection := dialPipeAMQP(t, srv, heartbeat)
		closed := connection.NotifyClose(make(chan *amqp.Error, 1))
		ch, err := connection.Channel()
		require.NoError(t, err)
		require.NoError(t, ch.Confirm(false))
		confirms := ch.NotifyPublish(make(chan amqp.Confirmation, publishes))

		go func() {
			for range publishes {
				if ch.PublishWithContext(context.Background(), "", queue, false, false,
					amqp.Publishing{DeliveryMode: amqp.Persistent, Body: body}) != nil {
					return
				}
			}
		}()
		parked := time.After(time.Minute)
		for i := range publishes {
			select {
			case err := <-closed:
				t.Fatalf("connection lost while publishing 2 MiB bodies to a full shard (%d nacks): %v", i, err)
			case c := <-confirms:
				require.False(t, c.Ack, "a full shard never accepts")
			case <-parked:
				t.Fatalf("publish %d of %d was never answered: it parked", i+1, publishes)
			}
		}
		synctest.Wait()
		require.False(t, anyReaderGated(srv), "an oversize publish never gates the reader")
		time.Sleep(10 * heartbeat)
		synctest.Wait()
		select {
		case err := <-closed:
			t.Fatalf("connection lost after the nacks: %v", err)
		default:
		}
	})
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
