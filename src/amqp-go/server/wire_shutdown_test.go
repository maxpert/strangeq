package server

import (
	"context"
	"encoding/binary"
	"errors"
	"os"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/maxpert/amqp-go/config"
	"github.com/maxpert/amqp-go/protocol"
	"github.com/maxpert/amqp-go/storage"
	amqp "github.com/rabbitmq/amqp091-go"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func wireCtx(d time.Duration) (context.Context, context.CancelFunc) {
	return context.WithTimeout(context.Background(), d)
}

// TestWire_Shutdown_ClientSees320 checks that a connected client receives connection.close 320
// CONNECTION_FORCED, the listener stops, and new dials fail.
func TestWire_Shutdown_ClientSees320(t *testing.T) {
	srv, addr := startWireServer(t, nil, nil)

	conn, err := amqp.Dial("amqp://guest:guest@" + addr + "/")
	require.NoError(t, err)
	defer conn.Close()
	ch, err := conn.Channel()
	require.NoError(t, err)
	_ = ch
	errCh := conn.NotifyClose(make(chan *amqp.Error, 1))

	ctx, cancel := wireCtx(5 * time.Second)
	defer cancel()
	require.NoError(t, srv.Shutdown(ctx))

	select {
	case e := <-errCh:
		require.NotNil(t, e)
		assert.Equal(t, 320, e.Code)
		assert.True(t, e.Server, "close must come from the server")
	case <-time.After(2 * time.Second):
		t.Fatal("client never saw connection.close 320")
	}

	assert.False(t, srv.IsListening())
	_, err = amqp.Dial("amqp://guest:guest@" + addr + "/")
	assert.Error(t, err, "new dials must fail after shutdown")
}

// TestWire_Shutdown_ClosesOwnedStorageAndRecovers checks that Shutdown closes the builder-owned
// storage, and a server rebuilt on the same path recovers the durable message.
func TestWire_Shutdown_ClosesOwnedStorageAndRecovers(t *testing.T) {
	dir := t.TempDir()
	cfg := config.DefaultConfig()
	cfg.Network.Address = "127.0.0.1:0"
	cfg.Storage.Path = dir
	cfg.Server.LogLevel = "silent"

	srv, err := NewServerBuilder().WithConfig(cfg).Build()
	require.NoError(t, err)
	errCh := make(chan error, 1)
	go func() { errCh <- srv.Start() }()
	require.Eventually(t, srv.IsListening, 2*time.Second, 10*time.Millisecond)
	srv.Mutex.RLock()
	addr := srv.Listener.Addr().String()
	srv.Mutex.RUnlock()

	conn, err := amqp.Dial("amqp://guest:guest@" + addr + "/")
	require.NoError(t, err)
	ch, err := conn.Channel()
	require.NoError(t, err)
	_, err = ch.QueueDeclare("dur-q", true, false, false, false, nil)
	require.NoError(t, err)
	require.NoError(t, ch.Confirm(false))
	pub, err := ch.PublishWithDeferredConfirm("", "dur-q", false, false,
		amqp.Publishing{DeliveryMode: 2, Body: []byte("durable-1")})
	require.NoError(t, err)
	require.True(t, pub.Wait(), "persistent publish must be confirmed")
	require.NoError(t, conn.Close())

	ctx, cancel := wireCtx(5 * time.Second)
	defer cancel()
	require.NoError(t, srv.Shutdown(ctx))
	assert.True(t, srv.storageClosed.Load(), "owned storage must be closed")

	// Linux only: no fds remain open under the storage path.
	if runtime.GOOS == "linux" {
		matches, _ := fdCountUnder(dir)
		assert.Equal(t, 0, matches, "no fds under the storage path after close")
	}

	// Rebuild on the same path: recovery returns the durable message.
	cfg2 := config.DefaultConfig()
	cfg2.Network.Address = "127.0.0.1:0"
	cfg2.Storage.Path = dir
	cfg2.Server.LogLevel = "silent"
	srv2, err := NewServerBuilder().WithConfig(cfg2).Build()
	require.NoError(t, err, "rebuilt server on a cleanly closed store must boot")
	errCh2 := make(chan error, 1)
	go func() { errCh2 <- srv2.Start() }()
	require.Eventually(t, srv2.IsListening, 2*time.Second, 10*time.Millisecond)
	defer func() {
		ctx2, cancel2 := wireCtx(5 * time.Second)
		defer cancel2()
		_ = srv2.Shutdown(ctx2)
	}()

	srv2.Mutex.RLock()
	addr2 := srv2.Listener.Addr().String()
	srv2.Mutex.RUnlock()
	conn2, err := amqp.Dial("amqp://guest:guest@" + addr2 + "/")
	require.NoError(t, err)
	defer conn2.Close()
	ch2, err := conn2.Channel()
	require.NoError(t, err)
	msg, ok, err := ch2.Get("dur-q", true)
	require.NoError(t, err)
	require.True(t, ok, "durable message must recover from a cleanly closed store")
	assert.Equal(t, "durable-1", string(msg.Body))
}

// fdCountUnder counts open fds under path (Linux /proc only).
func fdCountUnder(path string) (int, error) {
	if runtime.GOOS != "linux" {
		return 0, nil
	}
	entries, err := os.ReadDir("/proc/self/fd")
	if err != nil {
		return 0, err
	}
	count := 0
	for _, e := range entries {
		target, err := os.Readlink("/proc/self/fd/" + e.Name())
		if err != nil {
			continue
		}
		if strings.HasPrefix(target, path) {
			count++
		}
	}
	return count, nil
}

// TestWire_Shutdown_Idempotent checks that concurrent and repeated Shutdown calls share one
// execution and one result.
func TestWire_Shutdown_Idempotent(t *testing.T) {
	srv, _ := startWireServer(t, nil, nil)

	ctx, cancel := wireCtx(5 * time.Second)
	defer cancel()

	var wg sync.WaitGroup
	results := make([]error, 2)
	for i := 0; i < 2; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			results[i] = srv.Shutdown(ctx)
		}(i)
	}
	wg.Wait()
	third := srv.Shutdown(ctx)

	assert.Equal(t, results[0], results[1], "concurrent Shutdowns must return the same value")
	assert.Equal(t, results[0], third, "repeated Shutdown must return the same value")
	assert.NoError(t, results[0])
}

// TestWire_Shutdown_PreOpenConnectionCompletingItsHandshakeStillSees320 pins the
// fix for the connection.open-ok / rt.handshakeDone window. The broker writes
// open-ok inside processConnectionOpen and publishes rt.handshakeDone only after
// that returns, while the client's Dial returns the instant it READS open-ok. A
// Shutdown landing in that window must not close the socket without a close frame,
// or the peer sees the socket die instead of the promised
// CONNECTION_FORCED (expected 320, actual
// 501 FRAME_ERROR with Server=false).
//
// The client here is deliberately held mid-handshake, start-ok sent, tune
// consumed, no tune-ok yet, while Shutdown starts, and only then completes it.
func TestWire_Shutdown_PreOpenConnectionCompletingItsHandshakeStillSees320(t *testing.T) {
	srv, addr := startWireServer(t, nil, nil)

	r := dialRaw(t, addr)
	r.sendHeader()
	r.expectMethod(10, 10) // connection.start
	resp := append([]byte{0}, []byte("guest")...)
	resp = append(resp, 0)
	resp = append(resp, []byte("guest")...)
	r.startOK("PLAIN", resp)
	r.expectMethod(10, 30) // connection.tune: pre-open from the server's view

	ctx, cancel := wireCtx(5 * time.Second)
	defer cancel()
	shutdownDone := make(chan error, 1)
	go func() { shutdownDone <- srv.Shutdown(ctx) }()

	// The pre-open socket must NOT be torn down the moment Shutdown starts:
	// step 2 gives it shutdownHandshakeGrace so the handshake can still land.
	// Silence here is the assertion that the broker does not close the raw socket immediately.
	r.expectSilence(shutdownHandshakeGrace / 2)

	// Finish the handshake after Shutdown began.
	tuneOK := make([]byte, 8)
	binary.BigEndian.PutUint32(tuneOK[2:6], 131072)
	r.send(0, 10, 31, tuneOK)
	open := &protocol.ConnectionOpenMethod{VirtualHost: "/", Reserved1: "", Reserved2: 0}
	data, err := open.Serialize()
	require.NoError(t, err)
	r.send(0, 10, 40, data)
	r.expectMethod(10, 41) // connection.open-ok

	// The promise: a close FRAME (320), not a dead socket.
	r.expectConnectionClose(320)
	r.send(0, 10, 51, []byte{}) // connection.close-ok
	r.expectEOF()
	require.NoError(t, <-shutdownDone)
}

// TestWire_Shutdown_PreOpenConnectionIsClosedRawAfterTheGrace checks that a connection that never
// completes its handshake is still closed raw, no close frame is protocol-legal before
// connection.open, but only after the grace, so the shutdown never abandons a peer that is still
// mid-handshake and stays bounded.
func TestWire_Shutdown_PreOpenConnectionIsClosedRawAfterTheGrace(t *testing.T) {
	srv, addr := startWireServer(t, nil, nil)

	r := dialRaw(t, addr)
	r.sendHeader()
	r.expectMethod(10, 10) // connection.start; never answered, so it never opens

	ctx, cancel := wireCtx(5 * time.Second)
	defer cancel()
	start := time.Now()
	require.NoError(t, srv.Shutdown(ctx))
	elapsed := time.Since(start)

	assert.GreaterOrEqual(t, elapsed, shutdownHandshakeGrace,
		"a pre-open socket must get the handshake grace before the raw close")
	assert.Less(t, elapsed, shutdownHandshakeGrace+2*time.Second,
		"the grace must stay bounded")
	r.expectEOF()
}

// TestWire_Shutdown_ForceClosesNonCooperativeClient checks that, with a client that never reads (no
// close-ok), Shutdown hits the context deadline, force-closes, and STILL closes storage cleanly after
// the forced join.
func TestWire_Shutdown_ForceClosesNonCooperativeClient(t *testing.T) {
	srv, addr := startWireServer(t, nil, func(s *Server) {
		s.closeOKTimeoutOverride = 10 * time.Second // longer than the shutdown ctx
	})

	r := dialRaw(t, addr)
	r.handshake("guest", "guest", 0, 0)
	// Wait on the server-side handshake completion. channel.open-ok is
	// written by the processor goroutine started after
	// rt.handshakeDone.Store(true) in the same connection goroutine. Receiving it
	// is a happens-before edge, so Shutdown can no longer observe a half-open
	// connection and take the "still handshaking" path that returned nil here.
	r.openChannel(1)
	// Never read or reply again.

	ctx, cancel := wireCtx(200 * time.Millisecond)
	defer cancel()
	start := time.Now()
	err := srv.Shutdown(ctx)
	require.Error(t, err)
	assert.True(t, errors.Is(err, context.DeadlineExceeded), "want ctx deadline, got %v", err)
	assert.Less(t, time.Since(start), 2*time.Second)
	assert.True(t, srv.storageClosed.Load(), "storage must close after the forced join")

	// The client first sees connection.close 320 (buffered, unread until now),
	// then EOF from the force-close.
	r.expectConnectionClose(320)
	r.expectEOF()
}

// TestWire_Shutdown_LeavesInjectedStorageOpen checks that storage provided via WithStorage is NOT
// closed by Shutdown (the caller owns it).
func TestWire_Shutdown_LeavesInjectedStorageOpen(t *testing.T) {
	st, err := storage.NewStorageEngineWithDataDir(t.TempDir())
	require.NoError(t, err)
	t.Cleanup(func() { _ = st.Close() }) // the TEST owns and closes it

	cfg := config.DefaultConfig()
	cfg.Network.Address = "127.0.0.1:0"
	cfg.Storage.Path = t.TempDir() // unused: storage is injected
	cfg.Server.LogLevel = "silent"
	srv, err := NewServerBuilder().WithConfig(cfg).WithStorage(st).Build()
	require.NoError(t, err)
	errCh := make(chan error, 1)
	go func() { errCh <- srv.Start() }()
	require.Eventually(t, srv.IsListening, 2*time.Second, 10*time.Millisecond)

	srv.Mutex.RLock()
	addr := srv.Listener.Addr().String()
	srv.Mutex.RUnlock()
	conn, err := amqp.Dial("amqp://guest:guest@" + addr + "/")
	require.NoError(t, err)
	ch, err := conn.Channel()
	require.NoError(t, err)
	_, err = ch.QueueDeclare("inj-q", true, false, false, false, nil)
	require.NoError(t, err)
	require.NoError(t, conn.Close())

	ctx, cancel := wireCtx(5 * time.Second)
	defer cancel()
	require.NoError(t, srv.Shutdown(ctx))
	assert.False(t, srv.storageClosed.Load(), "injected storage must NOT be closed by Shutdown")

	_, err = st.GetQueue("inj-q")
	assert.NoError(t, err, "injected storage must still work")
}

// TestWire_Stop_RemainsListenerOnly checks that Stop() is unchanged, existing connections keep
// working; only the listener closes.
func TestWire_Stop_RemainsListenerOnly(t *testing.T) {
	srv, addr := startWireServer(t, nil, nil)

	conn, err := amqp.Dial("amqp://guest:guest@" + addr + "/")
	require.NoError(t, err)
	defer conn.Close()
	ch, err := conn.Channel()
	require.NoError(t, err)
	_, err = ch.QueueDeclare("stop-q", false, true, false, false, nil)
	require.NoError(t, err)

	require.NoError(t, srv.Stop())
	assert.False(t, srv.IsListening())

	// Existing connection still round-trips.
	require.NoError(t, ch.Publish("", "stop-q", false, false, amqp.Publishing{Body: []byte("m")}))
	msg, ok, err := ch.Get("stop-q", true)
	require.NoError(t, err)
	require.True(t, ok)
	assert.Equal(t, "m", string(msg.Body))
}

// TestWire_Health_Lifecycle checks that Ready()/Health() track the lifecycle.
func TestWire_Health_Lifecycle(t *testing.T) {
	cfg := config.DefaultConfig()
	cfg.Network.Address = "127.0.0.1:0"
	cfg.Storage.Path = t.TempDir()
	cfg.Server.LogLevel = "silent"
	srv, err := NewServerBuilder().WithConfig(cfg).Build()
	require.NoError(t, err)

	assert.False(t, srv.Ready(), "not started")

	errCh := make(chan error, 1)
	go func() { errCh <- srv.Start() }()
	require.Eventually(t, srv.IsListening, 2*time.Second, 10*time.Millisecond)

	assert.True(t, srv.Ready())
	assert.Equal(t, "healthy", srv.Health().Status)

	ctx, cancel := wireCtx(5 * time.Second)
	defer cancel()
	require.NoError(t, srv.Shutdown(ctx))

	assert.False(t, srv.Ready())
	assert.Equal(t, "stopped", srv.Health().Status)
}
