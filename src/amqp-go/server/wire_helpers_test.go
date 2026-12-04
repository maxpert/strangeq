package server

import (
	"bufio"
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"io"
	"net"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/maxpert/amqp-go/auth"
	"github.com/maxpert/amqp-go/config"
	"github.com/maxpert/amqp-go/interfaces"
	"github.com/maxpert/amqp-go/protocol"
	"github.com/stretchr/testify/require"
	"golang.org/x/crypto/bcrypt"
)

// wireFrameDeadline is the ONE coarse, env-overridable stall cap left on a
// socket-backed rawAMQP read in these wire tests (SQ_TEST_FRAME_DEADLINE).
//
// It guards against a broker that never answers, a STALL, not slowness, so a
// healthy broker on a loaded, contended CI box can never trip it. A positive
// wait on a socket is intrinsically wall-clock-shaped, which is why it needs a
// cap at all; a positive wait on a synchronous net.Pipe (dialRawPipe) is not,
// it is driven by the frame content the broker writes, so it arms no cap.
//
// Only expectSilence keeps its own explicit duration, because a NEGATIVE
// assertion ("nothing arrives") is intrinsically time-shaped.
var wireFrameDeadline = func() time.Duration {
	if v := os.Getenv("SQ_TEST_FRAME_DEADLINE"); v != "" {
		if d, err := time.ParseDuration(v); err == nil && d > 0 {
			return d
		}
	}
	return 10 * time.Second
}()

// testConfig is config.DefaultConfig with one shard group, like the root
// package's isolatedTestConfig. Build opens a local node with
// cfg.Cluster.Shards raft groups and fsyncs each group's first snapshot: at
// the default 32 that is ~0.5 s per server, 2-3 s when parallel test binaries
// share one disk. No test in this package that builds its node from config
// depends on a second group; the multi-shard tests route over fake submitters
// (trackedClusterSubmitter, shardRouter, fanoutFake) whose shard count is
// their own. A test whose subject is placement across groups sets
// cfg.Cluster.Shards itself and asserts that its queues landed apart.
func testConfig() *config.AMQPConfig {
	cfg := config.DefaultConfig()
	cfg.Cluster.Shards = 1
	return cfg
}

// startWireServer builds a real Server with storage in t.TempDir(), Address
// 127.0.0.1:0, LogLevel "silent". It applies mutate(cfg) before Build and
// tweak(srv) after, then serves it with serveWire.
func startWireServer(t *testing.T, mutate func(*config.AMQPConfig), tweak func(*Server)) (*Server, string) {
	t.Helper()
	cfg := testConfig()
	cfg.Network.Address = "127.0.0.1:0"
	cfg.Storage.Path = t.TempDir()
	cfg.Server.LogLevel = "silent"
	if mutate != nil {
		mutate(cfg)
	}
	srv, err := NewServerBuilder().WithConfig(cfg).Build()
	require.NoError(t, err)
	if tweak != nil {
		tweak(srv)
	}

	return srv, serveWire(t, srv)
}

// serveWire binds 127.0.0.1:0 itself and serves srv on it with serveOn.
func serveWire(t *testing.T, srv *Server) string {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	return serveOn(t, srv, ln)
}

// serveOn serves srv on a listener the test already bound. The address is
// known before Serve runs, and a dial waits in the listen backlog until the
// accept loop takes it, so nothing waits for the server to be ready. The
// cleanup shuts the server down and requires Serve to have returned cleanly.
func serveOn(t *testing.T, srv *Server, ln net.Listener) string {
	t.Helper()
	served := make(chan error, 1)
	go func() { served <- srv.Serve(ln) }()
	t.Cleanup(func() {
		wireStopServer(srv)
		require.NoError(t, <-served, "Serve")
	})
	return ln.Addr().String()
}

// wireStopServer is the single cleanup seam for startWireServer (Shutdown with a
// 5s context).
func wireStopServer(srv *Server) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_ = srv.Shutdown(ctx)
}

// withFileAuth writes an auth file (same shape as authz_handler_test.go) and
// sets AuthenticationEnabled/AuthenticationFilePath on cfg.
func withFileAuth(t *testing.T, cfg *config.AMQPConfig, users []auth.UserEntry) {
	t.Helper()
	dir := t.TempDir()
	authPath := filepath.Join(dir, "auth.json")
	type authFile struct {
		Users []auth.UserEntry `json:"users"`
	}
	data, err := json.MarshalIndent(authFile{Users: users}, "", "  ")
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(authPath, data, 0600))
	cfg.Security.AuthenticationEnabled = true
	cfg.Security.AuthenticationFilePath = authPath
}

// wireUser builds an auth.UserEntry with a real bcrypt hash for password and the
// given vhost permission (configure/write/read regexps on vhost "/").
func wireUser(t *testing.T, username, password, configure, write, read string) auth.UserEntry {
	t.Helper()
	hash, err := bcrypt.GenerateFromPassword([]byte(password), bcrypt.MinCost)
	require.NoError(t, err)
	return auth.UserEntry{
		Username:     username,
		PasswordHash: string(hash),
		VHostPermissions: []interfaces.VHostPermission{
			{VHost: "/", Permission: interfaces.Permission{Configure: configure, Write: write, Read: read}},
		},
	}
}

// wireConnCount returns len(srv.Connections) under the read lock.
func wireConnCount(srv *Server) int {
	srv.Mutex.RLock()
	defer srv.Mutex.RUnlock()
	return len(srv.Connections)
}

// wireServerConn returns the single server-side connection (tests with exactly
// one client), or nil.
func wireServerConn(srv *Server) *protocol.Connection {
	srv.Mutex.RLock()
	defer srv.Mutex.RUnlock()
	for _, c := range srv.Connections {
		return c
	}
	return nil
}

// --- rawAMQP: a minimal hand-driven client for protocol-violation tests ---

type rawAMQP struct {
	t *testing.T
	c net.Conn
	r *bufio.Reader
	// pipe is true when c is one end of a synchronous net.Pipe: a positive read
	// then carries no wall-clock cap (see armStallCap).
	pipe bool
}

func dialRaw(t *testing.T, addr string) *rawAMQP {
	t.Helper()
	c, err := net.Dial("tcp", addr)
	require.NoError(t, err)
	t.Cleanup(func() { _ = c.Close() })
	return &rawAMQP{t: t, c: c, r: bufio.NewReader(c)}
}

// dialRawPipe wires a rawAMQP client to srv over a synchronous in-memory
// net.Pipe, through the SAME handleConnection path a real accepted socket takes
// (pre-auth handshake slot, srv.Connections registration, readFrames). Because
// net.Pipe is unbuffered, every Write round-trips through the broker goroutine
// before the matching Read returns: a positive wait is driven by frame CONTENT,
// never by a wall-clock deadline.
//
// Use it when the assertions are about BROKER behaviour; keep dialRaw when they
// are about KERNEL socket semantics (close/reset detection, EOF, half-close,
// listener binding, error propagation through a real fd).
func dialRawPipe(t *testing.T, srv *Server) *rawAMQP {
	t.Helper()
	clientConn, serverConn := net.Pipe()
	// Mirror dispatchAccepted: take a pre-auth slot, then let handleConnection
	// own the goroutine (it releases the slot and calls connWG.Done).
	require.True(t, srv.tryAcquireHandshakeSlot(), "dialRawPipe: pending-handshake slot")
	srv.connWG.Add(1)
	go srv.handleConnection(serverConn)
	t.Cleanup(func() { _ = clientConn.Close() })
	return &rawAMQP{t: t, c: clientConn, r: bufio.NewReader(clientConn), pipe: true}
}

// dialRawPipeUnread is dialRawPipe for a client that stops reading: its end
// of the pipe is drained into a kernelBuffer, as a socket's receive buffer
// takes in what the peer writes whether or not the application reads it. The
// server's writes never block on the client, and the client still reads them,
// in order, whenever it looks.
func dialRawPipeUnread(t *testing.T, srv *Server) *rawAMQP {
	t.Helper()
	clientConn, serverConn := net.Pipe()
	require.True(t, srv.tryAcquireHandshakeSlot(), "dialRawPipeUnread: pending-handshake slot")
	srv.connWG.Add(1)
	go srv.handleConnection(serverConn)
	t.Cleanup(func() { _ = clientConn.Close() })
	return &rawAMQP{t: t, c: clientConn, r: bufio.NewReader(newKernelBuffer(clientConn)), pipe: true}
}

// kernelBuffer reads a connection into memory as fast as the peer writes,
// and hands the bytes, then the read error, to Read.
type kernelBuffer struct {
	mu    sync.Mutex
	data  []byte
	err   error
	ready chan struct{}
}

func newKernelBuffer(c net.Conn) *kernelBuffer {
	b := &kernelBuffer{ready: make(chan struct{}, 1)}
	go b.fill(c)
	return b
}

func (b *kernelBuffer) fill(c net.Conn) {
	buf := make([]byte, 4096)
	for {
		n, err := c.Read(buf)
		b.mu.Lock()
		b.data = append(b.data, buf[:n]...)
		b.err = err
		b.mu.Unlock()
		select {
		case b.ready <- struct{}{}:
		default:
		}
		if err != nil {
			return
		}
	}
}

func (b *kernelBuffer) Read(p []byte) (int, error) {
	for {
		b.mu.Lock()
		if len(b.data) != 0 {
			n := copy(p, b.data)
			b.data = b.data[n:]
			b.mu.Unlock()
			return n, nil
		}
		err := b.err
		b.mu.Unlock()
		if err != nil {
			return 0, err
		}
		<-b.ready
	}
}

func (r *rawAMQP) sendHeader() {
	r.t.Helper()
	_, err := r.c.Write([]byte("AMQP\x00\x00\x09\x01"))
	require.NoError(r.t, err)
}

func (r *rawAMQP) send(ch, class, method uint16, args []byte) {
	r.t.Helper()
	frame := protocol.EncodeMethodFrameForChannel(ch, class, method, args)
	require.NoError(r.t, protocol.WriteFrame(r.c, frame))
}

func (r *rawAMQP) sendFrame(f *protocol.Frame) {
	r.t.Helper()
	require.NoError(r.t, protocol.WriteFrame(r.c, f))
}

// armStallCap arms the ONE coarse, env-overridable stall cap
// (SQ_TEST_FRAME_DEADLINE) on a socket-backed rawAMQP. It guards against a broker
// that never answers, a STALL, not slowness, so a healthy broker on a loaded
// box can never trip it. A pipe-backed client arms nothing: a synchronous
// round-trip is bounded by the frame content, not by the wall clock.
//
// This is the ONLY SetReadDeadline site for a rawAMQP positive wait; readFrame,
// readFrameMaybe and expectEOF all route through it.
func (r *rawAMQP) armStallCap() {
	r.t.Helper()
	if r.pipe {
		return
	}
	require.NoError(r.t, r.c.SetReadDeadline(time.Now().Add(wireFrameDeadline)))
}

func (r *rawAMQP) readFrame() *protocol.Frame {
	r.t.Helper()
	r.armStallCap()
	f, err := protocol.ReadFrameOptimizedWithLimit(r.r, 131072+8)
	require.NoError(r.t, err)
	return f
}

// readFrameMaybe reads one frame and returns the read error instead of failing,
// so a caller can treat "the connection closed" as an outcome: a server close
// may be observed either as a 506 frame OR as a closed socket. It carries the
// same single stall cap as readFrame.
func (r *rawAMQP) readFrameMaybe() (*protocol.Frame, error) {
	r.t.Helper()
	r.armStallCap()
	return protocol.ReadFrameOptimizedWithLimit(r.r, 131072+8)
}

// expectMethod reads frames (skipping heartbeats) until a method frame arrives
// and asserts its class/method, returning the payload after the 4-byte prefix.
func (r *rawAMQP) expectMethod(class, method uint16) []byte {
	r.t.Helper()
	for {
		f := r.readFrame()
		if f.Type == byte(protocol.FrameHeartbeat) {
			continue
		}
		require.Equal(r.t, byte(protocol.FrameMethod), f.Type, "expected method frame %d.%d", class, method)
		require.GreaterOrEqual(r.t, len(f.Payload), 4, "method payload")
		cls := uint16(f.Payload[0])<<8 | uint16(f.Payload[1])
		mth := uint16(f.Payload[2])<<8 | uint16(f.Payload[3])
		require.Equal(r.t, class, cls, "class id")
		require.Equal(r.t, method, mth, "method id")
		return f.Payload[4:]
	}
}

// expectMethodCh is expectMethod plus a channel assertion.
func (r *rawAMQP) expectMethodCh(ch, class, method uint16) []byte {
	r.t.Helper()
	for {
		f := r.readFrame()
		if f.Type == byte(protocol.FrameHeartbeat) {
			continue
		}
		require.Equal(r.t, byte(protocol.FrameMethod), f.Type, "expected method frame %d.%d", class, method)
		require.Equal(r.t, ch, f.Channel, "frame channel")
		require.GreaterOrEqual(r.t, len(f.Payload), 4, "method payload")
		cls := uint16(f.Payload[0])<<8 | uint16(f.Payload[1])
		mth := uint16(f.Payload[2])<<8 | uint16(f.Payload[3])
		require.Equal(r.t, class, cls, "class id")
		require.Equal(r.t, method, mth, "method id")
		return f.Payload[4:]
	}
}

func (r *rawAMQP) expectConnectionClose(code uint16) *protocol.ConnectionCloseMethod {
	r.t.Helper()
	payload := r.expectMethod(10, 50)
	m := &protocol.ConnectionCloseMethod{}
	require.NoError(r.t, m.Deserialize(payload))
	require.Equal(r.t, code, m.ReplyCode)
	return m
}

func (r *rawAMQP) expectChannelClose(ch, code uint16) {
	r.t.Helper()
	payload := r.expectMethodCh(ch, 20, 40)
	require.GreaterOrEqual(r.t, len(payload), 2, "channel.close payload")
	got := binary.BigEndian.Uint16(payload[:2])
	require.Equal(r.t, code, got)
}

func (r *rawAMQP) expectEOF() {
	r.t.Helper()
	r.armStallCap()
	_, err := r.r.ReadByte()
	require.Error(r.t, err, "expected EOF/reset")
	require.True(r.t,
		errors.Is(err, io.EOF) || errors.Is(err, syscall.ECONNRESET) || errors.Is(err, net.ErrClosed),
		"expected EOF/reset, got %v", err)
}

// expectSilence asserts that no frame arrives within d. The duration is
// explicit and local: a NEGATIVE assertion is intrinsically time-shaped, so it
// keeps its own bound instead of the positive-wait stall cap. The deadline is
// cleared afterwards so a later positive wait on a pipe-backed client (which
// arms no cap of its own) cannot inherit a spent one.
func (r *rawAMQP) expectSilence(d time.Duration) {
	r.t.Helper()
	require.NoError(r.t, r.c.SetReadDeadline(time.Now().Add(d)))
	_, err := r.r.ReadByte()
	require.Error(r.t, err, "expected read timeout (silence)")
	var ne net.Error
	require.True(r.t, errors.As(err, &ne) && ne.Timeout(), "expected read timeout, got %v", err)
	_ = r.c.SetReadDeadline(time.Time{})
}

func (r *rawAMQP) startOK(mech string, resp []byte) {
	r.t.Helper()
	m := &protocol.ConnectionStartOKMethod{
		ClientProperties: map[string]interface{}{},
		Mechanism:        mech,
		Response:         resp,
		Locale:           "en_US",
	}
	data, err := m.Serialize()
	require.NoError(r.t, err)
	r.send(0, 10, 11, data)
}

// handshake runs the full happy-path AMQP handshake: header → start → start-ok
// (PLAIN) → tune → tune-ok → open → open-ok.
func (r *rawAMQP) handshake(user, pass string, chMax uint16, hb uint16) {
	r.t.Helper()
	r.sendHeader()
	r.expectMethod(10, 10) // connection.start
	resp := append([]byte{0}, []byte(user)...)
	resp = append(resp, 0)
	resp = append(resp, []byte(pass)...)
	r.startOK("PLAIN", resp)
	r.expectMethod(10, 30) // connection.tune
	tuneOK := make([]byte, 8)
	binary.BigEndian.PutUint16(tuneOK[0:2], chMax)
	binary.BigEndian.PutUint32(tuneOK[2:6], 131072)
	binary.BigEndian.PutUint16(tuneOK[6:8], hb)
	r.send(0, 10, 31, tuneOK)
	open := &protocol.ConnectionOpenMethod{VirtualHost: "/", Reserved1: "", Reserved2: 0}
	data, err := open.Serialize()
	require.NoError(r.t, err)
	r.send(0, 10, 40, data)
	r.expectMethod(10, 41) // connection.open-ok
}

func (r *rawAMQP) openChannel(ch uint16) {
	r.t.Helper()
	r.send(ch, 20, 10, []byte{})
	r.expectMethodCh(ch, 20, 11) // channel.open-ok
}

func (r *rawAMQP) declareQueue(ch uint16, name string) {
	r.t.Helper()
	m := &protocol.QueueDeclareMethod{Queue: name, Durable: true}
	data, err := m.Serialize()
	require.NoError(r.t, err)
	r.send(ch, 50, 10, data)
	r.expectMethodCh(ch, 50, 11) // queue.declare-ok
}

func (r *rawAMQP) consume(ch uint16, queue, tag string) {
	r.t.Helper()
	m := &protocol.BasicConsumeMethod{Queue: queue, ConsumerTag: tag}
	data, err := m.Serialize()
	require.NoError(r.t, err)
	r.send(ch, 60, 20, data)
	r.expectMethodCh(ch, 60, 21) // basic.consume-ok
}

// --- wrapping test doubles ---

// panicBroker wraps a real storage broker adapter and panics / errors on
// demand. It is installed with WithUnifiedBroker via startPanicBrokerServer.
type panicBroker struct {
	UnifiedBroker
	declarePanic string
	ackPanic     atomic.Bool
	purgeErr     error
}

func (p *panicBroker) DeclareQueue(name string, durable, autoDelete, exclusive bool, arguments map[string]interface{}) (*protocol.Queue, error) {
	if p.declarePanic != "" && name == p.declarePanic {
		panic("panicBroker: DeclareQueue(" + name + ")")
	}
	return p.UnifiedBroker.DeclareQueue(name, durable, autoDelete, exclusive, arguments)
}

// PublishMessageAdmitted forwards non-blocking admission to the
// wrapped broker when it supports it, so Build's lease-enabled broker check
// passes for panic-injection test servers.
func (p *panicBroker) PublishMessageAdmitted(exchangeName, routingKey string, message *protocol.Message) (protocol.DepthGate, error) {
	if np, ok := p.UnifiedBroker.(NonBlockingPublisher); ok {
		return np.PublishMessageAdmitted(exchangeName, routingKey, message)
	}
	return nil, p.UnifiedBroker.PublishMessage(exchangeName, routingKey, message)
}

func (p *panicBroker) AcknowledgeMessage(consumerID string, deliveryTag uint64, multiple bool) error {
	if p.ackPanic.Load() {
		panic("panicBroker: AcknowledgeMessage")
	}
	return p.UnifiedBroker.AcknowledgeMessage(consumerID, deliveryTag, multiple)
}

func (p *panicBroker) PurgeQueue(name string) (int, error) {
	if p.purgeErr != nil {
		return 0, p.purgeErr
	}
	return p.UnifiedBroker.PurgeQueue(name)
}

// panicMetrics panics once in RecordMessageDelivered / RecordConnectionCreated
// when the matching flag is armed.
type panicMetrics struct {
	NoOpMetricsCollector
	onDelivered atomic.Bool
	onCreated   atomic.Bool
}

func (m *panicMetrics) RecordMessageDelivered(size int) {
	if m.onDelivered.CompareAndSwap(true, false) {
		panic("panicMetrics: RecordMessageDelivered")
	}
}

func (m *panicMetrics) RecordConnectionCreated() {
	if m.onCreated.CompareAndSwap(true, false) {
		panic("panicMetrics: RecordConnectionCreated")
	}
}
