package server

import (
	"bufio"
	"context"
	"errors"
	"io"
	"net"
	"runtime"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"testing/synctest"
	"time"

	"github.com/maxpert/amqp-go/config"
	"github.com/maxpert/amqp-go/protocol"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// Server integration tests exercise leases with the live journal, limiter
// counters, and net.Pipe fixtures for the frame reader.

// --- harness ---------------------------------------------------------------

// leaseMetricProbe is a LeaseMetrics + MetricsCollector implementation that
// records every lease-gauge update (so max-used is observed at EVERY step,
// not sampled) and counts the close/leak counters.
type leaseMetricProbe struct {
	NoOpMetricsCollector
	maxUsed          atomic.Int64
	waits            atomic.Int64
	oversized        atomic.Int64
	overbudgetCloses atomic.Int64
	bodyStallCloses  atomic.Int64
	leaked           atomic.Int64
}

func (m *leaseMetricProbe) UpdatePublishLeaseGauges(usedBytes, budgetBytes int64, waiters int) {
	for {
		cur := m.maxUsed.Load()
		if usedBytes <= cur || m.maxUsed.CompareAndSwap(cur, usedBytes) {
			return
		}
	}
}
func (m *leaseMetricProbe) RecordPublishLeaseWait(seconds float64) { m.waits.Add(1) }
func (m *leaseMetricProbe) RecordPublishLeaseOversized()           { m.oversized.Add(1) }
func (m *leaseMetricProbe) RecordPublishLeaseOverbudgetClose()     { m.overbudgetCloses.Add(1) }
func (m *leaseMetricProbe) RecordPublishLeaseBodyStallClose()      { m.bodyStallCloses.Add(1) }
func (m *leaseMetricProbe) RecordPublishLeaseLeaked()              { m.leaked.Add(1) }

// leaseServer starts a full TCP server with the given publish-inflight budget
// and returns it plus the lease counters and metrics probe wired into it.
func leaseServer(t *testing.T, budget int64, mutate func(*config.AMQPConfig), tweak func(*Server)) (*Server, string, *atomic.Int64, *atomic.Int64, *leaseMetricProbe) {
	t.Helper()
	created := &atomic.Int64{}
	released := &atomic.Int64{}
	probe := &leaseMetricProbe{}
	srv, addr := startWireServer(t, func(cfg *config.AMQPConfig) {
		cfg.Network.PublishInflightBudgetBytes = budget
		if mutate != nil {
			mutate(cfg)
		}
	}, func(srv *Server) {
		srv.leaseCreated = created
		srv.leaseReleased = released
		srv.MetricsCollector = probe
		if tweak != nil {
			tweak(srv)
		}
	})
	return srv, addr, created, released, probe
}

// --- raw client publish helpers --------------------------------------------

func leaseSendMethod(t *testing.T, r *rawAMQP, ch uint16, exchange, key string, mandatory bool) {
	t.Helper()
	m := &protocol.BasicPublishMethod{Exchange: exchange, RoutingKey: key, Mandatory: mandatory}
	data, err := m.Serialize()
	require.NoError(t, err)
	r.send(ch, 60, 40, data)
}

func leaseSendHeader(t *testing.T, r *rawAMQP, ch uint16, bodySize uint64, durable bool, userID string) {
	t.Helper()
	h := &protocol.ContentHeader{ClassID: 60, BodySize: bodySize}
	if durable {
		h.PropertyFlags |= protocol.FlagDeliveryMode
		h.DeliveryMode = 2
	}
	if userID != "" {
		h.PropertyFlags |= protocol.FlagUserID
		h.UserID = userID
	}
	hp, err := h.Serialize()
	require.NoError(t, err)
	r.sendFrame(&protocol.Frame{Type: protocol.FrameHeader, Channel: ch, Size: uint32(len(hp)), Payload: hp})
}

func leaseSendBody(t *testing.T, r *rawAMQP, ch uint16, body []byte) {
	t.Helper()
	const maxPayload = 131072 - 8
	for len(body) > 0 {
		n := len(body)
		if n > maxPayload {
			n = maxPayload
		}
		r.sendFrame(&protocol.Frame{Type: protocol.FrameBody, Channel: ch, Size: uint32(n), Payload: body[:n]})
		body = body[n:]
	}
}

func leaseSendPublish(t *testing.T, r *rawAMQP, ch uint16, exchange, key string, body []byte, durable bool) {
	t.Helper()
	leaseSendMethod(t, r, ch, exchange, key, false)
	leaseSendHeader(t, r, ch, uint64(len(body)), durable, "")
	leaseSendBody(t, r, ch, body)
}

func leaseConfirmSelect(t *testing.T, r *rawAMQP, ch uint16) {
	t.Helper()
	m := &protocol.ConfirmSelectMethod{}
	data, err := m.Serialize()
	require.NoError(t, err)
	r.send(ch, 85, 10, data)
	r.expectMethodCh(ch, 85, 11) // confirm.select-ok
}

// leaseWaitAck reads frames until a basic.ack on ch covers tag want. The wait
// is content-driven: it carries the rawAMQP stall cap (socket) or no cap (pipe).
func leaseWaitAck(t *testing.T, r *rawAMQP, ch uint16, want uint64) {
	t.Helper()
	var maxTag uint64
	for maxTag < want {
		f, err := r.readFrameMaybe()
		require.NoError(t, err, "waiting for basic.ack covering tag %d (max seen %d)", want, maxTag)
		if f.Type == protocol.FrameMethod && f.Channel == ch && len(f.Payload) >= 4 &&
			f.Payload[0] == 0 && f.Payload[1] == 60 && f.Payload[2] == 0 && f.Payload[3] == 80 {
			ack := &protocol.BasicAckMethod{}
			if ack.Deserialize(f.Payload[4:]) == nil && ack.DeliveryTag > maxTag {
				maxTag = ack.DeliveryTag
			}
		}
	}
}

// leaseWaitAcks reads frames until every listed channel's basic.ack watermark
// covers its wanted tag (acks for other channels are tracked, not discarded).
func leaseWaitAcks(t *testing.T, r *rawAMQP, wants map[uint16]uint64) {
	t.Helper()
	got := make(map[uint16]uint64)
	for {
		done := true
		for ch, want := range wants {
			if got[ch] < want {
				done = false
			}
		}
		if done {
			return
		}
		f, err := r.readFrameMaybe()
		require.NoError(t, err, "waiting for acks %v (got %v)", wants, got)
		if f.Type == protocol.FrameMethod && len(f.Payload) >= 4 &&
			f.Payload[0] == 0 && f.Payload[1] == 60 && f.Payload[2] == 0 && f.Payload[3] == 80 {
			ack := &protocol.BasicAckMethod{}
			if ack.Deserialize(f.Payload[4:]) == nil && ack.DeliveryTag > got[f.Channel] {
				got[f.Channel] = ack.DeliveryTag
			}
		}
	}
}

// leaseDialer dials with SO_REUSEADDR so thousands of short-lived test
// connections across -count runs do not exhaust ephemeral ports in TIME_WAIT.
var leaseDialer = &net.Dialer{
	Control: func(_, _ string, c syscall.RawConn) error {
		var serr error
		if err := c.Control(func(fd uintptr) {
			serr = syscall.SetsockoptInt(int(fd), syscall.SOL_SOCKET, syscall.SO_REUSEADDR, 1)
		}); err != nil {
			return err
		}
		return serr
	},
}

// closeRawRST closes the client socket with SO_LINGER=0 (RST instead of FIN):
// thousands of short-lived test connections would otherwise pile up in
// TIME_WAIT and exhaust the ephemeral port space (and SO_REUSEADDR cannot
// rebind a same-destination TIME_WAIT tuple). All confirms were already read
// before close, so the abort discards nothing the test waits for.
func closeRawRST(r *rawAMQP) {
	if tc, ok := r.c.(*net.TCPConn); ok {
		_ = tc.SetLinger(0)
	}
	_ = r.c.Close()
}

func dialRawReuse(t *testing.T, addr string) *rawAMQP {
	t.Helper()
	c, err := leaseDialer.Dial("tcp", addr)
	require.NoError(t, err)
	r := &rawAMQP{t: t, c: c, r: bufio.NewReader(c)}
	t.Cleanup(func() { closeRawRST(r) })
	return r
}

// leaseUsed returns the limiter's current used bytes.
func leaseUsed(srv *Server) int64 {
	used, _, _ := srv.publishLimiter().Stats()
	return used
}

func leaseWaiters(srv *Server) int {
	_, _, w := srv.publishLimiter().Stats()
	return w
}

// leaseBody makes a deterministic body of n bytes.
func leaseBody(n int) []byte { return make([]byte, n) }

// Ten producers, 200 publishes each; used <= G at every step; all 2000
// confirmed; used == 0 at the end.
// SOCKET-REQUIRED: every producer publishes 200 messages before it reads a
// single confirm. On a synchronous net.Pipe the broker's small ack writes block
// until the client reads, so the broker's write deadline fires and it closes
// the pipe. TCP absorbs those acks in the kernel send buffer. Stays on dialRaw.
func TestLease_TenProducersBoundedByG(t *testing.T) {
	const G = int64(1 << 20)
	srv, addr, _, _, probe := leaseServer(t, G, nil, nil)

	var wg sync.WaitGroup
	for p := 0; p < 10; p++ {
		wg.Add(1)
		go func(p int) {
			defer wg.Done()
			r := dialRaw(t, addr)
			defer r.c.Close()
			r.handshake("guest", "guest", 4, 0)
			r.openChannel(1)
			if p == 0 {
				r.declareQueue(1, "sl2-q")
			}
			leaseConfirmSelect(t, r, 1)
			for i := 0; i < 200; i++ {
				leaseSendPublish(t, r, 1, "", "sl2-q", leaseBody(4096), true)
			}
			leaseWaitAck(t, r, 1, 200)
		}(p)
	}
	wg.Wait()

	assert.LessOrEqual(t, probe.maxUsed.Load(), G, "used must never exceed G")
	assert.Equal(t, int64(0), probe.leaked.Load())
	require.Eventually(t, func() bool { return leaseUsed(srv) == 0 }, 30*time.Second, time.Millisecond)
}

// 1000 connections × 2 publishes, all confirmed; used <= G; goroutines
// return to baseline ± 2.
func TestLease_1000Connections(t *testing.T) {
	srv, addr, _, _, probe := leaseServer(t, 0, func(cfg *config.AMQPConfig) {
		cfg.Network.MaxConnections = 2000
	}, nil) // 0 → default 256 MiB

	// One shared queue so 1000 declare storms don't dominate the test.
	setup := dialRawReuse(t, addr)
	setup.handshake("guest", "guest", 1, 0)
	setup.openChannel(1)
	setup.declareQueue(1, "sl4-q")
	closeRawRST(setup)

	// Measure the goroutine baseline only after the setup connection's
	// teardown has fully settled (its goroutines exited).
	require.Eventually(t, func() bool { return wireConnCount(srv) == 0 }, 30*time.Second, 10*time.Millisecond)
	base := runtime.NumGoroutine()

	const conns = 1000
	const workers = 100
	var wg sync.WaitGroup
	var acked atomic.Int64
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			for i := w; i < conns; i += workers {
				r := dialRawReuse(t, addr)
				r.handshake("guest", "guest", 1, 0)
				r.openChannel(1)
				leaseConfirmSelect(t, r, 1)
				leaseSendPublish(t, r, 1, "", "sl4-q", leaseBody(1024), true)
				leaseSendPublish(t, r, 1, "", "sl4-q", leaseBody(1024), true)
				leaseWaitAck(t, r, 1, 2)
				acked.Add(2)
				closeRawRST(r)
			}
		}(w)
	}
	wg.Wait()
	assert.Equal(t, int64(2*conns), acked.Load(), "every publish confirmed")
	assert.LessOrEqual(t, probe.maxUsed.Load(), int64(256<<20), "used <= G")
	require.Eventually(t, func() bool { return leaseUsed(srv) == 0 }, 30*time.Second, time.Millisecond)

	// Goroutines return to baseline once teardowns complete: first wait for
	// all connections to disappear, then for the goroutine count to settle.
	require.Eventually(t, func() bool { return wireConnCount(srv) == 0 }, 30*time.Second, 10*time.Millisecond,
		"all 1000 connections must tear down")
	require.Eventually(t, func() bool {
		return runtime.NumGoroutine() <= base+2
	}, 60*time.Second, 50*time.Millisecond,
		"goroutines must return to baseline: base=%d now=%d", base, runtime.NumGoroutine())
}

// startPipeServerConnection runs a full processConnectionFrames over a
// net.Pipe: it consumes the client's protocol header first (handleConnection
// does that raw), then drives the handshake + reader/processor goroutines.
func startPipeServerConnection(t *testing.T, srv *Server) (*rawAMQP, <-chan struct{}) {
	t.Helper()
	clientConn, serverConn := net.Pipe()
	r := &rawAMQP{t: t, c: clientConn, r: nil, pipe: true}
	r.r = newBufioReader(clientConn)
	done := make(chan struct{})
	go func() {
		defer close(done)
		buf := make([]byte, 8)
		if _, err := io.ReadFull(serverConn, buf); err != nil {
			return
		}
		conn := protocol.NewConnection(serverConn)
		srv.processConnectionFrames(conn)
	}()
	t.Cleanup(func() { _ = clientConn.Close() })
	return r, done
}

// A tx publish releases its lease when it is buffered into the
// transaction, and tx.commit proceeds while G is held elsewhere.
func TestLease_TxPublishReleasedAtBuffer(t *testing.T) {
	srv := newTransactionTestServer(t)
	conn, frameCh := newPipeConnWithFrames(t)
	defer close(conn.Done)

	ch := protocol.NewChannel(1, conn)
	conn.Channels.Store(uint16(1), ch)
	declPayload, err := (&protocol.QueueDeclareMethod{Queue: "sl8-q", Durable: true}).Serialize()
	require.NoError(t, err)
	require.NoError(t, srv.handleQueueDeclare(conn, 1, declPayload))
	drainFrame(t, frameCh) // declare-ok

	require.NoError(t, srv.handleTxSelect(conn, 1, []byte{}))
	drainFrame(t, frameCh) // tx.select-ok

	var releases atomic.Int64
	pm := makeDurablePendingMessage("", "sl8-q", "tx-body")
	pm.LeaseToken = countingToken(&releases)
	require.NoError(t, srv.processCompleteMessage(conn, 1, pm))
	assert.Equal(t, int64(1), releases.Load(), "tx publish must release its lease at AddOperation")
	assert.False(t, pm.LeaseToken.Valid())

	// Hold essentially all of G elsewhere; the commit must still proceed (tx
	// staging and the tx WAL write are not lease-bounded).
	holder, err := srv.publishLimiter().Reserve(context.Background(), "other-conn", 200<<20)
	require.NoError(t, err)
	require.NoError(t, srv.handleTxCommit(conn, 1, nil))
	drainFrame(t, frameCh) // tx.commit-ok
	holder.Abort()
}

// A malformed header (payload < 12 bytes) pairs a nil lease; the
// processor produces the existing malformed outcome; no leak.
func TestLease_MalformedHeaderNilLease(t *testing.T) {
	srv, _, created, released, _ := leaseServer(t, 0, nil, nil)

	r := dialRawPipe(t, srv)
	r.handshake("guest", "guest", 4, 0)
	r.openChannel(1)
	r.declareQueue(1, "sl9-q")

	leaseSendMethod(t, r, 1, "", "sl9-q", false)
	r.sendFrame(&protocol.Frame{Type: protocol.FrameHeader, Channel: 1, Size: 5, Payload: []byte{0, 60, 0, 0, 0}})

	// The existing malformed-content-header outcome: connection.close.
	f := r.readFrame()
	require.Equal(t, byte(protocol.FrameMethod), f.Type)
	require.Equal(t, uint16(10), uint16(f.Payload[0])<<8|uint16(f.Payload[1]), "connection class")
	require.Equal(t, uint16(50), uint16(f.Payload[2])<<8|uint16(f.Payload[3]), "connection.close")

	assert.Equal(t, int64(0), created.Load(), "a malformed header never reserves")
	require.Eventually(t, func() bool { return released.Load() == created.Load() }, 30*time.Second, time.Millisecond)
	assert.Equal(t, int64(0), leaseUsed(srv))
}

// The channel-max and closing-gate discards release the header lease.
func TestLease_DiscardGatesRelease(t *testing.T) {
	t.Run("channel-max gate", func(t *testing.T) {
		srv, _, created, released, _ := leaseServer(t, 0, nil, nil)
		r := dialRawPipe(t, srv)
		r.handshake("guest", "guest", 1, 0) // channel_max = 1
		r.openChannel(1)
		r.declareQueue(1, "sl10-q")
		leaseConfirmSelect(t, r, 1)

		// Publish on channel 2 (> channel_max): method + header are both
		// discarded by the gate; the header's lease must be released.
		// (If the processor's 530 close beats the reader's header reserve,
		// the header pairs a nil lease instead, created == 0, also correct;
		// the channel-max discard arm itself is covered deterministically by
		// the closing-gate sub-test.)
		leaseSendPublish(t, r, 2, "", "sl10-q", leaseBody(1024), true)
		r.expectConnectionClose(530) // NOT_ALLOWED - channel exceeds channel_max
		require.Eventually(t, func() bool {
			c, rel := created.Load(), released.Load()
			return c == rel && c <= 1 && leaseUsed(srv) == 0
		}, 30*time.Second, time.Millisecond, "no lease may leak on the channel-max discard path")
	})

	t.Run("closing gate", func(t *testing.T) {
		srv, _, created, released, _ := leaseServer(t, 0, nil, nil)
		r := dialRawPipe(t, srv)
		r.handshake("guest", "guest", 4, 0)
		r.openChannel(1)
		r.declareQueue(1, "sl10-q")
		leaseConfirmSelect(t, r, 1)

		// msg1: user_id mismatch → server channel.close (406) → closing gate.
		leaseSendMethod(t, r, 1, "", "sl10-q", false)
		leaseSendHeader(t, r, 1, 128, true, "intruder")
		leaseSendBody(t, r, 1, leaseBody(128))
		// msg2: pipelined behind it → method and header hit the closing gate.
		leaseSendPublish(t, r, 1, "", "sl10-q", leaseBody(128), true)

		r.expectChannelClose(1, 406)
		require.Eventually(t, func() bool {
			return created.Load() == 2 && released.Load() == 2
		}, 30*time.Second, time.Millisecond, "the closing-gate discard arm must release the lease")
		assert.Equal(t, int64(0), leaseUsed(srv))
	})
}

// eventRecorder is a shared ordered event log for the deadline/step-hook
// ordering assertion.
type eventRecorder struct {
	mu     sync.Mutex
	events []string
}

func (e *eventRecorder) add(s string) {
	e.mu.Lock()
	e.events = append(e.events, s)
	e.mu.Unlock()
}

func (e *eventRecorder) snapshot() []string {
	e.mu.Lock()
	defer e.mu.Unlock()
	return append([]string(nil), e.events...)
}

// deadlineRecordingConn wraps a net.Conn and logs every SetReadDeadline.
type deadlineRecordingConn struct {
	net.Conn
	rec *eventRecorder
}

func (c *deadlineRecordingConn) SetReadDeadline(t time.Time) error {
	c.rec.add("read-deadline")
	return c.Conn.SetReadDeadline(t)
}

// TestLease_DeadlineAfterWait checks that the read deadline for the iteration after a lease wait is
// computed AFTER the Reserve returns (no stale deadline counts the wait).
func TestLease_DeadlineAfterWait(t *testing.T) {
	srv := newTransactionTestServer(t)
	srv.limiter = NewPublishLimiter(1400)
	rec := &eventRecorder{}
	srv.limiterStepHook = func(step string) { rec.add(step) }

	clientConn, serverConn := net.Pipe()
	t.Cleanup(func() { _ = clientConn.Close() })
	conn := protocol.NewConnection(&deadlineRecordingConn{serverConn, rec})
	conn.HeartbeatSec.Store(60) // hb > 0 → every iteration arms a read deadline
	rt := srv.runtimeFor(conn)
	done := make(chan struct{})
	defer stopReader(conn, done)
	go srv.readFrames(rt, done)

	// First publish: lease 1384 of G=1400 granted immediately.
	firstDone := make(chan struct{})
	go func() {
		defer close(firstDone)
		w := func(f *protocol.Frame) { _ = protocol.WriteFrame(clientConn, f) }
		pm := &protocol.BasicPublishMethod{Exchange: "", RoutingKey: "q"}
		data, _ := pm.Serialize()
		w(protocol.EncodeMethodFrameForChannel(1, 60, 40, data))
		h := &protocol.ContentHeader{ClassID: 60, BodySize: 800}
		hp, _ := h.Serialize()
		w(&protocol.Frame{Type: protocol.FrameHeader, Channel: 1, Size: uint32(len(hp)), Payload: hp})
		w(&protocol.Frame{Type: protocol.FrameBody, Channel: 1, Size: 800, Payload: make([]byte, 800)})
	}()

	require.Eventually(t, func() bool { return leaseUsed(srv) == 1384 }, 30*time.Second, time.Millisecond)
	// net.Pipe permits concurrent writers, but AMQP content frames may not be
	// interleaved. Wait until the first body has been consumed before starting
	// the second publish, so this fixture exercises the lease waiter rather than
	// the protocol-error path for a displaced pending message.
	select {
	case <-firstDone:
	case <-time.After(5 * time.Second):
		t.Fatal("timed out writing first publish")
	}

	// Second publish: header's Reserve blocks. The client writes from a
	// goroutine because net.Pipe is synchronous.
	clientDone := make(chan struct{})
	go func() {
		defer close(clientDone)
		w := func(f *protocol.Frame) { _ = protocol.WriteFrame(clientConn, f) }
		pm := &protocol.BasicPublishMethod{Exchange: "", RoutingKey: "q"}
		data, _ := pm.Serialize()
		w(protocol.EncodeMethodFrameForChannel(1, 60, 40, data))
		h := &protocol.ContentHeader{ClassID: 60, BodySize: 800}
		hp, _ := h.Serialize()
		w(&protocol.Frame{Type: protocol.FrameHeader, Channel: 1, Size: uint32(len(hp)), Payload: hp})
		w(&protocol.Frame{Type: protocol.FrameBody, Channel: 1, Size: 800, Payload: make([]byte, 800)})
	}()

	require.Eventually(t, func() bool { return leaseWaiters(srv) == 1 }, 30*time.Second, time.Millisecond)

	// Release the first lease (no processor is running; the FIFO holds it).
	le := conn.LeaseFIFO.Pop()
	require.True(t, le.Valid())
	le.Abort()

	<-clientDone // body2 was read → the loop set a fresh deadline first

	events := rec.snapshot()
	// Find the reserve-wait / reserve-return pair for the second header and
	// assert NO read-deadline was set between them, and that one follows.
	waitIdx, returnIdx, deadlineAfter := -1, -1, false
	waits := 0
	for i, ev := range events {
		switch {
		case len(ev) >= 13 && ev[:13] == "reserve-wait:":
			waits++
			if waits == 2 {
				waitIdx = i
			}
		case len(ev) >= 15 && ev[:15] == "reserve-return:" && waitIdx >= 0 && returnIdx < 0:
			returnIdx = i
			for j := waitIdx + 1; j < returnIdx; j++ {
				require.NotEqual(t, "read-deadline", events[j],
					"no read deadline may be set while the reader is parked in Reserve")
			}
		case ev == "read-deadline" && returnIdx >= 0:
			deadlineAfter = true
		}
	}
	require.GreaterOrEqual(t, waitIdx, 0, "the second header must have blocked in Reserve")
	require.GreaterOrEqual(t, returnIdx, 0, "the wait must have completed")
	assert.True(t, deadlineAfter, "SetReadDeadline follows reserve-return")
}

// A seeded mix of publish outcomes leaves created == released and
// used == 0.
func TestLease_NoLeakPerLease(t *testing.T) {
	srv, _, created, released, probe := leaseServer(t, 1<<20, nil, nil)

	r := dialRawPipe(t, srv)
	r.handshake("guest", "guest", 8, 0)
	r.openChannel(1)
	r.declareQueue(1, "sl13-q")
	leaseConfirmSelect(t, r, 1)

	// 1. durable confirmed.
	leaseSendPublish(t, r, 1, "", "sl13-q", leaseBody(1024), true)
	leaseWaitAck(t, r, 1, 1)

	// 2. transient (channel 2, non-confirm).
	r.openChannel(2)
	leaseSendPublish(t, r, 2, "", "sl13-q", leaseBody(1024), false)

	// 3. tx publish (channel 3).
	r.openChannel(3)
	r.send(3, 90, 10, []byte{}) // tx.select
	r.expectMethodCh(3, 90, 11) // tx.select-ok
	leaseSendPublish(t, r, 3, "", "sl13-q", leaseBody(1024), true)
	r.send(3, 90, 20, []byte{}) // tx.commit
	r.expectMethodCh(3, 90, 21) // tx.commit-ok

	// 4. unroutable (mandatory) durable: ErrNoRoute → basic.return + ack.
	r.openChannel(4)
	leaseConfirmSelect(t, r, 4)
	leaseSendMethod(t, r, 4, "", "no-such-queue", true)
	leaseSendHeader(t, r, 4, 1024, true, "")
	leaseSendBody(t, r, 4, leaseBody(1024))
	leaseWaitAck(t, r, 4, 1)

	// 5. no-route non-mandatory durable on a declared-but-unbound exchange.
	r.openChannel(5)
	leaseConfirmSelect(t, r, 5)
	r.send(5, 40, 10, mustSerialize(&protocol.ExchangeDeclareMethod{Exchange: "sl13-ex", Type: "direct"}))
	r.expectMethodCh(5, 40, 11) // exchange.declare-ok
	leaseSendPublish(t, r, 5, "sl13-ex", "nowhere", leaseBody(1024), true)
	leaseWaitAck(t, r, 5, 1)

	// 6. user_id mismatch → 406 channel error; the lease releases.
	r.openChannel(6)
	leaseSendMethod(t, r, 6, "", "sl13-q", false)
	leaseSendHeader(t, r, 6, 128, true, "intruder")
	leaseSendBody(t, r, 6, leaseBody(128))
	r.expectChannelClose(6, 406)

	// 7. publish to an undeclared exchange → channel error; lease releases.
	r.openChannel(7)
	leaseSendPublish(t, r, 7, "no-such-exchange", "k", leaseBody(128), true)
	r.expectChannelClose(7, 404)

	require.Eventually(t, func() bool {
		c, rel := created.Load(), released.Load()
		return c == rel && c >= 7 && leaseUsed(srv) == 0
	}, 30*time.Second, time.Millisecond,
		"created(%d) == released(%d), used==0", created.Load(), released.Load())
	assert.Equal(t, int64(0), probe.leaked.Load(), "no lease may be recovered via the leak path")
}

// A header-only stall closes the connection at the owed deadline
// (writeTimeout) even though the client keeps sending heartbeats; the lease
// is released.
func TestLease_HeaderOnlyStallClosesAtOwedDeadline(t *testing.T) {
	srv, addr, created, _, probe := leaseServer(t, 0, nil, func(srv *Server) {
		srv.writeTimeoutOverride = 200 * time.Millisecond
	})

	r := dialRaw(t, addr)
	r.handshake("guest", "guest", 4, 1) // hb = 1s
	r.openChannel(1)
	r.declareQueue(1, "sl16-q")
	leaseConfirmSelect(t, r, 1)

	leaseSendMethod(t, r, 1, "", "sl16-q", false)
	leaseSendHeader(t, r, 1, 100<<10, true, "") // declare 100 KiB, send nothing
	require.Eventually(t, func() bool { return created.Load() == 1 }, 30*time.Second, time.Millisecond)

	// Keep sending heartbeats: they must NOT extend the owed deadline.
	hbStop := make(chan struct{})
	defer close(hbStop)
	go func() {
		for {
			select {
			case <-hbStop:
				return
			default:
			}
			if err := protocol.WriteFrame(r.c, &protocol.Frame{Type: protocol.FrameHeartbeat, Channel: 0}); err != nil {
				return
			}
			time.Sleep(50 * time.Millisecond)
		}
	}()

	// Wait on the close event (not on time): the connection must die at the
	// owed deadline (200 ms) even though heartbeats keep arriving.
	r.armStallCap()
	for {
		frame, err := protocol.ReadFrameOptimizedWithLimit(r.r, 131072+8)
		if err != nil {
			require.True(t, errors.Is(err, io.EOF) || errors.Is(err, syscall.ECONNRESET) || errors.Is(err, net.ErrClosed),
				"expected EOF/reset, got %v", err)
			break
		}
		require.Equal(t, byte(protocol.FrameHeartbeat), frame.Type)
		require.Zero(t, frame.Channel)
		protocol.PutFrame(frame)
	}
	require.Eventually(t, func() bool { return probe.bodyStallCloses.Load() == 1 }, 30*time.Second, time.Millisecond,
		"the close must be accounted as a body stall, not a heartbeat death")
	require.Eventually(t, func() bool { return leaseUsed(srv) == 0 }, 30*time.Second, time.Millisecond,
		"the stalled lease is released at teardown")
}

// 20 connections × 4 interleaving channels and 1000 × 1 with a small
// G: every connection completes or is closed with 506; no hang; created ==
// released; final used == 0.
func TestLease_MultiChannel20And1000Connections(t *testing.T) {
	const G = int64(4 << 20)
	srv, addr, created, released, probe := leaseServer(t, G, func(cfg *config.AMQPConfig) {
		cfg.Network.MaxConnections = 2000
	}, nil)

	setup := dialRawReuse(t, addr)
	setup.handshake("guest", "guest", 1, 0)
	setup.openChannel(1)
	setup.declareQueue(1, "sl17-q")
	closeRawRST(setup)

	// Part 1: 20 connections × 4 channels, headers first (max nesting), then
	// interleaved bodies. Each connection either confirms all 4 or is closed
	// with 506; both are legal outcomes.
	const body = 100 << 10
	var wg1 sync.WaitGroup
	var closedOK, completedOK atomic.Int64
	for i := 0; i < 20; i++ {
		wg1.Add(1)
		go func() {
			defer wg1.Done()
			r := dialRawReuse(t, addr)
			defer closeRawRST(r)
			r.handshake("guest", "guest", 8, 0)
			for ch := uint16(1); ch <= 4; ch++ {
				r.send(ch, 20, 10, []byte{})
				r.expectMethodCh(ch, 20, 11)
			}
			for ch := uint16(1); ch <= 4; ch++ {
				leaseConfirmSelect(t, r, ch)
			}
			// Headers first (max nesting). Writes are error-tolerant: a 506
			// lease-close can race them (broken pipe), which is a legal
			// outcome and must not fail the test from a client goroutine.
			writeFailed := false
			for ch := uint16(1); ch <= 4 && !writeFailed; ch++ {
				pm := &protocol.BasicPublishMethod{Exchange: "", RoutingKey: "sl17-q"}
				data, err := pm.Serialize()
				if err != nil {
					break
				}
				if protocol.WriteFrame(r.c, protocol.EncodeMethodFrameForChannel(ch, 60, 40, data)) != nil {
					writeFailed = true
					break
				}
				h := &protocol.ContentHeader{ClassID: 60, BodySize: body, PropertyFlags: protocol.FlagDeliveryMode, DeliveryMode: 2}
				hp, err := h.Serialize()
				if err != nil {
					break
				}
				if protocol.WriteFrame(r.c, &protocol.Frame{Type: protocol.FrameHeader, Channel: ch, Size: uint32(len(hp)), Payload: hp}) != nil {
					writeFailed = true
					break
				}
			}
			if writeFailed {
				closedOK.Add(1)
				return
			}
			// Read frames: either 4 acks arrive (after sending bodies) or a
			// 506 connection.close ends it. Send bodies from a goroutine
			// because the server may 506 mid-stream.
			bodiesDone := make(chan struct{})
			go func() {
				defer close(bodiesDone)
				for ch := uint16(1); ch <= 4; ch++ {
					for off := 0; off < body; off += 32 << 10 {
						n := 32 << 10
						if off+n > body {
							n = body - off
						}
						if err := protocol.WriteFrame(r.c, &protocol.Frame{
							Type: protocol.FrameBody, Channel: ch, Size: uint32(n), Payload: make([]byte, n),
						}); err != nil {
							return
						}
					}
				}
			}()
			acked := make(map[uint16]uint64)
			closedEarly := false
			for {
				done := true
				for ch := uint16(1); ch <= 4; ch++ {
					if acked[ch] < 1 {
						done = false
					}
				}
				if done {
					break
				}
				f, err := r.readFrameMaybe()
				if err != nil {
					closedEarly = true // socket closed (possibly without a frame)
					break
				}
				if f.Type != protocol.FrameMethod || len(f.Payload) < 4 {
					continue
				}
				cls := uint16(f.Payload[0])<<8 | uint16(f.Payload[1])
				mth := uint16(f.Payload[2])<<8 | uint16(f.Payload[3])
				if cls == 10 && mth == 50 {
					m := &protocol.ConnectionCloseMethod{}
					if m.Deserialize(f.Payload[4:]) == nil {
						require.Equal(t, uint16(506), m.ReplyCode, "the only legal early close is a 506 lease close")
					}
					closedEarly = true
					break
				}
				if cls == 60 && mth == 80 {
					ack := &protocol.BasicAckMethod{}
					if ack.Deserialize(f.Payload[4:]) == nil {
						acked[f.Channel] = ack.DeliveryTag
					}
				}
			}
			<-bodiesDone
			if closedEarly {
				closedOK.Add(1)
			} else {
				completedOK.Add(1)
			}
		}()
	}
	wg1.Wait()
	t.Logf("phase 1: completed=%d closedEarly=%d overbudgetCloses=%d",
		completedOK.Load(), closedOK.Load(), probe.overbudgetCloses.Load())
	assert.Equal(t, int64(20), completedOK.Load()+closedOK.Load(), "no hang: every connection completes or is 506-closed")
	assert.Equal(t, closedOK.Load(), probe.overbudgetCloses.Load(),
		"every early close must be a 506 lease-budget close (frame observed or socket closed)")

	// Part 2: 1000 connections × 1 channel with the same small G: headers
	// queue in the limiter (blocking Reserve, owed == 0) and all complete.
	var wg2 sync.WaitGroup
	var acked2 atomic.Int64
	for w := 0; w < 100; w++ {
		wg2.Add(1)
		go func(w int) {
			defer wg2.Done()
			for i := w; i < 1000; i += 100 {
				r := dialRawReuse(t, addr)
				r.handshake("guest", "guest", 1, 0)
				r.openChannel(1)
				leaseConfirmSelect(t, r, 1)
				leaseSendPublish(t, r, 1, "", "sl17-q", leaseBody(1024), true)
				leaseWaitAck(t, r, 1, 1)
				acked2.Add(1)
				closeRawRST(r)
			}
		}(w)
	}
	wg2.Wait()
	assert.Equal(t, int64(1000), acked2.Load())

	require.Eventually(t, func() bool {
		return created.Load() == released.Load() && leaseUsed(srv) == 0
	}, 30*time.Second, time.Millisecond,
		"created(%d) == released(%d), used==0", created.Load(), released.Load())
	assert.Equal(t, int64(0), probe.leaked.Load())
}

// countingLeaseSink observes release firings through the generational-token
// ops surface. It mirrors the pooled slot's join state machine faithfully
// (CONNECTION -> TRANSFERRED -> FREE on serverDone+brokerDone, Abort from
// either state, ServerFinish = serverDone then abort-if-never-transferred) so
// a test can assert lease SEMANTICS, budget released exactly once, without
// a real limiter.
type countingLeaseSink struct {
	releases *atomic.Int64
	mu       sync.Mutex
	state    int32
	server   bool
	broker   bool
}

func (c *countingLeaseSink) LeaseAbort(uint32) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.state == tokenStateFree {
		return
	}
	c.state = tokenStateFree
	c.releases.Add(1)
}

func (c *countingLeaseSink) LeaseTransfer(uint32) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.state == tokenStateConnection {
		c.state = tokenStateTransferred
	}
}

func (c *countingLeaseSink) LeaseServerDone(uint32) { c.done(true) }
func (c *countingLeaseSink) LeaseBrokerDone(uint32) { c.done(false) }

func (c *countingLeaseSink) LeaseServerFinish(uint32) {
	c.done(true)
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.state == tokenStateConnection { // never transferred: server-side abort
		c.state = tokenStateFree
		c.releases.Add(1)
	}
}

func (c *countingLeaseSink) LeaseState() int32 {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.state
}

func (c *countingLeaseSink) done(server bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.state == tokenStateFree {
		return
	}
	if server {
		if c.server {
			return
		}
		c.server = true
	} else {
		if c.broker {
			return
		}
		c.broker = true
	}
	if c.server && c.broker {
		c.state = tokenStateFree
		c.releases.Add(1)
	}
}

func countingToken(n *atomic.Int64) protocol.PublishLeaseToken {
	return protocol.LeaseTokenOf(&countingLeaseSink{releases: n, state: tokenStateConnection}, 1)
}

// TestLease_TokenNilSafeAndPutAsserts verifies zero-token nil-safety, exactly-once release on every
// processCompleteMessage arm, and the PutPendingMessage live-token assertion.
func TestLease_TokenNilSafeAndPutAsserts(t *testing.T) {
	t.Run("zero token nil-safe", func(t *testing.T) {
		var zero protocol.PublishLeaseToken
		zero.Abort()        // no-op
		zero.ServerFinish() // no-op
		zero.BrokerDone()   // no-op
		assert.Equal(t, tokenStateFree, int(zero.State()))

		var n atomic.Int64
		pm := &protocol.PendingMessage{}
		pm.LeaseToken = countingToken(&n)
		tok := pm.LeaseToken
		pm.LeaseToken = protocol.PublishLeaseToken{}
		assert.False(t, pm.LeaseToken.Valid(), "taking the token must clear pm.LeaseToken")
		tok.Abort()
		tok.Abort() // duplicate abort is a no-op
		assert.Equal(t, int64(1), n.Load(), "exactly one release")
		assert.Equal(t, int32(tokenStateFree), tok.State())
	})

	// processCompleteMessage arms: each leaves LeaseToken invalid and releases
	// exactly once.
	newSrvConn := func(t *testing.T) (*Server, *protocol.Connection, chan *protocol.Frame) {
		srv := newTransactionTestServer(t)
		conn, frameCh := newPipeConnWithFrames(t)
		t.Cleanup(func() { close(conn.Done) })
		ch := protocol.NewChannel(1, conn)
		conn.Channels.Store(uint16(1), ch)
		conn.Username = "guest"
		return srv, conn, frameCh
	}
	declare := func(t *testing.T, srv *Server, conn *protocol.Connection, frameCh chan *protocol.Frame, q string) {
		payload, err := (&protocol.QueueDeclareMethod{Queue: q, Durable: true}).Serialize()
		require.NoError(t, err)
		require.NoError(t, srv.handleQueueDeclare(conn, 1, payload))
		drainFrame(t, frameCh)
	}

	t.Run("user_id precondition failure", func(t *testing.T) {
		srv, conn, _ := newSrvConn(t)
		var n atomic.Int64
		pm := makeDurablePendingMessage("", "q", "b")
		pm.Header.PropertyFlags |= protocol.FlagUserID
		pm.Header.UserID = "intruder"
		pm.LeaseToken = countingToken(&n)
		_ = srv.processCompleteMessage(conn, 1, pm)
		assert.False(t, pm.LeaseToken.Valid())
		assert.Equal(t, int64(1), n.Load())
	})

	t.Run("tx buffered", func(t *testing.T) {
		srv, conn, frameCh := newSrvConn(t)
		declare(t, srv, conn, frameCh, "sl18-txq")
		require.NoError(t, srv.handleTxSelect(conn, 1, []byte{}))
		drainFrame(t, frameCh)
		var n atomic.Int64
		pm := makeDurablePendingMessage("", "sl18-txq", "b")
		pm.LeaseToken = countingToken(&n)
		require.NoError(t, srv.processCompleteMessage(conn, 1, pm))
		assert.False(t, pm.LeaseToken.Valid())
		assert.Equal(t, int64(1), n.Load(), "tx releases at AddOperation")
	})

	t.Run("tx invalid exchange", func(t *testing.T) {
		srv, conn, frameCh := newSrvConn(t)
		require.NoError(t, srv.handleTxSelect(conn, 1, []byte{}))
		drainFrame(t, frameCh)
		var n atomic.Int64
		pm := makeDurablePendingMessage("no-such-exchange", "k", "b")
		pm.LeaseToken = countingToken(&n)
		err := srv.processCompleteMessage(conn, 1, pm)
		drainFrame(t, frameCh) // channel.close from the 404
		require.Error(t, err, "the tx-arm exchange validation must fail before buffering")
		assert.False(t, pm.LeaseToken.Valid())
		assert.Equal(t, int64(1), n.Load(), "the defer releases on the validation early return")
	})

	t.Run("transient synchronous", func(t *testing.T) {
		srv, conn, frameCh := newSrvConn(t)
		declare(t, srv, conn, frameCh, "sl18-tq")
		var n atomic.Int64
		pm := makePendingMessage("", "sl18-tq", "b") // DeliveryMode 0 → transient
		pm.LeaseToken = countingToken(&n)
		require.NoError(t, srv.processCompleteMessage(conn, 1, pm))
		assert.False(t, pm.LeaseToken.Valid())
		assert.Equal(t, int64(1), n.Load())
	})

	t.Run("unroutable", func(t *testing.T) {
		srv, conn, _ := newSrvConn(t)
		var n atomic.Int64
		pm := makeDurablePendingMessage("", "no-such-queue", "b")
		pm.LeaseToken = countingToken(&n)
		require.NoError(t, srv.processCompleteMessage(conn, 1, pm))
		assert.False(t, pm.LeaseToken.Valid())
		assert.Equal(t, int64(1), n.Load())
	})

	t.Run("exchange error", func(t *testing.T) {
		srv, conn, _ := newSrvConn(t)
		var n atomic.Int64
		pm := makeDurablePendingMessage("no-such-exchange", "k", "b")
		pm.LeaseToken = countingToken(&n)
		err := srv.processCompleteMessage(conn, 1, pm)
		require.Error(t, err)
		assert.False(t, pm.LeaseToken.Valid())
		assert.Equal(t, int64(1), n.Load())
	})

	t.Run("PutPendingMessage with a live lease token panics under the armed flag", func(t *testing.T) {
		pm := protocol.GetPendingMessage()
		pm.LeaseToken = countingToken(&atomic.Int64{})
		require.Panics(t, func() { protocol.PutPendingMessage(pm) })
		// Disarmed: the lease is released and the leak reported, never lost.
		protocol.SetLeaseLeakPanicForTest(false)
		defer protocol.SetLeaseLeakPanicForTest(true)
		var leaks atomic.Int64
		protocol.SetLeaseLeakReporter(func() { leaks.Add(1) })
		defer protocol.SetLeaseLeakReporter(nil)
		var n atomic.Int64
		pm2 := protocol.GetPendingMessage()
		pm2.LeaseToken = countingToken(&n)
		require.NotPanics(t, func() { protocol.PutPendingMessage(pm2) })
		assert.Equal(t, int64(1), n.Load(), "production path releases the lease")
		assert.Equal(t, int64(1), leaks.Load(), "and reports the leak")
	})
}

// An alarm that becomes active while a body is owed does NOT park the
// reader until the body is read; then it parks.
func TestLease_ParksDeferredWhileOwed(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		srv := newTransactionTestServer(t)
		srv.alarmParkProbe = time.Hour // no probe breakouts during the park

		clientConn, serverConn := net.Pipe()
		t.Cleanup(func() { _ = clientConn.Close() })
		conn := protocol.NewConnection(serverConn)
		rt := srv.runtimeFor(conn)
		done := make(chan struct{})
		defer stopReader(conn, done)
		go srv.readFrames(rt, done)

		w := func(f *protocol.Frame) { require.NoError(t, protocol.WriteFrame(clientConn, f)) }

		// Publish method + header (body 1000) + a partial body.
		pm := &protocol.BasicPublishMethod{Exchange: "", RoutingKey: "q"}
		data, err := pm.Serialize()
		require.NoError(t, err)
		w(protocol.EncodeMethodFrameForChannel(1, 60, 40, data))
		h := &protocol.ContentHeader{ClassID: 60, BodySize: 1000}
		hp, err := h.Serialize()
		require.NoError(t, err)
		w(&protocol.Frame{Type: protocol.FrameHeader, Channel: 1, Size: uint32(len(hp)), Payload: hp})

		require.Eventually(t, func() bool { return leaseUsed(srv) == 1000+72+512 }, 30*time.Second, time.Millisecond)

		// The alarm becomes active while 600 body bytes are still owed.
		w(&protocol.Frame{Type: protocol.FrameBody, Channel: 1, Size: 400, Payload: make([]byte, 400)})
		srv.alarmState.Store(AlarmMemory)
		conn.HasPublished.Store(true)

		// The reader must NOT park while the body is owed: the next body frame is
		// read promptly.
		w(&protocol.Frame{Type: protocol.FrameBody, Channel: 1, Size: 400, Payload: make([]byte, 400)})
		require.Eventually(t, func() bool { return len(conn.FrameQueue) >= 3 }, 30*time.Second, time.Millisecond,
			"the reader keeps reading while a leased body is owed (no park)")

		// Final body bytes: owed clears. Wait until the reader has enqueued ALL
		// five frames (method, header, 3×body), at 4 the last 200 bytes could
		// still be owed, and the (correctly deferred) park has not engaged yet.
		w(&protocol.Frame{Type: protocol.FrameBody, Channel: 1, Size: 200, Payload: make([]byte, 200)})
		require.Eventually(t, func() bool { return len(conn.FrameQueue) >= 5 }, 30*time.Second, time.Millisecond)

		// Now the alarm park engages: a further frame is NOT read.
		queued := len(conn.FrameQueue)
		pm2 := &protocol.BasicPublishMethod{Exchange: "", RoutingKey: "q"}
		data2, _ := pm2.Serialize()
		go func() { _ = protocol.WriteFrame(clientConn, protocol.EncodeMethodFrameForChannel(1, 60, 40, data2)) }()
		select {
		case <-conn.AlarmWake: // never sent; drain guard
		default:
		}
		synctest.Wait() // the reader is parked; the writer is blocked on the pipe
		assert.Equal(t, queued, len(conn.FrameQueue), "once the body is read the alarm park must engage")

		// Clear the alarm and poke the wake: the reader resumes and reads it.
		srv.alarmState.Store(0)
		select {
		case conn.AlarmWake <- struct{}{}:
		default:
		}
		require.Eventually(t, func() bool { return len(conn.FrameQueue) > queued }, 30*time.Second, time.Millisecond,
			"the reader resumes after the alarm clears")
	})
}

// --- small helpers ----------------------------------------------------------

func newBufioReader(c net.Conn) *bufio.Reader { return bufio.NewReader(c) }

func r_readMethod(t *testing.T, r *rawAMQP, class, method uint16) []byte {
	t.Helper()
	return r.expectMethod(class, method)
}

func mustUint64(b []byte) uint64 {
	return uint64(b[0])<<56 | uint64(b[1])<<48 | uint64(b[2])<<40 | uint64(b[3])<<32 |
		uint64(b[4])<<24 | uint64(b[5])<<16 | uint64(b[6])<<8 | uint64(b[7])
}

func mustSerialize(m interface{ Serialize() ([]byte, error) }) []byte {
	data, err := m.Serialize()
	if err != nil {
		panic(err)
	}
	return data
}
