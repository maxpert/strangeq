package server

import (
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/maxpert/amqp-go/protocol"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap"
)

// fakeDepthGate is a controllable protocol.DepthGate for unit-testing the
// reader-level queue-depth backpressure park in isolation from the broker.
// set wakes a parked reader, as a real gate's release does.
type fakeDepthGate struct {
	hwm  atomic.Bool
	once sync.Once
	wake chan struct{}
}

func (f *fakeDepthGate) AtHighWaterMark() bool { return f.hwm.Load() }

func (f *fakeDepthGate) Wake() (<-chan struct{}, time.Duration) {
	f.once.Do(func() { f.wake = make(chan struct{}, 1) })
	return f.wake, 0
}

func (f *fakeDepthGate) set(hwm bool) {
	f.hwm.Store(hwm)
	f.once.Do(func() { f.wake = make(chan struct{}, 1) })
	select {
	case f.wake <- struct{}{}:
	default:
	}
}

func newDepthParkServer() *Server {
	return &Server{
		Log:                zap.NewNop(),
		Config:             testConfig(),
		MetricsCollector:   &NoOpMetricsCollector{},
		depthLivenessProbe: 50 * time.Millisecond, // fast liveness probe
	}
}

// TestDepthPark_ParksAtHWMResumesAndClearsOnDrain checks that the park must block while the gate
// reports the queue at HWM (TCP backpressure) and resume, clearing the connection's gate so the
// reader's fast path returns, the moment a consumer drains it below HWM, WITHOUT depending on any
// socket read (a blocked, silent client must not stall the resume).
func TestDepthPark_ParksAtHWMResumesAndClearsOnDrain(t *testing.T) {
	s := newDepthParkServer()
	conn := protocol.NewConnection(nil)
	g := &fakeDepthGate{}
	g.hwm.Store(true)
	conn.SetDepthGate(g)
	require.True(t, conn.DepthBackpressure.Load(), "arming the gate must set the fast-path flag")

	done := make(chan bool, 1)
	go func() { done <- s.parkReaderWhileDepthBackpressured(conn) }()

	select {
	case <-done:
		t.Fatal("reader resumed while the queue is still at HWM")
	case <-time.After(30 * time.Millisecond):
	}

	g.set(false)
	select {
	case probing := <-done:
		require.False(t, probing, "a drain resume is not a liveness probe")
	case <-time.After(2 * time.Second):
		t.Fatal("reader did not resume after the queue drained below HWM")
	}
	require.False(t, conn.DepthBackpressure.Load(), "the gate must be cleared once the queue drains")
}

// TestPublisherParkStats_CountDurationAndCurrent pins the pacing
// instrumentation: a reader park is counted once when it ends, its duration is
// accumulated, and the in-progress gauge is 1 while the park is live and 0 once
// it clears. It makes the pacing visible rather than inferred.
func TestPublisherParkStats_CountDurationAndCurrent(t *testing.T) {
	s := newDepthParkServer()
	conn := protocol.NewConnection(nil)
	g := &fakeDepthGate{}
	g.hwm.Store(true)
	conn.SetDepthGate(g)

	done := make(chan bool, 1)
	go func() { done <- s.parkReaderWhileDepthBackpressured(conn) }()

	require.Eventually(t, func() bool {
		_, _, current := s.PublisherParkStats()
		return current >= 1
	}, 2*time.Second, time.Millisecond, "a live park must be visible in the current gauge")

	g.set(false)
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("park did not resume after the gate cleared")
	}

	count, seconds, current := s.PublisherParkStats()
	require.GreaterOrEqual(t, count, uint64(1), "a completed park must be counted")
	require.Greater(t, seconds, 0.0, "a completed park must accumulate its duration")
	require.Equal(t, int64(0), current, "no park is in progress after it clears")
}

// TestDepthPark_SkipsConnectionWithConsumer checks that depth backpressure must never pause a
// connection that has an active consumer, it must keep reading to deliver its own basic.ack frames
// (which drain the very queue), so pausing could deadlock.
func TestDepthPark_SkipsConnectionWithConsumer(t *testing.T) {
	s := newDepthParkServer()
	conn := protocol.NewConnection(nil)

	ch := protocol.NewChannel(1, conn)
	ch.Mutex.Lock()
	ch.Consumers["c-1"] = &protocol.Consumer{ID: "c-1", Tag: "c-1"}
	ch.Mutex.Unlock()
	conn.Channels.Store(uint16(1), ch)

	g := &fakeDepthGate{}
	g.hwm.Store(true)
	conn.SetDepthGate(g)

	done := make(chan bool, 1)
	go func() { done <- s.parkReaderWhileDepthBackpressured(conn) }()
	select {
	case probing := <-done:
		require.False(t, probing)
	case <-time.After(time.Second):
		t.Fatal("park did not return for a connection with a consumer (deadlock risk)")
	}
	require.False(t, conn.DepthBackpressure.Load(), "a consuming connection must not stay depth-gated")
}

// TestDepthPark_ReturnsOnConnectionDone checks that a parked reader must unblock when the connection
// tears down, even if the queue never drains (consumers gone).
func TestDepthPark_ReturnsOnConnectionDone(t *testing.T) {
	s := newDepthParkServer()
	conn := protocol.NewConnection(nil)
	g := &fakeDepthGate{}
	g.hwm.Store(true)
	conn.SetDepthGate(g)

	done := make(chan bool, 1)
	go func() { done <- s.parkReaderWhileDepthBackpressured(conn) }()
	// Deterministic sync: wait until the goroutine has actually entered the
	// park (it bumps publisherParkedNow before blocking) instead of guessing
	// with a 20ms sleep. Closing Done then exercises the parked teardown path.
	require.Eventually(t, func() bool { return s.publisherParkedNow.Load() == 1 },
		5*time.Second, time.Millisecond, "the reader must enter the depth park before teardown")
	close(conn.Done)
	select {
	case probing := <-done:
		require.False(t, probing)
	case <-time.After(time.Second):
		t.Fatal("park did not return on connection teardown")
	}
}

// TestDepthPark_LivenessProbeWhenPinned checks that, when the queue stays pinned at HWM with no
// drain (all consumers gone), the park must periodically break out (probing=true) so the reader can
// burst-drain buffered RX and detect a client close, rather than polling a dead queue forever.
func TestDepthPark_LivenessProbeWhenPinned(t *testing.T) {
	s := newDepthParkServer()
	conn := protocol.NewConnection(nil)
	g := &fakeDepthGate{}
	g.hwm.Store(true) // never drains
	conn.SetDepthGate(g)

	done := make(chan bool, 1)
	go func() { done <- s.parkReaderWhileDepthBackpressured(conn) }()
	select {
	case probing := <-done:
		require.True(t, probing, "a pinned queue must break out to a liveness probe, not block forever")
	case <-time.After(2 * time.Second):
		t.Fatal("liveness probe never fired on a pinned-at-HWM queue")
	}
	require.True(t, conn.DepthBackpressure.Load())
}

// TestDepthPark_LivenessBurstDrainsBufferedWindow checks that, when the
// depth-park is pinned at HWM (consumers gone at teardown), the producer's
// buffered-but-unread final window must still be READ so it durablizes and
// confirms within grace. This drives readFrames over a pipe with a gate that
// is ALWAYS at HWM, feeds a window of N publish frames, and requires ALL of them
// to reach FrameQueue in ~one liveness episode. Without the burst-drain (reading
// only ONE frame per liveness tick) the window strands and this times out.
func TestDepthPark_LivenessBurstDrainsBufferedWindow(t *testing.T) {
	srv := makeTestServer()
	srv.Connections = map[string]*protocol.Connection{}
	srv.readerBackpressureProbe = 5 * time.Millisecond
	srv.depthLivenessProbe = 50 * time.Millisecond
	conn, clientConn := registerPauseConn(t, srv)
	conn.HeartbeatSec.Store(0)
	conn.HasPublished.Store(true) // producer-only

	// Queue pinned at HWM forever (teardown: consumers gone); the reader parks and
	// only its liveness burst-drain can move the buffered window.
	g := &fakeDepthGate{}
	g.hwm.Store(true)
	conn.SetDepthGate(g)

	readerDone := make(chan struct{})
	go srv.readFrames(srv.runtimeFor(conn), readerDone)

	const n = 50
	go func() {
		for i := 0; i < n; i++ {
			if _, err := clientConn.Write(nonAckPublishFrameBytes(t, 16)); err != nil {
				return
			}
		}
	}()

	// One-per-liveness would need n*50ms = 2.5s; the burst-drain does it in ~one
	// episode. Bound well under 2.5s to distinguish.
	deadline := time.After(1500 * time.Millisecond)
	got := 0
	for got < n {
		select {
		case f := <-conn.FrameQueue:
			if f == nil {
				t.Fatal("FrameQueue closed before the buffered window drained")
			}
			got++
		case <-readerDone:
			t.Fatal("reader exited before draining the buffered window")
		case <-deadline:
			t.Fatalf("buffered window stranded at HWM: drained %d/%d; liveness burst-drain missing?", got, n)
		}
	}

	close(conn.Done)
	clientConn.Close()
	<-readerDone
}
