package server

import (
	"context"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"
	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"
)

// pipeListener is a listener with no socket: Accept parks on a channel until
// Close, so a broker Served on it inside a synctest bubble idles durably and
// the bubble's clock moves only when the test lets it.
type pipeListener struct {
	once   sync.Once
	closed chan struct{}
}

func newPipeListener() *pipeListener { return &pipeListener{closed: make(chan struct{})} }

func (l *pipeListener) Accept() (net.Conn, error) {
	<-l.closed
	return nil, net.ErrClosed
}

func (l *pipeListener) Close() error {
	l.once.Do(func() { close(l.closed) })
	return nil
}

func (l *pipeListener) Addr() net.Addr { return &net.UnixAddr{Name: "pipe", Net: "pipe"} }

// serveOnPipe runs srv.Serve on a pipeListener and returns Serve's result.
func serveOnPipe(srv *Server) <-chan error {
	served := make(chan error, 1)
	go func() { served <- srv.Serve(newPipeListener()) }()
	return served
}

// gate parks callers until it is opened; opening twice is harmless, so a
// cleanup can always release whatever a failed test left parked.
type gate struct {
	once sync.Once
	ch   chan struct{}
}

func newGate(t *testing.T) *gate {
	g := &gate{ch: make(chan struct{})}
	t.Cleanup(g.open)
	return g
}

func (g *gate) open() { g.once.Do(func() { close(g.ch) }) }

// runtimeRefreshes counts the system-metrics collector's runtime refreshes. A
// collector refreshes once as it starts and once per statsInterval, so with
// the bubble's clock held the count is the number of collectors. A non-nil
// hold parks every refresh until it opens.
type runtimeRefreshes struct {
	NoOpMetricsCollector
	n    atomic.Int32
	hold *gate
}

func (m *runtimeRefreshes) UpdateServerUptime(float64) {
	m.n.Add(1)
	if m.hold != nil {
		<-m.hold.ch
	}
}

// quietAlarms is an alarm monitor that samples nothing real and never trips:
// memory reads zero against a 1000-byte threshold, and the runtime memory
// limit is left alone. sample runs inside every memory sample.
func quietAlarms(sample func()) *alarmThresholds {
	return &alarmThresholds{
		interval:       time.Hour,
		memArmed:       true,
		memSetBytes:    1000,
		memClearBytes:  1000,
		sampleMemory:   func() (uint64, bool) { sample(); return 0, true },
		sampleDiskFree: func() (uint64, bool) { return 0, false },
		shedMemory:     func() {},
		shedEveryTicks: 1,
		setMemoryLimit: func(v int64) int64 { return v },
	}
}

func shutdownCtx(t *testing.T) context.Context {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	t.Cleanup(cancel)
	return ctx
}

// TestServe_NoDoubleMetricsCollection: serving a broker runs exactly one
// system-metrics collector, and Shutdown stops it. The bubble's clock has not
// moved at the first count, so every refresh there is a collector's startup
// refresh; one stats interval later a single collector has refreshed once more.
func TestServe_NoDoubleMetricsCollection(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		srv := pipeServer(t, NewClusterBroker(&localClusterMachine{}), nil)
		sink := &runtimeRefreshes{}
		srv.MetricsCollector = sink
		srv.alarm = nil
		served := serveOnPipe(srv)

		synctest.Wait()
		require.EqualValues(t, 1, sink.n.Load(), "serving starts one metrics collector")
		time.Sleep(statsInterval)
		synctest.Wait()
		require.EqualValues(t, 2, sink.n.Load(), "one collector refreshes once per stats interval")

		require.NoError(t, srv.Shutdown(shutdownCtx(t)))
		require.NoError(t, <-served)
		time.Sleep(statsInterval)
		synctest.Wait()
		require.EqualValues(t, 2, sink.n.Load(), "Shutdown stopped the collector")
	})
}

// TestShutdown_JoinsTheMetricsCollectorAndAlarmMonitor: both goroutines read
// the data dir or the journal, so Shutdown must not return, and close storage,
// while either is still running. Each case parks one of them inside its first
// sample, while the other idles on its ticker, and releases it only after
// Shutdown has had every chance to return.
func TestShutdown_JoinsTheMetricsCollectorAndAlarmMonitor(t *testing.T) {
	for _, held := range []string{"metrics collector", "alarm monitor"} {
		t.Run(held, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				srv := pipeServer(t, NewClusterBroker(&localClusterMachine{}), nil)
				hold := newGate(t)
				sink := &runtimeRefreshes{}
				alarmSample := func() {}
				if held == "metrics collector" {
					sink.hold = hold
				} else {
					alarmSample = func() { <-hold.ch }
				}
				srv.MetricsCollector = sink
				srv.alarm = quietAlarms(alarmSample)
				served := serveOnPipe(srv)
				synctest.Wait()

				shut := make(chan error, 1)
				go func() { shut <- srv.Shutdown(shutdownCtx(t)) }()
				synctest.Wait()
				select {
				case err := <-shut:
					t.Fatalf("Shutdown returned (%v) while the %s was still running", err, held)
				default:
				}

				hold.open()
				require.NoError(t, <-shut)
				require.NoError(t, <-served)
			})
		})
	}
}

// holdAtMessage is a zap core that parks the logging goroutine on the entry
// whose message is msg until release opens, after closing reached.
type holdAtMessage struct {
	msg     string
	reached chan struct{}
	release *gate
}

func (c *holdAtMessage) Enabled(zapcore.Level) bool        { return true }
func (c *holdAtMessage) With([]zapcore.Field) zapcore.Core { return c }
func (c *holdAtMessage) Sync() error                       { return nil }

//nolint:gocritic // zapcore.Core fixes the by-value Entry.
func (c *holdAtMessage) Check(e zapcore.Entry, ce *zapcore.CheckedEntry) *zapcore.CheckedEntry {
	if e.Message == c.msg {
		return ce.AddCore(e, c)
	}
	return ce
}

func (c *holdAtMessage) Write(zapcore.Entry, []zapcore.Field) error {
	close(c.reached)
	<-c.release.ch
	return nil
}

// TestShutdown_RacingServeLeavesNoBackgroundGoroutine: a Shutdown that lands
// after Serve bound its listener but before it started the metrics collector
// and the alarm monitor has nothing to join. Serve must then start neither,
// or they would run on after Shutdown returned and storage closed. Serve is
// held at its "listening" log line, between the bind and those two starts.
func TestShutdown_RacingServeLeavesNoBackgroundGoroutine(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		srv := pipeServer(t, NewClusterBroker(&localClusterMachine{}), nil)
		t.Cleanup(func() { _ = srv.Stop() }) // a failing run's late starts still end
		hold := &holdAtMessage{msg: "AMQP server listening", reached: make(chan struct{}), release: newGate(t)}
		srv.Log = zap.New(hold)
		sink := &runtimeRefreshes{}
		srv.MetricsCollector = sink
		var samples atomic.Int32
		srv.alarm = quietAlarms(func() { samples.Add(1) })
		served := serveOnPipe(srv)

		<-hold.reached
		require.NoError(t, srv.Shutdown(shutdownCtx(t)))
		hold.release.open()
		require.NoError(t, <-served)
		synctest.Wait()
		require.Zero(t, sink.n.Load(), "Serve started a metrics collector after Shutdown returned")
		require.Zero(t, samples.Load(), "Serve started an alarm monitor after Shutdown returned")
	})
}
