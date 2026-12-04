package server

import (
	"sync/atomic"
	"testing"
	"time"

	"github.com/maxpert/amqp-go/protocol"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap"
)

// checkedGate counts how often the parked reader asks its gate.
type checkedGate struct {
	protocol.DepthGate
	checks atomic.Int32
}

func (g *checkedGate) AtHighWaterMark() bool {
	g.checks.Add(1)
	return g.DepthGate.AtHighWaterMark()
}

// parkOnClusterDepthGate parks a reader on a cluster depth gate over its mark
// with a consumer. The queue last drained at the clock's time, but its latest
// estimate is dated an hour ahead, so it is fresh for the whole test and no
// refresh is due. The probe keeps its default; the liveness breakout is an
// hour away.
func parkOnClusterDepthGate(t *testing.T, stall time.Duration) *parkedOnDepthGate {
	t.Helper()
	tracker, clock := newDepthTracker()
	tracker.stall = stall
	describe := &depthDescribe{}
	require.True(t, tracker.observePublish("q", depthOf(clusterDepthHWMMessages, 1), 100, 1))
	clock.advance(time.Hour)
	tracker.observePublish("q", depthOf(clusterDepthHWMMessages, 1), 100, 1)
	clock.advance(-time.Hour)
	gate := &checkedGate{DepthGate: tracker.newGate("q", describe.describe)}
	srv := &Server{Log: zap.NewNop(), Config: testConfig(), MetricsCollector: &NoOpMetricsCollector{}, depthLivenessProbe: time.Hour}
	conn := protocol.NewConnection(nil)
	conn.SetDepthGate(gate)
	done := make(chan bool, 1)
	go func() { done <- srv.parkReaderWhileDepthBackpressured(conn) }()
	// The park count rises before the reader's first check: wait for the
	// check, so the test's next event finds the reader subscribed.
	require.Eventually(t, func() bool {
		_, _, now := srv.PublisherParkStats()
		return now == 1 && gate.checks.Load() == 1
	}, 5*time.Second, time.Millisecond, "the reader parks")
	return &parkedOnDepthGate{tracker: tracker, clock: clock, describe: describe, gate: gate, srv: srv, done: done}
}

// parkedOnDepthGate is a reader parked by parkOnClusterDepthGate and what parked it.
type parkedOnDepthGate struct {
	tracker  *clusterDepthTracker
	clock    *depthClock
	describe *depthDescribe
	gate     *checkedGate
	srv      *Server
	done     <-chan bool // the reader's result once it resumes
}

func requireResumed(t *testing.T, done <-chan bool) {
	t.Helper()
	select {
	case probing := <-done:
		require.False(t, probing, "an opened gate is not a liveness breakout")
	case <-time.After(5 * time.Second):
		t.Fatal("the parked reader did not resume")
	}
}

// A consumer's drain releases a cluster depth gate, and the release wakes the
// reader: it asks its gate once to park and once more when woken, and never
// in between.
func TestClusterDepthGateDrainWakesTheParkedReader(t *testing.T) {
	p := parkOnClusterDepthGate(t, time.Hour)
	tracker, describe, gate, srv, done := p.tracker, p.describe, p.gate, p.srv, p.done
	select {
	case <-done:
		t.Fatal("the reader resumed with its queue over the mark")
	case <-time.After(50 * time.Millisecond):
	}
	require.EqualValues(t, 1, gate.checks.Load(), "a parked reader does not poll its gate")
	tracker.observeDrain("q", 0)
	requireResumed(t, done)
	require.EqualValues(t, 2, gate.checks.Load(), "one check to park, one when the drain woke it")
	require.Zero(t, describe.calls.Load(), "a fresh estimate is never refreshed")
	count, _, _ := srv.PublisherParkStats()
	require.EqualValues(t, 1, count)
}

// With no event at all, a cluster depth gate opens when its consumers have not
// drained for the stall window. The gate names that time and the reader wakes
// on it: one check to park, none while the window runs, one at its end. The
// recheck timer is real time and the gate's clock is fake: the clock passes
// the window during the real one, before the named time arrives.
func TestClusterDepthGateStallWindowWakesTheParkedReader(t *testing.T) {
	const stall = 250 * time.Millisecond
	p := parkOnClusterDepthGate(t, stall)
	clock, describe, gate, done := p.clock, p.describe, p.gate, p.done
	select {
	case <-done:
		t.Fatal("the reader resumed inside the stall window")
	case <-time.After(50 * time.Millisecond):
	}
	require.EqualValues(t, 1, gate.checks.Load(), "a parked reader does not poll its gate")
	clock.advance(stall)
	requireResumed(t, done)
	require.EqualValues(t, 2, gate.checks.Load(), "one check to park, one when the window ended")
	require.Zero(t, describe.calls.Load())
}

// The burst that parks the reader on a cluster park gate wakes it when it
// releases the gate. The liveness timer is out of reach and the gate names no
// time, so only the release can resume the reader.
func TestClusterParkGateReleaseWakesTheReader(t *testing.T) {
	srv := &Server{Log: zap.NewNop(), Config: testConfig(), MetricsCollector: &NoOpMetricsCollector{}, depthLivenessProbe: time.Hour}
	conn := protocol.NewConnection(nil)
	p := &clusterPublishBurst{server: srv, conn: conn}
	park := func() <-chan bool {
		done := make(chan bool, 1)
		go func() { done <- srv.parkReaderWhileDepthBackpressured(conn) }()
		require.Eventually(t, func() bool { _, _, now := srv.PublisherParkStats(); return now == 1 }, 5*time.Second, time.Millisecond,
			"the reader parks")
		return done
	}
	resumed := func(done <-chan bool) {
		t.Helper()
		select {
		case probing := <-done:
			require.False(t, probing, "a release is not a liveness breakout")
		case <-time.After(5 * time.Second):
			t.Fatal("the release did not wake the parked reader")
		}
		require.False(t, conn.DepthBackpressure.Load(), "the woken reader clears its gate")
	}

	p.armReaderGate()
	done := park()
	start := time.Now()
	p.releaseReaderGate()
	resumed(done)
	t.Logf("resumed %v after the release", time.Since(start))

	// The wake of a release no reader waited for stays in the gate. The burst
	// parks the same gate again before the reader cleared it: the stale wake
	// makes the reader recheck, and it stays parked until the next release.
	p.armReaderGate()
	p.releaseReaderGate()
	p.armReaderGate()
	done = park()
	select {
	case <-done:
		t.Fatal("a stale wake resumed a parked reader")
	case <-time.After(50 * time.Millisecond):
	}
	p.releaseReaderGate()
	resumed(done)
	count, _, _ := srv.PublisherParkStats()
	require.EqualValues(t, 2, count, "two park episodes")
}
