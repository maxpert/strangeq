package main

import (
	"context"
	"encoding/json"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"
)

// lastBenchJSON checks that the last stdout line is the result line and parses it.
func lastBenchJSON(t *testing.T, out string) benchJSON {
	t.Helper()
	lines := strings.Split(strings.TrimRight(out, "\n"), "\n")
	last := lines[len(lines)-1]
	raw, ok := strings.CutPrefix(last, "BENCH_JSON ")
	if !ok {
		t.Fatalf("last line is not the result line: %q\n%s", last, out)
	}
	var j benchJSON
	if err := json.Unmarshal([]byte(raw), &j); err != nil {
		t.Fatalf("result line: %v: %s", err, raw)
	}
	return j
}

func barCount(bars [][2]int64) (n int64) {
	for _, b := range bars {
		n += b[1]
	}
	return n
}

// -max-lag: a publisher waits while confirmed - consumed exceeds the bound,
// resumes once it is back at the bound, and gives up when ctx ends.
func TestWaitLagPausesWhileOverBound(t *testing.T) {
	if lagExceeded(1_000_000, 0) {
		t.Fatal("bound 0 is off")
	}
	st := newStats()
	st.lagBound = 10
	st.confirmed.Store(20)
	st.consumed.Store(5)
	released := make(chan bool, 1)
	go func() { released <- st.waitLag(context.Background()) }()
	select {
	case <-released:
		t.Fatal("publisher not paused at lag 15 > bound 10")
	case <-time.After(50 * time.Millisecond):
	}
	st.consumed.Store(10) // lag 10: at the bound, not over it
	select {
	case ok := <-released:
		if !ok {
			t.Fatal("waitLag reported a cancelled ctx")
		}
	case <-time.After(2 * time.Second):
		t.Fatal("publisher still paused at lag == bound")
	}
	ctx, cancel := context.WithCancel(context.Background())
	st.consumed.Store(0)
	go func() { released <- st.waitLag(ctx) }()
	cancel()
	if ok := <-released; ok {
		t.Fatal("a cancelled pause must return false")
	}
	st.copies = 3 // fanout: each confirm is three deliveries
	st.confirmed.Store(10)
	st.consumed.Store(25)
	if st.lag() != 5 {
		t.Fatalf("lag %d with 3 copies, want 30-25=5", st.lag())
	}
}

// Latency covers only messages scheduled in [window start, window end), and
// records both histograms for them.
func TestLatencyWindowRestriction(t *testing.T) {
	st := newStats()
	base := time.Unix(1_700_000_000, 0)
	st.setLatencyWindow(base.UnixNano(), base.Add(time.Second).UnixNano())
	now := base.Add(1500 * time.Millisecond)
	for _, at := range []time.Duration{-time.Nanosecond, 0, 500 * time.Millisecond, time.Second - 1, time.Second} {
		body := make([]byte, 32)
		sched := base.Add(at)
		stampBody(body, sched, sched.Add(500*time.Millisecond))
		st.recordLatency(body, now)
	}
	if n, m := st.latSched.totalCount(), st.latActual.totalCount(); n != 3 || m != 3 {
		t.Fatalf("recorded %d/%d, want the 3 messages scheduled inside the window", n, m)
	}
	// Sent 500 ms after its schedule: the scheduled latency is 500 ms larger.
	if d := st.latSched.max() - st.latActual.max(); d < 490*time.Millisecond || d > 510*time.Millisecond {
		t.Fatalf("scheduled max %s, actual max %s", st.latSched.max(), st.latActual.max())
	}
}

// With -rate the stamp is the pacer's due time, start + k/rate, however late
// the send; without -rate it is the send time.
func TestScheduledSendStamp(t *testing.T) {
	sent := time.Unix(1_700_000_000, 500)
	if s, a := sendStamps(time.Time{}, sent); !s.Equal(sent) || !a.Equal(sent) {
		t.Fatalf("no rate: %v %v, want both the send time", s, a)
	}
	due := sent.Add(-40 * time.Millisecond)
	if s, a := sendStamps(due, sent); !s.Equal(due) || !a.Equal(sent) {
		t.Fatalf("rate: %v %v, want scheduled %v and actual %v", s, a, due, sent)
	}
	p := newPacer(1000)
	p.start = time.Now().Add(-time.Hour) // far behind: nothing waits
	for k := 0; k < 3; k++ {
		d, ok := p.next(context.Background())
		if want := p.start.Add(time.Duration(k) * time.Millisecond); !ok || !d.Equal(want) {
			t.Fatalf("message %d due %v, want %v", k, d, want)
		}
		p.sent()
	}
	if d, ok := newPacer(0).next(context.Background()); !ok || !d.IsZero() {
		t.Fatalf("unpaced due %v %v, want zero", d, ok)
	}
}

func TestStallDetector(t *testing.T) {
	t0 := time.Unix(1000, 0)
	d := stallDetector{timeout: time.Second, since: t0}
	if d.observe(0, false, t0.Add(999*time.Millisecond)) {
		t.Fatal("stalled before the timeout")
	}
	if !d.observe(0, false, t0.Add(time.Second)) {
		t.Fatal("no stall after a second without progress")
	}
	if d.observe(1, false, t0.Add(5*time.Second)) || d.observe(1, false, t0.Add(5500*time.Millisecond)) {
		t.Fatal("progress must restart the timeout")
	}
	if d.observe(1, true, t0.Add(9*time.Second)) || d.observe(1, false, t0.Add(9500*time.Millisecond)) {
		t.Fatal("a held period must not count toward the timeout")
	}
	fired := make(chan struct{})
	go watchStall(context.Background(), func() int64 { return 7 }, func() bool { return false }, 30*time.Millisecond, func() { close(fired) })
	select {
	case <-fired:
	case <-time.After(2 * time.Second):
		t.Fatal("watchStall never fired on a frozen counter")
	}
}

// Backlog phases are timed between counts the counters really pass through.
func TestBacklogThresholds(t *testing.T) {
	for _, c := range []struct{ n, pct, want int64 }{
		{1000, 10, 100}, {1000, 95, 950}, {1000, 100, 1000}, {5, 10, 1}, {19, 5, 1}, {21, 95, 20}, {1, 5, 1},
	} {
		if got := threshold(c.n, c.pct); got != c.want {
			t.Errorf("threshold(%d, %d%%) = %d, want %d", c.n, c.pct, got, c.want)
		}
	}
	m := newCountMarks(2, 4)
	for n := int64(1); n <= 5; n++ {
		m.hit(n)
		if n == 2 && (m.when(0) == 0 || m.when(1) != 0) {
			t.Fatalf("after 2: marks %d %d", m.when(0), m.when(1))
		}
		time.Sleep(time.Millisecond)
	}
	first := m.when(0)
	m.hit(2)
	if m.when(0) != first || span(m.when(0), m.when(1)) < 2*time.Millisecond.Nanoseconds() {
		t.Fatalf("marks %d %d: a mark is set once, when the count is reached", m.when(0), m.when(1))
	}
	if span(0, 5) != 0 || span(5, 0) != 0 || span(9, 5) != 0 {
		t.Fatal("a missing mark gives no span")
	}
	var nilMarks *countMarks
	nilMarks.hit(1) // timed mode: no marks, no panic
}

// -delete-queues removes the run's queues, DLQs included, and a failed delete
// fails the run.
func TestDeleteQueues(t *testing.T) {
	url, stop := startEmbeddedServer(t)
	defer stop()
	cfg := harnessCfg(url, "del-q")
	cfg.dlx, cfg.queues, cfg.deleteQueues = true, 2, true
	b := newBench(cfg, newStats())
	conn, err := amqp.Dial(url)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	ch, _ := conn.Channel()
	for qi := range b.pl.queues {
		if err := b.pl.declare(ch, qi); err != nil {
			t.Fatal(err)
		}
	}
	b.cleanup()
	if f := b.failures(b.res); len(f) != 0 {
		t.Fatalf("clean delete failed the run: %v", f)
	}
	for _, q := range []string{"del-q-1", "del-q-2", "del-q-dlq-1", "del-q-dlq-2"} {
		c, _ := conn.Channel()
		if _, err := c.QueueDeclarePassive(q, true, false, false, false, nil); err == nil {
			t.Errorf("%s still exists", q)
		}
	}

	cfg.url = deadURL
	b = newBench(cfg, newStats())
	b.cleanup()
	if f := b.failures(b.res); len(f) != 1 || !strings.HasPrefix(f[0], "delete-queues: ") {
		t.Fatalf("failures %v, want one delete-queues reason", f)
	}
}

// A timed run with a warm-up: the result line is last, the window excludes the
// warm-up, the latency histograms cover window messages only, and
// -delete-queues leaves nothing behind.
func TestTimedRunResultLine(t *testing.T) {
	url, stop := startEmbeddedServer(t)
	defer stop()
	var code int
	out := captureStdout(t, func() {
		code = run([]string{"-url", url, "-queue", "json-timed", "-confirm", "-size", "64", "-rate", "2000",
			"-warmup", "1s", "-duration", "1s", "-max-lag", "5000", "-stall-timeout", "5s", "-delete-queues"})
	})
	if code != 0 {
		t.Fatalf("exit %d:\n%s", code, out)
	}
	j := lastBenchJSON(t, out)
	if j.Schema != 2 || j.Tool != "perftest" || j.Mode != modeTimed || j.WarmupNs != 1e9 || j.WindowNs != 1e9 || j.Stalled || len(j.Fail) != 0 {
		t.Fatalf("header %+v", j)
	}
	if j.MeasuredNs < 900e6 || j.MeasuredNs > 1500e6 {
		t.Fatalf("measured %d ns for a 1 s window", j.MeasuredNs)
	}
	// 2000/s: ~2000 in the window, ~4000 in total.
	if w := j.Window; w.Published < 1600 || w.Published > 2400 || w.Confirmed < 1600 || w.Consumed < 1600 {
		t.Fatalf("window %+v", w)
	}
	if j.Total.Published < j.Window.Published+1600 || j.Total.Consumed != j.Total.Confirmed || !j.Drained {
		t.Fatalf("total %+v drained %v", j.Total, j.Drained)
	}
	n := barCount(j.LatSched)
	if n != barCount(j.LatActual) || n < 1600 || n > 2400 {
		t.Fatalf("latency samples %d sched / %d actual, want the ~2000 window messages", n, barCount(j.LatActual))
	}
	if len(j.Series.Sent) < 2 || len(j.Series.Sent) != len(j.Series.Recv) || len(j.Series.Confirmed) != len(j.Series.Sent) {
		t.Fatalf("series %+v", j.Series)
	}
	if j.Lag.Bound != 5000 || j.Lag.Max < 0 || j.Lag.Max > 5000+1000 || j.ClientCPUs <= 0 || j.Subscribers != 1 {
		t.Fatalf("lag %+v cpu %v subscribers %d", j.Lag, j.ClientCPUs, j.Subscribers)
	}
	if !strings.Contains(out, "[1s]  sent: ") {
		t.Fatalf("no progress line:\n%s", out)
	}
	conn, _ := amqp.Dial(url)
	defer conn.Close()
	ch, _ := conn.Channel()
	if _, err := ch.QueueDeclarePassive("json-timed", true, false, false, false, nil); err == nil {
		t.Fatal("-delete-queues left the queue")
	}
}

// The slow-accumulation cell: one producer at a fixed rate, no consumer.
func TestProducerOnlyRateResultLine(t *testing.T) {
	url, stop := startEmbeddedServer(t)
	defer stop()
	var code int
	out := captureStdout(t, func() {
		code = run([]string{"-url", url, "-queue", "json-producer", "-role", "producer", "-confirm", "-size", "64",
			"-rate", "1000", "-warmup", "500ms", "-duration", "1s", "-stall-timeout", "5s", "-delete-queues"})
	})
	j := lastBenchJSON(t, out)
	if code != 0 || j.Mode != modeTimed || len(j.Fail) != 0 || j.Total.Consumed != 0 {
		t.Fatalf("exit %d, result %+v", code, j)
	}
	if c := j.Window.Confirmed; c < 800 || c > 1200 {
		t.Fatalf("window confirmed %d, want ~1000", c)
	}
}

// With -max-lag the publishers never get far ahead of a slow consumer.
func TestMaxLagBoundsBacklog(t *testing.T) {
	url, stop := startEmbeddedServer(t)
	defer stop()
	cfg := harnessCfg(url, "lag-bound")
	// A 10 ms consumer (about 100/s) is far below any publisher's rate, so the
	// bound is reached even on a loaded host (at 1 ms, a producer slowed to
	// ~500/s under load never built 50 messages of lag).
	cfg.confirm, cfg.outstanding, cfg.maxLag, cfg.consumerDelay = true, 10, 100, 10*time.Millisecond
	cfg.duration = time.Second
	b := newBench(cfg, newStats())
	r := b.runTimed(context.Background())
	j := b.json()
	// The bound is checked before each publish; up to -outstanding more can be
	// in flight when it trips, and lag reads two counters, so one more of skew.
	if j.Lag.Max > 100+10+1 || j.Lag.Max < 50 || r.lost != 0 {
		t.Fatalf("lag max %d with -max-lag 100 (lost %d)", j.Lag.Max, r.lost)
	}
}

// A run with no progress for -stall-timeout prints the result line with
// stalled=true and exits 3 from the watchdog.
func TestStallExitsWithResultLine(t *testing.T) {
	url, stop := startEmbeddedServer(t)
	defer stop()
	cfg := harnessCfg(url, "stall-idle")
	cfg.role, cfg.stallTimeout, cfg.duration = roleConsumer, 300*time.Millisecond, 1500*time.Millisecond
	b := newBench(cfg, newStats())
	exited := make(chan int, 1)
	b.exit = func(code int) { exited <- code }
	out := captureStdout(t, func() { b.runTimed(context.Background()) })
	select {
	case code := <-exited:
		if code != 3 {
			t.Fatalf("exit %d, want 3", code)
		}
	default:
		t.Fatalf("watchdog never fired on an idle run:\n%s", out)
	}
	i := strings.Index(out, "BENCH_JSON ")
	if i < 0 {
		t.Fatalf("no result line:\n%s", out)
	}
	j := lastBenchJSON(t, strings.SplitN(out[i:], "\n", 2)[0])
	if !j.Stalled || len(j.Fail) != 1 || !strings.HasPrefix(j.Fail[0], "stalled: ") {
		t.Fatalf("stall result %+v", j)
	}
}

// -prefill-pause holds the full backlog between the phases with the stall
// watchdog held, and no phase timing includes it: when the pause begins the
// publish phase has its end mark and the consume phase has no mark at all.
// The pause is the test's: it checks the run's state and returns, so the run
// never waits on the clock. That a held reading never counts toward the stall
// timeout is TestStallDetector.
func TestPrefillPauseHoldsWatchdog(t *testing.T) {
	url, stop := startEmbeddedServer(t)
	defer stop()
	cfg := harnessCfg(url, "prefill-pause")
	cfg.prefill, cfg.prefillPause, cfg.stallTimeout, cfg.duration = 500, time.Hour, time.Second, 10*time.Second
	b := newBench(cfg, newStats())
	var stalls atomic.Int32
	b.exit = func(int) { stalls.Add(1) }
	var (
		pauses                   int
		pause                    time.Duration
		held                     bool
		confirmed, consumed      int64
		publishEnd, consumeStart int64
	)
	b.holdBacklog = func(_ context.Context, d time.Duration) {
		pauses++
		pause, held = d, b.paused.Load()
		confirmed, consumed = b.st.confirmed.Load(), b.st.consumed.Load()
		publishEnd, consumeStart = b.st.confMarks.when(1), b.st.consMarks.when(0)
	}
	var code int
	out := captureStdout(t, func() { b.runBacklog(context.Background()); code = b.finish(nil) })
	if pauses != 1 || pause != cfg.prefillPause {
		t.Fatalf("paused %d time(s) for %s, want once for %s", pauses, pause, cfg.prefillPause)
	}
	if !held {
		t.Fatal("the stall watchdog was not held during the pause")
	}
	if confirmed != cfg.prefill || consumed != 0 || publishEnd == 0 || consumeStart != 0 {
		t.Fatalf("at the pause: confirmed %d consumed %d, publish end mark %d, consume start mark %d", confirmed, consumed, publishEnd, consumeStart)
	}
	if b.paused.Load() {
		t.Fatal("the watchdog is still held after the pause")
	}
	if stalls.Load() != 0 || code != 0 {
		t.Fatalf("watchdog fired %d time(s), exit %d:\n%s", stalls.Load(), code, out)
	}
	bl := lastBenchJSON(t, out).Backlog
	if bl == nil || bl.PublishTotalNs <= 0 || bl.ConsumeTotalNs <= 0 {
		t.Fatalf("phase timings %+v", bl)
	}
}

func TestValidateBenchV2Flags(t *testing.T) {
	ok := benchConfig{producers: 1, consumers: 1, prefetch: 100, multiAck: 1, queues: 1, confirm: true, durable: true}
	cases := []struct {
		name string
		mod  func(*benchConfig)
		bad  bool
	}{
		{"max-lag", func(c *benchConfig) { c.maxLag = 10 }, false},
		{"max-lag without confirm", func(c *benchConfig) { c.maxLag = 10; c.confirm = false }, true},
		{"max-lag with role", func(c *benchConfig) { c.maxLag = 10; c.role = roleProducer }, true},
		{"max-lag with prefill", func(c *benchConfig) { c.maxLag = 10; c.prefill = 5 }, true},
		{"negative max-lag", func(c *benchConfig) { c.maxLag = -1 }, true},
		{"warmup", func(c *benchConfig) { c.warmup = time.Second }, false},
		{"warmup with prefill", func(c *benchConfig) { c.warmup = time.Second; c.prefill = 5 }, true},
		{"negative stall-timeout", func(c *benchConfig) { c.stallTimeout = -1 }, true},
		{"prefill-pause without prefill", func(c *benchConfig) { c.prefillPause = time.Second }, true},
		{"prefill-pause", func(c *benchConfig) { c.prefillPause = time.Second; c.prefill = 5 }, false},
	}
	for _, tc := range cases {
		c := ok
		tc.mod(&c)
		if err := c.validate(); (err != nil) != tc.bad {
			t.Errorf("%s: validate() = %v, want error=%v", tc.name, err, tc.bad)
		}
	}
}
