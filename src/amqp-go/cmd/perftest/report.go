package main

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"
)

// stdoutMu serialises stdout lines, so the BENCH_JSON line never interleaves
// with a progress line, and the stall exit can hold it until the process ends.
var stdoutMu sync.Mutex

func outf(format string, a ...any) {
	stdoutMu.Lock()
	fmt.Printf(format, a...)
	stdoutMu.Unlock()
}

const (
	modeTimed   = "timed"
	modeBacklog = "backlog"
)

// counts is one reading of the three throughput counters. consumed is the
// DLQ delivery count in a -dlx run.
type counts struct{ published, confirmed, consumed int64 }

func (a counts) sub(b counts) counts {
	return counts{a.published - b.published, a.confirmed - b.confirmed, a.consumed - b.consumed}
}

// snap is a reading taken at a window edge.
type snap struct {
	t   time.Time
	c   counts
	lag int64
}

// series is the per-second progress from the start barrier on.
type series struct {
	mu                    sync.Mutex
	sent, confirmed, recv []int64
}

func (s *series) add(d counts) {
	s.mu.Lock()
	s.sent = append(s.sent, d.published)
	s.confirmed = append(s.confirmed, d.confirmed)
	s.recv = append(s.recv, d.consumed)
	s.mu.Unlock()
}

func (s *series) snapshot() jsonSeries {
	s.mu.Lock()
	defer s.mu.Unlock()
	return jsonSeries{
		Sent:      append([]int64{}, s.sent...),
		Confirmed: append([]int64{}, s.confirmed...),
		Recv:      append([]int64{}, s.recv...),
	}
}

// lagExceeded is the -max-lag predicate: publishers pause while it holds.
func lagExceeded(lag, bound int64) bool { return bound > 0 && lag > bound }

// waitLag holds a publisher while the end-to-end lag exceeds -max-lag; false
// means ctx ended first.
func (st *stats) waitLag(ctx context.Context) bool {
	for lagExceeded(st.lag(), st.lagBound) {
		if ctx.Err() != nil {
			return false
		}
		time.Sleep(500 * time.Microsecond)
	}
	return ctx.Err() == nil
}

// countMarks records the instant a monotonic counter reaches each of its
// thresholds. hit is called with every value the counter's Add returns, so
// each threshold is seen exactly once, by the goroutine that reached it.
type countMarks struct {
	at []int64
	t  []atomic.Int64 // Unix ns, 0 until reached
}

func newCountMarks(at ...int64) *countMarks {
	return &countMarks{at: at, t: make([]atomic.Int64, len(at))}
}

func (m *countMarks) hit(n int64) {
	if m == nil {
		return
	}
	for i, a := range m.at {
		if n == a {
			m.t[i].CompareAndSwap(0, time.Now().UnixNano())
		}
	}
}

func (m *countMarks) when(i int) int64 { return m.t[i].Load() }

// threshold is pct percent of n, rounded up and at least 1, so it is a count
// the counter actually reaches.
func threshold(n, pct int64) int64 { return max(1, (n*pct+99)/100) }

// span is to - from in nanoseconds, 0 when either instant is missing.
func span(from, to int64) int64 {
	if from == 0 || to == 0 || to < from {
		return 0
	}
	return to - from
}

// stallDetector reports a stall when progress has not moved for timeout. A
// held reading (the -prefill-pause) counts as progress, so the timeout
// restarts when the hold ends.
type stallDetector struct {
	timeout time.Duration
	last    int64
	since   time.Time
}

func (d *stallDetector) observe(progress int64, held bool, now time.Time) bool {
	if held || progress != d.last {
		d.last, d.since = progress, now
		return false
	}
	return now.Sub(d.since) >= d.timeout
}

// watchStall polls progress until ctx ends and calls onStall once if it stops
// moving for timeout while not held.
func watchStall(ctx context.Context, progress func() int64, held func() bool, timeout time.Duration, onStall func()) {
	d := stallDetector{timeout: timeout, last: progress(), since: time.Now()}
	t := time.NewTicker(min(max(timeout/10, time.Millisecond), 100*time.Millisecond))
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case now := <-t.C:
			if d.observe(progress(), held(), now) {
				onStall()
				return
			}
		}
	}
}

// clientCPUSeconds is this process's user plus system CPU time.
func clientCPUSeconds() float64 {
	var ru syscall.Rusage
	if err := syscall.Getrusage(syscall.RUSAGE_SELF, &ru); err != nil {
		return 0
	}
	return float64(ru.Utime.Nano()+ru.Stime.Nano()) / 1e9
}

// deleteQueues deletes names over a fresh connection.
func deleteQueues(url string, names []string) error {
	conn, err := amqp.Dial(url)
	if err != nil {
		return err
	}
	defer conn.Close()
	ch, err := conn.Channel()
	if err != nil {
		return err
	}
	for _, q := range names {
		if _, err := ch.QueueDelete(q, false, false, false); err != nil {
			return fmt.Errorf("queue.delete %s: %w", q, err)
		}
	}
	return nil
}

// bench is one perftest run: its config, counters, per-second series, lag
// tracking, and the result its phases fill in. Everything the BENCH_JSON line
// carries comes from here, so the stall watchdog can print it mid-run.
type bench struct {
	cfg    benchConfig
	pl     plan
	st     *stats
	ser    series
	lagMax atomic.Int64
	exit   func(int)
	// paused holds the stall watchdog during the -prefill-pause.
	paused atomic.Bool
	// holdBacklog waits out the -prefill-pause, or until ctx ends.
	holdBacklog func(ctx context.Context, pause time.Duration)

	watchCtx    context.Context
	watchCancel context.CancelFunc

	mu  sync.Mutex
	res benchResult
}

func newBench(cfg benchConfig, st *stats) *bench {
	b := &bench{cfg: cfg, pl: cfg.plan(), st: st, exit: os.Exit, holdBacklog: waitPause}
	st.dlx = cfg.dlx
	st.copies = b.pl.copies()
	st.lagBound = cfg.maxLag
	b.watchCtx, b.watchCancel = context.WithCancel(context.Background())
	return b
}

// waitPause waits pause, or until ctx ends.
func waitPause(ctx context.Context, pause time.Duration) {
	timer := time.NewTimer(pause)
	defer timer.Stop()
	select {
	case <-timer.C:
	case <-ctx.Done():
	}
}

func (b *bench) update(f func(*benchResult)) {
	b.mu.Lock()
	f(&b.res)
	b.mu.Unlock()
}

func (b *bench) addFail(reason string) {
	b.update(func(r *benchResult) { r.extraFail = append(r.extraFail, reason) })
}

func (b *bench) observeLag() int64 {
	v := b.st.lag()
	for {
		old := b.lagMax.Load()
		if v <= old || b.lagMax.CompareAndSwap(old, v) {
			return v
		}
	}
}

func (b *bench) snap() snap {
	return snap{t: time.Now(), c: b.st.counts(), lag: b.observeLag()}
}

// begin starts the per-second series, the lag sampler and the stall watchdog
// at the start barrier. The first two stop with ctx; the watchdog runs until
// finish.
func (b *bench) begin(ctx context.Context) {
	go b.printPerSecond(ctx)
	go func() {
		t := time.NewTicker(10 * time.Millisecond)
		defer t.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-t.C:
				b.observeLag()
			}
		}
	}()
	if b.cfg.stallTimeout > 0 {
		go watchStall(b.watchCtx, b.st.progress, b.paused.Load, b.cfg.stallTimeout, b.stall)
	}
}

func (b *bench) printPerSecond(ctx context.Context) {
	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()
	var (
		last    counts
		lastRej int64
		sec     int
	)
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			sec++
			c := b.st.counts()
			d := c.sub(last)
			last = c
			b.ser.add(d)
			switch h := b.st.latSched; {
			case b.st.dlx:
				rj := b.st.rejected.Load()
				outf("[%ds]  sent: %d/s  recv: %d/s  confirmed: %d/s  rejected: %d/s\n",
					sec, d.published, d.consumed, d.confirmed, rj-lastRej)
				lastRej = rj
			case h.totalCount() > 0:
				outf("[%ds]  sent: %d/s  recv: %d/s  lat p50=%s p95=%s p99=%s\n",
					sec, d.published, d.consumed,
					formatDuration(h.percentile(50)), formatDuration(h.percentile(95)), formatDuration(h.percentile(99)))
			default:
				outf("[%ds]  sent: %d/s  recv: %d/s\n", sec, d.published, d.consumed)
			}
		}
	}
}

// stall is the watchdog's exit: print the result line with stalled=true and
// exit 3 at once, without waiting on a publish or channel.close the broker
// may never answer. stdoutMu stays held so nothing prints after the line.
func (b *bench) stall() {
	stdoutMu.Lock()
	if b.watchCtx.Err() != nil {
		stdoutMu.Unlock()
		return
	}
	j := b.json()
	j.Stalled = true
	reason := fmt.Sprintf("stalled: no progress for %s", b.cfg.stallTimeout)
	j.Fail = append(j.Fail, reason)
	fmt.Printf("\nFAIL: %s\n", reason)
	printJSONLine(j)
	b.exit(3)
	stdoutMu.Unlock() // reached only when exit is a test stub
}

// cleanup deletes every queue the run declared when -delete-queues is set.
func (b *bench) cleanup() {
	if !b.cfg.deleteQueues {
		return
	}
	if err := deleteQueues(b.cfg.url, append(append([]string{}, b.pl.queues...), b.pl.dlqs...)); err != nil {
		b.addFail(fmt.Sprintf("delete-queues: %v", err))
	}
}

// finish runs the exit-time cleanup, prints the FAIL lines and the result
// line, and returns the exit code. stopRSS, when set, stops the RSS sampler
// and returns a failure reason or "".
func (b *bench) finish(stopRSS func() string) int {
	b.cleanup()
	if stopRSS != nil {
		if reason := stopRSS(); reason != "" {
			b.addFail(reason)
		}
	}
	b.watchCancel()
	j := b.json()
	stdoutMu.Lock()
	defer stdoutMu.Unlock()
	if len(j.Fail) > 0 {
		fmt.Println()
	}
	for _, f := range j.Fail {
		fmt.Printf("FAIL: %s\n", f)
	}
	printJSONLine(j)
	if len(j.Fail) > 0 {
		return 1
	}
	return 0
}

// failures lists every reason the run exits non-zero, from r and the counters.
func (b *bench) failures(r benchResult) []string {
	st := b.st
	out := []string{}
	if n := st.unconfirmed.Load(); n > 0 {
		out = append(out, fmt.Sprintf("unconfirmed: %d publish(es) never confirmed", n))
	}
	if n := st.nacked.Load(); n > 0 {
		out = append(out, fmt.Sprintf("nacked: %d publish(es) nacked", n))
	}
	switch {
	case r.reconciled && r.recon.missing > 0:
		out = append(out, fmt.Sprintf("missing: %d confirmed message(s) never reached a DLQ", r.recon.missing))
	case r.lost > 0:
		out = append(out, fmt.Sprintf("lost: %d of %d accepted message(s) not delivered by the drain deadline", r.lost, r.target))
	}
	if n := st.setupFailures.Load(); n > 0 {
		out = append(out, fmt.Sprintf("setup: %d producer/consumer setup failure(s) (connect, channel or declare)", n))
	}
	return append(out, r.extraFail...)
}

// benchJSON is the BENCH_JSON result line, schema 2 of the bench-v2 client
// contract.
type benchJSON struct {
	Schema      int          `json:"schema"`
	Tool        string       `json:"tool"`
	Mode        string       `json:"mode"`
	WarmupNs    int64        `json:"warmup_ns"`
	WindowNs    int64        `json:"window_ns"`
	MeasuredNs  int64        `json:"measured_ns"`
	Window      jsonWindow   `json:"window"`
	Total       jsonTotal    `json:"total"`
	Series      jsonSeries   `json:"series"`
	Lag         jsonLag      `json:"lag"`
	LatSched    [][2]int64   `json:"lat_sched_us"`
	LatActual   [][2]int64   `json:"lat_actual_us"`
	Drained     bool         `json:"drained"`
	DrainNs     int64        `json:"drain_ns"`
	ClientCPUs  float64      `json:"client_cpu_s"`
	Stalled     bool         `json:"stalled"`
	Fail        []string     `json:"fail"`
	Backlog     *jsonBacklog `json:"backlog,omitempty"`
	Subscribers int          `json:"subscribers"`
}

type jsonWindow struct {
	Published int64 `json:"published"`
	Confirmed int64 `json:"confirmed"`
	Consumed  int64 `json:"consumed"`
}

type jsonTotal struct {
	Published   int64 `json:"published"`
	Confirmed   int64 `json:"confirmed"`
	Consumed    int64 `json:"consumed"`
	Unconfirmed int64 `json:"unconfirmed"`
	Nacked      int64 `json:"nacked"`
	Lost        int64 `json:"lost"`
	Duplicates  int64 `json:"duplicates"`
	Missing     int64 `json:"missing"`
	Reordered   int64 `json:"reordered"`
}

type jsonSeries struct {
	Sent      []int64 `json:"sent"`
	Confirmed []int64 `json:"confirmed"`
	Recv      []int64 `json:"recv"`
}

type jsonLag struct {
	Bound         int64 `json:"bound"`
	Max           int64 `json:"max"`
	AtWindowStart int64 `json:"at_window_start"`
	AtWindowEnd   int64 `json:"at_window_end"`
}

type jsonBacklog struct {
	N              int64 `json:"n"`
	PublishNs      int64 `json:"publish_ns"`
	ConsumeNs      int64 `json:"consume_ns"`
	PublishTotalNs int64 `json:"publish_total_ns"`
	ConsumeTotalNs int64 `json:"consume_total_ns"`
}

// json builds the result line from the run so far.
func (b *bench) json() benchJSON {
	b.mu.Lock()
	r := b.res
	r.extraFail = append([]string(nil), b.res.extraFail...)
	b.mu.Unlock()
	st, cfg := b.st, b.cfg
	j := benchJSON{
		Schema:   2,
		Tool:     "perftest",
		Mode:     modeTimed,
		WarmupNs: cfg.warmup.Nanoseconds(),
		WindowNs: cfg.duration.Nanoseconds(),
		Total: jsonTotal{
			Published:   st.published.Load(),
			Confirmed:   st.confirmed.Load(),
			Consumed:    st.received(),
			Unconfirmed: st.unconfirmed.Load(),
			Nacked:      st.nacked.Load(),
			Lost:        r.lost,
			Duplicates:  r.recon.duplicates,
			Missing:     r.lost,
		},
		Series:      b.ser.snapshot(),
		Lag:         jsonLag{Bound: st.lagBound, Max: b.lagMax.Load(), AtWindowStart: r.start.lag, AtWindowEnd: r.end.lag},
		LatSched:    st.latSched.bars(),
		LatActual:   st.latActual.bars(),
		Drained:     r.drained,
		DrainNs:     r.drainElapsed.Nanoseconds(),
		ClientCPUs:  clientCPUSeconds(),
		Fail:        b.failures(r),
		Subscribers: cfg.consumers,
	}
	if !r.start.t.IsZero() && !r.end.t.IsZero() {
		j.MeasuredNs = r.end.t.Sub(r.start.t).Nanoseconds()
		w := r.end.c.sub(r.start.c)
		j.Window = jsonWindow{Published: w.published, Confirmed: w.confirmed, Consumed: w.consumed}
	}
	if cfg.prefill > 0 {
		j.Mode = modeBacklog
		j.WarmupNs = 0
		cm, km := st.confMarks, st.consMarks
		j.Backlog = &jsonBacklog{
			N:              cfg.prefill,
			PublishNs:      span(cm.when(0), cm.when(1)),
			PublishTotalNs: span(r.pubStart.UnixNano(), cm.when(1)),
			ConsumeNs:      span(km.when(0), km.when(1)),
			ConsumeTotalNs: span(r.start.t.UnixNano(), km.when(2)),
		}
	}
	return j
}

func printJSONLine(j benchJSON) {
	line, err := json.Marshal(j)
	if err != nil {
		line = []byte(fmt.Sprintf(`{"schema":2,"tool":"perftest","stalled":%t,"fail":[%q]}`, j.Stalled, err.Error()))
	}
	fmt.Printf("BENCH_JSON %s\n", line)
}
