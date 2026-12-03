package main

import (
	"context"
	"crypto/rand"
	"encoding/binary"
	"encoding/hex"
	"flag"
	"fmt"
	"log"
	"math"
	"os"
	"os/signal"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	hdrhistogram "github.com/HdrHistogram/hdrhistogram-go"
	amqp "github.com/rabbitmq/amqp091-go"
)

// Consumer tags for this perftest process.
//
// amqp091-go derives its default consumer tag from os.Args[0] plus a
// package-local counter, so two instances of the same binary mint identical
// tags. Benchmarks that leave the tag empty therefore depend on the binary's
// path, an ambient property that can produce phantom results.
//
// perftestRunID is drawn once from crypto/rand rather than from the pid: pids
// are reused, are not unique across containers or hosts, and are exactly the
// kind of ambient process identity the tag must not depend on. A
// 64-bit random run ID plus a per-process counter makes each tag unique with
// no reference to anything outside this process.
var (
	perftestRunID     = newPerftestRunID()
	perftestConsumers atomic.Uint64
)

func newPerftestRunID() string {
	var b [8]byte
	if _, err := rand.Read(b[:]); err != nil {
		// crypto/rand failing is not a reason to fall back to a colliding tag;
		// the wall clock is still independent of the binary path.
		return fmt.Sprintf("t%d", time.Now().UnixNano())
	}
	return hex.EncodeToString(b[:])
}

func nextConsumerTag() string {
	return fmt.Sprintf("perftest-%s-%d", perftestRunID, perftestConsumers.Add(1))
}

// A body starts with its send stamps, big-endian Unix nanoseconds: bytes
// [0:8] the scheduled send time and, from 16 bytes, [8:16] the actual send
// time. With -rate the scheduled time is the pacer's due time, so a publisher
// that falls behind still charges the delay to the messages it held back
// (coordinated omission); without -rate both are the send time. The AMQP
// timestamp property is whole seconds, too coarse for latency, so like
// RabbitMQ PerfTest the times travel in the body and work against any broker.
const (
	latencyStampBytes = 8
	actualStampBytes  = 16
)

func stampBody(body []byte, sched, sent time.Time) {
	binary.BigEndian.PutUint64(body, uint64(sched.UnixNano()))
	if len(body) >= actualStampBytes {
		binary.BigEndian.PutUint64(body[latencyStampBytes:], uint64(sent.UnixNano()))
	}
}

// bodyStamps reads the scheduled and actual send times; actual falls back to
// scheduled in a body too short to carry it. false when the body carries none.
func bodyStamps(body []byte) (sched, actual int64, ok bool) {
	if len(body) < latencyStampBytes {
		return 0, 0, false
	}
	sched = int64(binary.BigEndian.Uint64(body))
	if sched == 0 {
		return 0, 0, false
	}
	actual = sched
	if len(body) >= actualStampBytes {
		if a := int64(binary.BigEndian.Uint64(body[latencyStampBytes:])); a != 0 {
			actual = a
		}
	}
	return sched, actual, true
}

// sendStamps is a message's (scheduled, actual) send time: due is the pacer's
// due time (zero without -rate), sent the moment the publish is written.
func sendStamps(due, sent time.Time) (time.Time, time.Time) {
	if due.IsZero() {
		return sent, sent
	}
	return due, sent
}

// latencyHistogram wraps HDR histogram with a mutex for concurrent access.
type latencyHistogram struct {
	mu   sync.Mutex
	hist *hdrhistogram.Histogram
}

const (
	latencyMinMicros = 1
	latencyMaxMicros = 30_000_000
)

func newLatencyHistogram() *latencyHistogram {
	// Range: 1µs to 30s, 3 significant figures
	return &latencyHistogram{
		hist: hdrhistogram.New(latencyMinMicros, latencyMaxMicros, 3),
	}
}

// record clamps to the trackable range so an outlier (or clock skew between
// separate producer and consumer hosts) still counts instead of being dropped.
func (h *latencyHistogram) record(d time.Duration) {
	us := min(max(d.Microseconds(), latencyMinMicros), latencyMaxMicros)
	h.mu.Lock()
	_ = h.hist.RecordValue(us)
	h.mu.Unlock()
}

func (h *latencyHistogram) percentile(p float64) time.Duration {
	h.mu.Lock()
	v := h.hist.ValueAtQuantile(p)
	h.mu.Unlock()
	return time.Duration(v) * time.Microsecond
}

func (h *latencyHistogram) max() time.Duration {
	h.mu.Lock()
	v := h.hist.Max()
	h.mu.Unlock()
	return time.Duration(v) * time.Microsecond
}

func (h *latencyHistogram) totalCount() int64 {
	h.mu.Lock()
	v := h.hist.TotalCount()
	h.mu.Unlock()
	return v
}

// bars is the histogram as [upper bound µs, count] for every non-empty bar.
func (h *latencyHistogram) bars() [][2]int64 {
	h.mu.Lock()
	d := h.hist.Distribution()
	h.mu.Unlock()
	out := [][2]int64{}
	for _, b := range d {
		if b.Count > 0 {
			out = append(out, [2]int64{b.To, b.Count})
		}
	}
	return out
}

// stats holds all counters shared across goroutines.
type stats struct {
	published atomic.Int64
	consumed  atomic.Int64
	confirmed atomic.Int64

	// Confirm-mode failure accounting: publishes never confirmed within the
	// post-run grace period, and negative confirms (basic.nack).
	unconfirmed atomic.Int64
	nacked      atomic.Int64

	// setupFailures counts producer/consumer connect, channel, declare and
	// related setup errors; run() exits 1 when it is nonzero, so a benchmark
	// that never connected can't pass for a clean zero-message run.
	setupFailures atomic.Int64

	// slots hands out publish permits when maxMessages > 0, so the aggregate
	// published count is exactly maxMessages even with several producers.
	slots atomic.Int64

	// -dlx: source deliveries rejected (requeue=false) and DLQ deliveries.
	rejected     atomic.Int64
	dlqDelivered atomic.Int64
	dlx          bool

	// copies is how many deliveries each confirmed message makes (fanout,
	// streams); lagBound is -max-lag (0 = off).
	copies   int64
	lagBound int64

	// latSched and latActual are publish-to-consume latency from the scheduled
	// and the actual send time, for messages scheduled in [latFrom, latTo)
	// (Unix ns): the measured window.
	latSched, latActual *latencyHistogram
	latFrom, latTo      atomic.Int64
	confirmLatency      *latencyHistogram

	// Backlog mode: confirmed reaching 10% and 100% of N, consumed reaching 5%,
	// 95% and 100% of the target. nil otherwise.
	confMarks, consMarks *countMarks
}

func newStats() *stats {
	st := &stats{
		copies:         1,
		latSched:       newLatencyHistogram(),
		latActual:      newLatencyHistogram(),
		confirmLatency: newLatencyHistogram(),
	}
	st.setLatencyWindow(math.MinInt64, math.MaxInt64)
	return st
}

func (st *stats) setLatencyWindow(from, to int64) {
	st.latFrom.Store(from)
	st.latTo.Store(to)
}

// inLatencyWindow: only messages scheduled inside the measured window count.
func (st *stats) inLatencyWindow(sched int64) bool {
	return sched >= st.latFrom.Load() && sched < st.latTo.Load()
}

// recordLatency records both latencies of a delivery whose scheduled send is
// in the window, whenever it arrives (the drain included).
func (st *stats) recordLatency(body []byte, now time.Time) {
	sched, actual, ok := bodyStamps(body)
	if !ok || !st.inLatencyWindow(sched) {
		return
	}
	n := now.UnixNano()
	st.latSched.record(time.Duration(n - sched))
	st.latActual.record(time.Duration(n - actual))
}

// received is the consumed count: DLQ deliveries in a -dlx run.
func (st *stats) received() int64 {
	if st.dlx {
		return st.dlqDelivered.Load()
	}
	return st.consumed.Load()
}

func (st *stats) counts() counts {
	return counts{st.published.Load(), st.confirmed.Load(), st.received()}
}

// lag is the end-to-end backlog: confirmed copies not yet consumed.
func (st *stats) lag() int64 { return st.confirmed.Load()*st.copies - st.received() }

// progress moves while anything moves: the stall watchdog's input.
func (st *stats) progress() int64 {
	return st.published.Load() + st.confirmed.Load() + st.consumed.Load() + st.rejected.Load() + st.dlqDelivered.Load()
}

// benchConfig is the fully-resolved configuration for one benchmark run. main()
// builds it from flags; tests build it directly so they can drive runBenchmark
// against an embedded server without going through main()/os.Exit.
type benchConfig struct {
	url, queue, exchange                              string
	producers, consumers, size, prefetch, outstanding int
	duration, confirmGrace, drainTimeout              time.Duration
	durable, confirm                                  bool

	// warmup precedes the measured window of length duration. maxLag pauses
	// publishers while confirmed - consumed exceeds it (0 = off). stallTimeout
	// exits 3 on no progress (0 = off). deleteQueues deletes the run's queues
	// at exit. prefillPause holds the full backlog between the two phases of
	// -prefill.
	warmup, stallTimeout, prefillPause time.Duration
	maxLag                             int64
	deleteQueues                       bool

	// consumerDelay throttles each consumer by sleeping after every ack. It is
	// a test-only pacing knob (0 in production, no CLI flag) used to force a
	// guaranteed backlog at the publish-window cutoff so the drain path is
	// exercised deterministically.
	consumerDelay time.Duration

	// maxMessages caps the aggregate number of messages the producers publish
	// (0 = unbounded, the production default; no CLI flag). It is a test-only
	// knob: capping the count makes `target` hardware-independent so a fast
	// machine cannot build a backlog larger than the bounded drain can clear
	// within drainTimeout, which would otherwise flake TestDrainRecoversBacklog.
	maxMessages int

	// autoAck consumes with autoAck=true and never acks. multiAck acks
	// multiple=true on every multiAck-th delivery (<=1 acks each message) and
	// acks the remainder when the consumer stops. rate is the per-producer
	// publish rate (0 = unlimited). prefill > 0 selects the consume-only mode:
	// publish exactly prefill confirmed messages, then consume them.
	autoAck  bool
	multiAck int
	rate     float64
	prefill  int64

	// queues spreads producers and consumers round-robin over that many queues.
	// dlx dead-letters every source delivery into a per-queue DLQ read by
	// dlqConsumers (0 = same as consumers). body is "default" or "random".
	// persistent overrides the delivery mode (nil = follow durable). fanout
	// binds all queues to one fanout exchange. role is all, producer or consumer.
	queues       int
	dlx          bool
	dlqConsumers int
	body         string
	persistent   *bool
	fanout       bool
	role         string
	queueType    string // "", classic, quorum or stream
	// streamOffset is the consumers' x-stream-offset on a stream: first, last,
	// next, a non-negative absolute offset or an interval such as 1h. Empty
	// sends none, which RabbitMQ treats as next.
	streamOffset string
	// rssPid is the broker process whose RSS is sampled each second (0: none).
	rssPid int
}

const (
	roleAll      = "all"
	roleProducer = "producer"
	roleConsumer = "consumer"
)

// benchResult is the outcome of a run. Rates come from the window snapshots
// (start, end); completeness fields (target/delivered/lost) are measured after
// the drain phase. It carries everything printSummary needs, so printSummary
// stays a pure formatter.
type benchResult struct {
	// start and end are the measured window's edges: the end of the warm-up
	// and the end of publishing (in backlog mode, the consume phase).
	start, end snap
	// pubStart is the backlog publish phase's start barrier.
	pubStart time.Time

	published int64 // socket writes (PublishWithContext returned nil)
	confirmed int64 // broker-acknowledged (confirm mode)

	// Completeness, computed after the drain:
	//   target    = broker-accepted count (confirmed in confirm mode, else published)
	//   delivered = messages actually consumed by end of the bounded drain
	//   lost      = max(0, target-delivered): a genuine, un-drainable strand
	target    int64
	delivered int64
	lost      int64

	unconfirmed int64 // confirm mode: publishes never confirmed within grace
	nacked      int64 // confirm mode: basic.nack count

	role         string
	dlx          bool
	rejected     int64 // -dlx: source deliveries rejected
	dlqDelivered int64 // -dlx: DLQ deliveries
	reconciled   bool  // -dlx with role all: recon is valid
	recon        reconcileResult

	drained      bool // every accepted message was consumed
	drainElapsed time.Duration

	extraFail []string // prefill, consume, delete-queues and RSS failures
}

func (r benchResult) measured() time.Duration { return r.end.t.Sub(r.start.t) }
func (r benchResult) window() counts          { return r.end.c.sub(r.start.c) }

// perSec is n over the measured window, 0 when the window is empty.
func (r benchResult) perSec(n int64) float64 {
	if secs := r.measured().Seconds(); secs > 0 {
		return float64(n) / secs
	}
	return 0
}

func main() {
	os.Exit(run(os.Args[1:]))
}

// validate rejects flag combinations that cannot produce a meaningful run.
func (c benchConfig) validate() error {
	if c.multiAck < 1 {
		return fmt.Errorf("-multiack must be >= 1, got %d", c.multiAck)
	}
	if c.prefetch > 0 && c.multiAck > c.prefetch {
		return fmt.Errorf("-multiack %d exceeds -prefetch %d: the broker would stop delivering before the multiple ack", c.multiAck, c.prefetch)
	}
	if c.rate < 0 {
		return fmt.Errorf("-rate must be >= 0, got %v", c.rate)
	}
	if c.prefill < 0 {
		return fmt.Errorf("-prefill must be >= 0, got %d", c.prefill)
	}
	if c.prefill > 0 && (c.producers < 1 || c.consumers < 1) {
		return fmt.Errorf("-prefill needs at least 1 producer and 1 consumer")
	}
	if c.queues < 1 {
		return fmt.Errorf("-queues must be >= 1, got %d", c.queues)
	}
	switch c.body {
	case "", "default", "random":
	default:
		return fmt.Errorf("-body must be default or random, got %q", c.body)
	}
	switch c.role {
	case "", roleAll, roleProducer, roleConsumer:
	default:
		return fmt.Errorf("-role must be all, producer or consumer, got %q", c.role)
	}
	if c.queues > 1 && c.runsProducers() && c.producers < c.queues {
		return fmt.Errorf("-producers %d is below -queues %d: some queues would never be published to", c.producers, c.queues)
	}
	if c.queues > 1 && c.runsConsumers() && c.consumers < c.queues {
		return fmt.Errorf("-consumers %d is below -queues %d: some queues would never be consumed", c.consumers, c.queues)
	}
	switch c.queueType {
	case "", "classic", "quorum", "stream":
	default:
		return fmt.Errorf("-queue-type must be classic, quorum, stream or empty, got %q", c.queueType)
	}
	if err := c.validateStream(); err != nil {
		return err
	}
	if c.rssPid < 0 {
		return fmt.Errorf("-rss-pid must be a process id, got %d", c.rssPid)
	}
	if c.dlqConsumers < 0 {
		return fmt.Errorf("-dlq-consumers must be >= 0, got %d", c.dlqConsumers)
	}
	if c.dlx {
		if !c.durable {
			return fmt.Errorf("-dlx needs -durable: at-least-once dead-lettering requires durable queues")
		}
		if c.runsProducers() && !c.confirm {
			return fmt.Errorf("-dlx needs -confirm: reconciliation is against confirmed messages")
		}
		if c.queues > 1 && c.runsConsumers() && c.nDLQConsumers() < c.queues {
			return fmt.Errorf("-dlq-consumers %d is below -queues %d: some DLQs would never be consumed", c.nDLQConsumers(), c.queues)
		}
		if c.autoAck || c.multiAck > 1 {
			return fmt.Errorf("-dlx rejects every delivery: -autoack and -multiack don't apply")
		}
	}
	if c.prefill > 0 && (c.dlx || c.roleName() != roleAll) {
		return fmt.Errorf("-prefill runs both sides in one process: not with -dlx or -role")
	}
	if c.warmup < 0 || c.stallTimeout < 0 || c.prefillPause < 0 || c.maxLag < 0 {
		return fmt.Errorf("-warmup, -stall-timeout, -prefill-pause and -max-lag must be >= 0")
	}
	if c.prefill > 0 && (c.warmup > 0 || c.maxLag > 0) {
		return fmt.Errorf("-prefill times both phases by count: not with -warmup or -max-lag")
	}
	if c.prefillPause > 0 && c.prefill == 0 {
		return fmt.Errorf("-prefill-pause needs -prefill")
	}
	if c.maxLag > 0 && (!c.confirm || c.dlx || c.roleName() != roleAll) {
		return fmt.Errorf("-max-lag bounds confirmed minus consumed: it needs -confirm and both sides in one process, not -dlx or -role")
	}
	return nil
}

// run is main without os.Exit so tests can check exit codes: 0 ok, 1 failed
// run, 2 bad flags.
func run(args []string) int {
	fs := flag.NewFlagSet("perftest", flag.ContinueOnError)
	var (
		url          = fs.String("url", "amqp://guest:guest@localhost:5672/", "AMQP server URL")
		producers    = fs.Int("producers", 1, "Number of producer goroutines")
		consumers    = fs.Int("consumers", 1, "Number of consumer goroutines")
		duration     = fs.Duration("duration", 30*time.Second, "Measured window, after -warmup; with -prefill, the cap on the consume phase")
		warmup       = fs.Duration("warmup", 0, "Warm-up before the measured window: producers run -warmup plus -duration, and window counts, rates and latency cover only the -duration after it")
		maxLag       = fs.Int64("max-lag", 0, "Pause publishers while confirmed minus consumed exceeds N messages (0 = off); needs -confirm")
		stallTimeout = fs.Duration("stall-timeout", 0, "Exit 3 with stalled=true in the BENCH_JSON line when published+confirmed+consumed makes no progress for this long after the start barrier (0 = off)")
		deleteQs     = fs.Bool("delete-queues", false, "At exit, delete every queue this run declared (DLQs included) over a fresh connection; a failed delete fails the run")
		prefillPause = fs.Duration("prefill-pause", 0, "With -prefill: hold the full backlog this long after the Prefilled line, before the consumers start (excluded from every phase timing)")
		drainTimeout = fs.Duration("drain-timeout", 30*time.Second, "Max time to drain the consumer backlog after the publish window before counting the remainder as lost")
		size         = fs.Int("size", 1024, "Message body size in bytes; a body starts with its 8-byte scheduled send time and, from 16 bytes, its 8-byte actual send time, so smaller sizes are sent as 8 bytes (as RabbitMQ PerfTest pads below its header)")
		confirm      = fs.Bool("confirm", false, "Enable publisher confirms and track confirmed msgs/s; the run FAILS if any publish is never confirmed")
		confirmGrace = fs.Duration("confirm-grace", 15*time.Second, "How long to wait after the run for outstanding confirms to drain (confirm mode)")
		outstanding  = fs.Int("outstanding", 1000, "Max unconfirmed publishes in flight per producer (confirm mode; mirrors RabbitMQ PerfTest --confirm). 0 = unbounded")
		prefetch     = fs.Int("prefetch", 100, "Consumer QoS prefetch count")
		queue        = fs.String("queue", "perf-test", "Queue name")
		durable      = fs.Bool("durable", true, "Declare durable queues and use persistent messages. -durable=false declares non-durable, non-exclusive queues, which RabbitMQ 4.3+ and StrangeQ refuse unless deprecated_features.permit.transient_nonexcl_queues is set")
		exchange     = fs.String("exchange", "", "Exchange name (default = default exchange)")
		autoAck      = fs.Bool("autoack", false, "Consume with auto-ack (no consumer acks)")
		multiAck     = fs.Int("multiack", 1, "Ack multiple=true on every N-th delivery (N <= prefetch); the remainder is acked at consumer stop")
		prefill      = fs.Int64("prefill", 0, "Consume-only: publish exactly N confirmed messages first, then consume them with no producers running")
		rate         = fs.Float64("rate", 0, "Per-producer publish rate in msgs/s (0 = unlimited)")
		queues       = fs.Int("queues", 1, "Number of queues (<queue>-1..N, or the plain name when 1); producers and consumers are spread round-robin")
		dlx          = fs.Bool("dlx", false, "Dead-letter run: each source queue dead-letters (default exchange) to <queue>-dlq-i; source consumers basic.reject(requeue=false), DLQ consumers ack; reconciles confirmed vs DLQ. Needs -durable and -confirm")
		dlqConsumers = fs.Int("dlq-consumers", 0, "Number of DLQ consumers with -dlx (0 = same as -consumers)")
		body         = fs.String("body", "default", "Message body: default (zero-filled) or random (high-entropy, unique per message)")
		persistent   = fs.Bool("persistent", false, "Publish persistent messages, independent of -durable (default follows -durable; -persistent=false on a durable queue sends transient)")
		fanout       = fs.Bool("fanout", false, "Bind all -queues to one fanout exchange (-exchange, default <queue>-fanout) and publish to it")
		queueType    = fs.String("queue-type", "", "x-queue-type on every declared queue (classic, quorum or stream); empty sends none. With -dlx, quorum also sets x-dead-letter-strategy=at-least-once and x-overflow=reject-publish. With stream, every consumer reads every message of its stream, so the drain target is one copy per consumer")
		streamOffset = fs.String("stream-offset", "", "x-stream-offset for stream consumers: first, last, next, an absolute offset, or an interval such as 1h (empty sends none: next). -prefill needs first")
		rssPid       = fs.Int("rss-pid", 0, "Broker process id whose RSS is sampled every second and reported in the summary (0 = none); a failed sample fails the run")
		role         = fs.String("role", roleAll, "all, producer or consumer: run only that side, so the two can be separate processes on the same queues")
	)
	if err := fs.Parse(args); err != nil {
		if err == flag.ErrHelp {
			return 0
		}
		return 2
	}

	cfg := benchConfig{
		url:          *url,
		queue:        *queue,
		exchange:     *exchange,
		producers:    *producers,
		consumers:    *consumers,
		size:         *size,
		prefetch:     *prefetch,
		outstanding:  *outstanding,
		duration:     *duration,
		warmup:       *warmup,
		maxLag:       *maxLag,
		stallTimeout: *stallTimeout,
		deleteQueues: *deleteQs,
		prefillPause: *prefillPause,
		confirmGrace: *confirmGrace,
		drainTimeout: *drainTimeout,
		durable:      *durable,
		confirm:      *confirm,
		// consumerDelay stays 0 and maxMessages stays 0: production runs never
		// throttle the consumer and never cap the publish count.
		autoAck:  *autoAck,
		multiAck: *multiAck,
		rate:     *rate,
		prefill:  *prefill,

		queues:       *queues,
		dlx:          *dlx,
		dlqConsumers: *dlqConsumers,
		body:         *body,
		fanout:       *fanout,
		role:         *role,
		queueType:    *queueType,
		streamOffset: *streamOffset,
		rssPid:       *rssPid,
	}
	fs.Visit(func(f *flag.Flag) {
		if f.Name == "persistent" {
			cfg.persistent = persistent
		}
	})
	if err := cfg.validate(); err != nil {
		fmt.Fprintln(os.Stderr, "perftest:", err)
		return 2
	}

	b := newBench(cfg, newStats())

	// runCtx spans the whole run. A signal cancels it so a manual Ctrl-C aborts
	// the publish window and any in-progress drain (drainToTarget bails on it),
	// rather than hanging for the full drain timeout against dead consumers.
	runCtx, runCancel := context.WithCancel(context.Background())
	defer runCancel()

	sigChan := make(chan os.Signal, 1)
	signal.Notify(sigChan, os.Interrupt, syscall.SIGTERM)
	defer signal.Stop(sigChan)
	go func() {
		select {
		case <-sigChan:
			runCancel()
		case <-runCtx.Done():
		}
	}()

	var stopRSS func() string
	if cfg.rssPid > 0 {
		stopRSS = newRSSSampler(cfg.rssPid).start(runCtx, time.Second)
	}
	// Confirm mode is a correctness gate, not just a benchmark: a publish that
	// is never confirmed (or is nacked) fails the run; finish lists every reason.
	if cfg.prefill > 0 {
		b.runBacklog(runCtx)
	} else {
		printSummary(b.runTimed(runCtx), cfg.confirm, b.st)
	}
	return b.finish(stopRSS)
}

// benchmarkStart is the start barrier: workers finish setup, then start together.
type benchmarkStart struct {
	ready sync.WaitGroup
	start chan struct{}
	once  sync.Once
}

func newBenchmarkStart(workers int) *benchmarkStart {
	b := &benchmarkStart{start: make(chan struct{})}
	b.ready.Add(workers)
	return b
}

// readyAndWait reports that one worker finished setup, then holds successful
// workers until every peer has either finished setup or failed.
func (b *benchmarkStart) readyAndWait(ctx context.Context) bool {
	if b == nil {
		return ctx.Err() == nil
	}
	b.ready.Done()
	select {
	case <-b.start:
		return ctx.Err() == nil
	case <-ctx.Done():
		return false
	}
}

func (b *benchmarkStart) release() {
	if b != nil {
		b.once.Do(func() { close(b.start) })
	}
}

// runTimed spawns producers and consumers, runs the warm-up and the measured
// window, drains the in-flight backlog, and returns the result. It prints only
// progress lines and never exits, so tests can drive it directly.
//
// Producers and consumers have separate lifecycles. Producers stop at
// warmup + duration. Consumers keep running through a
// bounded drain phase so the backlog that was in flight at the cutoff (broker
// queue + amqp091-go client prefetch buffers) is consumed and counted, instead
// of being frozen and miscounted as loss.
func (b *bench) runTimed(runCtx context.Context) benchResult {
	cfg, st, pl := b.cfg, b.st, b.pl
	// The producer timer starts only after connection/channel/topology setup.
	// Charging setup against short windows made benchmark results depend on
	// embedded-broker Raft startup rather than publish throughput.
	pubCtx, pubCancel := context.WithCancel(runCtx)
	defer pubCancel()
	// consumeCtx keeps consumers alive; it is cancelled only after the drain.
	consumeCtx, consumeCancel := context.WithCancel(runCtx)
	defer consumeCancel()

	var recon *reconciler
	if cfg.dlx && cfg.runsProducers() && cfg.runsConsumers() {
		recon = newReconciler(cfg.producers)
	}

	workerCount := 0
	if cfg.runsProducers() {
		workerCount += cfg.producers
	}
	if cfg.runsConsumers() {
		workerCount += cfg.consumers
		if cfg.dlx {
			workerCount += cfg.nDLQConsumers()
		}
	}
	start := newBenchmarkStart(workerCount)
	defer start.release()

	var producerWg, consumerWg sync.WaitGroup

	if cfg.runsProducers() {
		for i := 0; i < cfg.producers; i++ {
			producerWg.Add(1)
			go func() {
				defer producerWg.Done()
				runProducer(pubCtx, &cfg, &pl, i, recon, st, start)
			}()
		}
	}

	if cfg.runsConsumers() {
		kind := consSource
		if cfg.dlx {
			kind = consReject
		}
		for i := 0; i < cfg.consumers; i++ {
			consumerWg.Add(1)
			go func() {
				defer consumerWg.Done()
				runConsumer(consumeCtx, &cfg, &pl, i, kind, recon, st, start)
			}()
		}
		if cfg.dlx {
			for i := 0; i < cfg.nDLQConsumers(); i++ {
				consumerWg.Add(1)
				go func() {
					defer consumerWg.Done()
					runConsumer(consumeCtx, &cfg, &pl, i, consDLQ, recon, st, start)
				}()
			}
		}
	}

	// Every worker has now either completed setup or reported failure. Fix the
	// window and start the timer before releasing successful workers together.
	start.ready.Wait()
	winStart := time.Now().Add(cfg.warmup)
	st.setLatencyWindow(winStart.UnixNano(), winStart.Add(cfg.duration).UnixNano())
	windowTimer := time.AfterFunc(cfg.warmup+cfg.duration, pubCancel)
	// The per-second series runs across warm-up, window and drain, stopping
	// when consumeCtx is canceled below.
	b.begin(consumeCtx)
	// With no warm-up the window opens at the release: snap before it, as the
	// backlog consume phase does, or the first messages land before the window.
	var s0 snap
	if cfg.warmup == 0 {
		s0 = b.snap()
		b.update(func(r *benchResult) { r.start = s0 })
	}
	start.release()

	// producersDone closes when every producer has returned, confirms drained;
	// a consumer-only process just runs for the window.
	producersDone := pubCtx.Done()
	if cfg.runsProducers() {
		done := make(chan struct{})
		go func() { producerWg.Wait(); close(done) }()
		producersDone = done
	}

	// 1. The window opens at the end of the warm-up (sooner if publishing
	//    already ended) and closes when publishing ends.
	if cfg.warmup > 0 {
		warm := time.NewTimer(time.Until(winStart))
		select {
		case <-warm.C:
		case <-pubCtx.Done():
		case <-producersDone:
		}
		warm.Stop()
		s0 = b.snap()
		b.update(func(r *benchResult) { r.start = s0 })
	}
	select {
	case <-pubCtx.Done():
	case <-producersDone:
	}
	s1 := b.snap()
	b.update(func(r *benchResult) { r.end = s1 })
	windowTimer.Stop()
	pubCancel()
	// In confirm mode drainConfirms runs inside runProducer, so once the
	// producers return confirmed/unconfirmed/nacked are final.
	<-producersDone

	// 2. Completeness target = what the broker accepted. In confirm mode that is
	//    the confirmed count (broker-acknowledged), not published: published
	//    counts socket writes, which can include not-yet-confirmed or nacked
	//    publishes in flight, so subtracting from it would report those as loss
	//    even after a perfect drain. With -fanout each accepted message is
	//    delivered once per queue.
	published := st.published.Load()
	confirmed := st.confirmed.Load()
	target := published
	if cfg.confirm {
		target = confirmed
	}
	target *= pl.copies()

	// 3. Drain the in-flight backlog, bounded by drainTimeout. Without local
	//    consumers there is nothing to wait for.
	drainStart := time.Now()
	var delivered int64
	switch {
	case !cfg.runsConsumers():
	case recon != nil:
		drainDLQ(runCtx, recon, cfg.drainTimeout)
		delivered = recon.result().reached
	case cfg.dlx:
		delivered = st.dlqDelivered.Load()
	default:
		delivered = drainToTarget(runCtx, target, cfg.drainTimeout, st)
	}
	drainElapsed := time.Since(drainStart)

	// 4. Drain is done (or timed out); stop the consumers.
	consumeCancel()
	consumerWg.Wait()

	lost := target - delivered
	if lost < 0 {
		lost = 0
	}
	if !cfg.runsConsumers() {
		lost = 0
	}
	var rr reconcileResult
	if recon != nil {
		rr = recon.result()
		lost = rr.missing
		target = rr.confirmed
	}

	res := benchResult{
		start:        s0,
		end:          s1,
		published:    published,
		confirmed:    confirmed,
		target:       target,
		delivered:    delivered,
		lost:         lost,
		unconfirmed:  st.unconfirmed.Load(),
		nacked:       st.nacked.Load(),
		role:         cfg.roleName(),
		dlx:          cfg.dlx,
		rejected:     st.rejected.Load(),
		dlqDelivered: st.dlqDelivered.Load(),
		reconciled:   recon != nil,
		recon:        rr,
		drained:      cfg.runsConsumers() && lost == 0,
		drainElapsed: drainElapsed,
	}
	b.update(func(r *benchResult) {
		res.extraFail = r.extraFail
		*r = res
	})
	return res
}

// drainDLQ waits until every confirmed message has been seen in a DLQ, the
// timeout passes, or runCtx is cancelled. Producers are done, so the confirmed
// set is final.
func drainDLQ(runCtx context.Context, r *reconciler, timeout time.Duration) {
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) && runCtx.Err() == nil {
		if r.result().missing == 0 {
			return
		}
		time.Sleep(50 * time.Millisecond)
	}
}

// drainToTarget polls until the consumer has consumed `target` messages, the
// `timeout` deadline passes, or runCtx is cancelled (manual abort). Whatever is
// still un-consumed once it returns is genuine loss, so a real strand is never
// masked and the drain never blocks indefinitely.
func drainToTarget(runCtx context.Context, target int64, timeout time.Duration, st *stats) int64 {
	deadline := time.Now().Add(timeout)
	for st.consumed.Load() < target && time.Now().Before(deadline) {
		if runCtx.Err() != nil {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	return st.consumed.Load()
}

// printSummary is a pure formatter fed from benchResult (counts) plus st (the
// latency histograms). Rates are window counts over the measured window;
// completeness (delivered/lost) is reported after the bounded drain.
func printSummary(r benchResult, withConfirm bool, st *stats) {
	lostPct := 0.0
	if r.target > 0 {
		lostPct = float64(r.lost) / float64(r.target) * 100
	}
	w := r.window()

	outf("\n=== SUMMARY (%.0fs) ===\n", r.measured().Seconds())
	producerSide := r.role != roleConsumer
	consumerSide := r.role != roleProducer
	switch {
	case r.dlx:
		if producerSide {
			outf("Published : %d total  |  %.0f avg/s\n", r.published, r.perSec(w.published))
		}
		if consumerSide {
			outf("Rejected  : %d source deliveries\n", r.rejected)
			outf("DLQ recv  : %d in window  |  %.0f avg/s\n", w.consumed, r.perSec(w.consumed))
			outf("DLQ total : %d deliveries (after drain)\n", r.dlqDelivered)
		}
		if r.reconciled {
			outf("Reconcile : confirmed %d, reached DLQ %d, missing %d, duplicates %d, unconfirmed-but-delivered %d, foreign %d\n",
				r.recon.confirmed, r.recon.reached, r.recon.missing, r.recon.duplicates, r.recon.unexpected, r.recon.foreign)
		}
		outf("Lost      : %d (%.2f%%)\n", r.lost, lostPct)
	default:
		if producerSide {
			outf("Published : %d total  |  %.0f avg/s\n", r.published, r.perSec(w.published))
		}
		if consumerSide {
			outf("Consumed  : %d in window  |  %.0f avg/s\n", w.consumed, r.perSec(w.consumed))
			outf("Delivered : %d total  (after drain)\n", r.delivered)
		}
		if producerSide && consumerSide {
			outf("Lost      : %d (%.2f%%)\n", r.lost, lostPct)
		}
	}
	if withConfirm && producerSide {
		outf("Confirmed : %d total  |  %.0f avg/s  (unconfirmed: %d, nacked: %d)\n",
			r.confirmed, r.perSec(w.confirmed), r.unconfirmed, r.nacked)
	}
	if consumerSide {
		printLatency("Consumer latency ", st.latSched)
	}
	if withConfirm {
		printLatency("Confirm latency  ", st.confirmLatency)
	}
}

func printLatency(label string, h *latencyHistogram) {
	if h.totalCount() == 0 {
		return
	}
	outf("%s p50=%s  p75=%s  p95=%s  p99=%s  p99.9=%s  max=%s\n", label,
		formatDuration(h.percentile(50)),
		formatDuration(h.percentile(75)),
		formatDuration(h.percentile(95)),
		formatDuration(h.percentile(99)),
		formatDuration(h.percentile(99.9)),
		formatDuration(h.max()),
	)
}

func formatDuration(d time.Duration) string {
	if d >= time.Second {
		return fmt.Sprintf("%.2fs", d.Seconds())
	}
	if d >= time.Millisecond {
		return fmt.Sprintf("%.2fms", float64(d)/float64(time.Millisecond))
	}
	return fmt.Sprintf("%.0fµs", float64(d)/float64(time.Microsecond))
}

// runProducer is producer idx: it publishes to queue idx % N (or to the fanout
// exchange). recon, when non-nil, records every confirmed message id.
func runProducer(ctx context.Context, cfg *benchConfig, pl *plan, idx int, recon *reconciler, st *stats, start *benchmarkStart) {
	setupReported := start == nil
	defer func() {
		if !setupReported {
			start.ready.Done()
		}
	}()
	awaitStart := func() bool {
		setupReported = true
		return start.readyAndWait(ctx)
	}

	url, exchange, size := cfg.url, pl.exchange, cfg.size
	useConfirm, confirmGrace, outstanding := cfg.confirm, cfg.confirmGrace, cfg.outstanding
	maxMessages, rate := cfg.maxMessages, cfg.rate
	qi := idx % len(pl.queues)
	routingKey := pl.routingKey(qi)
	deliveryMode := amqp.Transient
	if cfg.isPersistent() {
		deliveryMode = amqp.Persistent
	}
	bodies := newBodySource(cfg.body == "random", size)
	publishing := func(seqNo uint64, sched, sent time.Time) amqp.Publishing {
		p := amqp.Publishing{
			DeliveryMode: deliveryMode,
			ContentType:  "application/octet-stream",
			Body:         bodies.stamped(sched, sent),
		}
		if recon != nil {
			p.MessageId = messageID(idx, seqNo)
		}
		return p
	}

	conn, err := amqp.Dial(url)
	if err != nil {
		st.setupFailures.Add(1)
		log.Printf("producer: connect failed: %v", err)
		return
	}
	defer conn.Close()

	ch, err := conn.Channel()
	if err != nil {
		st.setupFailures.Add(1)
		log.Printf("producer: open channel failed: %v", err)
		return
	}
	defer ch.Close()

	declare := []int{qi}
	if pl.fanout {
		declare = declare[:0]
		for i := range pl.queues {
			declare = append(declare, i)
		}
	}
	for _, q := range declare {
		if err = pl.declare(ch, q); err != nil {
			st.setupFailures.Add(1)
			log.Printf("producer: queue declare failed: %v", err)
			return
		}
	}

	if useConfirm {
		runConfirmedProducer(
			ctx, ch, exchange, routingKey, idx, recon, st, awaitStart, publishing,
			confirmGrace, outstanding, maxMessages, rate,
		)
		return
	}

	runUnconfirmedProducer(ctx, ch, exchange, routingKey, st, awaitStart, publishing, maxMessages, rate)
}

type producerConfirmState struct {
	mu       sync.Mutex
	pending  map[uint64]time.Time
	inFlight chan struct{}
	idx      int
	recon    *reconciler
	st       *stats
}

func newProducerConfirmState(idx, outstanding int, recon *reconciler, st *stats) *producerConfirmState {
	c := &producerConfirmState{pending: make(map[uint64]time.Time), idx: idx, recon: recon, st: st}
	if outstanding > 0 {
		c.inFlight = make(chan struct{}, outstanding)
	}
	return c
}

func (c *producerConfirmState) watch(confirmations <-chan amqp.Confirmation) {
	for confirmation := range confirmations {
		now := time.Now()
		c.mu.Lock()
		sentAt, ok := c.pending[confirmation.DeliveryTag]
		delete(c.pending, confirmation.DeliveryTag)
		c.mu.Unlock()
		c.release()
		if !confirmation.Ack {
			c.st.nacked.Add(1)
			continue
		}
		c.st.confMarks.hit(c.st.confirmed.Add(1))
		if c.recon != nil {
			c.recon.confirm(c.idx, confirmation.DeliveryTag)
		}
		if ok {
			c.st.confirmLatency.record(now.Sub(sentAt))
		}
	}
}

func (c *producerConfirmState) acquire(ctx context.Context) bool {
	if c.inFlight == nil {
		return true
	}
	select {
	case c.inFlight <- struct{}{}:
		return true
	case <-ctx.Done():
		return false
	}
}

func (c *producerConfirmState) release() {
	if c.inFlight == nil {
		return
	}
	select {
	case <-c.inFlight:
	default:
	}
}

func (c *producerConfirmState) record(sequence uint64, sentAt time.Time) {
	c.mu.Lock()
	c.pending[sequence] = sentAt
	c.mu.Unlock()
}

func (c *producerConfirmState) forget(sequence uint64) {
	c.mu.Lock()
	delete(c.pending, sequence)
	c.mu.Unlock()
}

func (c *producerConfirmState) drain(grace time.Duration) {
	deadline := time.Now().Add(grace)
	for {
		c.mu.Lock()
		remaining := len(c.pending)
		c.mu.Unlock()
		if remaining == 0 {
			return
		}
		if time.Now().After(deadline) {
			log.Printf("producer: %d publish(es) never confirmed after %s grace", remaining, grace)
			c.st.unconfirmed.Add(int64(remaining))
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func runConfirmedProducer(
	ctx context.Context,
	ch *amqp.Channel,
	exchange, routingKey string,
	idx int,
	recon *reconciler,
	st *stats,
	awaitStart func() bool,
	publishing func(uint64, time.Time, time.Time) amqp.Publishing,
	confirmGrace time.Duration,
	outstanding, maxMessages int,
	rate float64,
) {
	if err := ch.Confirm(false); err != nil {
		st.setupFailures.Add(1)
		log.Printf("producer: confirm mode failed: %v", err)
		return
	}
	confirms := newProducerConfirmState(idx, outstanding, recon, st)
	go confirms.watch(ch.NotifyPublish(make(chan amqp.Confirmation, 1024)))
	if !awaitStart() {
		confirms.drain(confirmGrace)
		return
	}
	pace := newPacer(rate)
	for ctx.Err() == nil {
		due, ok := pace.next(ctx)
		if !ok || !st.waitLag(ctx) || !confirms.acquire(ctx) {
			break
		}
		if maxMessages > 0 && st.slots.Add(1) > int64(maxMessages) {
			confirms.release()
			break
		}
		sequence := ch.GetNextPublishSeqNo()
		publishTime := time.Now()
		confirms.record(sequence, publishTime)
		sched, sent := sendStamps(due, publishTime)
		err := ch.PublishWithContext(ctx, exchange, routingKey, false, false, publishing(sequence, sched, sent))
		if err != nil {
			confirms.forget(sequence)
			confirms.release()
			if maxMessages > 0 {
				st.slots.Add(-1)
			}
			if ctx.Err() != nil {
				break
			}
			log.Printf("producer: publish error: %v", err)
			time.Sleep(10 * time.Millisecond)
			continue
		}
		st.published.Add(1)
		pace.sent()
		if maxMessages > 0 && st.published.Load() >= int64(maxMessages) {
			break
		}
	}
	confirms.drain(confirmGrace)
}

func runUnconfirmedProducer(
	ctx context.Context,
	ch *amqp.Channel,
	exchange, routingKey string,
	st *stats,
	awaitStart func() bool,
	publishing func(uint64, time.Time, time.Time) amqp.Publishing,
	maxMessages int,
	rate float64,
) {
	if !awaitStart() {
		return
	}
	pace := newPacer(rate)
	for ctx.Err() == nil {
		due, ok := pace.next(ctx)
		if !ok {
			return
		}
		if maxMessages > 0 && st.slots.Add(1) > int64(maxMessages) {
			return
		}
		sched, sent := sendStamps(due, time.Now())
		if err := ch.PublishWithContext(ctx, exchange, routingKey, false, false, publishing(0, sched, sent)); err != nil {
			if maxMessages > 0 {
				st.slots.Add(-1)
			}
			if ctx.Err() != nil {
				return
			}
			log.Printf("producer: publish error: %v", err)
			time.Sleep(10 * time.Millisecond)
			continue
		}
		st.published.Add(1)
		pace.sent()
		if maxMessages > 0 && st.published.Load() >= int64(maxMessages) {
			return
		}
	}
}

type consumerKind int

const (
	consSource consumerKind = iota // normal consumer: ack per -multiack/-autoack
	consReject                     // -dlx source consumer: basic.reject(requeue=false)
	consDLQ                        // -dlx DLQ consumer: ack, count, reconcile
)

// runConsumer is consumer idx of its kind: it reads queue (or DLQ) idx % N.
func runConsumer(
	ctx context.Context,
	cfg *benchConfig,
	pl *plan,
	idx int,
	kind consumerKind,
	recon *reconciler,
	st *stats,
	start *benchmarkStart,
) {
	setupReported := start == nil
	defer func() {
		if !setupReported {
			start.ready.Done()
		}
	}()
	awaitStart := func() bool {
		setupReported = true
		return start.readyAndWait(ctx)
	}

	conn, err := amqp.Dial(cfg.url)
	if err != nil {
		st.setupFailures.Add(1)
		log.Printf("consumer: connect failed: %v", err)
		return
	}
	defer conn.Close()

	ch, err := conn.Channel()
	if err != nil {
		st.setupFailures.Add(1)
		log.Printf("consumer: open channel failed: %v", err)
		return
	}
	defer ch.Close()

	qi := idx % len(pl.queues)
	queueName := pl.queues[qi]
	if kind == consDLQ {
		queueName = pl.dlqs[qi]
		_, err = ch.QueueDeclare(queueName, pl.durable, false, false, false, pl.typeArgs())
	} else {
		err = pl.declare(ch, qi)
	}
	if err != nil {
		st.setupFailures.Add(1)
		log.Printf("consumer: queue declare failed: %v", err)
		return
	}

	if err := ch.Qos(cfg.prefetch, 0, false); err != nil {
		st.setupFailures.Add(1)
		log.Printf("consumer: qos failed: %v", err)
		return
	}

	autoAck := kind == consSource && cfg.autoAck
	var consumeArgs amqp.Table
	if kind == consSource {
		consumeArgs = pl.consumeArgs()
	}
	msgs, err := ch.Consume(queueName, nextConsumerTag(), autoAck, false, false, false, consumeArgs)
	if err != nil {
		st.setupFailures.Add(1)
		log.Printf("consumer: consume failed: %v", err)
		return
	}
	if !awaitStart() {
		return
	}

	switch kind {
	case consReject:
		rejectLoop(ctx, msgs, cfg.consumerDelay, st)
	case consDLQ:
		dlqLoop(ctx, msgs, recon, st)
	default:
		consumeLoop(ctx, msgs, autoAck, cfg.multiAck, cfg.consumerDelay, st)
	}
}

// rejectLoop is the -dlx source consumer: every delivery is rejected without
// requeue, which dead-letters it.
func rejectLoop(ctx context.Context, msgs <-chan amqp.Delivery, consumerDelay time.Duration, st *stats) {
	for {
		select {
		case <-ctx.Done():
			return
		case msg, ok := <-msgs:
			if !ok {
				return
			}
			st.rejected.Add(1)
			if err := msg.Reject(false); err != nil && ctx.Err() == nil {
				log.Printf("consumer: reject error: %v", err)
			}
			if consumerDelay > 0 {
				time.Sleep(consumerDelay)
			}
		}
	}
}

// dlqLoop acks every DLQ delivery and feeds its message id to recon (nil when
// the producers are in another process).
func dlqLoop(ctx context.Context, msgs <-chan amqp.Delivery, recon *reconciler, st *stats) {
	for {
		select {
		case <-ctx.Done():
			return
		case msg, ok := <-msgs:
			if !ok {
				return
			}
			st.recordLatency(msg.Body, time.Now())
			if recon != nil {
				recon.deliver(msg.MessageId)
			}
			st.dlqDelivered.Add(1)
			if err := msg.Ack(false); err != nil && ctx.Err() == nil {
				log.Printf("consumer: ack error: %v", err)
			}
		}
	}
}

// consumeLoop counts and acks deliveries until ctx ends or msgs closes.
func consumeLoop(ctx context.Context, msgs <-chan amqp.Delivery, autoAck bool, multiAck int, consumerDelay time.Duration, st *stats) {
	// pending counts deliveries received since the last multiple ack; last is
	// the newest of them.
	var (
		pending int
		last    amqp.Delivery
	)
	for {
		select {
		case <-ctx.Done():
			if pending > 0 {
				_ = last.Ack(true)
			}
			return
		case msg, ok := <-msgs:
			if !ok {
				return
			}
			st.recordLatency(msg.Body, time.Now())
			st.consMarks.hit(st.consumed.Add(1))
			switch {
			case autoAck:
			case multiAck > 1:
				pending++
				last = msg
				if pending >= multiAck {
					if err := msg.Ack(true); err != nil && ctx.Err() == nil {
						log.Printf("consumer: ack error: %v", err)
					}
					pending = 0
				}
			default:
				if err := msg.Ack(false); err != nil && ctx.Err() == nil {
					log.Printf("consumer: ack error: %v", err)
				}
			}
			// Test-only pacing knob (0 in production): throttling the consumer
			// forces a deterministic backlog so the drain path is exercised.
			if consumerDelay > 0 {
				time.Sleep(consumerDelay)
			}
		}
	}
}

// pacer spaces publishes so the k-th one is due at start + k/rate.
// A zero rate never waits.
type pacer struct {
	rate  float64
	start time.Time
	k     int64
}

func newPacer(rate float64) *pacer { return &pacer{rate: rate, start: time.Now()} }

// next blocks until the next publish is due and returns its due time, the
// message's scheduled send time; without a rate it returns the zero time at
// once. false means ctx ended first.
func (p *pacer) next(ctx context.Context) (time.Time, bool) {
	if p.rate <= 0 {
		return time.Time{}, true
	}
	due := p.start.Add(time.Duration(float64(p.k) / p.rate * float64(time.Second)))
	d := time.Until(due)
	if d <= 0 {
		return due, true
	}
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-t.C:
		return due, true
	case <-ctx.Done():
		return time.Time{}, false
	}
}

func (p *pacer) sent() { p.k++ }

// runBacklog is -prefill, the backlog cell: phase P publishes exactly
// cfg.prefill confirmed messages with no consumer, phase C consumes them with
// no publisher. Each phase is timed between count thresholds (10%->100%
// confirmed, 5%->95% consumed) taken exactly as the counters pass them. The
// latency window stays open: every scheduled send falls in phase P.
func (b *bench) runBacklog(runCtx context.Context) {
	cfg, st, pl := b.cfg, b.st, b.pl
	n := cfg.prefill
	target := n * pl.copies()
	st.confMarks = newCountMarks(threshold(n, 10), n)
	st.consMarks = newCountMarks(threshold(target, 5), threshold(target, 95), target)

	// The series, lag sampler and watchdog span both phases.
	progCtx, progCancel := context.WithCancel(runCtx)
	defer progCancel()

	var wg sync.WaitGroup
	pcfg := cfg
	pcfg.confirm, pcfg.maxMessages = true, int(n)
	pstart := newBenchmarkStart(cfg.producers)
	for i := 0; i < cfg.producers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			runProducer(runCtx, &pcfg, &pl, i, nil, st, pstart)
		}()
	}
	pstart.ready.Wait()
	pubStart := time.Now()
	b.update(func(r *benchResult) { r.pubStart = pubStart })
	b.begin(progCtx)
	pstart.release()
	wg.Wait()
	if p, c := st.published.Load(), st.confirmed.Load(); p != n || c != n {
		b.addFail(fmt.Sprintf("prefill of %d: published %d, confirmed %d", n, p, c))
		return
	}
	pubNs := span(st.confMarks.when(0), st.confMarks.when(1))
	outf("Prefilled : %d messages\n", n)
	outf("Publish-only : %d in %.3fs (10%%->100%% confirmed) | %.0f/s\n",
		n, float64(pubNs)/1e9, perSecond(n-threshold(n, 10), pubNs))

	// The full backlog sits for -prefill-pause: the stall watchdog is held and
	// no phase timing includes it.
	if cfg.prefillPause > 0 {
		b.paused.Store(true)
		pause := time.NewTimer(cfg.prefillPause)
		select {
		case <-pause.C:
		case <-runCtx.Done():
		}
		pause.Stop()
		b.paused.Store(false)
	}

	consumeCtx, cancel := context.WithTimeout(runCtx, cfg.duration)
	defer cancel()
	cstart := newBenchmarkStart(cfg.consumers)
	for i := 0; i < cfg.consumers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			runConsumer(consumeCtx, &cfg, &pl, i, consSource, nil, st, cstart)
		}()
	}
	cstart.ready.Wait()
	s0 := b.snap()
	b.update(func(r *benchResult) { r.start = s0 })
	cstart.release()
	for st.consumed.Load() < target && consumeCtx.Err() == nil {
		time.Sleep(time.Millisecond)
	}
	s1 := b.snap()
	cancel()
	wg.Wait()

	consumed := s1.c.consumed
	lost := max(0, target-consumed)
	b.update(func(r *benchResult) {
		r.end, r.target, r.delivered, r.lost, r.drained = s1, target, consumed, lost, lost == 0
	})
	elapsed := s1.t.Sub(s0.t)
	consNs := span(st.consMarks.when(0), st.consMarks.when(1))
	outf("\nConsume-only : %d in %.2fs | %.0f/s  (5%%->95%%: %.0f/s)\n", consumed, elapsed.Seconds(),
		perSecond(consumed, elapsed.Nanoseconds()), perSecond(threshold(target, 95)-threshold(target, 5), consNs))
	if lost > 0 {
		b.addFail(fmt.Sprintf("consumed %d of %d prefilled", consumed, target))
	}
}

// perSecond is n per ns nanoseconds, 0 for an empty span.
func perSecond(n, ns int64) float64 {
	if ns <= 0 {
		return 0
	}
	return float64(n) * 1e9 / float64(ns)
}
