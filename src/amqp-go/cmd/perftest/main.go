package main

import (
	"context"
	"crypto/rand"
	"encoding/binary"
	"encoding/hex"
	"flag"
	"fmt"
	"log"
	"os"
	"os/signal"
	"sort"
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

// latencyStampBytes is the publish time every body starts with: big-endian
// Unix nanoseconds. The AMQP timestamp property is whole seconds, too coarse
// for publish-to-consume latency, so like RabbitMQ PerfTest the time travels in
// the body and works against any broker.
const latencyStampBytes = 8

func stampBody(body []byte, sent time.Time) {
	binary.BigEndian.PutUint64(body, uint64(sent.UnixNano()))
}

// bodyLatency is now minus the body's publish stamp; false when the body is
// too short to carry one or carries none.
func bodyLatency(body []byte, now time.Time) (time.Duration, bool) {
	if len(body) < latencyStampBytes {
		return 0, false
	}
	sent := int64(binary.BigEndian.Uint64(body))
	if sent == 0 {
		return 0, false
	}
	return time.Duration(now.UnixNano() - sent), true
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

	consumerLatency *latencyHistogram
	confirmLatency  *latencyHistogram
}

func newStats() *stats {
	return &stats{
		consumerLatency: newLatencyHistogram(),
		confirmLatency:  newLatencyHistogram(),
	}
}

// benchConfig is the fully-resolved configuration for one benchmark run. main()
// builds it from flags; tests build it directly so they can drive runBenchmark
// against an embedded server without going through main()/os.Exit.
type benchConfig struct {
	url, queue, exchange                              string
	producers, consumers, size, prefetch, outstanding int
	duration, confirmGrace, drainTimeout              time.Duration
	durable, confirm                                  bool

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

// benchResult is the outcome of a run. Throughput fields are measured over the
// timed publish window only; completeness fields (target/delivered/lost) are
// measured after the drain phase. It carries everything printSummary needs, so
// printSummary stays a pure formatter.
type benchResult struct {
	windowElapsed time.Duration

	published        int64 // socket writes (PublishWithContext returned nil)
	confirmed        int64 // broker-acknowledged (confirm mode)
	consumedInWindow int64 // consumed at window close, for consumer throughput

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
		duration     = fs.Duration("duration", 30*time.Second, "Test run duration")
		drainTimeout = fs.Duration("drain-timeout", 30*time.Second, "Max time to drain the consumer backlog after the publish window before counting the remainder as lost")
		size         = fs.Int("size", 1024, "Message body size in bytes; a body starts with its 8-byte publish time, so smaller sizes are sent as 8 bytes (as RabbitMQ PerfTest pads below its header)")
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

	st := newStats()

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

	var stopRSS func() int
	if cfg.rssPid > 0 {
		stopRSS = newRSSSampler(cfg.rssPid).start(runCtx, time.Second)
	}
	var code int
	if cfg.prefill > 0 {
		code = runPrefillMode(runCtx, cfg, st)
	} else {
		code = runTimed(runCtx, cfg, st)
	}
	if stopRSS != nil {
		code = max(code, stopRSS())
	}
	return code
}

// runTimed is the publish-window run; it returns the process exit code.
func runTimed(runCtx context.Context, cfg benchConfig, st *stats) int {
	result := runBenchmark(runCtx, cfg, st)
	printSummary(result, cfg.confirm, st)

	// Confirm mode is a correctness gate, not just a benchmark: a publish that
	// is never confirmed (or is nacked) fails the whole run.
	if cfg.confirm {
		if result.unconfirmed > 0 || result.nacked > 0 {
			fmt.Printf("\nFAIL: %d publish(es) never confirmed, %d nacked\n", result.unconfirmed, result.nacked)
			return 1
		}
	}
	if result.reconciled && result.recon.missing > 0 {
		fmt.Printf("\nFAIL: %d confirmed message(s) never reached a DLQ\n", result.recon.missing)
		return 1
	}
	if result.lost > 0 {
		fmt.Printf("\nFAIL: %d of %d accepted message(s) lost (not delivered by the drain deadline)\n", result.lost, result.target)
		return 1
	}
	if n := st.setupFailures.Load(); n > 0 {
		fmt.Printf("\nFAIL: %d producer/consumer setup failure(s) (connect, channel or declare)\n", n)
		return 1
	}
	return 0
}

// runBenchmark spawns producers and consumers, runs the timed publish window,
// drains the in-flight backlog, and returns the measured result. It never
// prints or exits, so tests can drive it directly.
//
// Producers and consumers have separate lifecycles. Producers stop at
// cfg.duration (the throughput window). Consumers keep running through a
// bounded drain phase so the backlog that was in flight at the cutoff (broker
// queue + amqp091-go client prefetch buffers) is consumed and counted, instead
// of being frozen and miscounted as loss.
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

func runBenchmark(runCtx context.Context, cfg benchConfig, st *stats) benchResult {
	// The producer timer starts only after connection/channel/topology setup.
	// Charging setup against short windows made benchmark results depend on
	// embedded-broker Raft startup rather than publish throughput.
	pubCtx, pubCancel := context.WithCancel(runCtx)
	defer pubCancel()
	// consumeCtx keeps consumers alive; it is cancelled only after the drain.
	consumeCtx, consumeCancel := context.WithCancel(runCtx)
	defer consumeCancel()

	st.dlx = cfg.dlx
	pl := cfg.plan()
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

	// Every worker has now either completed setup or reported failure. Start the
	// measurement and timeout before releasing successful workers together.
	start.ready.Wait()
	startTime := time.Now()
	windowTimer := time.AfterFunc(cfg.duration, pubCancel)
	start.release()

	// Per-second printer runs across the measured window and the drain phase,
	// stopping when consumeCtx is canceled below.
	go printPerSecondStats(consumeCtx, st, nil, 0)

	// 1. Producers finish the throughput window. In confirm mode drainConfirms
	//    has run inside runProducer, so confirmed/unconfirmed/nacked are final.
	//    A consumer-only process just runs for the window.
	if cfg.runsProducers() {
		producerWg.Wait()
	} else {
		<-pubCtx.Done()
	}
	windowTimer.Stop()
	pubCancel()
	windowElapsed := time.Since(startTime)

	// 2. Snapshot consumer throughput before the (idle) drain phase, so the
	//    round-trip rate is measured over the window only and not diluted.
	consumedInWindow := st.consumed.Load()
	if cfg.dlx {
		consumedInWindow = st.dlqDelivered.Load()
	}

	// 3. Completeness target = what the broker accepted. In confirm mode that is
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

	// 4. Drain the in-flight backlog, bounded by drainTimeout. Without local
	//    consumers there is nothing to wait for.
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

	// 5. Drain is done (or timed out); stop the consumers.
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

	return benchResult{
		windowElapsed:    windowElapsed,
		published:        published,
		confirmed:        confirmed,
		consumedInWindow: consumedInWindow,
		target:           target,
		delivered:        delivered,
		lost:             lost,
		unconfirmed:      st.unconfirmed.Load(),
		nacked:           st.nacked.Load(),
		role:             cfg.roleName(),
		dlx:              cfg.dlx,
		rejected:         st.rejected.Load(),
		dlqDelivered:     st.dlqDelivered.Load(),
		reconciled:       recon != nil,
		recon:            rr,
	}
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

// recvSeries collects the per-second recv counts printPerSecondStats observes.
type recvSeries struct {
	mu   sync.Mutex
	recv []int64
}

func (r *recvSeries) add(v int64) {
	r.mu.Lock()
	r.recv = append(r.recv, v)
	r.mu.Unlock()
}

func (r *recvSeries) snapshot() []int64 {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]int64(nil), r.recv...)
}

func printPerSecondStats(ctx context.Context, st *stats, series *recvSeries, publishedAtStart int64) {
	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()

	var (
		lastPub = publishedAtStart
		lastCon int64
		sec     int

		lastConf, lastRej, lastDLQ int64
	)

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			sec++
			pub := st.published.Load()
			con := st.consumed.Load()
			sentRate := pub - lastPub
			recvRate := con - lastCon
			lastPub = pub
			lastCon = con
			if series != nil {
				series.add(recvRate)
			}
			if st.dlx {
				cf, rj, dl := st.confirmed.Load(), st.rejected.Load(), st.dlqDelivered.Load()
				fmt.Printf("[%ds]  sent: %d/s  confirmed: %d/s  rejected: %d/s  dlq: %d/s\n",
					sec, sentRate, cf-lastConf, rj-lastRej, dl-lastDLQ)
				lastConf, lastRej, lastDLQ = cf, rj, dl
				continue
			}

			if st.consumerLatency.totalCount() > 0 {
				p50 := st.consumerLatency.percentile(50)
				p95 := st.consumerLatency.percentile(95)
				p99 := st.consumerLatency.percentile(99)
				fmt.Printf("[%ds]  sent: %d/s  recv: %d/s  lat p50=%s p95=%s p99=%s\n",
					sec, sentRate, recvRate,
					formatDuration(p50), formatDuration(p95), formatDuration(p99))
			} else {
				fmt.Printf("[%ds]  sent: %d/s  recv: %d/s\n", sec, sentRate, recvRate)
			}
		}
	}
}

// printSummary is a pure formatter fed from benchResult (counts) plus st (the
// latency histograms). Throughput is reported over the timed publish window;
// completeness (delivered/lost) is reported after the bounded drain.
func printSummary(r benchResult, withConfirm bool, st *stats) {
	secs := r.windowElapsed.Seconds()
	lostPct := 0.0
	if r.target > 0 {
		lostPct = float64(r.lost) / float64(r.target) * 100
	}

	fmt.Printf("\n=== SUMMARY (%.0fs) ===\n", secs)
	producerSide := r.role != roleConsumer
	consumerSide := r.role != roleProducer
	switch {
	case r.dlx:
		if producerSide {
			fmt.Printf("Published : %d total  |  %.0f avg/s\n", r.published, float64(r.published)/secs)
		}
		if consumerSide {
			fmt.Printf("Rejected  : %d source deliveries  |  %.0f avg/s\n", r.rejected, float64(r.rejected)/secs)
			fmt.Printf("DLQ recv  : %d in window  |  %.0f avg/s\n", r.consumedInWindow, float64(r.consumedInWindow)/secs)
			fmt.Printf("DLQ total : %d deliveries (after drain)\n", r.dlqDelivered)
		}
		if r.reconciled {
			fmt.Printf("Reconcile : confirmed %d, reached DLQ %d, missing %d, duplicates %d, unconfirmed-but-delivered %d, foreign %d\n",
				r.recon.confirmed, r.recon.reached, r.recon.missing, r.recon.duplicates, r.recon.unexpected, r.recon.foreign)
		}
		fmt.Printf("Lost      : %d (%.2f%%)\n", r.lost, lostPct)
	default:
		if producerSide {
			fmt.Printf("Published : %d total  |  %.0f avg/s\n", r.published, float64(r.published)/secs)
		}
		if consumerSide {
			fmt.Printf("Consumed  : %d in window  |  %.0f avg/s\n", r.consumedInWindow, float64(r.consumedInWindow)/secs)
			fmt.Printf("Delivered : %d total  (after drain)\n", r.delivered)
		}
		if producerSide && consumerSide {
			fmt.Printf("Lost      : %d (%.2f%%)\n", r.lost, lostPct)
		}
	}
	if withConfirm && producerSide {
		fmt.Printf("Confirmed : %d total  |  %.0f avg/s  (unconfirmed: %d, nacked: %d)\n",
			r.confirmed, float64(r.confirmed)/secs, r.unconfirmed, r.nacked)
	}

	if consumerSide && st.consumerLatency.totalCount() > 0 {
		fmt.Printf("Consumer latency  p50=%s  p75=%s  p95=%s  p99=%s  p99.9=%s  max=%s\n",
			formatDuration(st.consumerLatency.percentile(50)),
			formatDuration(st.consumerLatency.percentile(75)),
			formatDuration(st.consumerLatency.percentile(95)),
			formatDuration(st.consumerLatency.percentile(99)),
			formatDuration(st.consumerLatency.percentile(99.9)),
			formatDuration(st.consumerLatency.max()),
		)
	}

	if withConfirm && st.confirmLatency.totalCount() > 0 {
		fmt.Printf("Confirm latency   p50=%s  p75=%s  p95=%s  p99=%s  p99.9=%s  max=%s\n",
			formatDuration(st.confirmLatency.percentile(50)),
			formatDuration(st.confirmLatency.percentile(75)),
			formatDuration(st.confirmLatency.percentile(95)),
			formatDuration(st.confirmLatency.percentile(99)),
			formatDuration(st.confirmLatency.percentile(99.9)),
			formatDuration(st.confirmLatency.max()),
		)
	}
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
	publishing := func(seqNo uint64, ts time.Time) amqp.Publishing {
		p := amqp.Publishing{
			DeliveryMode: deliveryMode,
			ContentType:  "application/octet-stream",
			Body:         bodies.stamped(ts),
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
		c.st.confirmed.Add(1)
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
	publishing func(uint64, time.Time) amqp.Publishing,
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
		if !pace.wait(ctx) || !confirms.acquire(ctx) {
			break
		}
		if maxMessages > 0 && st.slots.Add(1) > int64(maxMessages) {
			confirms.release()
			break
		}
		sequence := ch.GetNextPublishSeqNo()
		publishTime := time.Now()
		confirms.record(sequence, publishTime)
		err := ch.PublishWithContext(ctx, exchange, routingKey, false, false, publishing(sequence, publishTime))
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
	publishing func(uint64, time.Time) amqp.Publishing,
	maxMessages int,
	rate float64,
) {
	if !awaitStart() {
		return
	}
	pace := newPacer(rate)
	for ctx.Err() == nil {
		if !pace.wait(ctx) {
			return
		}
		if maxMessages > 0 && st.slots.Add(1) > int64(maxMessages) {
			return
		}
		if err := ch.PublishWithContext(ctx, exchange, routingKey, false, false, publishing(0, time.Now())); err != nil {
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
			if d, ok := bodyLatency(msg.Body, time.Now()); ok {
				st.consumerLatency.record(d)
			}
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
			if d, ok := bodyLatency(msg.Body, time.Now()); ok {
				st.consumerLatency.record(d)
			}
			st.consumed.Add(1)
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

// pacer spaces publishes so the k-th one is no earlier than start + k/rate.
// A zero rate never waits.
type pacer struct {
	rate  float64
	start time.Time
	k     int64
}

func newPacer(rate float64) *pacer { return &pacer{rate: rate, start: time.Now()} }

// wait blocks until the next publish is due; false means ctx ended first.
func (p *pacer) wait(ctx context.Context) bool {
	if p.rate <= 0 {
		return true
	}
	due := p.start.Add(time.Duration(float64(p.k) / p.rate * float64(time.Second)))
	d := time.Until(due)
	if d <= 0 {
		return true
	}
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-t.C:
		return true
	case <-ctx.Done():
		return false
	}
}

func (p *pacer) sent() { p.k++ }

// runPrefillMode is -prefill: publish exactly cfg.prefill confirmed messages,
// then consume them with no producers and report the consume rate. Returns the
// process exit code.
func runPrefillMode(runCtx context.Context, cfg benchConfig, st *stats) int {
	var wg sync.WaitGroup
	pl := cfg.plan()
	pcfg := cfg
	pcfg.confirm, pcfg.maxMessages = true, int(cfg.prefill)
	for i := 0; i < cfg.producers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			runProducer(runCtx, &pcfg, &pl, i, nil, st, nil)
		}()
	}
	wg.Wait()
	if st.published.Load() != cfg.prefill || st.confirmed.Load() != cfg.prefill || st.nacked.Load() != 0 || st.unconfirmed.Load() != 0 || st.setupFailures.Load() != 0 {
		fmt.Printf("FAIL: prefill of %d: published %d, confirmed %d, nacked %d, unconfirmed %d, setup failures %d\n",
			cfg.prefill, st.published.Load(), st.confirmed.Load(), st.nacked.Load(), st.unconfirmed.Load(), st.setupFailures.Load())
		return 1
	}
	fmt.Printf("Prefilled : %d messages\n", cfg.prefill)

	consumeCtx, cancel := context.WithTimeout(runCtx, cfg.duration)
	defer cancel()
	var series recvSeries
	go printPerSecondStats(consumeCtx, st, &series, cfg.prefill)
	start := time.Now()
	for i := 0; i < cfg.consumers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			runConsumer(consumeCtx, &cfg, &pl, i, consSource, nil, st, nil)
		}()
	}
	consumeTarget := cfg.prefill * pl.copies()
	for st.consumed.Load() < consumeTarget && consumeCtx.Err() == nil {
		time.Sleep(time.Millisecond)
	}
	elapsed := time.Since(start)
	consumed := st.consumed.Load()
	cancel()
	wg.Wait()

	fmt.Printf("\nConsume-only : %d in %.2fs | %.0f/s\n", consumed, elapsed.Seconds(), float64(consumed)/elapsed.Seconds())
	fmt.Printf("Median recv  : %d/s (per-second, excluding first and last second)\n", medianExcludingEnds(series.snapshot()))
	if n := st.setupFailures.Load(); n > 0 {
		fmt.Printf("FAIL: %d producer/consumer setup failure(s) (connect, channel or declare)\n", n)
		return 1
	}
	if consumed < consumeTarget {
		fmt.Printf("FAIL: consumed %d of %d prefilled\n", consumed, consumeTarget)
		return 1
	}
	return 0
}

// medianExcludingEnds is the median of v without its first and last element
// (all of v when it has fewer than 3).
func medianExcludingEnds(v []int64) int64 {
	if len(v) > 2 {
		v = v[1 : len(v)-1]
	}
	if len(v) == 0 {
		return 0
	}
	c := append([]int64(nil), v...)
	sort.Slice(c, func(i, j int) bool { return c[i] < c[j] })
	return c[len(c)/2]
}
