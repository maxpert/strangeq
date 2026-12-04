// mqtt-window-bench measures MQTT 5 QoS 1 publishing with a fixed in-flight
// window per publisher, delivered to one or more subscribers. It uses the
// repository codec rather than a client library so the in-flight window and
// the bytes on the wire are part of the workload. Publishers speak MQTT over
// TCP or WebSocket, or HTTP (StrangeQ POST /publish or the RabbitMQ
// management API); subscribers speak MQTT over TCP or WebSocket, or SSE.
//
// stdout: one progress line per second, then the result as the last line,
// `BENCH_JSON {...}` (schema 2). Exit 0 healthy, 1 failed, 3 stalled.
package main

import (
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"math"
	"math/rand/v2"
	"os"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	hdrhistogram "github.com/HdrHistogram/hdrhistogram-go"
	"github.com/maxpert/amqp-go/mqtt"
)

const (
	protocol = mqtt.ProtocolMQTT50
	// payloadHeader: stream, sequence, scheduled send ns, actual send ns.
	payloadHeader  = 32
	maxPacketBytes = 16 << 20
	// maxPayloadBytes keeps a PUBLISH well inside the subscriber's packet limit.
	maxPayloadBytes = 1 << 20
	monitorTick     = 10 * time.Millisecond
)

type config struct {
	endpoint, topic, transport, wsPath     string
	pubTransport, pubEndpoint, httpAPI     string
	subTransport, subEndpoint              string
	duration, warmup, drainTimeout, stall  time.Duration
	publishers, window, rate, size, maxLag int
	subscribers, subQoS                    int
	randomBody                             bool
}

// streams is the number of independently ordered publisher streams: one per
// MQTT publisher, one per HTTP keep-alive connection.
func (c *config) streams() int {
	if c.pubTransport == "http" {
		return c.publishers * c.window
	}
	return c.publishers
}

func (c *config) atMostOnce() bool { return c.subTransport == "sse" || c.subQoS == 0 }

func oneOf(value string, allowed ...string) bool {
	for _, a := range allowed {
		if value == a {
			return true
		}
	}
	return false
}

// validateConfig resolves the per-side defaults and checks every value.
func validateConfig(cfg *config) error {
	if cfg.pubTransport == "" {
		cfg.pubTransport = cfg.transport
	}
	if cfg.subTransport == "" {
		cfg.subTransport = cfg.transport
	}
	if cfg.pubEndpoint == "" {
		cfg.pubEndpoint = cfg.endpoint
	}
	if cfg.subEndpoint == "" {
		cfg.subEndpoint = cfg.endpoint
	}
	switch {
	case !oneOf(cfg.transport, "tcp", "ws"):
		return errors.New("transport must be tcp or ws")
	case !oneOf(cfg.pubTransport, "tcp", "ws", "http"):
		return errors.New("pub-transport must be tcp, ws or http")
	case !oneOf(cfg.subTransport, "tcp", "ws", "sse"):
		return errors.New("sub-transport must be tcp, ws or sse")
	case !oneOf(cfg.httpAPI, "strangeq", "rabbitmq-mgmt"):
		return errors.New("http-api must be strangeq or rabbitmq-mgmt")
	case len(cfg.wsPath) == 0 || cfg.wsPath[0] != '/':
		return errors.New("ws-path must start with /")
	case cfg.subQoS != 0 && cfg.subQoS != 1:
		return errors.New("sub-qos must be 0 or 1")
	case cfg.subscribers < 1 || cfg.subscribers > 64:
		return errors.New("subscribers must be 1..64")
	case cfg.publishers < 1 || cfg.publishers > 64 || cfg.window < 1 || cfg.window > 256 || cfg.rate < 0:
		return errors.New("publishers must be 1..64, window 1..256, and rate >= 0")
	case cfg.maxLag < 0 || cfg.stall < 0:
		return errors.New("max-lag and stall-timeout cannot be negative")
	case cfg.duration <= 0 || cfg.warmup < 0 || cfg.drainTimeout <= 0:
		return errors.New("duration and drain-timeout must be positive; warmup cannot be negative")
	case cfg.size < payloadHeader || cfg.size > maxPayloadBytes:
		return fmt.Errorf("size must be %d..%d bytes", payloadHeader, maxPayloadBytes)
	}
	return nil
}

// bodyRingBytes bounds the random body ring: 256 bodies at 64 KiB.
const (
	bodyRingBytes = 16 << 20
	bodyRingSlots = 256
)

// bodyRing holds pseudorandom bodies filled once per run. Filling a 64 KiB
// body from ChaCha8 costs 32 to 41 us; per message, on the publisher and
// again on the subscriber's goroutine before its PUBACK, that capped the
// client near 12k msg/s. Every payload stays distinct: its header carries
// the stream and sequence.
type bodyRing [][]byte

func newBodyRing(size int) bodyRing {
	n := max(1, min(bodyRingSlots, bodyRingBytes/size))
	ring := make(bodyRing, n)
	for i := range ring {
		var seed [32]byte
		binary.LittleEndian.PutUint64(seed[:8], uint64(i))
		ring[i] = make([]byte, size)
		_, _ = rand.NewChaCha8(seed).Read(ring[i])
	}
	return ring
}

// body is a stream's sequence's slot, interleaving the streams as the pacer does.
func (r bodyRing) body(streams, stream, sequence uint64) []byte {
	return r[((sequence-1)*streams+stream)%uint64(len(r))]
}

// payloadBody returns the random body of a stream's sequence.
func (b *bench) payloadBody(stream, sequence uint64) []byte {
	b.ringOnce.Do(func() { b.ring = newBodyRing(b.cfg.size - payloadHeader) })
	return b.ring.body(uint64(len(b.published)), stream, sequence)
}

func checkedInt64(value uint64, field string) (int64, error) {
	if value > math.MaxInt64 {
		return 0, fmt.Errorf("%s exceeds signed 64-bit range: %d", field, value)
	}
	return int64(value), nil
}

// bench is the shared state of one run.
type bench struct {
	cfg                      *config
	begin, measureStart, end time.Time
	// abort cancels in-flight HTTP publishes when the run is abandoned.
	abort                        context.Context
	published                    []atomic.Uint64 // per stream: highest sequence stamped
	sent, sentInWindow           atomic.Uint64
	confirmed, confirmedInWindow atomic.Uint64
	nacked                       atomic.Uint64
	subs                         []*subscriber
	ringOnce                     sync.Once
	ring                         bodyRing
}

// lag is acked - received, where received is the least any subscriber has
// consumed: every subscriber must receive every message.
func (b *bench) lag() int64 {
	acked := b.confirmed.Load()
	least := uint64(math.MaxUint64)
	for _, s := range b.subs {
		least = min(least, s.tracker.progress.Load())
	}
	return int64(acked) - int64(least)
}

func (b *bench) consumedUnique() (sum uint64) {
	for _, s := range b.subs {
		sum += s.tracker.uniqueCount.Load()
	}
	return sum
}

func (b *bench) receivedTotal() (sum uint64) {
	for _, s := range b.subs {
		sum += s.tracker.total.Load()
	}
	return sum
}

// awaitDrain waits until every subscriber has received everything it is
// owed; an at-most-once subscriber also settles after quietPeriod without a
// delivery. False on timeout or when a subscriber failed.
func (b *bench) awaitDrain(workEnd time.Time) bool {
	deadline := workEnd.Add(b.cfg.drainTimeout)
	for {
		now := time.Now()
		if settled, drained := b.drainState(now, workEnd); settled {
			return drained
		}
		if !now.Before(deadline) {
			return false
		}
		time.Sleep(time.Millisecond)
	}
}

// drainState reports, at now, whether every subscriber has settled, and
// whether all of them also drained (none finished early).
func (b *bench) drainState(now, workEnd time.Time) (settled, drained bool) {
	settled, drained = true, true
	for _, s := range b.subs {
		last := max(workEnd.UnixNano(), s.tracker.lastReceive.Load())
		switch {
		case s.finished():
			drained = false
		case s.tracker.complete():
		case s.tracker.atMostOnce && now.Sub(time.Unix(0, last)) >= quietPeriod:
		default:
			settled = false
		}
	}
	return settled, drained
}

// monitor prints one progress line per second, keeps the per-second
// series and the lag figures, and reports a stall.
type monitor struct {
	b                     *bench
	out                   io.Writer
	sent, confirmed, recv []uint64
	lagMax                int64
	lagAtStart, lagAtEnd  int64
	sawStart, sawEnd      bool
	stalled               chan string
	quit, done            chan struct{}
}

func startMonitor(b *bench, out io.Writer) *monitor {
	m := &monitor{
		b: b, out: out, sent: []uint64{}, confirmed: []uint64{}, recv: []uint64{},
		stalled: make(chan string, 1), quit: make(chan struct{}), done: make(chan struct{}),
	}
	go m.loop()
	return m
}

func (m *monitor) stop() {
	close(m.quit)
	<-m.done
}

func (m *monitor) sampleLag(now time.Time) {
	b := m.b
	lag := b.lag()
	m.lagMax = max(m.lagMax, lag)
	if !m.sawStart && !now.Before(b.measureStart) {
		m.lagAtStart, m.sawStart = lag, true
	}
	if !m.sawEnd && !now.Before(b.end) {
		m.lagAtEnd, m.sawEnd = lag, true
	}
}

func (m *monitor) loop() {
	defer close(m.done)
	b := m.b
	ticker := time.NewTicker(monitorTick)
	defer ticker.Stop()
	lastProgress, lastChange := uint64(0), b.begin
	var prev [3]uint64
	for second := 1; ; {
		select {
		case <-m.quit:
			m.sampleLag(time.Now())
			return
		case <-ticker.C:
		}
		now := time.Now()
		m.sampleLag(now)
		if progress := b.confirmed.Load() + b.receivedTotal(); progress != lastProgress {
			lastProgress, lastChange = progress, now
		} else if b.cfg.stall > 0 && now.Sub(lastChange) >= b.cfg.stall {
			m.stalled <- fmt.Sprintf("stalled: no confirm or delivery for %s", b.cfg.stall)
			return
		}
		for ; !now.Before(b.begin.Add(time.Duration(second) * time.Second)); second++ {
			cur := [3]uint64{b.sent.Load(), b.confirmed.Load(), b.consumedUnique()}
			m.sent = append(m.sent, cur[0]-prev[0])
			m.confirmed = append(m.confirmed, cur[1]-prev[1])
			m.recv = append(m.recv, cur[2]-prev[2])
			fmt.Fprintf(m.out, "[%ds]  sent: %d/s  recv: %d/s  confirmed: %d/s  lag: %d\n",
				second, cur[0]-prev[0], cur[2]-prev[2], cur[1]-prev[1], b.lag())
			prev = cur
		}
	}
}

type windowCounts struct {
	Published uint64 `json:"published"`
	Confirmed uint64 `json:"confirmed"`
	Consumed  uint64 `json:"consumed"`
}

type totalCounts struct {
	Published   uint64 `json:"published"`
	Confirmed   uint64 `json:"confirmed"`
	Consumed    uint64 `json:"consumed"`
	Unconfirmed uint64 `json:"unconfirmed"`
	Nacked      uint64 `json:"nacked"`
	Lost        uint64 `json:"lost"`
	Duplicates  uint64 `json:"duplicates"`
	Missing     uint64 `json:"missing"`
	Reordered   uint64 `json:"reordered"`
}

type seriesCounts struct {
	Sent      []uint64 `json:"sent"`
	Confirmed []uint64 `json:"confirmed"`
	Recv      []uint64 `json:"recv"`
}

type lagStats struct {
	Bound         int   `json:"bound"`
	Max           int64 `json:"max"`
	AtWindowStart int64 `json:"at_window_start"`
	AtWindowEnd   int64 `json:"at_window_end"`
}

type lossStats struct {
	Expected       uint64  `json:"expected"`
	ReceivedUnique uint64  `json:"received_unique"`
	Fraction       float64 `json:"fraction"`
}

// report is the BENCH_JSON line (bench-v2 client contract, schema 2).
type report struct {
	Schema      int          `json:"schema"`
	Tool        string       `json:"tool"`
	Mode        string       `json:"mode"`
	WarmupNs    int64        `json:"warmup_ns"`
	WindowNs    int64        `json:"window_ns"`
	MeasuredNs  int64        `json:"measured_ns"`
	Window      windowCounts `json:"window"`
	Total       totalCounts  `json:"total"`
	Series      seriesCounts `json:"series"`
	Lag         lagStats     `json:"lag"`
	LatSchedUs  [][2]int64   `json:"lat_sched_us"`
	LatActualUs [][2]int64   `json:"lat_actual_us"`
	Drained     bool         `json:"drained"`
	DrainNs     int64        `json:"drain_ns"`
	ClientCPU   float64      `json:"client_cpu_s"`
	Stalled     bool         `json:"stalled"`
	Fail        []string     `json:"fail"`
	Loss        lossStats    `json:"loss"`
	Subscribers int          `json:"subscribers"`
}

func (r *report) exitCode() int {
	switch {
	case r.Stalled:
		return 3
	case len(r.Fail) > 0:
		return 1
	}
	return 0
}

func newReport(cfg *config) report {
	return report{
		Schema: 2, Tool: "mqtt-window-bench", Mode: "timed",
		WarmupNs: cfg.warmup.Nanoseconds(), WindowNs: cfg.duration.Nanoseconds(),
		Series:     seriesCounts{Sent: []uint64{}, Confirmed: []uint64{}, Recv: []uint64{}},
		LatSchedUs: [][2]int64{}, LatActualUs: [][2]int64{}, Fail: []string{},
		Lag: lagStats{Bound: cfg.maxLag}, Subscribers: cfg.subscribers,
	}
}

// bars exports a histogram as its Distribution() bars with Count > 0.
func bars(h *hdrhistogram.Histogram) [][2]int64 {
	out := [][2]int64{}
	for _, bar := range h.Distribution() {
		if bar.Count > 0 {
			out = append(out, [2]int64{bar.To, bar.Count})
		}
	}
	return out
}

func clientCPUSeconds() float64 {
	var usage syscall.Rusage
	if err := syscall.Getrusage(syscall.RUSAGE_SELF, &usage); err != nil {
		return 0
	}
	return time.Duration(usage.Utime.Nano() + usage.Stime.Nano()).Seconds()
}

// outcome is what the work goroutine hands back on a normal finish.
type outcome struct {
	workEnd, finished time.Time
	drained           bool
	errs              []string
}

// fill completes the report from the run's counters. stopped is when the
// work stopped (publishers done, or the stall).
func (b *bench) fill(rep *report, m *monitor, stopped time.Time) {
	if stopped.After(b.end) {
		stopped = b.end
	}
	rep.MeasuredNs = max(0, stopped.Sub(b.measureStart).Nanoseconds())
	sched := hdrhistogram.New(latencyMinMicros, latencyMaxMicros, 3)
	actual := hdrhistogram.New(latencyMinMicros, latencyMaxMicros, 3)
	var missing, duplicates, reordered, consumedInWindow, expected uint64
	for _, s := range b.subs {
		st := s.tracker.snapshot()
		missing += st.missing
		duplicates += st.duplicates
		reordered += st.reordered
		consumedInWindow += st.consumedInWindow
		expected += st.expected
		s.tracker.mergeLatency(sched, actual)
	}
	rep.LatSchedUs, rep.LatActualUs = bars(sched), bars(actual)
	sent, confirmed := b.sent.Load(), b.confirmed.Load()
	rep.Window = windowCounts{
		Published: b.sentInWindow.Load(), Confirmed: b.confirmedInWindow.Load(), Consumed: consumedInWindow,
	}
	rep.Total = totalCounts{
		Published: sent, Confirmed: confirmed, Consumed: b.consumedUnique(),
		Unconfirmed: sent - confirmed, Nacked: b.nacked.Load(),
		Duplicates: duplicates, Missing: missing, Reordered: reordered,
	}
	if !b.cfg.atMostOnce() {
		rep.Total.Lost = missing
	}
	rep.Loss = lossStats{Expected: expected, ReceivedUnique: expected - missing}
	if expected > 0 {
		rep.Loss.Fraction = float64(missing) / float64(expected)
	}
	rep.Series = seriesCounts{Sent: m.sent, Confirmed: m.confirmed, Recv: m.recv}
	if !m.sawStart {
		m.lagAtStart = b.lag()
	}
	if !m.sawEnd {
		m.lagAtEnd = b.lag()
	}
	rep.Lag.Max, rep.Lag.AtWindowStart, rep.Lag.AtWindowEnd = m.lagMax, m.lagAtStart, m.lagAtEnd
	rep.ClientCPU = clientCPUSeconds()
}

// gates are the client-side failure reasons of a finished run.
func (b *bench) gates(rep *report, drained bool) []string {
	var fail []string
	t := rep.Total
	if t.Confirmed == 0 {
		fail = append(fail, "no message was confirmed")
	}
	if t.Unconfirmed > 0 {
		fail = append(fail, fmt.Sprintf("%d published messages were never confirmed", t.Unconfirmed))
	}
	if t.Duplicates > 0 {
		fail = append(fail, fmt.Sprintf("%d duplicate deliveries", t.Duplicates))
	}
	if t.Reordered > 0 {
		fail = append(fail, fmt.Sprintf("%d deliveries out of order", t.Reordered))
	}
	if t.Lost > 0 {
		fail = append(fail, fmt.Sprintf("%d confirmed messages never delivered", t.Lost))
	}
	if !drained {
		fail = append(fail, fmt.Sprintf("subscribers did not drain within %s", b.cfg.drainTimeout))
	}
	return fail
}

func run(input *config, stdout io.Writer) report {
	cfg := *input
	rep := newReport(&cfg)
	if err := validateConfig(&cfg); err != nil {
		rep.Fail = append(rep.Fail, err.Error())
		return rep
	}
	suffix := fmt.Sprint(time.Now().UnixNano())
	if cfg.topic == "" {
		cfg.topic = "strangeq-bench/window/" + suffix
	}
	abort, cancel := context.WithCancel(context.Background())
	defer cancel()
	b := &bench{cfg: &cfg, abort: abort, published: make([]atomic.Uint64, cfg.streams())}
	pubs, mqttPubs, err := b.connect(suffix)
	defer func() {
		for _, c := range mqttPubs {
			_ = c.Close()
		}
	}()
	if err != nil {
		for _, s := range b.subs {
			_ = s.close()
		}
		rep.Fail = append(rep.Fail, err.Error())
		return rep
	}

	b.begin = time.Now()
	b.measureStart, b.end = b.begin.Add(cfg.warmup), b.begin.Add(cfg.warmup+cfg.duration)
	ioDeadline := b.end.Add(cfg.drainTimeout + 10*time.Second)
	for _, c := range mqttPubs {
		if err := c.conn.SetDeadline(ioDeadline); err != nil {
			rep.Fail = append(rep.Fail, err.Error())
			return rep
		}
	}
	for _, s := range b.subs {
		s.tracker = newDeliveryTracker(len(b.published), b.measureStart, b.end, cfg.atMostOnce())
		go b.receive(s)
	}
	m := startMonitor(b, stdout)
	done := make(chan outcome, 1)
	go func() { done <- b.work(pubs) }()

	select {
	case out := <-done:
		m.stop()
		b.fill(&rep, m, out.workEnd)
		rep.Drained, rep.DrainNs = out.drained, out.finished.Sub(out.workEnd).Nanoseconds()
		rep.Fail = append(append(rep.Fail, out.errs...), b.gates(&rep, out.drained)...)
	case reason := <-m.stalled:
		stalledAt := time.Now()
		m.stop()
		cancel()
		for _, c := range mqttPubs {
			_ = c.Close()
		}
		for _, s := range b.subs {
			s.abandon()
		}
		b.fill(&rep, m, stalledAt)
		rep.Stalled = true
		rep.Fail = append(rep.Fail, reason)
	}
	return rep
}

// connect opens every subscriber (b.subs) and publisher. mqttPubs are the
// publishers' MQTT connections, for deadlines and close.
func (b *bench) connect(suffix string) (pubs []publisher, mqttPubs []*client, err error) {
	cfg := b.cfg
	for i := range cfg.subscribers {
		s, err := b.openSubscriber(i, suffix)
		if err != nil {
			return nil, nil, fmt.Errorf("connect subscriber %d: %w", i, err)
		}
		b.subs = append(b.subs, s)
	}
	if cfg.pubTransport == "http" {
		for stream := range len(b.published) {
			pubs = append(pubs, newHTTPPublisher(b, uint64(stream)))
		}
		return pubs, nil, nil
	}
	for i := range cfg.publishers {
		c, err := dialClient(cfg.pubTransport, cfg.pubEndpoint, cfg.wsPath,
			fmt.Sprintf("mqtt-window-pub-%d-%s", i, suffix), 0)
		if err != nil {
			return nil, mqttPubs, fmt.Errorf("connect publisher %d: %w", i, err)
		}
		mqttPubs = append(mqttPubs, c)
		if cfg.window > int(c.receiveMaximum) {
			return nil, mqttPubs, fmt.Errorf("publisher %d: broker Receive Maximum %d is below requested window %d",
				i, c.receiveMaximum, cfg.window)
		}
		pubs = append(pubs, newMQTTPublisher(b, c, uint64(i)))
	}
	return pubs, mqttPubs, nil
}

// work runs the publishers, then drains and ends every subscriber.
func (b *bench) work(pubs []publisher) outcome {
	errs := make([]error, len(pubs))
	var wg sync.WaitGroup
	for i, p := range pubs {
		wg.Add(1)
		go func() {
			defer wg.Done()
			errs[i] = p.run()
		}()
	}
	wg.Wait()
	out := outcome{workEnd: time.Now()}
	expected := make([]uint64, len(pubs))
	for i, p := range pubs {
		expected[i] = p.ackedPrefix()
		if errs[i] != nil {
			out.errs = append(out.errs, fmt.Sprintf("publisher %d: %v", i, errs[i]))
		}
	}
	for _, s := range b.subs {
		s.tracker.setExpected(expected)
	}
	out.drained = b.awaitDrain(out.workEnd)
	out.finished = time.Now()
	for i, s := range b.subs {
		if err := s.stop(); err != nil {
			out.errs = append(out.errs, fmt.Sprintf("subscriber %d close: %v", i, err))
		}
		if s.err != nil {
			out.errs = append(out.errs, fmt.Sprintf("subscriber %d: %v", i, s.err))
		}
	}
	return out
}

func main() {
	cfg := config{}
	flag.Usage = func() {
		fmt.Fprintf(flag.CommandLine.Output(), "Usage: %s [flags]\n", os.Args[0])
		fmt.Fprintln(flag.CommandLine.Output(),
			"MQTT 5 QoS 1 publishers with an in-flight window, fanned out to every subscriber.")
		fmt.Fprintln(flag.CommandLine.Output(),
			"Credentials (MQTT, HTTP Basic): MQTT_BENCH_USERNAME and MQTT_BENCH_PASSWORD.")
		fmt.Fprintln(flag.CommandLine.Output(),
			"stdout: [Ns] progress lines, then BENCH_JSON {...}. Exit 0 ok, 1 failed, 3 stalled.")
		flag.PrintDefaults()
	}
	flag.StringVar(&cfg.endpoint, "endpoint", "127.0.0.1:1883", "host:port of the MQTT listener (TCP, or WebSocket with -transport ws)")
	flag.StringVar(&cfg.transport, "transport", "tcp", "default transport of both sides: tcp or ws")
	flag.StringVar(&cfg.wsPath, "ws-path", "/mqtt", "WebSocket path")
	flag.StringVar(&cfg.pubTransport, "pub-transport", "", "publisher transport: tcp, ws or http (default -transport)")
	flag.StringVar(&cfg.pubEndpoint, "pub-endpoint", "", "publisher host:port (default -endpoint)")
	flag.StringVar(&cfg.httpAPI, "http-api", "strangeq", "HTTP publish API: strangeq (POST /publish) or rabbitmq-mgmt (POST /api/exchanges/%2F/amq.topic/publish)")
	flag.StringVar(&cfg.subTransport, "sub-transport", "", "subscriber transport: tcp, ws or sse (default -transport)")
	flag.StringVar(&cfg.subEndpoint, "sub-endpoint", "", "subscriber host:port (default -endpoint)")
	flag.IntVar(&cfg.subQoS, "sub-qos", 1, "MQTT subscription QoS: 1, or 0 (at-most-once: loss is reported, not failed)")
	flag.IntVar(&cfg.subscribers, "subscribers", 1, "subscribers; each must receive every message")
	flag.StringVar(&cfg.topic, "topic", "", "topic (default: unique per run)")
	flag.DurationVar(&cfg.duration, "duration", 5*time.Second, "measurement window")
	flag.DurationVar(&cfg.warmup, "warmup", 2*time.Second, "warm-up before the window")
	flag.DurationVar(&cfg.drainTimeout, "drain-timeout", 25*time.Second, "maximum subscriber drain time")
	flag.DurationVar(&cfg.stall, "stall-timeout", 0, "fail with exit 3 after this long without a confirm or delivery (0 is off)")
	flag.IntVar(&cfg.publishers, "publishers", 1, "publishers")
	flag.IntVar(&cfg.window, "window", 16, "in-flight PUBLISHes per MQTT publisher; keep-alive connections per HTTP publisher")
	flag.IntVar(&cfg.size, "size", 1024, "message bytes, including the 32-byte stream/sequence/scheduled/sent header")
	flag.IntVar(&cfg.rate, "rate", 0, "aggregate offered messages/second (0 is unlimited)")
	flag.IntVar(&cfg.maxLag, "max-lag", 0, "publishers pause while acked - received exceeds this (0 is off)")
	flag.BoolVar(&cfg.randomBody, "random-body", false, "send and verify pseudorandom bodies, filled once per run (16 MiB ring, at most 256 bodies)")
	flag.Parse()

	rep := run(&cfg, os.Stdout)
	for _, reason := range rep.Fail {
		fmt.Fprintln(os.Stderr, "mqtt-window-bench:", reason)
	}
	line, err := json.Marshal(rep)
	if err != nil {
		fmt.Fprintln(os.Stderr, "mqtt-window-bench:", err)
		os.Exit(1)
	}
	fmt.Printf("BENCH_JSON %s\n", line)
	os.Exit(rep.exitCode())
}
