package main

import (
	"context"
	"io"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"
)

// ackRecorder is an amqp.Acknowledger that records every ack.
type ackRecorder struct {
	mu   sync.Mutex
	acks []ackCall
}

type ackCall struct {
	tag      uint64
	multiple bool
}

func (a *ackRecorder) Ack(tag uint64, multiple bool) error {
	a.mu.Lock()
	a.acks = append(a.acks, ackCall{tag, multiple})
	a.mu.Unlock()
	return nil
}
func (a *ackRecorder) Nack(uint64, bool, bool) error { return nil }
func (a *ackRecorder) Reject(uint64, bool) error     { return nil }

func (a *ackRecorder) calls() []ackCall {
	a.mu.Lock()
	defer a.mu.Unlock()
	return append([]ackCall(nil), a.acks...)
}

// feed runs consumeLoop over n deliveries (tags 1..n), then cancels the
// consumer, and returns the acks it sent.
func feed(t *testing.T, n int, autoAck bool, multiAck int) ([]ackCall, *stats) {
	t.Helper()
	rec := &ackRecorder{}
	st := newStats()
	msgs := make(chan amqp.Delivery, n)
	for i := 1; i <= n; i++ {
		msgs <- amqp.Delivery{Acknowledger: rec, DeliveryTag: uint64(i)}
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		consumeLoop(ctx, msgs, autoAck, multiAck, 0, st)
		close(done)
	}()
	deadline := time.Now().Add(5 * time.Second)
	for st.consumed.Load() < int64(n) && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	cancel()
	<-done
	return rec.calls(), st
}

func TestConsumeLoopPerMessageAck(t *testing.T) {
	acks, st := feed(t, 5, false, 1)
	if st.consumed.Load() != 5 || len(acks) != 5 {
		t.Fatalf("consumed=%d acks=%v, want 5 single acks", st.consumed.Load(), acks)
	}
	for i, a := range acks {
		if a.multiple || a.tag != uint64(i+1) {
			t.Fatalf("ack %d = %+v, want single ack of tag %d", i, a, i+1)
		}
	}
}

func TestConsumeLoopAutoAckNeverAcks(t *testing.T) {
	acks, st := feed(t, 50, true, 1)
	if st.consumed.Load() != 50 {
		t.Fatalf("consumed=%d, want 50", st.consumed.Load())
	}
	if len(acks) != 0 {
		t.Fatalf("autoack sent %d acks, want 0", len(acks))
	}
}

func TestConsumeLoopMultiAckCadenceAndRemainder(t *testing.T) {
	acks, _ := feed(t, 10, false, 4)
	want := []ackCall{{4, true}, {8, true}, {10, true}} // two full groups, remainder at stop
	if len(acks) != len(want) {
		t.Fatalf("acks=%v, want %v", acks, want)
	}
	for i := range want {
		if acks[i] != want[i] {
			t.Fatalf("acks=%v, want %v", acks, want)
		}
	}
}

func TestConsumeLoopMultiAckNoRemainderWhenAligned(t *testing.T) {
	acks, _ := feed(t, 8, false, 4)
	if len(acks) != 2 || acks[1] != (ackCall{8, true}) {
		t.Fatalf("acks=%v, want multiple acks of 4 and 8 only", acks)
	}
}

func TestValidate(t *testing.T) {
	ok := benchConfig{producers: 1, consumers: 1, prefetch: 100, multiAck: 1, queues: 1}
	cases := []struct {
		name string
		mod  func(*benchConfig)
		bad  bool
	}{
		{"defaults", func(*benchConfig) {}, false},
		{"multiack equals prefetch", func(c *benchConfig) { c.multiAck = 100 }, false},
		{"multiack above prefetch", func(c *benchConfig) { c.multiAck = 101 }, true},
		{"multiack zero", func(c *benchConfig) { c.multiAck = 0 }, true},
		{"unlimited prefetch", func(c *benchConfig) { c.prefetch = 0; c.multiAck = 500 }, false},
		{"negative rate", func(c *benchConfig) { c.rate = -1 }, true},
		{"negative prefill", func(c *benchConfig) { c.prefill = -1 }, true},
		{"prefill without consumers", func(c *benchConfig) { c.prefill = 10; c.consumers = 0 }, true},
		{"prefill without producers", func(c *benchConfig) { c.prefill = 10; c.producers = 0 }, true},
		{"prefill ok", func(c *benchConfig) { c.prefill = 10 }, false},
	}
	for _, tc := range cases {
		c := ok
		tc.mod(&c)
		if err := c.validate(); (err != nil) != tc.bad {
			t.Errorf("%s: validate() = %v, want error=%v", tc.name, err, tc.bad)
		}
	}
}

func TestMedianExcludingEnds(t *testing.T) {
	cases := []struct {
		in   []int64
		want int64
	}{
		{nil, 0},
		{[]int64{7}, 7},
		{[]int64{1, 9}, 9},
		{[]int64{1000, 5, 6, 7, 1}, 6}, // 1000 and 1 are the ends
		{[]int64{0, 30, 10, 20, 0}, 20},
	}
	for _, tc := range cases {
		if got := medianExcludingEnds(tc.in); got != tc.want {
			t.Errorf("median(%v) = %d, want %d", tc.in, got, tc.want)
		}
	}
}

const deadURL = "amqp://guest:guest@127.0.0.1:1/"

func TestRunExitCodes(t *testing.T) {
	t.Run("unreachable broker fails the run", func(t *testing.T) {
		code := run([]string{"-url", deadURL, "-duration", "200ms", "-drain-timeout", "100ms"})
		if code != 1 {
			t.Fatalf("exit code %d, want 1 when no producer or consumer could connect", code)
		}
	})
	t.Run("unreachable broker fails prefill", func(t *testing.T) {
		if code := run([]string{"-url", deadURL, "-prefill", "10", "-duration", "200ms"}); code != 1 {
			t.Fatalf("exit code %d, want 1", code)
		}
	})
	t.Run("multiack above prefetch", func(t *testing.T) {
		if code := run([]string{"-url", deadURL, "-multiack", "101"}); code != 2 {
			t.Fatalf("exit code %d, want 2", code)
		}
	})
	t.Run("unknown flag", func(t *testing.T) {
		if code := run([]string{"-nope"}); code != 2 {
			t.Fatalf("exit code %d, want 2", code)
		}
	})
	t.Run("lost messages fail the run", func(t *testing.T) {
		url, stop := startEmbeddedServer(t)
		defer stop()
		var code int
		out := captureStdout(t, func() {
			// No consumer: every confirmed publish is still queued at the drain deadline.
			code = run([]string{"-url", url, "-queue", "flags-lost", "-consumers", "0", "-confirm",
				"-duration", "200ms", "-drain-timeout", "200ms", "-size", "64"})
		})
		if code != 1 {
			t.Fatalf("exit code %d, want 1 when messages are lost:\n%s", code, out)
		}
		if !strings.Contains(out, "FAIL: ") || !strings.Contains(out, "lost") || strings.Contains(out, "Lost      : 0 ") {
			t.Fatalf("no loss failure reported:\n%s", out)
		}
	})
	t.Run("healthy run", func(t *testing.T) {
		url, stop := startEmbeddedServer(t)
		defer stop()
		code := run([]string{"-url", url, "-queue", "flags-ok", "-duration", "300ms", "-drain-timeout", "5s", "-size", "64"})
		if code != 0 {
			t.Fatalf("exit code %d, want 0", code)
		}
	})
}

func TestSetupFailuresCounted(t *testing.T) {
	st := newStats()
	cfg := benchConfig{url: deadURL, queue: "q", size: 8, prefetch: 1, multiAck: 1, confirmGrace: time.Second}
	pl := cfg.plan()
	runProducer(context.Background(), &cfg, &pl, 0, nil, st, nil)
	runConsumer(context.Background(), &cfg, &pl, 0, consSource, nil, st, nil)
	if got := st.setupFailures.Load(); got != 2 {
		t.Fatalf("setupFailures=%d, want 2", got)
	}
}

func TestBenchmarkStartSetupFailureDoesNotStrandReadyWorker(t *testing.T) {
	start := newBenchmarkStart(2)
	waiterDone := make(chan bool, 1)
	go func() {
		waiterDone <- start.readyAndWait(context.Background())
	}()

	// A worker that fails during setup reports readiness through its deferred
	// path instead of waiting at the start gate.
	start.ready.Done()
	start.ready.Wait()
	start.release()

	select {
	case ok := <-waiterDone:
		if !ok {
			t.Fatal("ready worker did not observe benchmark start")
		}
	case <-time.After(time.Second):
		t.Fatal("ready worker remained blocked after peer setup failure")
	}
}

func TestRatePacesProducer(t *testing.T) {
	url, stop := startEmbeddedServer(t)
	defer stop()
	for _, confirm := range []bool{false, true} {
		cfg := benchConfig{
			url: url, queue: "flags-rate", durable: true, producers: 1, consumers: 0, size: 64, prefetch: 100, outstanding: 100,
			duration: 2 * time.Second, confirmGrace: 5 * time.Second, drainTimeout: 100 * time.Millisecond,
			confirm: confirm, multiAck: 1, rate: 500,
		}
		st := newStats()
		runBenchmark(context.Background(), cfg, st)
		got := st.published.Load()
		if got < 900 || got > 1100 { // 500/s for 2 s, +-10%
			t.Errorf("confirm=%v: published %d in 2s at -rate 500, want 900..1100", confirm, got)
		}
	}
}

func TestMaxMessagesIsExactWithManyProducers(t *testing.T) {
	url, stop := startEmbeddedServer(t)
	defer stop()
	for _, confirm := range []bool{false, true} {
		cfg := benchConfig{
			url: url, queue: "flags-exact", durable: true, producers: 4, consumers: 0, size: 64, prefetch: 100, outstanding: 100,
			duration: 10 * time.Second, confirmGrace: 5 * time.Second, drainTimeout: 100 * time.Millisecond,
			confirm: confirm, multiAck: 1, maxMessages: 1000,
		}
		st := newStats()
		runBenchmark(context.Background(), cfg, st)
		if got := st.published.Load(); got != 1000 {
			t.Errorf("confirm=%v: published %d, want exactly 1000", confirm, got)
		}
	}
}

// captureStdout runs f and returns what it printed to stdout.
func captureStdout(t *testing.T, f func()) string {
	t.Helper()
	old := os.Stdout
	r, w, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	os.Stdout = w
	out := make(chan string)
	go func() {
		b, _ := io.ReadAll(r)
		out <- string(b)
	}()
	f()
	os.Stdout = old
	_ = w.Close()
	return <-out
}

func queueDepth(t *testing.T, url, queue string) int {
	t.Helper()
	conn, err := amqp.Dial(url)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	ch, err := conn.Channel()
	if err != nil {
		t.Fatal(err)
	}
	q, err := ch.QueueDeclarePassive(queue, false, false, false, false, nil)
	if err != nil {
		t.Fatal(err)
	}
	return q.Messages
}

func TestPrefillStatsExcludePublicationsBeforeConsumption(t *testing.T) {
	const prefilled = 3000
	st := newStats()
	st.published.Store(prefilled)
	st.consumed.Store(10)
	var series recvSeries
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	output := captureStdout(t, func() {
		done := make(chan struct{})
		go func() {
			defer close(done)
			printPerSecondStats(ctx, st, &series, prefilled)
		}()
		for len(series.snapshot()) == 0 && ctx.Err() == nil {
			time.Sleep(10 * time.Millisecond)
		}
		cancel()
		<-done
	})
	if !strings.Contains(output, "sent: 0/s  recv: 10/s") {
		t.Fatalf("want consume rates that exclude prefill publications, got:\n%s", output)
	}
}

func TestPrefillConsumeOnly(t *testing.T) {
	url, stop := startEmbeddedServer(t)
	defer stop()
	for i, extra := range [][]string{{}, {"-autoack"}, {"-multiack", "32"}} {
		queue := "flags-prefill-" + string(rune('a'+i))
		args := append([]string{"-url", url, "-queue", queue, "-prefill", "3000", "-producers", "3",
			"-size", "64", "-duration", "30s"}, extra...)
		var code int
		out := captureStdout(t, func() { code = run(args) })
		if code != 0 {
			t.Fatalf("%v: exit %d, output:\n%s", extra, code, out)
		}
		pi := strings.Index(out, "Prefilled : 3000 messages")
		ci := strings.Index(out, "Consume-only : 3000 in ")
		if pi < 0 || ci < 0 || pi > ci {
			t.Fatalf("%v: want 'Prefilled' before 'Consume-only : 3000 in', got:\n%s", extra, out)
		}
		if !strings.Contains(out, "Median recv  :") {
			t.Fatalf("%v: no median line:\n%s", extra, out)
		}
		if strings.Contains(out, "sent: ") && !strings.Contains(out, "sent: 0/s") {
			t.Fatalf("%v: producers still sending during the consume phase:\n%s", extra, out)
		}
		time.Sleep(200 * time.Millisecond) // let the broker see the consumer close
		// Every message was consumed, so anything still in the queue was requeued
		// when the consumer closed with its last acks unprocessed: at most one
		// prefetch window. Autoack has no acks to lose, so it must be empty.
		max := 100
		if len(extra) > 0 && extra[0] == "-autoack" {
			max = 0
		}
		if d := queueDepth(t, url, queue); d > max {
			t.Fatalf("%v: queue depth %d after consuming everything, want <= %d (acks not sent?)", extra, d, max)
		}
	}
}

func TestPrefillFailsWhenNotAllConsumed(t *testing.T) {
	url, stop := startEmbeddedServer(t)
	defer stop()
	cfg := benchConfig{
		url: url, queue: "flags-short", durable: true, producers: 1, consumers: 1, size: 64, prefetch: 100, outstanding: 1000,
		duration: 300 * time.Millisecond, confirmGrace: 5 * time.Second, multiAck: 1, prefill: 2000,
		consumerDelay: 20 * time.Millisecond,
	}
	var code int
	out := captureStdout(t, func() { code = runPrefillMode(context.Background(), cfg, newStats()) })
	if code != 1 || !strings.Contains(out, "FAIL: consumed") {
		t.Fatalf("exit %d, want 1 with a consumed-short FAIL line:\n%s", code, out)
	}
}

func TestPrefillFailsOnPrefillError(t *testing.T) {
	cfg := benchConfig{
		url: deadURL, queue: "q", producers: 1, consumers: 1, size: 64, prefetch: 100, outstanding: 10,
		duration: time.Second, confirmGrace: time.Second, multiAck: 1, prefill: 10,
	}
	var code int
	out := captureStdout(t, func() { code = runPrefillMode(context.Background(), cfg, newStats()) })
	if code != 1 || !strings.Contains(out, "FAIL: prefill") {
		t.Fatalf("exit %d, want 1 with a prefill FAIL line:\n%s", code, out)
	}
}
