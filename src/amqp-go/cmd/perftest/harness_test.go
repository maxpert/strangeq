package main

import (
	"bytes"
	"compress/flate"
	"context"
	"crypto/sha256"
	"github.com/maxpert/amqp-go/config"
	"strconv"
	"strings"
	"testing"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"
)

func TestQueueNames(t *testing.T) {
	if got := queueNames("q", 1); len(got) != 1 || got[0] != "q" {
		t.Fatalf("n=1: %v, want [q]", got)
	}
	got := queueNames("q", 3)
	if strings.Join(got, ",") != "q-1,q-2,q-3" {
		t.Fatalf("n=3: %v", got)
	}
}

func TestPlanLayout(t *testing.T) {
	p := benchConfig{queue: "q", queues: 2, dlx: true, durable: true}.plan()
	if strings.Join(p.dlqs, ",") != "q-dlq-1,q-dlq-2" || p.exchange != "" || p.routingKey(1) != "q-2" {
		t.Fatalf("dlx plan: %+v", p)
	}
	f := benchConfig{queue: "q", queues: 3, fanout: true}.plan()
	if f.exchange != "q-fanout" || f.routingKey(2) != "" || f.copies() != 3 {
		t.Fatalf("fanout plan: %+v", f)
	}
	f = benchConfig{queue: "q", queues: 3, fanout: true, exchange: "x"}.plan()
	if f.exchange != "x" {
		t.Fatalf("explicit -exchange must win: %+v", f)
	}
	if d := (benchConfig{queue: "q"}).plan(); d.copies() != 1 || d.exchange != "" || d.dlqs != nil {
		t.Fatalf("default plan changed: %+v", d)
	}
}

func TestRoundRobinSpread(t *testing.T) {
	p := benchConfig{queue: "q", queues: 4}.plan()
	count := map[string]int{}
	for i := 0; i < 10; i++ {
		count[p.queues[i%len(p.queues)]]++
	}
	if count["q-1"] != 3 || count["q-2"] != 3 || count["q-3"] != 2 || count["q-4"] != 2 {
		t.Fatalf("spread of 10 over 4: %v", count)
	}
}

func TestIsPersistent(t *testing.T) {
	yes, no := true, false
	cases := []struct {
		durable bool
		p       *bool
		want    bool
	}{
		{false, nil, false}, {true, nil, true}, {true, &no, false}, {false, &yes, true},
	}
	for _, c := range cases {
		if got := (benchConfig{durable: c.durable, persistent: c.p}).isPersistent(); got != c.want {
			t.Errorf("durable=%v persistent=%v: %v, want %v", c.durable, c.p, got, c.want)
		}
	}
}

func TestValidateHarnessFlags(t *testing.T) {
	ok := benchConfig{producers: 4, consumers: 4, prefetch: 100, multiAck: 1, queues: 1, confirm: true, durable: true}
	cases := []struct {
		name string
		mod  func(*benchConfig)
		bad  bool
	}{
		{"zero queues", func(c *benchConfig) { c.queues = 0 }, true},
		{"bad body", func(c *benchConfig) { c.body = "x" }, true},
		{"random body", func(c *benchConfig) { c.body = "random" }, false},
		{"bad role", func(c *benchConfig) { c.role = "both" }, true},
		{"few producers", func(c *benchConfig) { c.queues = 5 }, true},
		{"few consumers", func(c *benchConfig) { c.queues = 3; c.consumers = 2 }, true},
		{"few consumers but producer role", func(c *benchConfig) { c.queues = 3; c.consumers = 2; c.role = roleProducer }, false},
		{"no consumers, one queue (legacy)", func(c *benchConfig) { c.consumers = 0 }, false},
		{"dlx", func(c *benchConfig) { c.dlx = true }, false},
		{"dlx needs durable", func(c *benchConfig) { c.dlx = true; c.durable = false }, true},
		{"dlx needs confirm", func(c *benchConfig) { c.dlx = true; c.confirm = false }, true},
		{"dlx consumer-only needs no confirm", func(c *benchConfig) { c.dlx = true; c.confirm = false; c.role = roleConsumer }, false},
		{"dlx rejects autoack", func(c *benchConfig) { c.dlx = true; c.autoAck = true }, true},
		{"few dlq consumers", func(c *benchConfig) { c.dlx = true; c.queues = 4; c.dlqConsumers = 2 }, true},
		{"negative dlq consumers", func(c *benchConfig) { c.dlqConsumers = -1 }, true},
		{"prefill with role", func(c *benchConfig) { c.prefill = 5; c.role = roleProducer }, true},
		{"prefill with dlx", func(c *benchConfig) { c.prefill = 5; c.dlx = true }, true},
	}
	for _, tc := range cases {
		c := ok
		tc.mod(&c)
		if err := c.validate(); (err != nil) != tc.bad {
			t.Errorf("%s: validate() = %v, want error=%v", tc.name, err, tc.bad)
		}
	}
}

func TestRunRejectsBadHarnessFlags(t *testing.T) {
	for _, args := range [][]string{
		{"-queues", "0"}, {"-body", "x"}, {"-role", "x"}, {"-dlx"}, {"-dlx", "-durable"},
	} {
		if code := run(append([]string{"-url", deadURL}, args...)); code != 2 {
			t.Errorf("%v: exit %d, want 2", args, code)
		}
	}
}

func TestRandomBodyUniqueAndHighEntropy(t *testing.T) {
	for _, tc := range []struct{ size, n int }{{1024, 20000}, {65536, 3*256 + 7}} {
		b := newBodySource(true, tc.size)
		seen := map[[sha256.Size]byte]struct{}{}
		var all bytes.Buffer
		for i := 0; i < tc.n; i++ {
			body := b.next()
			if len(body) != tc.size {
				t.Fatalf("size %d: body length %d", tc.size, len(body))
			}
			seen[sha256.Sum256(body)] = struct{}{}
			if all.Len() < 256<<10 {
				all.Write(body)
			}
		}
		if len(seen) != tc.n {
			t.Fatalf("size %d: %d distinct bodies of %d", tc.size, len(seen), tc.n)
		}
		var fl bytes.Buffer
		w, _ := flate.NewWriter(&fl, flate.BestCompression)
		_, _ = w.Write(all.Bytes())
		_ = w.Close()
		if ratio := float64(fl.Len()) / float64(all.Len()); ratio < 0.99 {
			t.Fatalf("size %d: deflate ratio %.3f: body is compressible, not high-entropy", tc.size, ratio)
		}
		var hist [256]int
		for _, c := range all.Bytes()[:200<<10] {
			hist[c]++
		}
		exp := float64(200<<10) / 256
		var chi float64
		for _, h := range hist {
			d := float64(h) - exp
			chi += d * d / exp
		}
		if chi < 150 || chi > 400 { // 255 dof; wide band, catches constant or skewed bytes
			t.Fatalf("size %d: chi-square %.0f outside 150..400", tc.size, chi)
		}
	}
	if other := newBodySource(true, 1024).next(); bytes.Equal(other, newBodySource(true, 1024).next()) {
		t.Fatal("two producers share a stream")
	}
}

// A random body is filled once per producer and only stamped per message
// (ChaCha8 fills 64 KiB in about 32 us, half a 14k msg/s publisher's time): a
// body 256 messages later differs from it only in the message count it carries
// after the two send times.
func TestRandomBodyIsStampedNotRefilled(t *testing.T) {
	const size, ring = 65536, 256
	b := newBodySource(true, size)
	first := bytes.Clone(b.next())
	for i := 1; i < ring; i++ {
		b.next()
	}
	again := b.next()
	if !bytes.Equal(first[actualStampBytes+8:], again[actualStampBytes+8:]) {
		t.Fatal("message 256 refilled its body: every message pays a ChaCha8 fill")
	}
	if bytes.Equal(first[actualStampBytes:actualStampBytes+8], again[actualStampBytes:actualStampBytes+8]) {
		t.Fatal("message 256 carries the same count as message 0")
	}
}

func TestDefaultBodyUnchanged(t *testing.T) {
	b := newBodySource(false, 64)
	zero := make([]byte, 64)
	for i := 0; i < 2; i++ {
		if !bytes.Equal(b.next(), zero) {
			t.Fatal("default body must stay zero-filled")
		}
	}
}

func TestReconciler(t *testing.T) {
	r := newReconciler(2)
	for seq := uint64(1); seq <= 100; seq++ {
		r.confirm(0, seq)
		r.confirm(1, seq)
	}
	for seq := uint64(1); seq <= 100; seq++ {
		if seq != 7 { // producer 0 loses seq 7
			r.deliver(messageID(0, seq))
		}
		r.deliver(messageID(1, seq))
	}
	r.deliver(messageID(1, 5))   // duplicate
	r.deliver(messageID(1, 500)) // delivered, never confirmed
	r.deliver("other-run-1-1")   // foreign
	r.deliver("")                // foreign
	r.deliver(perftestRunID + "-9-1")
	got := r.result()
	want := reconcileResult{confirmed: 200, reached: 200 - 1 + 1, missing: 1, unexpected: 1, duplicates: 1, foreign: 3}
	if got != want {
		t.Fatalf("result %+v, want %+v", got, want)
	}
	if r.seen[0].add(7) {
		t.Fatal("seq 7 should not have been seen")
	}
	if r.result().missing != 0 {
		t.Fatal("late delivery must clear missing")
	}
}

func TestSeqSetGrowsAndReportsRepeats(t *testing.T) {
	var s seqSet
	for _, seq := range []uint64{0, 63, 64, 1 << 20} {
		if s.add(seq) || !s.add(seq) {
			t.Fatalf("seq %d: first add must be new, second a repeat", seq)
		}
	}
}

func harnessCfg(url, queue string) benchConfig {
	return benchConfig{
		url: url, queue: queue, size: 64, prefetch: 100, outstanding: 100, queues: 1,
		duration: 2 * time.Second, confirmGrace: 10 * time.Second, drainTimeout: 20 * time.Second, multiAck: 1,
		producers: 1, consumers: 1, durable: true,
	}
}

func TestQueuesSpreadAcrossQueues(t *testing.T) {
	url, stop := startEmbeddedServer(t)
	defer stop()
	cfg := harnessCfg(url, "h-spread")
	cfg.queues, cfg.producers, cfg.consumers, cfg.rate, cfg.confirm = 3, 3, 0, 200, true
	cfg.duration, cfg.drainTimeout = time.Second, 100*time.Millisecond
	st := newStats()
	newBench(cfg, st).runTimed(context.Background())
	total := 0
	for _, q := range []string{"h-spread-1", "h-spread-2", "h-spread-3"} {
		d := queueDepth(t, url, q)
		total += d
		if d < 120 || d > 260 { // one producer at 200/s for 1 s
			t.Errorf("%s depth %d, want ~200", q, d)
		}
	}
	if int64(total) != st.confirmed.Load() {
		t.Errorf("queues hold %d, confirmed %d", total, st.confirmed.Load())
	}
}

func TestRoleProducerThenConsumer(t *testing.T) {
	url, stop := startEmbeddedServer(t)
	defer stop()
	cfg := harnessCfg(url, "h-role")
	cfg.role, cfg.maxMessages, cfg.consumers = roleProducer, 500, 5
	cfg.drainTimeout = 100 * time.Millisecond // consumers must be ignored
	st := newStats()
	var res benchResult
	out := captureStdout(t, func() { res = newBench(cfg, st).runTimed(context.Background()); printSummary(res, false, st) })
	if st.consumed.Load() != 0 || st.published.Load() != 500 || res.lost != 0 {
		t.Fatalf("producer role: consumed %d published %d lost %d", st.consumed.Load(), st.published.Load(), res.lost)
	}
	if !strings.Contains(out, "Published : 500") || strings.Contains(out, "Consumed") || strings.Contains(out, "Lost") {
		t.Fatalf("producer summary:\n%s", out)
	}
	if d := queueDepth(t, url, "h-role"); d != 500 {
		t.Fatalf("depth %d, want 500", d)
	}

	cfg.role, cfg.producers, cfg.maxMessages, cfg.duration = roleConsumer, 5, 0, 2*time.Second // producers must be ignored
	st = newStats()
	out = captureStdout(t, func() { res = newBench(cfg, st).runTimed(context.Background()); printSummary(res, false, st) })
	if st.published.Load() != 0 || st.consumed.Load() != 500 {
		t.Fatalf("consumer role: published %d consumed %d, want 0/500", st.published.Load(), st.consumed.Load())
	}
	if !strings.Contains(out, "Consumed  : 500") || strings.Contains(out, "Published") || strings.Contains(out, "Lost") {
		t.Fatalf("consumer summary:\n%s", out)
	}
}

func TestPersistentIndependentOfDurable(t *testing.T) {
	// The -durable=false cases declare non-durable, non-exclusive queues, which
	// need deprecated_features.permit.transient_nonexcl_queues, as on RabbitMQ.
	url, stop := startEmbeddedServer(t, func(c *config.AMQPConfig) { c.DeprecatedFeatures.Permit.TransientNonexclQueues = true })
	defer stop()
	yes, no := true, false
	for _, tc := range []struct {
		queue            string
		durable          bool
		persistent       *bool
		wantDeliveryMode uint8
	}{
		{"h-pers-a", true, &no, amqp.Transient},
		{"h-pers-b", false, &yes, amqp.Persistent},
		{"h-pers-c", true, nil, amqp.Persistent},
		{"h-pers-d", false, nil, amqp.Transient},
	} {
		cfg := harnessCfg(url, tc.queue)
		cfg.role, cfg.maxMessages, cfg.durable, cfg.persistent = roleProducer, 1, tc.durable, tc.persistent
		newBench(cfg, newStats()).runTimed(context.Background())
		conn, err := amqp.Dial(url)
		if err != nil {
			t.Fatal(err)
		}
		ch, _ := conn.Channel()
		msg, ok, err := ch.Get(tc.queue, true)
		if err != nil || !ok {
			t.Fatalf("%s: get: ok=%v err=%v", tc.queue, ok, err)
		}
		if msg.DeliveryMode != tc.wantDeliveryMode {
			t.Errorf("%s: delivery mode %d, want %d", tc.queue, msg.DeliveryMode, tc.wantDeliveryMode)
		}
		conn.Close()
	}
}

func TestFanoutDeliversToEveryQueue(t *testing.T) {
	url, stop := startEmbeddedServer(t)
	defer stop()
	cfg := harnessCfg(url, "h-fan")
	cfg.fanout, cfg.queues, cfg.producers, cfg.consumers, cfg.maxMessages, cfg.confirm = true, 3, 3, 3, 200, true
	st := newStats()
	res := newBench(cfg, st).runTimed(context.Background())
	if res.published != 200 || res.target != 600 || res.delivered != 600 || res.lost != 0 {
		t.Fatalf("fanout result %+v, want published 200, target/delivered 600, lost 0", res)
	}
}

func TestDeadLetterRunReconciles(t *testing.T) {
	url, stop := startEmbeddedServer(t)
	defer stop()
	var code int
	out := captureStdout(t, func() {
		code = run([]string{"-url", url, "-queue", "h-dlx", "-queues", "2", "-producers", "2", "-consumers", "2",
			"-dlq-consumers", "2", "-dlx", "-durable", "-confirm", "-body", "random", "-size", "256",
			"-rate", "100", "-duration", "2s", "-drain-timeout", "30s"})
	})
	if code != 0 {
		t.Fatalf("exit %d:\n%s", code, out)
	}
	if !strings.Contains(out, "confirmed: ") || !strings.Contains(out, "rejected: ") || !strings.Contains(out, "recv: ") {
		t.Fatalf("no dlx per-second series:\n%s", out)
	}
	if !strings.Contains(out, "missing 0,") || !strings.Contains(out, "Rejected  :") {
		t.Fatalf("no clean reconcile line:\n%s", out)
	}
	if strings.Contains(out, "confirmed 0,") {
		t.Fatalf("nothing was confirmed:\n%s", out)
	}
}

func TestQueueTypeValidation(t *testing.T) {
	for qt, bad := range map[string]bool{"": false, "classic": false, "quorum": false, "stream": false, "lazy": true} {
		c := benchConfig{producers: 1, consumers: 1, prefetch: 100, multiAck: 1, queues: 1, durable: true, queueType: qt}
		if err := c.validate(); (err != nil) != bad {
			t.Errorf("queue-type %q: %v, want error=%v", qt, err, bad)
		}
	}
}

func TestQueueTypeArgs(t *testing.T) {
	if (benchConfig{queue: "q"}).plan().typeArgs() != nil {
		t.Fatal("default must send no x-queue-type")
	}
	for _, qt := range []string{"quorum", "stream"} {
		if a := (benchConfig{queue: "q", queueType: qt}).plan().typeArgs(); a["x-queue-type"] != qt || len(a) != 1 {
			t.Fatalf("%s args %v", qt, a)
		}
	}
}

// BenchmarkBodySource is the producer's per-message body cost: the stamp of a
// ring body. A per-message ChaCha8 fill of 64 KiB cost about 32 us here.
func BenchmarkBodySource(b *testing.B) {
	for _, size := range []int{1024, 65536} {
		b.Run(strconv.Itoa(size), func(b *testing.B) {
			src := newBodySource(true, size)
			now := time.Now()
			b.SetBytes(int64(size))
			for b.Loop() {
				src.stamped(now, now)
			}
		})
	}
}
