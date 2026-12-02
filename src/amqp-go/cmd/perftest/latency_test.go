package main

import (
	"context"
	"testing"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"
)

// The stamps keep nanoseconds: an AMQP timestamp property is whole seconds,
// which made every sub-second latency an artefact of where in the second the
// message was published.
func TestLatencyStampNanosecondRoundTrip(t *testing.T) {
	sched := time.Unix(1_700_000_000, 123_456_789)
	sent := sched.Add(3*time.Millisecond + 7)
	body := make([]byte, 64)
	stampBody(body, sched, sent)
	s, a, ok := bodyStamps(body)
	if !ok || s != sched.UnixNano() || a != sent.UnixNano() {
		t.Fatalf("stamps %d %d %v, want %d %d true", s, a, ok, sched.UnixNano(), sent.UnixNano())
	}
}

func TestLatencyStampAbsent(t *testing.T) {
	if _, _, ok := bodyStamps(make([]byte, latencyStampBytes-1)); ok {
		t.Error("a body shorter than the stamp carries no latency")
	}
	if _, _, ok := bodyStamps(make([]byte, 64)); ok {
		t.Error("a zero stamp is not a send time")
	}
}

// Every body is at least the scheduled stamp, as RabbitMQ PerfTest grows -s
// below its own header; from 16 bytes it also carries the actual send time,
// below that actual reads as scheduled. A random body keeps both stamps.
func TestBodySourceStamps(t *testing.T) {
	sched := time.Unix(1_700_000_000, 42)
	sent := sched.Add(time.Millisecond)
	for _, random := range []bool{false, true} {
		for _, size := range []int{0, 4, latencyStampBytes, actualStampBytes - 1, actualStampBytes, 1024} {
			body := newBodySource(random, size).stamped(sched, sent)
			if want := max(size, latencyStampBytes); len(body) != want {
				t.Errorf("random=%v size=%d: len %d, want %d", random, size, len(body), want)
			}
			wantActual := sent
			if size < actualStampBytes {
				wantActual = sched
			}
			if s, a, ok := bodyStamps(body); !ok || s != sched.UnixNano() || a != wantActual.UnixNano() {
				t.Errorf("random=%v size=%d: stamps %d %d %v, want %d %d", random, size, s, a, ok, sched.UnixNano(), wantActual.UnixNano())
			}
		}
	}
}

// consumeLoop measures publish-to-consume from the body stamp, not from the
// AMQP timestamp property.
func TestConsumeLoopRecordsBodyLatency(t *testing.T) {
	st := newStats()
	msgs := make(chan amqp.Delivery, 2)
	body := make([]byte, 16)
	at := time.Now().Add(-250 * time.Millisecond)
	stampBody(body, at, at)
	msgs <- amqp.Delivery{Acknowledger: &ackRecorder{}, DeliveryTag: 1, Body: body,
		Timestamp: time.Now().Add(-time.Hour)}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { consumeLoop(ctx, msgs, false, 1, 0, st); close(done) }()
	for st.consumed.Load() < 1 {
		time.Sleep(time.Millisecond)
	}
	cancel()
	<-done
	if n, m := st.latSched.totalCount(), st.latActual.totalCount(); n != 1 || m != 1 {
		t.Fatalf("recorded %d scheduled and %d actual latencies, want 1 each", n, m)
	}
	if p := st.latSched.percentile(50); p < 250*time.Millisecond || p > 5*time.Second {
		t.Fatalf("p50 %s, want the ~250ms since the body stamp", p)
	}
}

// 1..10000µs uniform: each percentile sits at that fraction of the range and
// max is the largest sample, within HDR's 3 significant digits.
func TestLatencyHistogramPercentiles(t *testing.T) {
	h := newLatencyHistogram()
	for us := 1; us <= 10_000; us++ {
		h.record(time.Duration(us) * time.Microsecond)
	}
	for _, c := range []struct {
		q    float64
		want time.Duration
	}{
		{50, 5000 * time.Microsecond},
		{95, 9500 * time.Microsecond},
		{99, 9900 * time.Microsecond},
		{100, 10_000 * time.Microsecond},
	} {
		got := h.percentile(c.q)
		if diff := got - c.want; diff < 0 || diff > c.want/1000 {
			t.Errorf("p%v = %s, want %s (+0.1%%)", c.q, got, c.want)
		}
	}
	if got, want := h.max(), 10_000*time.Microsecond; got < want || got > want+want/1000 {
		t.Errorf("max = %s, want %s", got, want)
	}
	if h.totalCount() != 10_000 {
		t.Errorf("count %d, want 10000", h.totalCount())
	}
}

// A latency beyond the trackable range is clamped, never dropped, so max and
// the tail still show it.
func TestLatencyHistogramClampsOutOfRange(t *testing.T) {
	h := newLatencyHistogram()
	h.record(time.Hour)
	h.record(-time.Second)
	if h.totalCount() != 2 {
		t.Fatalf("count %d, want 2: out-of-range samples were dropped", h.totalCount())
	}
	if h.max() < 29*time.Second {
		t.Fatalf("max %s: an hour must clamp to the top of the range", h.max())
	}
	if h.percentile(50) != time.Microsecond {
		t.Fatalf("p50 %s: a negative skew must clamp to 1µs", h.percentile(50))
	}
}

// End to end through a broker: every delivery carries the producer's stamp, so
// the histogram holds exactly one latency per delivered message.
func TestRunMeasuresEveryDelivery(t *testing.T) {
	url, stop := startEmbeddedServer(t)
	defer stop()
	st := newStats()
	cfg := benchConfig{
		url: url, queue: "latency-e2e", producers: 2, consumers: 1, size: 64,
		prefetch: 100, multiAck: 1, outstanding: 100, duration: 10 * time.Second,
		confirmGrace: 5 * time.Second, drainTimeout: 10 * time.Second,
		durable: true, confirm: true, maxMessages: 500,
	}
	r := newBench(cfg, st).runTimed(context.Background())
	if r.delivered != 500 {
		t.Fatalf("delivered %d of 500", r.delivered)
	}
	if n := st.latSched.totalCount(); n != r.delivered || st.latActual.totalCount() != n {
		t.Fatalf("latency samples %d, want one per delivery (%d)", n, r.delivered)
	}
	if worst := st.latSched.max(); worst >= 10*time.Second {
		t.Fatalf("max latency %s exceeds the run itself", worst)
	}
}
