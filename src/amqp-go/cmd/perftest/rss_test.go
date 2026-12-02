package main

import (
	"context"
	"os"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func TestParsePSRSS(t *testing.T) {
	for in, want := range map[string]int64{"  12345\n": 12345 << 10, "1": 1 << 10} {
		if got, err := parsePSRSS([]byte(in)); err != nil || got != want {
			t.Errorf("parsePSRSS(%q) = %d, %v; want %d", in, got, err, want)
		}
	}
	for _, in := range []string{"", "\n", "abc", "-5", "0"} {
		if _, err := parsePSRSS([]byte(in)); err == nil {
			t.Errorf("parsePSRSS(%q): want an error", in)
		}
	}
}

func TestReadRSSOfThisProcess(t *testing.T) {
	rss, err := readRSS(os.Getpid())
	if err != nil || rss < 1<<20 {
		t.Fatalf("readRSS(self) = %d, %v; want a live process of at least 1 MiB", rss, err)
	}
	if _, err := readRSS(1 << 30); err == nil {
		t.Fatal("readRSS of a missing pid must fail")
	}
}

// The sampler keeps the peak, the last value and the count, and a failed sample
// is counted rather than read as zero memory.
func TestRSSSampler(t *testing.T) {
	values := []int64{10, 30, 20, -1, 25}
	i := 0
	read := func(int) (int64, error) {
		v := values[i%len(values)]
		i++
		if v < 0 {
			return 0, os.ErrNotExist
		}
		return v, nil
	}
	s := &rssSampler{pid: 7, read: read}
	for range values {
		s.sample()
	}
	r := s.result()
	if r.peak != 30 || r.last != 25 || r.samples != 4 || r.failures != 1 {
		t.Fatalf("result %+v, want peak 30 last 25 samples 4 failures 1", r)
	}
}

func TestRSSSamplerRunsUntilCancelled(t *testing.T) {
	s := newRSSSampler(os.Getpid())
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { s.run(ctx, 5*time.Millisecond); close(done) }()
	time.Sleep(60 * time.Millisecond)
	cancel()
	<-done
	if r := s.result(); r.samples < 2 || r.peak < 1<<20 || r.failures != 0 {
		t.Fatalf("result %+v: want several successful samples of this process", r)
	}
}

func TestRSSPidFlag(t *testing.T) {
	if code := run([]string{"-url", deadURL, "-rss-pid", "-3"}); code != 2 {
		t.Errorf("negative -rss-pid: exit %d, want 2", code)
	}
}

// -rss-pid reports the broker's memory in the summary, and a pid that cannot
// be sampled fails an otherwise healthy run.
func TestRunReportsRSS(t *testing.T) {
	url, stop := startEmbeddedServer(t)
	defer stop()
	// -rate keeps the run small enough to drain on a loaded host (uncapped, 18k
	// messages missed the 5 s drain under a shared test lock).
	args := []string{"-url", url, "-queue", "rss-run", "-duration", "300ms", "-drain-timeout", "5s", "-size", "64",
		"-rate", "2000"}
	var code int
	out := captureStdout(t, func() { code = run(append(args, "-rss-pid", strconv.Itoa(os.Getpid()))) })
	if code != 0 || !strings.Contains(out, "Broker RSS : peak ") || strings.Contains(out, "peak 0.0 MiB") {
		t.Fatalf("exit %d, output:\n%s", code, out)
	}
	out = captureStdout(t, func() { code = run(append(args, "-rss-pid", strconv.Itoa(1<<30))) })
	if code != 1 || !strings.Contains(out, "RSS sample(s) of pid") {
		t.Fatalf("unsampleable pid: exit %d, output:\n%s", code, out)
	}
}

// A broker that stops answering mid-run fails the run even though earlier
// samples succeeded.
func TestRSSStopFailsOnPartialSamples(t *testing.T) {
	var calls atomic.Int32
	s := &rssSampler{pid: 7, read: func(int) (int64, error) {
		if calls.Add(1) == 1 {
			return 1 << 20, nil
		}
		return 0, os.ErrNotExist
	}}
	stop := s.start(context.Background(), time.Millisecond)
	for calls.Load() < 3 {
		time.Sleep(time.Millisecond)
	}
	var reason string
	out := captureStdout(t, func() { reason = stop() })
	if !strings.Contains(reason, "RSS sample(s) of pid 7 failed") || !strings.Contains(out, "Broker RSS :") {
		t.Fatalf("stop() = %q, output %q; want a failure reason and the RSS line", reason, out)
	}
}
