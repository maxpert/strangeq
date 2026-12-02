package main

import (
	"context"
	"fmt"
	"os/exec"
	"strconv"
	"strings"
	"sync"
	"time"
)

// rssSampler polls a broker process's resident set size, so a head-to-head run
// records memory next to throughput for whichever broker -rss-pid names.
type rssSampler struct {
	pid  int
	read func(pid int) (int64, error)

	mu  sync.Mutex
	res rssResult
}

type rssResult struct {
	peak, last        int64 // bytes
	samples, failures int
}

func newRSSSampler(pid int) *rssSampler { return &rssSampler{pid: pid, read: readRSS} }

// readRSS is the resident set size of pid in bytes, as ps reports it on Linux
// and macOS.
func readRSS(pid int) (int64, error) {
	out, err := exec.Command("ps", "-o", "rss=", "-p", strconv.Itoa(pid)).Output()
	if err != nil {
		return 0, fmt.Errorf("ps -p %d: %w", pid, err)
	}
	return parsePSRSS(out)
}

// parsePSRSS converts ps's rss column, in KiB, to bytes.
func parsePSRSS(out []byte) (int64, error) {
	kib, err := strconv.ParseInt(strings.TrimSpace(string(out)), 10, 64)
	if err != nil || kib <= 0 {
		return 0, fmt.Errorf("ps rss %q is not a positive KiB count", out)
	}
	return kib << 10, nil
}

func (s *rssSampler) sample() {
	v, err := s.read(s.pid)
	s.mu.Lock()
	defer s.mu.Unlock()
	if err != nil {
		s.res.failures++
		return
	}
	s.res.samples++
	s.res.last = v
	s.res.peak = max(s.res.peak, v)
}

// run samples now and then every interval until ctx ends.
func (s *rssSampler) run(ctx context.Context, interval time.Duration) {
	t := time.NewTicker(interval)
	defer t.Stop()
	for {
		s.sample()
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
	}
}

func (s *rssSampler) result() rssResult {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.res
}

// start samples every interval until the returned stop is called. stop prints
// the summary line and returns a failure reason when any sample failed, since
// a run missing part of its memory evidence is not a valid comparison.
func (s *rssSampler) start(ctx context.Context, interval time.Duration) (stop func() string) {
	ctx, cancel := context.WithCancel(ctx)
	done := make(chan struct{})
	go func() { s.run(ctx, interval); close(done) }()
	return func() string {
		cancel()
		<-done
		r := s.result()
		outf("Broker RSS : peak %.1f MiB  last %.1f MiB  (%d samples, pid %d)\n",
			float64(r.peak)/(1<<20), float64(r.last)/(1<<20), r.samples, s.pid)
		if r.failures > 0 || r.samples == 0 {
			return fmt.Sprintf("rss: %d of %d RSS sample(s) of pid %d failed", r.failures, r.failures+r.samples, s.pid)
		}
		return ""
	}
}
