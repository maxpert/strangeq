package main

import (
	"fmt"
	"os"
	"strings"
	"sync"
	"testing"
	"time"
)

// ============================================================================
// An opt-in, strictly-conjunctive deficit detector.
//
// This is not the determinism fix and it is not the verdict: it can only add a
// failure, and only when mqCheckLiveness already passed. The balance verdict
// is never suppressed (TestDeficitVerdictCannotSuppressBalance).
//
// The sampler is a 100ms wall-clock ticker and is therefore a machine-speed
// surface exactly like the ones this task removes, so it must never be enabled
// in CI or in the determinism soak. It runs only when STRANGEQ_PROGRESS_DIAG is
// set, and mqSeriesIfDiagnosticEnabled returns nil otherwise.
// ============================================================================

// mqInterval is one cumulative sample of both queues' counters.
type mqInterval struct{ published, consumed [mqQueues]int64 }

const (
	mqDeficitInterval = 100 * time.Millisecond
	mqDeficitAlpha    = 0.50
	mqDeficitRun      = 20   // 2s of consecutive permitted deficit
	mqDeficitBacklog  = 1000 // per-queue published-consumed for "backlogged"
)

// mqDiagnosticEnabled is true only when STRANGEQ_PROGRESS_DIAG is set.
func mqDiagnosticEnabled() bool {
	_, ok := os.LookupEnv("STRANGEQ_PROGRESS_DIAG")
	return ok
}

var (
	mqDiagMu     sync.Mutex
	mqDiagSeries []mqInterval
)

// mqStartSampler starts a 100ms ticker that records cumulative
// published/consumed per queue while a run is in flight. It is a no-op unless
// STRANGEQ_PROGRESS_DIAG is set. The returned func stops the sampler and waits for it.
func mqStartSampler(results []*mqLoadResult) (stop func()) {
	if !mqDiagnosticEnabled() {
		return func() {}
	}
	mqDiagMu.Lock()
	mqDiagSeries = nil
	mqDiagMu.Unlock()

	stopCh := make(chan struct{})
	done := make(chan struct{})
	go func() {
		defer close(done)
		tick := time.NewTicker(mqDeficitInterval)
		defer tick.Stop()
		for {
			select {
			case <-stopCh:
				return
			case <-tick.C:
				iv := mqInterval{}
				for i, r := range results {
					iv.published[i] = r.published.Load()
					iv.consumed[i] = r.consumed.Load()
				}
				mqDiagMu.Lock()
				mqDiagSeries = append(mqDiagSeries, iv)
				mqDiagMu.Unlock()
			}
		}
	}()
	var once sync.Once
	return func() {
		once.Do(func() {
			close(stopCh)
			<-done
		})
	}
}

// mqSeriesIfDiagnosticEnabled returns the recorded series, or nil when the
// diagnostic is off.
func mqSeriesIfDiagnosticEnabled() []mqInterval {
	if !mqDiagnosticEnabled() {
		return nil
	}
	mqDiagMu.Lock()
	defer mqDiagMu.Unlock()
	out := make([]mqInterval, len(mqDiagSeries))
	copy(out, mqDiagSeries)
	return out
}

// mqDeficitVerdict fires when, over >=mqDeficitRun consecutive intervals,
// (a) both queues are backlogged and the low/high consumed-delta ratio is below
// mqDeficitAlpha, or (b) a backlogged queue consumed nothing. Pure: no clock,
// no broker. It never fires when either queue is not backlogged, so the balance
// premise can still be proven wrong.
func mqDeficitVerdict(series []mqInterval, queues int) error {
	if queues < 2 || len(series) < 2 {
		return nil
	}
	partialRun, deadRun := 0, 0
	for i := 1; i < len(series); i++ {
		prev, cur := series[i-1], series[i]
		bothBacklogged := true
		lo, hi := int64(-1), int64(0)
		anyDead := false
		for q := 0; q < queues; q++ {
			backlog := cur.published[q] - cur.consumed[q]
			if backlog < mqDeficitBacklog {
				bothBacklogged = false
			}
			dc := cur.consumed[q] - prev.consumed[q]
			if dc < 0 {
				dc = 0
			}
			if lo < 0 || dc < lo {
				lo = dc
			}
			if dc > hi {
				hi = dc
			}
			if dc == 0 && backlog >= mqDeficitBacklog {
				anyDead = true
			}
		}
		if !bothBacklogged {
			partialRun, deadRun = 0, 0
			continue
		}
		if anyDead {
			deadRun++
		} else {
			deadRun = 0
		}
		if hi > 0 && float64(lo)/float64(hi) < mqDeficitAlpha {
			partialRun++
		} else {
			partialRun = 0
		}
	}
	if deadRun >= mqDeficitRun {
		return fmt.Errorf("DELIVERY DEAD: a backlogged queue consumed nothing for %d consecutive intervals (%s each)",
			deadRun, mqDeficitInterval)
	}
	if partialRun >= mqDeficitRun {
		return fmt.Errorf("IMBALANCE: sustained per-queue dispatch deficit for %d consecutive intervals (%s each)",
			partialRun, mqDeficitInterval)
	}
	return nil
}

// mqBuildSeries builds a cumulative series: an initial backlog, then `steps`
// intervals adding dp/dc per queue.
func mqBuildSeries(startPub, startCon, dp, dc [mqQueues]int64, steps int) []mqInterval {
	series := make([]mqInterval, steps+1)
	series[0].published, series[0].consumed = startPub, startCon
	for i := 1; i <= steps; i++ {
		for q := 0; q < mqQueues; q++ {
			series[i].published[q] = series[i-1].published[q] + dp[q]
			series[i].consumed[q] = series[i-1].consumed[q] + dc[q]
		}
	}
	return series
}

// TestDeficitVerdictDiscriminates is a table test over synthetic series.
func TestDeficitVerdictDiscriminates(t *testing.T) {
	const steps = 30 // > mqDeficitRun
	backlogStartPub := [mqQueues]int64{100000, 100000}
	zero := [mqQueues]int64{0, 0}

	cases := []struct {
		name    string
		series  []mqInterval
		wantErr string // "" means nil
	}{
		{
			name:   "balanced",
			series: mqBuildSeries(backlogStartPub, zero, [mqQueues]int64{1000, 1000}, [mqQueues]int64{400, 400}, steps),
		},
		{
			name:    "partial starvation",
			series:  mqBuildSeries(backlogStartPub, zero, [mqQueues]int64{1000, 1000}, [mqQueues]int64{300, 100}, steps),
			wantErr: "IMBALANCE",
		},
		{
			name:    "total starvation",
			series:  mqBuildSeries(backlogStartPub, zero, [mqQueues]int64{1000, 1000}, [mqQueues]int64{300, 0}, steps),
			wantErr: "DELIVERY DEAD",
		},
		{
			name:   "uniform collapse",
			series: mqBuildSeries(backlogStartPub, zero, [mqQueues]int64{2, 2}, [mqQueues]int64{1, 1}, steps),
		},
		{
			name:   "out of regime: not backlogged",
			series: mqBuildSeries([mqQueues]int64{100, 100}, zero, [mqQueues]int64{10, 10}, [mqQueues]int64{1, 3}, steps),
		},
		{
			name:   "too short",
			series: mqBuildSeries(backlogStartPub, zero, [mqQueues]int64{1000, 1000}, [mqQueues]int64{300, 100}, mqDeficitRun-1),
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			err := mqDeficitVerdict(tc.series, mqQueues)
			if tc.wantErr == "" {
				if err != nil {
					t.Fatalf("want no deficit verdict, got %v", err)
				}
				return
			}
			if err == nil {
				t.Fatalf("want a %q verdict, got nil", tc.wantErr)
			}
			if !strings.Contains(err.Error(), tc.wantErr) {
				t.Fatalf("want a %q verdict, got %q", tc.wantErr, err.Error())
			}
		})
	}
}

// TestDeficitVerdictCannotSuppressBalance: the harness consults the deficit
// predicate only after liveness passed, so liveness's imbalance is always the
// returned verdict, even when a deficit series would also fire.
func TestDeficitVerdictCannotSuppressBalance(t *testing.T) {
	// The balance term is what must not be suppressed, so use an explicitly
	// balance-enabled policy. mqPolicy() only enables minBalance under -race
	// (the instrumented path); pinning it here makes the test deterministic on
	// both builds instead of passing only under the race detector.
	policy := mqPolicy()
	policy.minBalance = mqMinQueueBalance
	policy.minRateRatio = 0
	rows := []struct {
		name    string
		samples []mqSample
	}{
		{
			"build-split :790",
			[]mqSample{
				{name: "q1", published: 1000000, consumed: 900000},
				{name: "q2", published: 100000, consumed: 90000},
			},
		},
		{
			"partial",
			[]mqSample{
				{name: "q1", published: 100000, consumed: 90000},
				{name: "q2", published: 100000, consumed: 35000},
			},
		},
	}
	// A series the deficit predicate would reject, to show it cannot override.
	deficitSeries := mqBuildSeries(
		[mqQueues]int64{100000, 100000}, [mqQueues]int64{0, 0},
		[mqQueues]int64{1000, 1000}, [mqQueues]int64{300, 100}, 30)
	if err := mqDeficitVerdict(deficitSeries, mqQueues); err == nil {
		t.Fatal("premise: the deficit series must be rejected by mqDeficitVerdict")
	}

	// The harness composition: liveness first, deficit only if liveness passed.
	compose := func(samples []mqSample) error {
		if err := mqCheckLiveness(samples, policy); err != nil {
			return err
		}
		return mqDeficitVerdict(deficitSeries, mqQueues)
	}
	for _, row := range rows {
		t.Run(row.name, func(t *testing.T) {
			livenessErr := mqCheckLiveness(row.samples, policy)
			if livenessErr == nil || !strings.Contains(livenessErr.Error(), "IMBALANCE") {
				t.Fatalf("premise: liveness must return IMBALANCE, got %v", livenessErr)
			}
			got := compose(row.samples)
			if got == nil || got.Error() != livenessErr.Error() {
				t.Fatalf("liveness verdict must be returned unchanged; got %v want %v", got, livenessErr)
			}
		})
	}
}

// TestDeficitVerdictSamplerGate proves the sampler is inert without the
// env var, so CI and the determinism soak never pay for it.
func TestDeficitVerdictSamplerGate(t *testing.T) {
	results := []*mqLoadResult{{}, {}}
	results[0].published.Store(1000)
	results[0].consumed.Store(500)

	stop := mqStartSampler(results)
	if os.Getenv("STRANGEQ_PROGRESS_DIAG") == "" {
		stop()
		if got := mqSeriesIfDiagnosticEnabled(); got != nil {
			t.Fatalf("diagnostic must be off by default, got %d intervals", len(got))
		}
		return
	}
	// Enabled: the sampler must actually record intervals.
	time.Sleep(3 * mqDeficitInterval)
	stop()
	series := mqSeriesIfDiagnosticEnabled()
	if len(series) == 0 {
		t.Fatal("diagnostic must record intervals when STRANGEQ_PROGRESS_DIAG is set")
	}
	if series[len(series)-1].published[0] != 1000 {
		t.Fatalf("sampled published=%d, want 1000", series[len(series)-1].published[0])
	}
}
