package management

import (
	"net/http"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/maxpert/amqp-go/config"
)

// lockoutSink records the metrics the failed-login lockout touches.
type lockoutSink struct {
	noopSink
	mu           sync.Mutex
	rateLimited  int
	authFailures map[string]int
}

func (s *lockoutSink) ManagementRateLimited() {
	s.mu.Lock()
	s.rateLimited++
	s.mu.Unlock()
}

func (s *lockoutSink) ManagementAuthFailure(reason string) {
	s.mu.Lock()
	if s.authFailures == nil {
		s.authFailures = map[string]int{}
	}
	s.authFailures[reason]++
	s.mu.Unlock()
}

func (s *lockoutSink) snapshot() (int, map[string]int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make(map[string]int, len(s.authFailures))
	for k, v := range s.authFailures {
		out[k] = v
	}
	return s.rateLimited, out
}

func sessionPostFrom(t *testing.T, e *env, remote, user, pass string) *http.Response {
	t.Helper()
	rec := e.doFrom(remote, http.MethodPost, "/api/strangeq/session",
		e.jsonBody(t, sessionRequest{Username: user, Password: pass}), nil)
	return rec.Result()
}

// TestLockout_SessionLoginCountsRateLimited checks that a session-login
// lockout 429 is counted in amqp_management_rate_limited_total, and that the
// refusal is recorded as locked_out rather than bad_credentials.
func TestLockout_SessionLoginCountsRateLimited(t *testing.T) {
	e := basicEnv(t, true, func(cfg *config.AMQPConfig) { cfg.Security.AuthFailureLimit = 2 })
	sink := &lockoutSink{}
	e.mgmt.sink = sink

	for i := 0; i < 2; i++ {
		if got := sessionPost(t, e, "admin", "wrong"); got != http.StatusUnauthorized {
			t.Fatalf("failure %d: got %d, want 401", i+1, got)
		}
	}
	if got := sessionPost(t, e, "admin", "secret"); got != http.StatusTooManyRequests {
		t.Fatalf("correct password after lockout: got %d, want 429", got)
	}

	if got := e.mgmt.rateLimitedTotal.Load(); got != 1 {
		t.Fatalf("rateLimitedTotal = %d, want 1", got)
	}
	limited, failures := sink.snapshot()
	if limited != 1 {
		t.Fatalf("ManagementRateLimited calls = %d, want 1", limited)
	}
	if failures["bad_credentials"] != 2 || failures["locked_out"] != 1 {
		t.Fatalf("auth failures = %v, want bad_credentials=2 locked_out=1", failures)
	}
}

// TestLockout_BasicCountsOnceAndRecordsLockedOut covers the Basic header path:
// one refusal, one rate-limited count, and no bad_credentials for it.
func TestLockout_BasicCountsOnceAndRecordsLockedOut(t *testing.T) {
	e := basicEnv(t, true, func(cfg *config.AMQPConfig) { cfg.Security.AuthFailureLimit = 1 })
	sink := &lockoutSink{}
	e.mgmt.sink = sink
	bad := map[string]string{"Authorization": "Basic " + basicToken("admin", "wrong")}
	wantStatus(t, e.do(http.MethodGet, "/api/overview", nil, bad), http.StatusUnauthorized)
	wantStatus(t, e.do(http.MethodGet, "/api/overview", nil, basicAuthHeader()), http.StatusTooManyRequests)

	if got := e.mgmt.rateLimitedTotal.Load(); got != 1 {
		t.Fatalf("rateLimitedTotal = %d, want 1", got)
	}
	limited, failures := sink.snapshot()
	if limited != 1 || failures["bad_credentials"] != 1 || failures["locked_out"] != 1 {
		t.Fatalf("rateLimited=%d failures=%v, want 1 and bad_credentials=1 locked_out=1", limited, failures)
	}
}

// TestLockout_WindowIsPerClient checks that each client's lockout runs from its
// own first failure, and that Retry-After is the whole seconds left.
func TestLockout_WindowIsPerClient(t *testing.T) {
	e := basicEnv(t, true, func(cfg *config.AMQPConfig) {
		cfg.Security.AuthFailureLimit = 1
		cfg.Security.AuthFailureWindowMS = 60000
	})
	now := time.Now()
	e.mgmt.authFailLimit.now = func() time.Time { return now }
	a, b := "10.0.0.1:5000", "10.0.0.2:5000"

	if got := sessionPostFrom(t, e, a, "admin", "wrong").StatusCode; got != http.StatusUnauthorized {
		t.Fatalf("A first failure: got %d, want 401", got)
	}
	now = now.Add(50 * time.Second)
	if got := sessionPostFrom(t, e, b, "admin", "wrong").StatusCode; got != http.StatusUnauthorized {
		t.Fatalf("B first failure: got %d, want 401", got)
	}

	locked := sessionPostFrom(t, e, a, "admin", "secret")
	if locked.StatusCode != http.StatusTooManyRequests {
		t.Fatalf("A inside its window: got %d, want 429", locked.StatusCode)
	}
	if got := locked.Header.Get("Retry-After"); got != "10" {
		t.Fatalf("A Retry-After = %q, want 10", got)
	}

	now = now.Add(11 * time.Second)
	if got := sessionPostFrom(t, e, a, "admin", "secret").StatusCode; got != http.StatusOK {
		t.Fatalf("A after its window: got %d, want 200", got)
	}
	stillLocked := sessionPostFrom(t, e, b, "admin", "secret")
	if stillLocked.StatusCode != http.StatusTooManyRequests {
		t.Fatalf("B must stay locked until its own window ends: got %d, want 429", stillLocked.StatusCode)
	}
	secs, err := strconv.Atoi(stillLocked.Header.Get("Retry-After"))
	if err != nil || secs != 49 {
		t.Fatalf("B Retry-After = %q, want 49", stillLocked.Header.Get("Retry-After"))
	}
}

// TestLockout_IPv6SharesOneBudgetPerSlash64 checks that addresses inside one
// /64 share a budget, as the AMQP listener does, and other /64s do not.
func TestLockout_IPv6SharesOneBudgetPerSlash64(t *testing.T) {
	e := basicEnv(t, true, func(cfg *config.AMQPConfig) { cfg.Security.AuthFailureLimit = 1 })
	if got := sessionPostFrom(t, e, "[2001:db8:1:1::1]:5000", "admin", "wrong").StatusCode; got != http.StatusUnauthorized {
		t.Fatalf("first failure: got %d, want 401", got)
	}
	if got := sessionPostFrom(t, e, "[2001:db8:1:1::2]:5000", "admin", "secret").StatusCode; got != http.StatusTooManyRequests {
		t.Fatalf("same /64: got %d, want 429", got)
	}
	if got := sessionPostFrom(t, e, "[2001:db8:1:2::1]:5000", "admin", "secret").StatusCode; got != http.StatusOK {
		t.Fatalf("different /64: got %d, want 200", got)
	}
}

// TestLockout_DoesNotDependOnInFlightLimit checks that the failed-login budget
// is enforced whatever the in-flight cap is set to.
func TestLockout_DoesNotDependOnInFlightLimit(t *testing.T) {
	e := basicEnv(t, true, func(cfg *config.AMQPConfig) { cfg.Security.AuthFailureLimit = 1 })
	e.mgmt.mcfg.Limits.MaxInFlight = 0
	ci := clientInfo{EffectiveIP: "10.1.1.1"}
	if e.mgmt.failureIsRateLimited(ci) {
		t.Fatalf("the first failure is within the budget")
	}
	if !e.mgmt.failureIsRateLimited(ci) {
		t.Fatalf("the second failure must be over the budget even with MaxInFlight = 0")
	}
	if _, aerr := e.mgmt.login(nil, "admin", "secret", ci); aerr == nil || aerr.status != http.StatusTooManyRequests {
		t.Fatalf("login after lockout = %v, want 429", aerr)
	}
}

// TestHealthCheck_UnanswerableReasons pins the 501 text for two checks.
func TestHealthCheck_UnanswerableReasons(t *testing.T) {
	e := basicEnv(t, true, nil)
	want := map[string]string{
		"node-is-quorum-critical": "quorum-critical checking is not implemented",
		"ready-to-serve-clients":  "use /api/health for readiness",
	}
	for check, reason := range want {
		rec := e.do(http.MethodGet, "/api/health/checks/"+check, nil, basicAuthHeader())
		wantStatus(t, rec, http.StatusNotImplemented)
		if got := decode[errorEnvelope](t, rec).Reason; got != reason {
			t.Fatalf("%s reason = %q, want %q", check, got, reason)
		}
	}
}
