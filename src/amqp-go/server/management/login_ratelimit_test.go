package management

import (
	"net/http"
	"sync/atomic"
	"testing"
	"time"

	"github.com/maxpert/amqp-go/config"
)

func countBcrypt(e *env) *atomic.Int64 {
	var n atomic.Int64
	orig := e.mgmt.bcryptMatch
	e.mgmt.bcryptMatch = func(hash, password string) bool {
		n.Add(1)
		return orig(hash, password)
	}
	return &n
}

func sessionPost(t *testing.T, e *env, user, pass string) int {
	t.Helper()
	return e.do(http.MethodPost, "/api/strangeq/session",
		e.jsonBody(t, sessionRequest{Username: user, Password: pass}), nil).Code
}

// TestSessionLogin_LockedOutClientSkipsPasswordCheck pins that once a client
// is over the failed-login budget the password is not checked at all: a correct
// password is refused 429 and bcrypt is not reached.
func TestSessionLogin_LockedOutClientSkipsPasswordCheck(t *testing.T) {
	e := basicEnv(t, true, func(cfg *config.AMQPConfig) { cfg.Security.AuthFailureLimit = 3 })
	n := countBcrypt(e)

	for i := 0; i < 3; i++ {
		if got := sessionPost(t, e, "admin", "wrong"); got != http.StatusUnauthorized {
			t.Fatalf("failure %d: got %d, want 401", i+1, got)
		}
	}
	checked := n.Load()
	if checked != 3 {
		t.Fatalf("bcrypt calls before lockout = %d, want 3", checked)
	}

	if got := sessionPost(t, e, "admin", "secret"); got != http.StatusTooManyRequests {
		t.Fatalf("correct password after lockout: got %d, want 429", got)
	}
	if got := sessionPost(t, e, "admin", "wrong"); got != http.StatusTooManyRequests {
		t.Fatalf("wrong password after lockout: got %d, want 429", got)
	}
	if got := n.Load(); got != checked {
		t.Fatalf("bcrypt ran %d more time(s) for a locked-out client", got-checked)
	}
}

// TestSessionLogin_SuccessDoesNotConsumeBudget pins that only failures count.
func TestSessionLogin_SuccessDoesNotConsumeBudget(t *testing.T) {
	e := basicEnv(t, true, func(cfg *config.AMQPConfig) { cfg.Security.AuthFailureLimit = 2 })
	for i := 0; i < 5; i++ {
		if got := sessionPost(t, e, "admin", "secret"); got != http.StatusOK {
			t.Fatalf("login %d: got %d, want 200", i+1, got)
		}
	}
}

// TestBasicAuth_LockedOutClientSkipsPasswordCheck covers the Basic header path,
// which shares the same budget.
func TestBasicAuth_LockedOutClientSkipsPasswordCheck(t *testing.T) {
	e := basicEnv(t, true, func(cfg *config.AMQPConfig) { cfg.Security.AuthFailureLimit = 2 })
	n := countBcrypt(e)
	bad := map[string]string{"Authorization": "Basic " + basicToken("admin", "wrong")}
	for i := 0; i < 2; i++ {
		wantStatus(t, e.do(http.MethodGet, "/api/overview", nil, bad), http.StatusUnauthorized)
	}
	checked := n.Load()
	wantStatus(t, e.do(http.MethodGet, "/api/overview", nil, basicAuthHeader()), http.StatusTooManyRequests)
	if got := n.Load(); got != checked {
		t.Fatalf("bcrypt ran for a locked-out Basic client")
	}
}

// TestAuthFailureWindow_HonoursConfig pins that security.authfailurewindowms
// sets the lockout window and that a lockout ends when it elapses.
func TestAuthFailureWindow_HonoursConfig(t *testing.T) {
	e := basicEnv(t, true, func(cfg *config.AMQPConfig) {
		cfg.Security.AuthFailureLimit = 1
		cfg.Security.AuthFailureWindowMS = 5000
	})
	if got := e.mgmt.authFailLimit.window; got != 5*time.Second {
		t.Fatalf("window = %v, want 5s", got)
	}
	now := time.Now()
	e.mgmt.authFailLimit.now = func() time.Time { return now }

	if got := sessionPost(t, e, "admin", "wrong"); got != http.StatusUnauthorized {
		t.Fatalf("first failure: got %d, want 401", got)
	}
	if got := sessionPost(t, e, "admin", "secret"); got != http.StatusTooManyRequests {
		t.Fatalf("inside window: got %d, want 429", got)
	}
	now = now.Add(6 * time.Second)
	if got := sessionPost(t, e, "admin", "secret"); got != http.StatusOK {
		t.Fatalf("after window: got %d, want 200", got)
	}
}

func TestAuthFailureWindow_DefaultsToOneMinute(t *testing.T) {
	e := basicEnv(t, true, func(cfg *config.AMQPConfig) { cfg.Security.AuthFailureWindowMS = 0 })
	if got := e.mgmt.authFailLimit.window; got != time.Minute {
		t.Fatalf("window = %v, want 1m", got)
	}
}
