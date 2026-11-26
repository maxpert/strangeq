package management

import (
	"net"
	"net/http"
	"testing"
	"time"

	"github.com/maxpert/amqp-go/config"
	"github.com/maxpert/amqp-go/server"
)

func checkNamed(t *testing.T, e *env, name string) (int, checkResult) {
	t.Helper()
	rec := e.do(http.MethodGet, "/api/health/checks/"+name, nil, basicAuthHeader())
	return rec.Code, decode[checkResult](t, rec)
}

func TestHealthCheck_DiskSpaceOkWithoutAlarm(t *testing.T) {
	e := basicEnv(t, true, nil)
	code, c := checkNamed(t, e, "disk-space")
	if code != http.StatusOK || c.Status != "ok" || c.Name != "disk-space" {
		t.Fatalf("disk-space = %d %+v, want 200 ok", code, c)
	}
}

// TestHealthCheck_DiskSpaceFailsDuringDiskAlarm drives a real disk alarm: the
// free-space floor is set above any disk so the monitor trips on its first
// sample.
func TestHealthCheck_DiskSpaceFailsDuringDiskAlarm(t *testing.T) {
	e := basicEnv(t, true, func(cfg *config.AMQPConfig) {
		cfg.Network.Address = "127.0.0.1:0"
		cfg.ResourceAlarms.Enabled = true
		cfg.ResourceAlarms.MemoryHighWatermark = 0
		cfg.ResourceAlarms.DiskFreeLimitBytes = 1 << 60
	})
	go func() { _ = e.srv.Start() }()
	deadline := time.Now().Add(5 * time.Second)
	for e.srv.AlarmState()&server.AlarmDisk == 0 {
		if time.Now().After(deadline) {
			t.Fatal("disk alarm never tripped")
		}
		time.Sleep(10 * time.Millisecond)
	}

	code, c := checkNamed(t, e, "disk-space")
	if code != http.StatusServiceUnavailable {
		t.Fatalf("disk-space status = %d, want 503", code)
	}
	if c.Name != "disk-space" || c.Status != "failed" || c.Reason == "" {
		t.Fatalf("disk-space body = %+v, want name disk-space, status failed, a reason", c)
	}

	list := decode[checksResponse](t, e.do(http.MethodGet, "/api/health/checks", nil, basicAuthHeader()))
	for _, lc := range list.Checks {
		if lc.Name == "disk-space" && lc.Status != "failed" {
			t.Fatalf("list disk-space = %+v, want failed", lc)
		}
	}
}

func TestHealthCheck_UnimplementedChecksAre501(t *testing.T) {
	e := basicEnv(t, true, nil)
	for _, name := range []string{"below-node-connection-limit", "certificate-expiration"} {
		rec := e.do(http.MethodGet, "/api/health/checks/"+name, nil, basicAuthHeader())
		wantStatus(t, rec, http.StatusNotImplemented)
	}
	list := decode[checksResponse](t, e.do(http.MethodGet, "/api/health/checks", nil, basicAuthHeader()))
	for _, c := range list.Checks {
		if c.Name == "below-node-connection-limit" || c.Name == "certificate-expiration" {
			t.Fatalf("unimplemented check %q must not be listed as %q", c.Name, c.Status)
		}
	}
}

func TestHealthCheck_AlivenessFollowsListener(t *testing.T) {
	e := basicEnv(t, true, nil)
	code, c := checkNamed(t, e, "aliveness")
	if code != http.StatusServiceUnavailable || c.Status != "failed" {
		t.Fatalf("aliveness without a listener = %d %+v, want 503 failed", code, c)
	}
	ln := &stubListener{addr: &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1), Port: 5672}, closed: make(chan struct{})}
	e.srv.Listener = ln
	t.Cleanup(func() { _ = ln.Close() })
	code, c = checkNamed(t, e, "aliveness")
	if code != http.StatusOK || c.Status != "ok" {
		t.Fatalf("aliveness with a listener = %d %+v, want 200 ok", code, c)
	}
}
