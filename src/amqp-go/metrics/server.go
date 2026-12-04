package metrics

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/http/pprof"
	"runtime"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	"github.com/maxpert/amqp-go/interfaces"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

// ServerOptions configures the telemetry HTTP server.
type ServerOptions struct {
	Address     string        // "" → "127.0.0.1" (loopback only)
	Port        int           // required, 1..65535 (no silent 9419 substitution; config defaults it)
	EnablePprof bool          // register /debug/pprof/* and enable mutex/block profiling
	Ready       func() error  // nil → always ready; non-nil error → 503
	Annotate    func() string // optional suffix for 200 bodies (alarms)

	// writeTimeout is a test hook. Production keeps 10s so /metrics cannot be
	// held open by a slow reader; Go 1.25's net/http/pprof extends the write
	// deadline for /profile, /trace and delta profiles.
	writeTimeout time.Duration
}

// Server provides an HTTP server for Prometheus metrics, health and profiling.
type Server struct {
	httpServer    *http.Server
	listener      net.Listener
	listenAddress string
	port          int
}

// NewServerWithOptions creates a telemetry server.
func NewServerWithOptions(o ServerOptions) *Server {
	address := o.Address
	if address == "" {
		address = "127.0.0.1"
	}

	writeTimeout := o.writeTimeout
	if writeTimeout == 0 {
		writeTimeout = 10 * time.Second
	}

	mux := http.NewServeMux()

	// Prometheus metrics endpoint (always enabled)
	mux.Handle("/metrics", promhttp.Handler())

	// Per-stage percentiles of the sampled messages (stagetrace), as JSON.
	// ?reset=1 clears them after the read, so the next read covers one window.
	mux.HandleFunc("/debug/stages", serveStages)

	// Readiness endpoint: 200 only when Ready is nil or returns nil.
	mux.HandleFunc("/health", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/plain; charset=utf-8")
		if o.Ready != nil {
			if err := o.Ready(); err != nil {
				w.WriteHeader(http.StatusServiceUnavailable)
				fmt.Fprintf(w, "NOT READY: %v", err)
				return
			}
		}
		body := "OK"
		if o.Annotate != nil {
			if annotation := o.Annotate(); annotation != "" {
				body += " (" + annotation + ")"
			}
		}
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(body))
	})

	// Enable profiling endpoints only when explicitly requested.
	if o.EnablePprof {
		runtime.SetMutexProfileFraction(1)
		runtime.SetBlockProfileRate(1)

		mux.HandleFunc("/debug/pprof/", pprof.Index)
		mux.HandleFunc("/debug/pprof/cmdline", pprof.Cmdline)
		mux.HandleFunc("/debug/pprof/profile", pprof.Profile)
		mux.HandleFunc("/debug/pprof/symbol", pprof.Symbol)
		mux.HandleFunc("/debug/pprof/trace", pprof.Trace)

		mux.Handle("/debug/pprof/goroutine", pprof.Handler("goroutine"))
		mux.Handle("/debug/pprof/heap", pprof.Handler("heap"))
		mux.Handle("/debug/pprof/threadcreate", pprof.Handler("threadcreate"))
		mux.Handle("/debug/pprof/block", pprof.Handler("block"))
		mux.Handle("/debug/pprof/mutex", pprof.Handler("mutex"))
		mux.Handle("/debug/pprof/allocs", pprof.Handler("allocs"))
	}

	// Root endpoint with documentation. 404 for every other path: the "/"
	// pattern is a catch-all, so without this guard a disabled pprof endpoint
	// would fall through to the HTML index with 200.
	mux.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/" {
			http.NotFound(w, r)
			return
		}
		w.Header().Set("Content-Type", "text/html")

		pprofSection := `<p><em>Profiling endpoints are disabled. Start server with --enable-pprof to enable.</em></p>`
		if o.EnablePprof {
			pprofSection = `<h2>Profiling Endpoints (pprof)</h2>
<ul>
<li><a href="/debug/pprof/">/debug/pprof/</a> - Profiling index</li>
<li><a href="/debug/pprof/profile">/debug/pprof/profile</a> - CPU profile (30s by default)</li>
<li><a href="/debug/pprof/heap">/debug/pprof/heap</a> - Heap profile</li>
<li><a href="/debug/pprof/mutex">/debug/pprof/mutex</a> - Mutex contention profile</li>
<li><a href="/debug/pprof/block">/debug/pprof/block</a> - Blocking profile</li>
<li><a href="/debug/pprof/goroutine">/debug/pprof/goroutine</a> - Goroutine profile</li>
<li><a href="/debug/pprof/allocs">/debug/pprof/allocs</a> - Allocations profile</li>
</ul>
<h3>Usage Examples</h3>
<pre>
# Collect CPU profile (30 seconds)
curl -o cpu.prof http://localhost:` + strconv.Itoa(o.Port) + `/debug/pprof/profile?seconds=30

# Collect mutex profile
curl -o mutex.prof http://localhost:` + strconv.Itoa(o.Port) + `/debug/pprof/mutex

# Analyze with pprof
go tool pprof -http=:8080 cpu.prof
</pre>`
		}

		html := `<!DOCTYPE html>
<html>
<head><title>AMQP Server Telemetry</title></head>
<body>
<h1>AMQP Server Telemetry & Observability</h1>

<h2>Metrics Endpoints</h2>
<ul>
<li><a href="/metrics">/metrics</a> - Prometheus metrics in text format</li>
<li><a href="/health">/health</a> - Readiness check (503 until the broker is ready)</li>
<li><a href="/debug/stages">/debug/stages</a> - Per-stage latency of sampled messages (JSON; ?reset=1 clears after reading)</li>
</ul>

` + pprofSection + `

<p>For more information, see:</p>
<ul>
<li><a href="https://prometheus.io/">Prometheus documentation</a></li>
<li><a href="https://go.dev/blog/pprof">Go pprof profiling</a></li>
</ul>
</body>
</html>`
		_, _ = w.Write([]byte(html))
	})

	return &Server{
		httpServer: &http.Server{
			Handler:           mux,
			ReadTimeout:       5 * time.Second,
			ReadHeaderTimeout: 5 * time.Second,
			WriteTimeout:      writeTimeout,
			IdleTimeout:       120 * time.Second,
		},
		port: o.Port,
		// Remember the address for Listen (the http.Server no longer listens
		// through Addr so bind errors can be surfaced synchronously).
		listenAddress: address,
	}
}

// NewServer is the compatibility wrapper: loopback bind, explicit port.
func NewServer(port int, enableProfiling bool) *Server {
	return NewServerWithOptions(ServerOptions{Port: port, EnablePprof: enableProfiling})
}

// Handler returns the HTTP handler, for tests.
func (s *Server) Handler() http.Handler { return s.httpServer.Handler }

// ScrapeText renders the process registry exactly as a Prometheus scraper
// receives it from GET /metrics on the telemetry listener: the same
// promhttp.Handler(), an uncompressed text/plain; version=0.0.4 body. It is the
// same-origin source for the management surface's GET /api/metrics, so the two can never drift.
//
// The instrumented handler shares promhttp_metric_handler_requests_total with
// the telemetry listener, so a management-tab refresh is a real scrape
// (a documented divergence from RabbitMQ). The synthetic request carries no
// Accept-Encoding, so the body is never gzip-compressed and the SPA can parse
// it verbatim.
func ScrapeText() ([]byte, error) {
	req, err := http.NewRequest(http.MethodGet, "/metrics", nil)
	if err != nil {
		return nil, err
	}
	req.Header.Set("Accept", "text/plain")
	rec := &bufRecorder{header: http.Header{}}
	promhttp.Handler().ServeHTTP(rec, req)
	if rec.status != http.StatusOK {
		return nil, fmt.Errorf("metrics scrape: status %d", rec.status)
	}
	return rec.body.Bytes(), nil
}

// bufRecorder is the minimal http.ResponseWriter ScrapeText needs: a header
// map, a status, and a body sink. It deliberately does not implement Flusher or
// Hijacker so promhttp cannot stream.
type bufRecorder struct {
	header http.Header
	body   bytes.Buffer
	status int
}

func (r *bufRecorder) Header() http.Header { return r.header }

func (r *bufRecorder) Write(b []byte) (int, error) {
	if r.status == 0 {
		r.status = http.StatusOK
	}
	return r.body.Write(b)
}

func (r *bufRecorder) WriteHeader(code int) {
	if r.status == 0 {
		r.status = code
	}
}

// Listen binds the telemetry socket synchronously so callers see bind errors
// before serving. The port never silently defaults: config supplies 9419.
func (s *Server) Listen() error {
	if s.port < 1 || s.port > 65535 {
		return fmt.Errorf("invalid telemetry port: %d", s.port)
	}
	addr := net.JoinHostPort(s.listenAddress, strconv.Itoa(s.port))
	listener, err := net.Listen("tcp", addr)
	if err != nil {
		return fmt.Errorf("telemetry listen %s: %w", addr, err)
	}
	s.listener = listener
	return nil
}

// Serve serves on the listener created by Listen. http.ErrServerClosed is not
// an error: it is what a graceful Stop returns.
func (s *Server) Serve() error {
	if s.listener == nil {
		return errors.New("telemetry server: Serve called before Listen")
	}
	if err := s.httpServer.Serve(s.listener); err != nil && !errors.Is(err, http.ErrServerClosed) {
		return err
	}
	return nil
}

// Addr returns the bound address (nil before Listen).
func (s *Server) Addr() net.Addr {
	if s.listener == nil {
		return nil
	}
	return s.listener.Addr()
}

// Start is the compatibility entry point used by examples: Listen + Serve.
func (s *Server) Start() error {
	if err := s.Listen(); err != nil {
		return err
	}
	return s.Serve()
}

// Stop gracefully stops the metrics HTTP server
func (s *Server) Stop(ctx context.Context) error {
	return s.httpServer.Shutdown(ctx)
}

// Port returns the port the metrics server is listening on
func (s *Server) Port() int {
	return s.port
}

// ReadinessFromServer builds the /health readiness predicate used by both
// main and the module-root health test. health may be nil (no Server.Health
// yet); shutting may be nil. Everything here is cheap enough to run per
// request: no I/O and no caching.
func ReadinessFromServer(listening func() bool, health func() error, shutting *atomic.Bool) func() error {
	return func() error {
		if shutting != nil && shutting.Load() {
			return errors.New("shutting down")
		}
		if listening != nil && !listening() {
			return errors.New("AMQP listener not bound")
		}
		if health != nil {
			return health()
		}
		return nil
	}
}

// HealthStatusFunc adapts Server.Health() (interfaces.HealthStatus) to
// the func() error readiness shape: ready iff Status == "healthy", otherwise
// an error naming the status and any recorded Errors. It is the single place
// the Status-string mapping lives so main and the module-root health test
// cannot drift apart.
func HealthStatusFunc(health func() interfaces.HealthStatus) func() error {
	if health == nil {
		return nil
	}
	return func() error {
		st := health()
		if st.Status == "healthy" {
			return nil
		}
		if len(st.Errors) > 0 {
			return fmt.Errorf("server unhealthy (%s): %s", st.Status, strings.Join(st.Errors, "; "))
		}
		return fmt.Errorf("server unhealthy (%s)", st.Status)
	}
}
