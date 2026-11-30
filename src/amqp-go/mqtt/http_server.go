package mqtt

import (
	"context"
	"crypto/tls"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"strings"
	"sync"
	"time"
	"unicode/utf8"

	"github.com/maxpert/amqp-go/interfaces"
)

const (
	defaultHTTPAddress           = "127.0.0.1:8083"
	defaultHTTPMaxBodyBytes      = 2 << 20 // 2 MiB
	defaultHTTPMaxSSESubscribers = 64
)

// HTTPConfig configures the dedicated MQTT WebSocket + HTTP/SSE data-plane
// listener. It intentionally mounts zero management/control-plane routes.
type HTTPConfig struct {
	Address           string
	TLSConfig         *tls.Config
	Server            *Server
	Authenticator     Authenticator // optional; if nil, unauthenticated access allowed (same as mqtt.Server)
	WSOptions         WebSocketOptions
	MaxBodyBytes      int64 // default 2 MiB
	MaxSSESubscribers int   // default 64
}

func (c HTTPConfig) withDefaults() HTTPConfig {
	out := c
	if out.Address == "" {
		out.Address = defaultHTTPAddress
	}
	if out.MaxBodyBytes <= 0 {
		out.MaxBodyBytes = defaultHTTPMaxBodyBytes
	}
	if out.MaxSSESubscribers <= 0 {
		out.MaxSSESubscribers = defaultHTTPMaxSSESubscribers
	}
	return out
}

// apiKeyAuthenticator is an optional interface satisfied by *auth.RaftAuthenticator
// for HTTP Bearer API key authentication.
type apiKeyAuthenticator interface {
	AuthenticateAPIKey(token string, nowUnixNS int64) (*interfaces.User, bool)
}

// HTTPServer is the dedicated MQTT data-plane HTTP listener serving MQTT over
// WebSockets (/mqtt, /ws) and the HTTP/SSE publish, retained, and subscribe
// endpoints (/publish, /retained, /subscribe).
type HTTPServer struct {
	cfg     HTTPConfig
	mux     *http.ServeMux
	httpSrv *http.Server

	mu sync.Mutex
	ln net.Listener

	sseSem       chan struct{}
	shutdownCh   chan struct{}
	shutdownOnce sync.Once
}

type httpPublishRequest struct {
	Topic           string `json:"topic"`
	Payload         string `json:"payload"`
	PayloadEncoding string `json:"payload_encoding"`
	QoS             uint8  `json:"qos"`
	Retain          bool   `json:"retain"`
}

type httpPublishResponse struct {
	Published bool   `json:"published"`
	Topic     string `json:"topic"`
	Delivered int    `json:"delivered"`
	Retained  bool   `json:"retained"`
}

type httpRetainedView struct {
	Topic           string `json:"topic"`
	Payload         string `json:"payload"`
	PayloadEncoding string `json:"payload_encoding"`
	PayloadBytes    int    `json:"payload_bytes"`
	QoS             uint8  `json:"qos"`
	TimestampUnixNS int64  `json:"timestamp_unix_ns"`
	ExpiresAtUnixNS int64  `json:"expires_at_unix_ns,omitempty"`
}

type httpSSEMessage struct {
	Topic           string `json:"topic"`
	Payload         string `json:"payload"`
	PayloadEncoding string `json:"payload_encoding"`
	QoS             uint8  `json:"qos"`
	TimestampUnixNS int64  `json:"timestamp_unix_ns"`
}

type httpErrorResponse struct {
	Error string `json:"error"`
}

// NewHTTPServer constructs a dedicated MQTT WebSocket + HTTP/SSE data-plane
// server on its own http.ServeMux with zero admin/control-plane routes.
func NewHTTPServer(cfg HTTPConfig) *HTTPServer {
	cfg = cfg.withDefaults()
	s := &HTTPServer{
		cfg:        cfg,
		mux:        http.NewServeMux(),
		sseSem:     make(chan struct{}, cfg.MaxSSESubscribers),
		shutdownCh: make(chan struct{}),
	}

	wsHandler := s.makeWSHandler()
	s.mux.Handle("GET /mqtt", wsHandler)
	s.mux.Handle("GET /ws", wsHandler)
	s.mux.HandleFunc("POST /publish", s.handlePublish)
	s.mux.HandleFunc("GET /retained", s.handleRetainedList)
	s.mux.HandleFunc("DELETE /retained/{topic...}", s.handleRetainedDelete)
	s.mux.HandleFunc("GET /subscribe", s.handleSubscribe)

	s.httpSrv = &http.Server{
		Addr:              cfg.Address,
		Handler:           s.mux,
		ReadHeaderTimeout: 10 * time.Second,
		WriteTimeout:      15 * time.Second,
		IdleTimeout:       60 * time.Second,
	}
	return s
}

func (s *HTTPServer) makeWSHandler() http.Handler {
	if s.cfg.Server == nil {
		return http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			writeHTTPJSONError(w, http.StatusServiceUnavailable, "MQTT server is not available")
		})
	}
	return s.cfg.Server.WebSocketHandler(s.cfg.WSOptions)
}

// Handler returns the underlying HTTP handler (useful for httptest).
func (s *HTTPServer) Handler() http.Handler {
	return s.mux
}

// Start binds the configured TCP/TLS address and serves requests in a
// background goroutine.
func (s *HTTPServer) Start() error {
	ln, err := net.Listen("tcp", s.cfg.Address)
	if err != nil {
		return fmt.Errorf("mqtt http: listen %s: %w", s.cfg.Address, err)
	}
	if s.cfg.TLSConfig != nil {
		ln = tls.NewListener(ln, s.cfg.TLSConfig)
	}

	s.mu.Lock()
	s.ln = ln
	s.mu.Unlock()

	go func() {
		_ = s.httpSrv.Serve(ln)
	}()
	return nil
}

// Addr returns the listening network address, or nil if not started.
func (s *HTTPServer) Addr() net.Addr {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.ln == nil {
		return nil
	}
	return s.ln.Addr()
}

// Shutdown signals all open SSE streams to terminate immediately and then
// gracefully shuts down the underlying HTTP server.
func (s *HTTPServer) Shutdown(ctx context.Context) error {
	s.shutdownOnce.Do(func() {
		close(s.shutdownCh)
	})
	s.mu.Lock()
	ln := s.ln
	s.mu.Unlock()
	var closeErr error
	if ln != nil {
		closeErr = ln.Close()
		if errors.Is(closeErr, net.ErrClosed) {
			closeErr = nil
		}
	}
	shutdownErr := s.httpSrv.Shutdown(ctx)
	// Serve may already have registered the listener before we closed it.
	if errors.Is(shutdownErr, net.ErrClosed) {
		shutdownErr = nil
	}
	return errors.Join(closeErr, shutdownErr)
}

// authenticate validates HTTP Bearer or Basic credentials when an Authenticator
// is configured. Returns (username, true) on success; writes 401 and returns
// ("", false) on failure.
func (s *HTTPServer) authenticate(w http.ResponseWriter, r *http.Request) (string, bool) {
	if s.cfg.Authenticator == nil {
		return "", true
	}

	authz := strings.TrimSpace(r.Header.Get("Authorization"))
	if len(authz) > 7 && strings.EqualFold(authz[:7], "Bearer ") {
		token := strings.TrimSpace(authz[7:])
		if apiAuth, ok := s.cfg.Authenticator.(apiKeyAuthenticator); ok {
			if user, valid := apiAuth.AuthenticateAPIKey(token, time.Now().UnixNano()); valid && user != nil {
				return user.Username, true
			}
		}
		w.Header().Set("WWW-Authenticate", `Basic realm="MQTT"`)
		writeHTTPJSONError(w, http.StatusUnauthorized, "invalid bearer token")
		return "", false
	}

	if username, password, ok := r.BasicAuth(); ok {
		user, err := s.cfg.Authenticator.Authenticate(username, password)
		if err != nil || user == nil {
			w.Header().Set("WWW-Authenticate", `Basic realm="MQTT"`)
			writeHTTPJSONError(w, http.StatusUnauthorized, "invalid credentials")
			return "", false
		}
		return user.Username, true
	}

	w.Header().Set("WWW-Authenticate", `Basic realm="MQTT"`)
	writeHTTPJSONError(w, http.StatusUnauthorized, "authentication required")
	return "", false
}

// POST /publish
func (s *HTTPServer) handlePublish(w http.ResponseWriter, r *http.Request) {
	if s.cfg.Server == nil {
		writeHTTPJSONError(w, http.StatusServiceUnavailable, "MQTT server is not available")
		return
	}
	username, ok := s.authenticate(w, r)
	if !ok {
		return
	}

	r.Body = http.MaxBytesReader(w, r.Body, s.cfg.MaxBodyBytes)
	body, err := io.ReadAll(r.Body)
	if err != nil {
		var maxErr *http.MaxBytesError
		if errors.As(err, &maxErr) {
			writeHTTPJSONError(w, http.StatusRequestEntityTooLarge, "request body exceeds maximum allowed size")
			return
		}
		writeHTTPJSONError(w, http.StatusBadRequest, "failed to read request body")
		return
	}

	var req httpPublishRequest
	if err := json.Unmarshal(body, &req); err != nil {
		writeHTTPJSONError(w, http.StatusBadRequest, "invalid JSON body")
		return
	}
	if !IsValidTopicName(req.Topic) {
		writeHTTPJSONError(w, http.StatusBadRequest, "invalid MQTT topic name")
		return
	}
	if req.QoS > 2 {
		writeHTTPJSONError(w, http.StatusBadRequest, "qos must be 0, 1, or 2")
		return
	}

	var payload []byte
	switch req.PayloadEncoding {
	case "", "utf8", "string":
		payload = []byte(req.Payload)
	case "base64":
		decoded, decErr := base64.StdEncoding.DecodeString(req.Payload)
		if decErr != nil {
			writeHTTPJSONError(w, http.StatusBadRequest, "payload is not valid base64")
			return
		}
		payload = decoded
	default:
		writeHTTPJSONError(w, http.StatusBadRequest, "payload_encoding must be utf8 or base64")
		return
	}

	if s.cfg.Authenticator != nil {
		if !s.cfg.Authenticator.AuthorizeMQTT(username, "", "publish", req.Topic, req.QoS, req.Retain) {
			writeHTTPJSONError(w, http.StatusForbidden, "MQTT publish not authorized for topic")
			return
		}
	}

	delivered, publishErr := s.cfg.Server.PublishInternalResult(req.Topic, payload, req.QoS, req.Retain)
	if publishErr != nil {
		writeHTTPJSONError(w, http.StatusServiceUnavailable, "MQTT publish failed")
		return
	}
	writeHTTPJSON(w, http.StatusOK, httpPublishResponse{
		Published: true,
		Topic:     req.Topic,
		Delivered: delivered,
		Retained:  req.Retain && len(payload) > 0,
	})
}

// GET /retained[?prefix=...]
func (s *HTTPServer) handleRetainedList(w http.ResponseWriter, r *http.Request) {
	if s.cfg.Server == nil {
		writeHTTPJSONError(w, http.StatusServiceUnavailable, "MQTT server is not available")
		return
	}
	username, ok := s.authenticate(w, r)
	if !ok {
		return
	}

	store := s.cfg.Server.RetainedStore()
	if store == nil {
		writeHTTPJSON(w, http.StatusOK, []httpRetainedView{})
		return
	}

	prefix := r.URL.Query().Get("prefix")
	msgs := store.Prefix(prefix, time.Now().UnixNano())
	out := make([]httpRetainedView, 0, len(msgs))
	for _, m := range msgs {
		if s.cfg.Authenticator != nil && !s.cfg.Authenticator.AuthorizeMQTT(username, "", "subscribe", m.Topic, m.QoS, false) {
			continue
		}
		pl, enc := encodeHTTPPayload(m.Payload)
		out = append(out, httpRetainedView{
			Topic:           m.Topic,
			Payload:         pl,
			PayloadEncoding: enc,
			PayloadBytes:    len(m.Payload),
			QoS:             m.QoS,
			TimestampUnixNS: m.TimestampUnixNS,
			ExpiresAtUnixNS: m.ExpiresAtUnixNS,
		})
	}
	writeHTTPJSON(w, http.StatusOK, out)
}

// DELETE /retained/{topic...}
func (s *HTTPServer) handleRetainedDelete(w http.ResponseWriter, r *http.Request) {
	if s.cfg.Server == nil {
		writeHTTPJSONError(w, http.StatusServiceUnavailable, "MQTT server is not available")
		return
	}
	username, ok := s.authenticate(w, r)
	if !ok {
		return
	}

	topic := r.PathValue("topic")
	if !IsValidTopicName(topic) {
		writeHTTPJSONError(w, http.StatusBadRequest, "invalid MQTT topic name")
		return
	}

	if s.cfg.Authenticator != nil {
		if !s.cfg.Authenticator.AuthorizeMQTT(username, "", "publish", topic, 0, true) {
			writeHTTPJSONError(w, http.StatusForbidden, "MQTT retained delete not authorized for topic")
			return
		}
	}

	if _, err := s.cfg.Server.PublishInternalResult(topic, nil, 0, true); err != nil {
		writeHTTPJSONError(w, http.StatusServiceUnavailable, "MQTT retained delete failed")
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

// GET /subscribe?filter=...
func (s *HTTPServer) handleSubscribe(w http.ResponseWriter, r *http.Request) {
	if s.cfg.Server == nil {
		writeHTTPJSONError(w, http.StatusServiceUnavailable, "MQTT server is not available")
		return
	}
	username, ok := s.authenticate(w, r)
	if !ok {
		return
	}

	filter := r.URL.Query().Get("filter")
	if !IsValidTopicFilter(filter) {
		writeHTTPJSONError(w, http.StatusBadRequest, "invalid or missing topic filter")
		return
	}

	if s.cfg.Authenticator != nil {
		if !s.cfg.Authenticator.AuthorizeMQTT(username, "", "subscribe", filter, 0, false) {
			writeHTTPJSONError(w, http.StatusForbidden, "MQTT subscribe not authorized for topic filter")
			return
		}
	}

	select {
	case s.sseSem <- struct{}{}:
		defer func() { <-s.sseSem }()
	default:
		w.Header().Set("Retry-After", "1")
		writeHTTPJSONError(w, http.StatusServiceUnavailable, "too many concurrent SSE subscribers")
		return
	}

	ch, cancel, err := s.cfg.Server.SubscribeEphemeral(filter, 64)
	if err != nil {
		writeHTTPJSONError(w, http.StatusBadRequest, err.Error())
		return
	}
	defer cancel()

	// Disable the listener's per-response WriteTimeout so long-lived SSE
	// streams are not severed. httptest.ResponseRecorder returns
	// http.ErrNotSupported, which we ignore.
	if err := http.NewResponseController(w).SetWriteDeadline(time.Time{}); err != nil && !errors.Is(err, http.ErrNotSupported) {
		_ = err
	}

	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	w.Header().Set("Connection", "keep-alive")
	w.Header().Set("X-Accel-Buffering", "no")
	w.WriteHeader(http.StatusOK)
	_, _ = io.WriteString(w, ": connected\n\n")
	if flusher, ok := w.(http.Flusher); ok {
		flusher.Flush()
	}

	ctx := r.Context()
	for {
		select {
		case <-ctx.Done():
			return
		case <-s.shutdownCh:
			return
		case msg, ok := <-ch:
			if !ok {
				return
			}
			if s.cfg.Authenticator != nil && !s.cfg.Authenticator.AuthorizeMQTT(username, "", "subscribe", msg.Topic, msg.QoS, false) {
				continue
			}
			pl, enc := encodeHTTPPayload(msg.Payload)
			raw, err := json.Marshal(httpSSEMessage{
				Topic:           msg.Topic,
				Payload:         pl,
				PayloadEncoding: enc,
				QoS:             msg.QoS,
				TimestampUnixNS: msg.TimestampUnixNS,
			})
			if err != nil {
				continue
			}
			if _, err := io.WriteString(w, "event: message\ndata: "+string(raw)+"\n\n"); err != nil {
				return
			}
			if flusher, ok := w.(http.Flusher); ok {
				flusher.Flush()
			}
		}
	}
}

func encodeHTTPPayload(raw []byte) (payload, encoding string) {
	if utf8.Valid(raw) {
		return string(raw), "utf8"
	}
	return base64.StdEncoding.EncodeToString(raw), "base64"
}

func writeHTTPJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}

func writeHTTPJSONError(w http.ResponseWriter, status int, msg string) {
	writeHTTPJSON(w, status, httpErrorResponse{Error: msg})
}
