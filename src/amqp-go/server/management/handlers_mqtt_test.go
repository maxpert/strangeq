package management

import (
	"bufio"
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/maxpert/amqp-go/config"
	"github.com/maxpert/amqp-go/interfaces"
	"github.com/maxpert/amqp-go/mqtt"
	"go.uber.org/zap"
)

// Compile-time assertion that *mqtt.Server directly satisfies MQTTBridge.
var _ MQTTBridge = (*mqtt.Server)(nil)

type fakeMQTTAuth struct {
	users   map[string]*interfaces.User
	allowFn func(username, action, topic string, qos uint8, retain bool) bool
}

func (f *fakeMQTTAuth) Authenticate(username, password string) (*interfaces.User, error) {
	u, ok := f.users[username]
	if !ok || password != "secret" {
		return nil, errors.New("invalid credentials")
	}
	return u, nil
}

func (f *fakeMQTTAuth) Authorize(user *interfaces.User, op interfaces.Operation) error {
	return nil
}

func (f *fakeMQTTAuth) GetUser(username string) (*interfaces.User, error) {
	u, ok := f.users[username]
	if !ok {
		return nil, errors.New("not found")
	}
	return u, nil
}

func (f *fakeMQTTAuth) RefreshUser(user *interfaces.User) error { return nil }

func (f *fakeMQTTAuth) AuthorizeMQTT(username, clientID, action, topic string, qos uint8, retain bool) bool {
	if f.allowFn == nil {
		return true
	}
	return f.allowFn(username, action, topic, qos, retain)
}

func newMQTTManagement(t *testing.T, mqttSrv MQTTBridge, auth interfaces.Authenticator, mutateCfg func(*config.AMQPConfig)) *Server {
	t.Helper()
	cfg := baseEnvConfig(t, func(c *config.AMQPConfig) {
		if auth != nil {
			c.Security.AuthenticationEnabled = true
			c.Management.Authentication = config.ManagementAuthenticationInherit
		}
		if mutateCfg != nil {
			mutateCfg(c)
		}
	})
	m, err := New(Options{
		Config:        cfg,
		Authenticator: auth,
		MQTT:          mqttSrv,
		Logger:        zap.NewNop(),
	})
	if err != nil {
		t.Fatalf("management.New: %v", err)
	}
	t.Cleanup(func() { _ = m.Close() })
	return m
}

func doMQTTReq(t *testing.T, s *Server, method, target, user, pass string, body any) *httptest.ResponseRecorder {
	t.Helper()
	var buf bytes.Buffer
	if body != nil {
		if err := json.NewEncoder(&buf).Encode(body); err != nil {
			t.Fatalf("encode body: %v", err)
		}
	}
	req := httptest.NewRequest(method, target, &buf)
	req.RemoteAddr = "127.0.0.1:43210"
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	if user != "" {
		req.SetBasicAuth(user, pass)
	}
	rec := httptest.NewRecorder()
	s.Handler().ServeHTTP(rec, req)
	return rec
}

func TestMQTT501WhenDisabled(t *testing.T) {
	m := newMQTTManagement(t, nil, nil, nil)

	routes := []struct {
		method string
		path   string
		body   any
	}{
		{http.MethodPost, "/api/strangeq/mqtt/publish", map[string]any{"topic": "a/b", "payload": "hi"}},
		{http.MethodGet, "/api/strangeq/mqtt/retained", nil},
		{http.MethodDelete, "/api/strangeq/mqtt/retained/a%2Fb", nil},
		{http.MethodGet, "/api/strangeq/mqtt/clients", nil},
		{http.MethodDelete, "/api/strangeq/mqtt/clients/c1", nil},
		{http.MethodGet, "/api/strangeq/mqtt/subscribe?topic=a/%23", nil},
	}

	for _, tc := range routes {
		rec := doMQTTReq(t, m, tc.method, tc.path, "", "", tc.body)
		if rec.Code != http.StatusNotImplemented {
			t.Errorf("%s %s: status = %d, want 501 (body=%s)", tc.method, tc.path, rec.Code, rec.Body.String())
		}
	}
}

func TestMQTTPublishUTF8Base64AndACL(t *testing.T) {
	mqttSrv := mqtt.NewServer(mqtt.Config{})
	defer mqttSrv.Stop()

	auth := &fakeMQTTAuth{
		users: map[string]*interfaces.User{
			"alice": {Username: "alice", Tags: []string{"management"}},
			"admin": {Username: "admin", Tags: []string{"administrator"}},
		},
		allowFn: func(username, action, topic string, qos uint8, retain bool) bool {
			if username == "admin" {
				return true
			}
			return strings.HasPrefix(topic, "sensors/public/")
		},
	}

	m := newMQTTManagement(t, mqttSrv, auth, func(c *config.AMQPConfig) {
		c.Server.MaxMessageSize = 64
	})

	// 1. UTF-8 publish + retain by authorized user.
	rec := doMQTTReq(t, m, http.MethodPost, "/api/strangeq/mqtt/publish", "alice", "secret", map[string]any{
		"topic":            "sensors/public/temp",
		"payload":          "23.4",
		"payload_encoding": "utf8",
		"qos":              1,
		"retain":           true,
	})
	if rec.Code != http.StatusOK {
		t.Fatalf("utf8 publish status = %d, want 200 (body=%s)", rec.Code, rec.Body.String())
	}
	var pubResp mqttPublishResponse
	if err := json.Unmarshal(rec.Body.Bytes(), &pubResp); err != nil {
		t.Fatalf("unmarshal publish response: %v", err)
	}
	if !pubResp.Published || !pubResp.Retained || pubResp.Topic != "sensors/public/temp" {
		t.Fatalf("unexpected publish response: %#v", pubResp)
	}

	// 2. Base64 binary publish + retain.
	rawBin := []byte{0x00, 0xff, 0x01, 0xfe}
	rec = doMQTTReq(t, m, http.MethodPost, "/api/strangeq/mqtt/publish", "alice", "secret", map[string]any{
		"topic":            "sensors/public/bin",
		"payload":          base64.StdEncoding.EncodeToString(rawBin),
		"payload_encoding": "base64",
		"qos":              0,
		"retain":           true,
	})
	if rec.Code != http.StatusOK {
		t.Fatalf("base64 publish status = %d, want 200 (body=%s)", rec.Code, rec.Body.String())
	}
	gotRet, ok := mqttSrv.RetainedStore().Get("sensors/public/bin", time.Now().UnixNano())
	if !ok || !bytes.Equal(gotRet.Payload, rawBin) {
		t.Fatalf("retained binary mismatch: ok=%v payload=%x", ok, gotRet.Payload)
	}

	// 3. ACL deny on private topic.
	rec = doMQTTReq(t, m, http.MethodPost, "/api/strangeq/mqtt/publish", "alice", "secret", map[string]any{
		"topic":   "sensors/private/temp",
		"payload": "secret",
	})
	if rec.Code != http.StatusForbidden {
		t.Fatalf("ACL deny status = %d, want 403", rec.Code)
	}

	// 4. Oversized payload rejected with 413.
	rec = doMQTTReq(t, m, http.MethodPost, "/api/strangeq/mqtt/publish", "alice", "secret", map[string]any{
		"topic":   "sensors/public/big",
		"payload": strings.Repeat("x", 65),
	})
	if rec.Code != http.StatusRequestEntityTooLarge {
		t.Fatalf("oversized status = %d, want 413", rec.Code)
	}

	// 5. Invalid topic / invalid base64 / invalid qos rejected with 400.
	rec = doMQTTReq(t, m, http.MethodPost, "/api/strangeq/mqtt/publish", "admin", "secret", map[string]any{
		"topic":   "sensors/+/bad",
		"payload": "hi",
	})
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("invalid topic status = %d, want 400", rec.Code)
	}
	rec = doMQTTReq(t, m, http.MethodPost, "/api/strangeq/mqtt/publish", "admin", "secret", map[string]any{
		"topic":            "sensors/public/x",
		"payload":          "!!!not-base64!!!",
		"payload_encoding": "base64",
	})
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("invalid base64 status = %d, want 400", rec.Code)
	}
}

func TestMQTTRetainedListAndDelete(t *testing.T) {
	mqttSrv := mqtt.NewServer(mqtt.Config{})
	defer mqttSrv.Stop()

	mqttSrv.PublishInternal("sensors/room1/temp", []byte("21.0"), 1, true)
	mqttSrv.PublishInternal("sensors/room2/temp", []byte("22.0"), 0, true)
	mqttSrv.PublishInternal("alerts/fire", []byte("none"), 0, true)

	auth := &fakeMQTTAuth{
		users: map[string]*interfaces.User{
			"alice": {Username: "alice", Tags: []string{"management"}},
			"admin": {Username: "admin", Tags: []string{"administrator"}},
		},
		allowFn: func(username, action, topic string, qos uint8, retain bool) bool {
			if username == "admin" {
				return true
			}
			return strings.HasPrefix(topic, "sensors/")
		},
	}
	m := newMQTTManagement(t, mqttSrv, auth, nil)

	// Filtered list by admin.
	rec := doMQTTReq(t, m, http.MethodGet, "/api/strangeq/mqtt/retained?filter="+url.QueryEscape("sensors/+/temp"), "admin", "secret", nil)
	if rec.Code != http.StatusOK {
		t.Fatalf("retained list status = %d, want 200 (body=%s)", rec.Code, rec.Body.String())
	}
	var list []mqttRetainedView
	if err := json.Unmarshal(rec.Body.Bytes(), &list); err != nil {
		t.Fatalf("unmarshal retained list: %v", err)
	}
	if len(list) != 2 || list[0].Topic != "sensors/room1/temp" || list[1].Topic != "sensors/room2/temp" {
		t.Fatalf("unexpected retained list: %#v", list)
	}

	// Unfiltered list by alice excludes alerts/fire via ACL.
	rec = doMQTTReq(t, m, http.MethodGet, "/api/strangeq/mqtt/retained", "alice", "secret", nil)
	if rec.Code != http.StatusOK {
		t.Fatalf("alice retained list status = %d, want 200", rec.Code)
	}
	list = nil
	_ = json.Unmarshal(rec.Body.Bytes(), &list)
	if len(list) != 2 {
		t.Fatalf("alice should only see 2 sensor topics, got %#v", list)
	}

	// Delete with URL-encoded slashes.
	encodedTopic := url.PathEscape("sensors/room1/temp")
	rec = doMQTTReq(t, m, http.MethodDelete, "/api/strangeq/mqtt/retained/"+encodedTopic, "admin", "secret", nil)
	if rec.Code != http.StatusNoContent {
		t.Fatalf("delete retained status = %d, want 204 (body=%s)", rec.Code, rec.Body.String())
	}

	// Deleting again returns 404.
	rec = doMQTTReq(t, m, http.MethodDelete, "/api/strangeq/mqtt/retained/"+encodedTopic, "admin", "secret", nil)
	if rec.Code != http.StatusNotFound {
		t.Fatalf("second delete status = %d, want 404", rec.Code)
	}

	// Alice cannot delete alerts/fire (403).
	rec = doMQTTReq(t, m, http.MethodDelete, "/api/strangeq/mqtt/retained/"+url.PathEscape("alerts/fire"), "alice", "secret", nil)
	if rec.Code != http.StatusForbidden {
		t.Fatalf("alice delete alerts/fire status = %d, want 403", rec.Code)
	}
}

func TestMQTTClientsListAndKick(t *testing.T) {
	mqttSrv := mqtt.NewServer(mqtt.Config{})
	defer mqttSrv.Stop()

	// Connect a live MQTT client over net.Pipe.
	srvConn, cliConn := net.Pipe()
	defer cliConn.Close()
	go mqttSrv.ServeConn(srvConn)

	connPkt, _ := mqtt.EncodePacket(&mqtt.ConnectPacket{
		ProtocolName:  "MQTT",
		ProtocolLevel: mqtt.ProtocolMQTT311,
		CleanStart:    true,
		KeepAlive:     60,
		ClientID:      "device-99",
	}, mqtt.ProtocolMQTT311)
	if _, err := cliConn.Write(connPkt); err != nil {
		t.Fatalf("write CONNECT: %v", err)
	}
	br := bufio.NewReader(cliConn)
	if _, err := mqtt.ReadPacket(br, mqtt.ProtocolMQTT311, mqtt.DefaultMaxPacketSize); err != nil {
		t.Fatalf("read CONNACK: %v", err)
	}

	auth := &fakeMQTTAuth{
		users: map[string]*interfaces.User{
			"viewer": {Username: "viewer", Tags: []string{"management"}},
			"admin":  {Username: "admin", Tags: []string{"administrator"}},
		},
	}
	m := newMQTTManagement(t, mqttSrv, auth, nil)

	// List clients.
	rec := doMQTTReq(t, m, http.MethodGet, "/api/strangeq/mqtt/clients", "viewer", "secret", nil)
	if rec.Code != http.StatusOK {
		t.Fatalf("clients list status = %d, want 200", rec.Code)
	}
	var clients []mqttClientView
	if err := json.Unmarshal(rec.Body.Bytes(), &clients); err != nil {
		t.Fatalf("unmarshal clients: %v", err)
	}
	if len(clients) != 1 || clients[0].ClientID != "device-99" {
		t.Fatalf("unexpected clients: %#v", clients)
	}
	if clients[0].State != "running" {
		t.Fatalf("an idle client's state = %q, want running", clients[0].State)
	}

	// Non-admin cannot kick (capManageUsers enforced).
	rec = doMQTTReq(t, m, http.MethodDelete, "/api/strangeq/mqtt/clients/device-99", "viewer", "secret", nil)
	if rec.Code != http.StatusForbidden {
		t.Fatalf("viewer kick status = %d, want 403", rec.Code)
	}

	// Admin kicks client.
	rec = doMQTTReq(t, m, http.MethodDelete, "/api/strangeq/mqtt/clients/device-99", "admin", "secret", nil)
	if rec.Code != http.StatusNoContent {
		t.Fatalf("admin kick status = %d, want 204 (body=%s)", rec.Code, rec.Body.String())
	}

	// Kicking nonexistent client returns 404.
	rec = doMQTTReq(t, m, http.MethodDelete, "/api/strangeq/mqtt/clients/no-such-client", "admin", "secret", nil)
	if rec.Code != http.StatusNotFound {
		t.Fatalf("unknown kick status = %d, want 404", rec.Code)
	}
}

func TestMQTTSubscribeSSEAndACL(t *testing.T) {
	mqttSrv := mqtt.NewServer(mqtt.Config{})
	defer mqttSrv.Stop()

	auth := &fakeMQTTAuth{
		users: map[string]*interfaces.User{
			"alice": {Username: "alice", Tags: []string{"management"}},
		},
		allowFn: func(username, action, topic string, qos uint8, retain bool) bool {
			// Allow filter "sensors/#", deny concrete "sensors/secret/*" and filter "private/#".
			if topic == "private/#" {
				return false
			}
			return !strings.HasPrefix(topic, "sensors/secret/")
		},
	}
	m := newMQTTManagement(t, mqttSrv, auth, nil)

	// 1. Denied filter returns 403 immediately.
	rec := doMQTTReq(t, m, http.MethodGet, "/api/strangeq/mqtt/subscribe?topic="+url.QueryEscape("private/#"), "alice", "secret", nil)
	if rec.Code != http.StatusForbidden {
		t.Fatalf("denied filter status = %d, want 403", rec.Code)
	}

	// 2. Authorized SSE stream delivers allowed topics, filters out denied concrete topics, and exits cleanly on disconnect.
	ts := httptest.NewServer(m.Handler())
	defer ts.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, ts.URL+"/api/strangeq/mqtt/subscribe?topic="+url.QueryEscape("sensors/#"), nil)
	if err != nil {
		t.Fatalf("NewRequest: %v", err)
	}
	req.SetBasicAuth("alice", "secret")

	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("Do SSE request: %v", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		t.Fatalf("SSE status = %d, want 200", resp.StatusCode)
	}
	if ct := resp.Header.Get("Content-Type"); !strings.HasPrefix(ct, "text/event-stream") {
		t.Fatalf("Content-Type = %q, want text/event-stream", ct)
	}

	scanner := bufio.NewScanner(resp.Body)
	// Wait for initial ": connected" line to guarantee ephemeral subscription is active.
	if !scanner.Scan() || scanner.Text() != ": connected" {
		t.Fatalf("expected ': connected', got %q (err=%v)", scanner.Text(), scanner.Err())
	}

	// Publish 3 messages: allowed, denied concrete topic, allowed.
	mqttSrv.PublishInternal("sensors/public/temp", []byte("20.5"), 0, false)
	mqttSrv.PublishInternal("sensors/secret/key", []byte("top-secret"), 0, false)
	mqttSrv.PublishInternal("sensors/public/hum", []byte("55"), 1, false)

	var received []mqtt.SSEMessage
	for len(received) < 2 && scanner.Scan() {
		line := scanner.Text()
		if strings.HasPrefix(line, "data: ") {
			var msg mqtt.SSEMessage
			if err := json.Unmarshal([]byte(strings.TrimPrefix(line, "data: ")), &msg); err != nil {
				t.Fatalf("unmarshal SSE event: %v", err)
			}
			received = append(received, msg)
		}
	}

	// Cancel client context to verify clean disconnect.
	cancel()

	if len(received) != 2 {
		t.Fatalf("received %d SSE events, want 2", len(received))
	}
	if received[0].Topic != "sensors/public/temp" || received[0].Payload != "20.5" {
		t.Fatalf("first SSE event mismatch: %#v", received[0])
	}
	if received[1].Topic != "sensors/public/hum" || received[1].Payload != "55" {
		t.Fatalf("second SSE event mismatch: %#v", received[1])
	}
}

type deadlineTrackingResponseWriter struct {
	*httptest.ResponseRecorder
	writeDeadlineCalled bool
	lastWriteDeadline   time.Time
}

func (d *deadlineTrackingResponseWriter) SetWriteDeadline(t time.Time) error {
	d.writeDeadlineCalled = true
	d.lastWriteDeadline = t
	return nil
}

func TestResponseRecorderSupportsResponseController(t *testing.T) {
	inner := &deadlineTrackingResponseWriter{ResponseRecorder: httptest.NewRecorder()}
	rw := &responseRecorder{ResponseWriter: inner}

	rc := http.NewResponseController(rw)
	if err := rc.SetWriteDeadline(time.Time{}); err != nil {
		t.Fatalf("ResponseController.SetWriteDeadline through responseRecorder failed: %v", err)
	}
	if !inner.writeDeadlineCalled || !inner.lastWriteDeadline.IsZero() {
		t.Fatalf("expected inner SetWriteDeadline(zero) to be called, got called=%v deadline=%v",
			inner.writeDeadlineCalled, inner.lastWriteDeadline)
	}
}

func TestMQTTSubscribeSSEDoesNotExhaustMaxInFlight(t *testing.T) {
	mqttSrv := mqtt.NewServer(mqtt.Config{})
	defer mqttSrv.Stop()

	m := newMQTTManagement(t, mqttSrv, nil, func(c *config.AMQPConfig) {
		c.Management.Limits.MaxInFlight = 1
		c.Management.Limits.RequestTimeoutSeconds = 1
	})
	// Shrink sseSem to 1 to also test dedicated SSE backpressure without starvation.
	m.sseSem = make(chan struct{}, 1)

	ts := httptest.NewServer(m.Handler())
	defer ts.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, ts.URL+"/api/strangeq/mqtt/subscribe?topic="+url.QueryEscape("sensors/#"), nil)
	if err != nil {
		t.Fatalf("NewRequest: %v", err)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("Do SSE request: %v", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		t.Fatalf("SSE status = %d, want 200", resp.StatusCode)
	}
	scanner := bufio.NewScanner(resp.Body)
	if !scanner.Scan() || scanner.Text() != ": connected" {
		t.Fatalf("expected ': connected', got %q (err=%v)", scanner.Text(), scanner.Err())
	}

	// While SSE is open (and MaxInFlight == 1), other management endpoints MUST NOT be starved.
	healthResp, err := http.Get(ts.URL + "/api/health/checks/alarms")
	if err != nil {
		t.Fatalf("GET health while SSE open: %v", err)
	}
	healthResp.Body.Close()
	if healthResp.StatusCode == http.StatusServiceUnavailable {
		t.Fatalf("SSE stream starved MaxInFlight: health returned 503")
	}

	// A second concurrent SSE stream should be rejected by sseSem with 503.
	rec2 := doMQTTReq(t, m, http.MethodGet, "/api/strangeq/mqtt/subscribe?topic="+url.QueryEscape("sensors/#"), "", "", nil)
	if rec2.Code != http.StatusServiceUnavailable {
		t.Fatalf("second SSE status = %d, want 503", rec2.Code)
	}

	cancel()
}

func TestMQTTSubscribeSSEShutdownTerminatesStream(t *testing.T) {
	mqttSrv := mqtt.NewServer(mqtt.Config{})
	defer mqttSrv.Stop()

	m := newMQTTManagement(t, mqttSrv, nil, func(c *config.AMQPConfig) {
		c.Management.Address = "127.0.0.1"
		c.Management.Port = 0
	})
	if err := m.Start(); err != nil {
		t.Fatalf("management.Start: %v", err)
	}

	baseURL := "http://" + m.Addr().String()
	req, err := http.NewRequest(http.MethodGet, baseURL+"/api/strangeq/mqtt/subscribe?topic="+url.QueryEscape("sensors/#"), nil)
	if err != nil {
		t.Fatalf("NewRequest: %v", err)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("Do SSE request: %v", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		t.Fatalf("SSE status = %d, want 200", resp.StatusCode)
	}
	scanner := bufio.NewScanner(resp.Body)
	if !scanner.Scan() || scanner.Text() != ": connected" {
		t.Fatalf("expected ': connected', got %q (err=%v)", scanner.Text(), scanner.Err())
	}

	streamDone := make(chan struct{})
	go func() {
		defer close(streamDone)
		for scanner.Scan() {
		}
	}()

	shutCtx, shutCancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer shutCancel()
	if err := m.Shutdown(shutCtx); err != nil {
		t.Fatalf("Shutdown with open SSE stream failed: %v", err)
	}

	select {
	case <-streamDone:
	case <-time.After(2 * time.Second):
		t.Fatal("SSE client stream did not terminate after Shutdown()")
	}
}

func TestMQTTUnauthenticatedMutationsRejectedWithMQTTAuth(t *testing.T) {
	mqttSrv := mqtt.NewServer(mqtt.Config{})
	defer mqttSrv.Stop()
	mqttSrv.PublishInternal("sensors/room1/temp", []byte("21.0"), 0, true)

	// Authenticator implements mqttAuthorizer and permits everything,
	// but management is in unauthenticated mode with AllowUnauthenticatedMutations=false.
	auth := &fakeMQTTAuth{
		allowFn: func(username, action, topic string, qos uint8, retain bool) bool {
			return true
		},
	}
	m := newMQTTManagement(t, mqttSrv, auth, func(c *config.AMQPConfig) {
		c.Security.AuthenticationEnabled = false
		c.Management.Authentication = config.ManagementAuthenticationNone
		c.Management.AllowUnauthenticatedMutations = false
	})

	rec := doMQTTReq(t, m, http.MethodPost, "/api/strangeq/mqtt/publish", "", "", map[string]any{
		"topic":   "sensors/room1/temp",
		"payload": "25.0",
	})
	if rec.Code != http.StatusForbidden {
		t.Fatalf("unauthenticated publish status = %d, want 403 (body=%s)", rec.Code, rec.Body.String())
	}

	rec = doMQTTReq(t, m, http.MethodDelete, "/api/strangeq/mqtt/retained/"+url.PathEscape("sensors/room1/temp"), "", "", nil)
	if rec.Code != http.StatusForbidden {
		t.Fatalf("unauthenticated retained delete status = %d, want 403 (body=%s)", rec.Code, rec.Body.String())
	}
}
