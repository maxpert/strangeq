package main

import (
	"bufio"
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/maxpert/amqp-go/auth"
	"github.com/maxpert/amqp-go/config"
	"github.com/maxpert/amqp-go/internal/cluster"
	"github.com/maxpert/amqp-go/internal/clusterqueue"
	"github.com/maxpert/amqp-go/internal/clusterraft"
	"github.com/maxpert/amqp-go/mqtt"
	"github.com/maxpert/amqp-go/server"
	"github.com/maxpert/amqp-go/server/management"
	"go.uber.org/zap"
)

// testWSClientConn wraps a raw TCP connection after a client-side RFC 6455
// WebSocket handshake so MQTT packets can be framed over WebSockets in tests.
type testWSClientConn struct {
	conn net.Conn
	br   *bufio.Reader
	rem  int64
}

func dialTestMQTTWebSocket(t *testing.T, addr, path string) (*testWSClientConn, *bufio.Reader) {
	t.Helper()
	conn, err := net.DialTimeout("tcp", addr, 5*time.Second)
	if err != nil {
		t.Fatalf("dial ws %s%s: %v", addr, path, err)
	}
	if err := conn.SetDeadline(time.Now().Add(5 * time.Second)); err != nil {
		_ = conn.Close()
		t.Fatalf("set ws deadline: %v", err)
	}

	reqStr := fmt.Sprintf(
		"GET %s HTTP/1.1\r\nHost: %s\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\nSec-WebSocket-Version: 13\r\nSec-WebSocket-Protocol: mqtt\r\n\r\n",
		path, addr,
	)
	if _, err := io.WriteString(conn, reqStr); err != nil {
		_ = conn.Close()
		t.Fatalf("write ws upgrade %s: %v", path, err)
	}

	br := bufio.NewReader(conn)
	req, _ := http.NewRequest(http.MethodGet, "http://"+addr+path, nil)
	resp, err := http.ReadResponse(br, req)
	if err != nil {
		_ = conn.Close()
		t.Fatalf("read ws upgrade response %s: %v", path, err)
	}
	if resp.StatusCode != http.StatusSwitchingProtocols {
		body, _ := io.ReadAll(resp.Body)
		_ = resp.Body.Close()
		_ = conn.Close()
		t.Fatalf("ws %s: status = %d, want 101; body=%s", path, resp.StatusCode, string(body))
	}
	if got := resp.Header.Get("Sec-WebSocket-Accept"); got != "s3pPLMBiTxaQ9kYGzzhZRbK+xOo=" {
		_ = conn.Close()
		t.Fatalf("ws %s: Sec-WebSocket-Accept = %q, want RFC 6455 vector", path, got)
	}
	if got := resp.Header.Get("Sec-WebSocket-Protocol"); got != "mqtt" {
		_ = conn.Close()
		t.Fatalf("ws %s: Sec-WebSocket-Protocol = %q, want mqtt", path, got)
	}

	_ = conn.SetDeadline(time.Time{})
	wsc := &testWSClientConn{conn: conn, br: br}
	return wsc, bufio.NewReader(wsc)
}

func (c *testWSClientConn) Close() error {
	return c.conn.Close()
}

func (c *testWSClientConn) SetDeadline(t time.Time) error {
	return c.conn.SetDeadline(t)
}

func (c *testWSClientConn) writeBinaryFrame(payload []byte) error {
	var hdr [14]byte
	hdr[0] = 0x82 // FIN=1, opcode=binary
	n := len(payload)
	idx := 2
	switch {
	case n < 126:
		hdr[1] = 0x80 | byte(n)
	case n <= 0xFFFF:
		hdr[1] = 0x80 | 126
		binary.BigEndian.PutUint16(hdr[2:4], uint16(n))
		idx = 4
	default:
		hdr[1] = 0x80 | 127
		binary.BigEndian.PutUint64(hdr[2:10], uint64(n))
		idx = 10
	}
	mask := [4]byte{0x12, 0x34, 0x56, 0x78}
	copy(hdr[idx:idx+4], mask[:])
	idx += 4

	if _, err := c.conn.Write(hdr[:idx]); err != nil {
		return err
	}
	if n == 0 {
		return nil
	}
	masked := make([]byte, n)
	for i := range payload {
		masked[i] = payload[i] ^ mask[i&3]
	}
	_, err := c.conn.Write(masked)
	return err
}

func (c *testWSClientConn) writeMQTTPacket(pkt mqtt.Packet, level byte) error {
	raw, err := mqtt.EncodePacket(pkt, level)
	if err != nil {
		return err
	}
	return c.writeBinaryFrame(raw)
}

// Read unframes unmasked server-to-client RFC 6455 binary frames.
func (c *testWSClientConn) Read(p []byte) (int, error) {
	for c.rem == 0 {
		var hdr [2]byte
		if _, err := io.ReadFull(c.br, hdr[:]); err != nil {
			return 0, err
		}
		if hdr[1]&0x80 != 0 {
			return 0, errors.New("unexpected masked server websocket frame")
		}
		opcode := hdr[0] & 0x0f
		length := uint64(hdr[1] & 0x7f)
		switch length {
		case 126:
			var ext [2]byte
			if _, err := io.ReadFull(c.br, ext[:]); err != nil {
				return 0, err
			}
			length = uint64(binary.BigEndian.Uint16(ext[:]))
		case 127:
			var ext [8]byte
			if _, err := io.ReadFull(c.br, ext[:]); err != nil {
				return 0, err
			}
			length = binary.BigEndian.Uint64(ext[:])
		}
		if opcode == 0x8 { // Close frame
			if length > 0 {
				_, _ = io.CopyN(io.Discard, c.br, int64(length))
			}
			return 0, io.EOF
		}
		c.rem = int64(length)
	}
	toRead := len(p)
	if int64(toRead) > c.rem {
		toRead = int(c.rem)
	}
	n, err := c.br.Read(p[:toRead])
	c.rem -= int64(n)
	return n, err
}

func TestMQTTWebSocketAndHTTPDataPlaneEndToEnd(t *testing.T) {
	dir := t.TempDir()
	hotPayloads := clusterqueue.NewShardedHotPayloadCache(clusterqueue.NodeHotPayloadBytes)

	node, err := cluster.OpenLocal(cluster.Config{
		Directory:       filepath.Join(dir, "cluster"),
		Shards:          1,
		EnableAuthGroup: true,
		EnableMQTTGroup: true,
		NewMachine: func(shard uint64) clusterraft.Machine {
			return server.NewClusterHotPayloadMachine(hotPayloads.ForShard(shard))
		},
	})
	if err != nil {
		t.Fatalf("cluster.OpenLocal: %v", err)
	}
	t.Cleanup(func() {
		if err := node.Close(); err != nil {
			t.Errorf("node.Close: %v", err)
		}
	})

	raftAuth := auth.NewRaftAuthenticator(node.AuthMachine(), clusterAuthSubmitter{node: node})

	const bearerToken = "sq_live_ws_http_e2e_admin_token_9876543210"
	seedCtx, cancelSeed := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancelSeed()
	if err := raftAuth.CreateAPIKey(seedCtx, "key-ws-e2e", "ws-e2e-admin", bearerToken, []string{"administrator"}, []string{"auth:write"}, 0); err != nil {
		t.Fatalf("CreateAPIKey: %v", err)
	}

	// Start real MQTT TCP broker on ephemeral port.
	mqttSrv := mqtt.NewServer(mqtt.Config{
		Address:       "127.0.0.1:0",
		MaxPacketSize: config.DefaultConfig().MQTT.MaxPacketSize,
		Authenticator: raftAuth,
	})
	if err := mqttSrv.Start(); err != nil {
		t.Fatalf("mqtt.Start: %v", err)
	}
	t.Cleanup(func() {
		_ = mqttSrv.Stop()
	})

	// Start dedicated MQTT WS + HTTP + SSE data-plane server on its own ephemeral port.
	mqttHTTPSrv := mqtt.NewHTTPServer(mqtt.HTTPConfig{
		Address:       "127.0.0.1:0",
		Server:        mqttSrv,
		Authenticator: raftAuth,
	})
	if err := mqttHTTPSrv.Start(); err != nil {
		t.Fatalf("mqttHTTPServer.Start: %v", err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = mqttHTTPSrv.Shutdown(ctx)
	})

	// Start separate Management (Admin) control-plane server on its own ephemeral port.
	cfg := config.DefaultConfig()
	cfg.Security.AuthenticationEnabled = true
	cfg.Management.Enabled = true
	cfg.Management.Address = "127.0.0.1"
	cfg.Management.Port = 0
	cfg.Management.Authentication = config.ManagementAuthenticationInherit

	mgmtSrv, err := management.New(management.Options{
		Config:        cfg,
		Cluster:       node,
		Authenticator: raftAuth,
		MQTT:          mqttSrv,
		Logger:        zap.NewNop(),
	})
	if err != nil {
		t.Fatalf("management.New: %v", err)
	}
	if err := mgmtSrv.Start(); err != nil {
		t.Fatalf("management.Start: %v", err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = mgmtSrv.Shutdown(ctx)
	})

	mgmtBase := "http://" + mgmtSrv.Addr().String()
	mqttAddr := mqttSrv.Addr().String()
	mqttHTTPAddr := mqttHTTPSrv.Addr().String()
	mqttHTTPBase := "http://" + mqttHTTPAddr
	httpClient := &http.Client{Timeout: 5 * time.Second}
	// Step 9 asserts that Shutdown ends an open SSE stream promptly. net/http's
	// Server.Shutdown counts a connection that has not sent a request as active
	// until it is 5 s old, and a pooled client can leave one behind (it dials
	// while the previous connection is still on its way back to the pool). So
	// the data-plane port is reached without keep-alive: every connection
	// carries exactly one request, and Shutdown waits only on the SSE stream.
	dataPlaneClient := &http.Client{Timeout: 5 * time.Second, Transport: &http.Transport{DisableKeepAlives: true}}

	doAdminReq := func(method, path string, body any) *http.Response {
		t.Helper()
		var rdr io.Reader
		if body != nil {
			raw, err := json.Marshal(body)
			if err != nil {
				t.Fatalf("marshal body: %v", err)
			}
			rdr = bytes.NewReader(raw)
		}
		req, err := http.NewRequest(method, mgmtBase+path, rdr)
		if err != nil {
			t.Fatalf("NewRequest %s %s: %v", method, path, err)
		}
		req.Header.Set("Authorization", "Bearer "+bearerToken)
		if body != nil {
			req.Header.Set("Content-Type", "application/json")
		}
		resp, err := httpClient.Do(req)
		if err != nil {
			t.Fatalf("admin HTTP %s %s: %v", method, path, err)
		}
		return resp
	}

	// 1. Provision MQTT user iot-sensor + Topic ACLs via Admin port.
	putResp := doAdminReq(http.MethodPut, "/api/strangeq/auth/users/iot-sensor", map[string]any{
		"password": "iot-sensor-secret",
		"tags":     []string{"device"},
		"topic_acls": []map[string]any{
			{"action": "publish", "permission": "deny", "topic": "admin/#"},
			{"action": "subscribe", "permission": "deny", "topic": "admin/#"},
			{"action": "publish", "permission": "allow", "topic": "sensors/#"},
			{"action": "subscribe", "permission": "allow", "topic": "sensors/#"},
		},
	})
	putBody, _ := io.ReadAll(putResp.Body)
	_ = putResp.Body.Close()
	if putResp.StatusCode != http.StatusCreated && putResp.StatusCode != http.StatusOK {
		t.Fatalf("PUT iot-sensor: status %d, body: %s", putResp.StatusCode, string(putBody))
	}

	// 2. Assert control-plane isolation on the MQTT WS/HTTP data-plane port.
	for _, adminPath := range []string{"/api/overview", "/api/strangeq/auth/users"} {
		resp, err := dataPlaneClient.Get(mqttHTTPBase + adminPath)
		if err != nil {
			t.Fatalf("GET %s on MQTT HTTP port: %v", adminPath, err)
		}
		_ = resp.Body.Close()
		if resp.StatusCode != http.StatusNotFound {
			t.Fatalf("control-plane isolation failed: GET %s on MQTT HTTP port returned %d, want 404", adminPath, resp.StatusCode)
		}
	}

	// 3. Connect MQTT 5.0 client over WebSockets to /mqtt and verify /ws alias.
	wsAliasConn, _ := dialTestMQTTWebSocket(t, mqttHTTPAddr, "/ws")
	_ = wsAliasConn.Close()

	wsConn, wsReader := dialTestMQTTWebSocket(t, mqttHTTPAddr, "/mqtt")
	defer wsConn.Close()
	_ = wsConn.SetDeadline(time.Now().Add(5 * time.Second))

	if err := wsConn.writeMQTTPacket(&mqtt.ConnectPacket{
		ProtocolName:  "MQTT",
		ProtocolLevel: mqtt.ProtocolMQTT50,
		CleanStart:    true,
		UsernameFlag:  true,
		PasswordFlag:  true,
		KeepAlive:     30,
		ClientID:      "ws-sensor-1",
		Username:      "iot-sensor",
		Password:      []byte("iot-sensor-secret"),
	}, mqtt.ProtocolMQTT50); err != nil {
		t.Fatalf("ws write CONNECT: %v", err)
	}
	pkt, err := mqtt.ReadPacket(wsReader, mqtt.ProtocolMQTT50, mqtt.DefaultMaxPacketSize)
	if err != nil {
		t.Fatalf("ws read CONNACK: %v", err)
	}
	wsAck, ok := pkt.(*mqtt.ConnAckPacket)
	if !ok || wsAck.ReasonCode != mqtt.ConnAckAccepted {
		t.Fatalf("ws CONNACK = %#v, want accepted", pkt)
	}

	if err := wsConn.writeMQTTPacket(&mqtt.SubscribePacket{
		PacketID: 1,
		Subscriptions: []mqtt.Subscription{
			{TopicFilter: "sensors/#", QoS: 1},
		},
	}, mqtt.ProtocolMQTT50); err != nil {
		t.Fatalf("ws write SUBSCRIBE: %v", err)
	}
	subAckPkt, err := mqtt.ReadPacket(wsReader, mqtt.ProtocolMQTT50, mqtt.DefaultMaxPacketSize)
	if err != nil {
		t.Fatalf("ws read SUBACK: %v", err)
	}
	wsSubAck, ok := subAckPkt.(*mqtt.SubAckPacket)
	if !ok || len(wsSubAck.ReasonCodes) != 1 || wsSubAck.ReasonCodes[0] != 1 {
		t.Fatalf("ws SUBACK = %#v, want QoS 1 granted", subAckPkt)
	}

	// 4. Open SSE stream on the MQTT WS/HTTP port using Basic auth.
	sseCtx, cancelSSE := context.WithCancel(context.Background())
	defer cancelSSE()
	sseReq, err := http.NewRequestWithContext(sseCtx, http.MethodGet, mqttHTTPBase+"/subscribe?filter=sensors/%23", nil)
	if err != nil {
		t.Fatalf("NewRequest SSE: %v", err)
	}
	sseReq.SetBasicAuth("iot-sensor", "iot-sensor-secret")
	sseClient := &http.Client{Transport: &http.Transport{DisableKeepAlives: true}}
	sseResp, err := sseClient.Do(sseReq)
	if err != nil {
		t.Fatalf("SSE GET /subscribe: %v", err)
	}
	defer sseResp.Body.Close()
	if sseResp.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(sseResp.Body)
		t.Fatalf("SSE status = %d, want 200; body=%s", sseResp.StatusCode, string(body))
	}
	if ct := sseResp.Header.Get("Content-Type"); !strings.HasPrefix(ct, "text/event-stream") {
		t.Fatalf("SSE Content-Type = %q, want text/event-stream", ct)
	}

	type sseMsg struct {
		Topic           string `json:"topic"`
		Payload         string `json:"payload"`
		PayloadEncoding string `json:"payload_encoding"`
		QoS             uint8  `json:"qos"`
	}
	sseConnected := make(chan struct{})
	sseEvents := make(chan sseMsg, 8)
	sseDone := make(chan struct{})
	go func() {
		defer close(sseDone)
		scanner := bufio.NewScanner(sseResp.Body)
		connectedSent := false
		for scanner.Scan() {
			line := scanner.Text()
			if line == ": connected" && !connectedSent {
				connectedSent = true
				close(sseConnected)
				continue
			}
			if strings.HasPrefix(line, "data: ") {
				var m sseMsg
				if err := json.Unmarshal([]byte(strings.TrimPrefix(line, "data: ")), &m); err == nil {
					sseEvents <- m
				}
			}
		}
	}()

	select {
	case <-sseConnected:
	case <-time.After(10 * time.Second):
		t.Fatal("timed out waiting for SSE : connected comment")
	}

	// 5. Publish from a TCP MQTT client and verify BOTH WebSocket client and SSE stream receive it.
	tcpConn, tcpReader, tcpAck := mqttDialAndConnect(t, mqttAddr, "tcp-sensor-1", "iot-sensor", "iot-sensor-secret")
	defer tcpConn.Close()
	if tcpAck.ReasonCode != mqtt.ConnAckAccepted {
		t.Fatalf("tcp CONNACK = 0x%02x, want accepted", tcpAck.ReasonCode)
	}

	if err := mqtt.WritePacket(tcpConn, &mqtt.PublishPacket{
		Topic:    "sensors/tcp",
		QoS:      1,
		PacketID: 10,
		Payload:  []byte("from-tcp"),
	}, mqtt.ProtocolMQTT50); err != nil {
		t.Fatalf("tcp write PUBLISH: %v", err)
	}
	if ackPkt, err := mqtt.ReadPacket(tcpReader, mqtt.ProtocolMQTT50, mqtt.DefaultMaxPacketSize); err != nil {
		t.Fatalf("tcp read PUBACK: %v", err)
	} else if pa, ok := ackPkt.(*mqtt.PubAckPacket); !ok || pa.ReasonCode != mqtt.ReasonSuccess {
		t.Fatalf("tcp PUBACK = %#v, want ReasonSuccess", ackPkt)
	}

	_ = wsConn.SetDeadline(time.Now().Add(5 * time.Second))
	wsPkt1, err := mqtt.ReadPacket(wsReader, mqtt.ProtocolMQTT50, mqtt.DefaultMaxPacketSize)
	if err != nil {
		t.Fatalf("ws read PUBLISH from TCP: %v", err)
	}
	if pub, ok := wsPkt1.(*mqtt.PublishPacket); !ok || pub.Topic != "sensors/tcp" || string(pub.Payload) != "from-tcp" {
		t.Fatalf("ws received %#v, want sensors/tcp=from-tcp", wsPkt1)
	}

	select {
	case ev := <-sseEvents:
		if ev.Topic != "sensors/tcp" || ev.Payload != "from-tcp" {
			t.Fatalf("SSE received %+v, want sensors/tcp=from-tcp", ev)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("timed out waiting for SSE event from TCP publish")
	}

	// 6. Publish via HTTP POST /publish (retain: true) and verify BOTH WebSocket and SSE receive it.
	doDataPlaneReq := func(method, path string, body any, withAuth bool) *http.Response {
		t.Helper()
		var rdr io.Reader
		if body != nil {
			raw, err := json.Marshal(body)
			if err != nil {
				t.Fatalf("marshal body: %v", err)
			}
			rdr = bytes.NewReader(raw)
		}
		req, err := http.NewRequest(method, mqttHTTPBase+path, rdr)
		if err != nil {
			t.Fatalf("NewRequest %s %s: %v", method, path, err)
		}
		if withAuth {
			req.SetBasicAuth("iot-sensor", "iot-sensor-secret")
		}
		if body != nil {
			req.Header.Set("Content-Type", "application/json")
		}
		resp, err := dataPlaneClient.Do(req)
		if err != nil {
			t.Fatalf("data-plane HTTP %s %s: %v", method, path, err)
		}
		return resp
	}

	pubResp := doDataPlaneReq(http.MethodPost, "/publish", map[string]any{
		"topic":   "sensors/http",
		"payload": "from-http",
		"qos":     1,
		"retain":  true,
	}, true)
	pubBody, _ := io.ReadAll(pubResp.Body)
	_ = pubResp.Body.Close()
	if pubResp.StatusCode != http.StatusOK {
		t.Fatalf("POST /publish: status %d, body=%s", pubResp.StatusCode, string(pubBody))
	}

	_ = wsConn.SetDeadline(time.Now().Add(5 * time.Second))
	wsPkt2, err := mqtt.ReadPacket(wsReader, mqtt.ProtocolMQTT50, mqtt.DefaultMaxPacketSize)
	if err != nil {
		t.Fatalf("ws read PUBLISH from HTTP: %v", err)
	}
	if pub, ok := wsPkt2.(*mqtt.PublishPacket); !ok || pub.Topic != "sensors/http" || string(pub.Payload) != "from-http" {
		t.Fatalf("ws received %#v, want sensors/http=from-http", wsPkt2)
	}

	select {
	case ev := <-sseEvents:
		if ev.Topic != "sensors/http" || ev.Payload != "from-http" {
			t.Fatalf("SSE received %+v, want sensors/http=from-http", ev)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("timed out waiting for SSE event from HTTP publish")
	}

	// 7. Verify GET /retained, DELETE /retained/sensors/http, 403 on admin/secret, 401 unauthenticated.
	retResp := doDataPlaneReq(http.MethodGet, "/retained", nil, true)
	retBody, _ := io.ReadAll(retResp.Body)
	_ = retResp.Body.Close()
	if retResp.StatusCode != http.StatusOK {
		t.Fatalf("GET /retained: status %d, body=%s", retResp.StatusCode, string(retBody))
	}
	var retainedList []struct {
		Topic   string `json:"topic"`
		Payload string `json:"payload"`
	}
	if err := json.Unmarshal(retBody, &retainedList); err != nil {
		t.Fatalf("unmarshal GET /retained: %v", err)
	}
	foundRetained := false
	for _, item := range retainedList {
		if item.Topic == "sensors/http" && item.Payload == "from-http" {
			foundRetained = true
		}
	}
	if !foundRetained {
		t.Fatalf("GET /retained did not contain sensors/http=from-http: %s", string(retBody))
	}

	delRetResp := doDataPlaneReq(http.MethodDelete, "/retained/sensors/http", nil, true)
	_ = delRetResp.Body.Close()
	if delRetResp.StatusCode != http.StatusNoContent {
		t.Fatalf("DELETE /retained/sensors/http: status %d, want 204", delRetResp.StatusCode)
	}

	retAfterResp := doDataPlaneReq(http.MethodGet, "/retained", nil, true)
	retAfterBody, _ := io.ReadAll(retAfterResp.Body)
	_ = retAfterResp.Body.Close()
	if retAfterResp.StatusCode != http.StatusOK {
		t.Fatalf("GET /retained after delete: status %d", retAfterResp.StatusCode)
	}
	var retainedAfter []struct {
		Topic string `json:"topic"`
	}
	if err := json.Unmarshal(retAfterBody, &retainedAfter); err != nil {
		t.Fatalf("unmarshal GET /retained after delete: %v", err)
	}
	for _, item := range retainedAfter {
		if item.Topic == "sensors/http" {
			t.Fatalf("expected sensors/http to be cleared from retained store, still present: %s", string(retAfterBody))
		}
	}

	denyResp := doDataPlaneReq(http.MethodPost, "/publish", map[string]any{
		"topic":   "admin/secret",
		"payload": "nope",
	}, true)
	_ = denyResp.Body.Close()
	if denyResp.StatusCode != http.StatusForbidden {
		t.Fatalf("POST /publish to admin/secret: status %d, want 403", denyResp.StatusCode)
	}

	unauthResp := doDataPlaneReq(http.MethodPost, "/publish", map[string]any{
		"topic":   "sensors/unauth",
		"payload": "nope",
	}, false)
	_ = unauthResp.Body.Close()
	if unauthResp.StatusCode != http.StatusUnauthorized {
		t.Fatalf("unauthenticated POST /publish: status %d, want 401", unauthResp.StatusCode)
	}

	// 8. Verify Admin port GET /api/strangeq/mqtt/clients lists the live connected MQTT clients.
	clientsResp := doAdminReq(http.MethodGet, "/api/strangeq/mqtt/clients", nil)
	clientsBody, _ := io.ReadAll(clientsResp.Body)
	_ = clientsResp.Body.Close()
	if clientsResp.StatusCode != http.StatusOK {
		t.Fatalf("GET /api/strangeq/mqtt/clients: status %d, body=%s", clientsResp.StatusCode, string(clientsBody))
	}
	var clients []struct {
		ClientID string `json:"client_id"`
		Username string `json:"username"`
	}
	if err := json.Unmarshal(clientsBody, &clients); err != nil {
		t.Fatalf("unmarshal /api/strangeq/mqtt/clients: %v", err)
	}
	seenWS, seenTCP := false, false
	for _, c := range clients {
		if c.ClientID == "ws-sensor-1" && c.Username == "iot-sensor" {
			seenWS = true
		}
		if c.ClientID == "tcp-sensor-1" && c.Username == "iot-sensor" {
			seenTCP = true
		}
	}
	if !seenWS || !seenTCP {
		t.Fatalf("expected both ws-sensor-1 and tcp-sensor-1 in /api/strangeq/mqtt/clients, got: %s", string(clientsBody))
	}

	// 9. Shut mqttHTTPSrv down while the SSE stream is open. The shutdown has
	// no deadline: it returns only if it ends the stream, which never ends on
	// its own.
	shutdown := make(chan error, 1)
	go func() { shutdown <- mqttHTTPSrv.Shutdown(context.Background()) }()
	select {
	case err := <-shutdown:
		if err != nil {
			t.Fatalf("mqttHTTPSrv.Shutdown with open SSE stream failed: %v", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("mqttHTTPSrv.Shutdown waited on the open SSE stream")
	}
	select {
	case <-sseDone:
	case <-time.After(10 * time.Second):
		t.Fatal("SSE reader did not terminate after mqttHTTPSrv.Shutdown")
	}
}
