package mqtt

import (
	"bufio"
	"bytes"
	"encoding/binary"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

// writeMaskedClientFrame writes an RFC 6455 masked client-to-server frame.
func writeMaskedClientFrame(w io.Writer, fin bool, opcode byte, mask [4]byte, payload []byte) error {
	var hdr [14]byte
	b0 := opcode & 0x0f
	if fin {
		b0 |= 0x80
	}
	hdr[0] = b0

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
	copy(hdr[idx:idx+4], mask[:])
	idx += 4

	if _, err := w.Write(hdr[:idx]); err != nil {
		return err
	}
	if n == 0 {
		return nil
	}
	masked := make([]byte, n)
	for i := range payload {
		masked[i] = payload[i] ^ mask[i&3]
	}
	_, err := w.Write(masked)
	return err
}

// readServerFrame reads an unmasked RFC 6455 server-to-client frame.
func readServerFrame(r io.Reader) (fin bool, opcode byte, payload []byte, err error) {
	var hdr [2]byte
	if _, err = io.ReadFull(r, hdr[:]); err != nil {
		return false, 0, nil, err
	}
	fin = hdr[0]&0x80 != 0
	opcode = hdr[0] & 0x0f
	if hdr[1]&0x80 != 0 {
		return false, 0, nil, errors.New("server frame must not be masked")
	}
	length := uint64(hdr[1] & 0x7f)
	switch length {
	case 126:
		var ext [2]byte
		if _, err = io.ReadFull(r, ext[:]); err != nil {
			return false, 0, nil, err
		}
		length = uint64(binary.BigEndian.Uint16(ext[:]))
	case 127:
		var ext [8]byte
		if _, err = io.ReadFull(r, ext[:]); err != nil {
			return false, 0, nil, err
		}
		length = binary.BigEndian.Uint64(ext[:])
	}
	payload = make([]byte, length)
	if _, err = io.ReadFull(r, payload); err != nil {
		return false, 0, nil, err
	}
	return fin, opcode, payload, nil
}

func TestComputeWSAcceptRFC6455Vector(t *testing.T) {
	// RFC 6455 §1.3 official example vector.
	got := computeWSAccept("dGhlIHNhbXBsZSBub25jZQ==")
	want := "s3pPLMBiTxaQ9kYGzzhZRbK+xOo="
	if got != want {
		t.Fatalf("computeWSAccept = %q, want %q", got, want)
	}
}

func TestNegotiateWSSubprotocol(t *testing.T) {
	cases := []struct {
		in   []string
		want string
	}{
		{nil, ""},
		{[]string{"chat"}, ""},
		{[]string{"mqttv3.1"}, "mqttv3.1"},
		{[]string{"mqttv3.1, mqtt"}, "mqtt"},
		{[]string{"MQTT"}, "mqtt"},
		{[]string{"chat", "mqttv3.1"}, "mqttv3.1"},
	}
	for _, tc := range cases {
		if got := negotiateWSSubprotocol(tc.in); got != tc.want {
			t.Errorf("negotiateWSSubprotocol(%v) = %q, want %q", tc.in, got, tc.want)
		}
	}
}

func TestUpgradeWebSocketValidation(t *testing.T) {
	tests := []struct {
		name       string
		method     string
		headers    map[string]string
		wantStatus int
	}{
		{
			name:       "non-GET method",
			method:     http.MethodPost,
			wantStatus: http.StatusMethodNotAllowed,
		},
		{
			name:   "missing Connection header",
			method: http.MethodGet,
			headers: map[string]string{
				"Upgrade":               "websocket",
				"Sec-WebSocket-Version": "13",
				"Sec-WebSocket-Key":     "dGhlIHNhbXBsZSBub25jZQ==",
			},
			wantStatus: http.StatusBadRequest,
		},
		{
			name:   "missing Upgrade header",
			method: http.MethodGet,
			headers: map[string]string{
				"Connection":            "Upgrade",
				"Sec-WebSocket-Version": "13",
				"Sec-WebSocket-Key":     "dGhlIHNhbXBsZSBub25jZQ==",
			},
			wantStatus: http.StatusBadRequest,
		},
		{
			name:   "wrong WebSocket version",
			method: http.MethodGet,
			headers: map[string]string{
				"Connection":            "keep-alive, Upgrade",
				"Upgrade":               "websocket",
				"Sec-WebSocket-Version": "8",
				"Sec-WebSocket-Key":     "dGhlIHNhbXBsZSBub25jZQ==",
			},
			wantStatus: http.StatusUpgradeRequired,
		},
		{
			name:   "invalid Sec-WebSocket-Key",
			method: http.MethodGet,
			headers: map[string]string{
				"Connection":            "Upgrade",
				"Upgrade":               "websocket",
				"Sec-WebSocket-Version": "13",
				"Sec-WebSocket-Key":     "not-16-bytes",
			},
			wantStatus: http.StatusBadRequest,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			req := httptest.NewRequest(tc.method, "/mqtt", nil)
			for k, v := range tc.headers {
				req.Header.Set(k, v)
			}
			rec := httptest.NewRecorder()
			conn, err := UpgradeWebSocket(rec, req)
			if err == nil || conn != nil {
				t.Fatalf("expected upgrade error, got conn=%v err=%v", conn, err)
			}
			if rec.Code != tc.wantStatus {
				t.Fatalf("status = %d, want %d", rec.Code, tc.wantStatus)
			}
		})
	}
}

func TestWSConnFragmentationAndMasking(t *testing.T) {
	c1, c2 := net.Pipe()
	defer c1.Close()
	defer c2.Close()

	srvConn := newWSConn(c1, nil, 4096)
	mask := [4]byte{0x12, 0x34, 0x56, 0x78}

	large := bytes.Repeat([]byte("strangeq-ws-"), 30) // 360 bytes (> 125 extended 16-bit len)
	errCh := make(chan error, 1)
	go func() {
		if err := writeMaskedClientFrame(c2, false, wsOpBinary, mask, []byte("hello ")); err != nil {
			errCh <- err
			return
		}
		if err := writeMaskedClientFrame(c2, false, wsOpContinuation, mask, []byte("fragmented ")); err != nil {
			errCh <- err
			return
		}
		if err := writeMaskedClientFrame(c2, true, wsOpContinuation, mask, []byte("world!")); err != nil {
			errCh <- err
			return
		}
		if err := writeMaskedClientFrame(c2, true, wsOpBinary, mask, large); err != nil {
			errCh <- err
			return
		}
		errCh <- nil
	}()

	wantFrag := []byte("hello fragmented world!")
	gotFrag := make([]byte, len(wantFrag))
	if _, err := io.ReadFull(srvConn, gotFrag); err != nil {
		t.Fatalf("ReadFull frag: %v", err)
	}
	if !bytes.Equal(gotFrag, wantFrag) {
		t.Fatalf("got %q, want %q", gotFrag, wantFrag)
	}

	gotLarge := make([]byte, len(large))
	if _, err := io.ReadFull(srvConn, gotLarge); err != nil {
		t.Fatalf("ReadFull large: %v", err)
	}
	if !bytes.Equal(gotLarge, large) {
		t.Fatalf("large payload mismatch")
	}

	if err := <-errCh; err != nil {
		t.Fatalf("client writer: %v", err)
	}

	// Verify server->client unmasked binary write (extended 16-bit length).
	writeDone := make(chan error, 1)
	go func() {
		_, err := srvConn.Write(large)
		writeDone <- err
	}()
	fin, op, payload, err := readServerFrame(c2)
	if err != nil {
		t.Fatalf("readServerFrame: %v", err)
	}
	if !fin || op != wsOpBinary || !bytes.Equal(payload, large) {
		t.Fatalf("server frame mismatch: fin=%v op=%d len=%d", fin, op, len(payload))
	}
	if err := <-writeDone; err != nil {
		t.Fatalf("srvConn.Write: %v", err)
	}
}

func TestWSConnPingPongAndClose(t *testing.T) {
	c1, c2 := net.Pipe()
	defer c1.Close()
	defer c2.Close()

	srvConn := newWSConn(c1, nil, 4096)
	mask := [4]byte{0xaa, 0xbb, 0xcc, 0xdd}

	go func() {
		_ = writeMaskedClientFrame(c2, true, wsOpPing, mask, []byte("ping-123"))
		_ = writeMaskedClientFrame(c2, true, wsOpBinary, mask, []byte("ok"))
		var closeBody [2]byte
		binary.BigEndian.PutUint16(closeBody[:], wsCloseNormal)
		_ = writeMaskedClientFrame(c2, true, wsOpClose, mask, closeBody[:])
	}()

	// Read server's Pong response concurrently so net.Pipe doesn't deadlock.
	pongCh := make(chan []byte, 1)
	closeCh := make(chan uint16, 1)
	go func() {
		_, op, body, err := readServerFrame(c2)
		if err == nil && op == wsOpPong {
			pongCh <- body
		}
		_, op2, body2, err2 := readServerFrame(c2)
		if err2 == nil && op2 == wsOpClose && len(body2) >= 2 {
			closeCh <- binary.BigEndian.Uint16(body2[:2])
		}
	}()

	buf := make([]byte, 2)
	if _, err := io.ReadFull(srvConn, buf); err != nil {
		t.Fatalf("ReadFull data after ping: %v", err)
	}
	if string(buf) != "ok" {
		t.Fatalf("got %q, want %q", buf, "ok")
	}

	select {
	case pong := <-pongCh:
		if string(pong) != "ping-123" {
			t.Fatalf("pong payload = %q, want %q", pong, "ping-123")
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for Pong frame")
	}

	_, err := srvConn.Read(buf)
	if !errors.Is(err, io.EOF) {
		t.Fatalf("Read after Close = %v, want io.EOF", err)
	}

	select {
	case code := <-closeCh:
		if code != wsCloseNormal {
			t.Fatalf("close echo code = %d, want %d", code, wsCloseNormal)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for Close echo frame")
	}
}

func TestWSConnRejectsUnmaskedAndOversizedFrames(t *testing.T) {
	t.Run("unmasked client frame", func(t *testing.T) {
		c1, c2 := net.Pipe()
		defer c1.Close()
		defer c2.Close()

		srvConn := newWSConn(c1, nil, 128)
		go func() {
			// Unmasked binary frame: FIN=1, op=2, MASK=0, len=3
			_, _ = c2.Write([]byte{0x82, 0x03, 'a', 'b', 'c'})
			_, _, _, _ = readServerFrame(c2)
		}()

		var buf [8]byte
		_, err := srvConn.Read(buf[:])
		if !errors.Is(err, ErrWSProtocol) {
			t.Fatalf("err = %v, want ErrWSProtocol", err)
		}
	})

	t.Run("single frame exceeds maxFrameSize", func(t *testing.T) {
		c1, c2 := net.Pipe()
		defer c1.Close()
		defer c2.Close()

		srvConn := newWSConn(c1, nil, 16)
		go func() {
			_ = writeMaskedClientFrame(c2, true, wsOpBinary, [4]byte{1, 2, 3, 4}, make([]byte, 17))
			_, _, _, _ = readServerFrame(c2)
		}()

		var buf [32]byte
		_, err := srvConn.Read(buf[:])
		if !errors.Is(err, ErrWSFrameTooLarge) {
			t.Fatalf("err = %v, want ErrWSFrameTooLarge", err)
		}
	})

	t.Run("fragmented frames exceed maxFrameSize", func(t *testing.T) {
		c1, c2 := net.Pipe()
		defer c1.Close()
		defer c2.Close()

		srvConn := newWSConn(c1, nil, 16)
		go func() {
			_ = writeMaskedClientFrame(c2, false, wsOpBinary, [4]byte{1, 2, 3, 4}, make([]byte, 10))
			_ = writeMaskedClientFrame(c2, true, wsOpContinuation, [4]byte{1, 2, 3, 4}, make([]byte, 10))
			_, _, _, _ = readServerFrame(c2)
		}()

		var buf [32]byte
		if _, err := io.ReadFull(srvConn, buf[:10]); err != nil {
			t.Fatalf("first fragment read: %v", err)
		}
		_, err := srvConn.Read(buf[:])
		if !errors.Is(err, ErrWSFrameTooLarge) {
			t.Fatalf("err = %v, want ErrWSFrameTooLarge", err)
		}
	})

	t.Run("text frame rejected per MQTT spec", func(t *testing.T) {
		c1, c2 := net.Pipe()
		defer c1.Close()
		defer c2.Close()

		srvConn := newWSConn(c1, nil, 128)
		closeCodeCh := make(chan uint16, 1)
		go func() {
			_ = writeMaskedClientFrame(c2, true, wsOpText, [4]byte{1, 2, 3, 4}, []byte("hello"))
		}()
		go func() {
			_, op, payload, err := readServerFrame(c2)
			if err == nil && op == wsOpClose && len(payload) >= 2 {
				closeCodeCh <- binary.BigEndian.Uint16(payload[:2])
			}
		}()

		var buf [16]byte
		_, err := srvConn.Read(buf[:])
		if !errors.Is(err, ErrWSProtocol) {
			t.Fatalf("err = %v, want ErrWSProtocol", err)
		}
		select {
		case code := <-closeCodeCh:
			if code != wsCloseProtocolErr {
				t.Fatalf("close code = %d, want %d", code, wsCloseProtocolErr)
			}
		case <-time.After(2 * time.Second):
			t.Fatal("timed out waiting for close frame after text opcode")
		}
	})
}

func TestWSConnCloseDoesNotDeadlockWhenWriteBlocked(t *testing.T) {
	t.Run("blocked data write", func(t *testing.T) {
		c1, c2 := net.Pipe()
		defer c2.Close()

		srvConn := newWSConn(c1, nil, 4096)

		writeErrCh := make(chan error, 1)
		go func() {
			// Unreading peer on net.Pipe blocks Write inside c.conn.Write while holding writeMu.
			_, err := srvConn.Write([]byte("blocked-write-payload"))
			writeErrCh <- err
		}()

		// Give the writer goroutine a moment to enter c.conn.Write holding writeMu.
		time.Sleep(25 * time.Millisecond)

		closeDone := make(chan error, 1)
		go func() {
			closeDone <- srvConn.Close()
		}()

		select {
		case <-closeDone:
		case <-time.After(1 * time.Second):
			t.Fatal("wsConn.Close() deadlocked while Write was blocked")
		}

		select {
		case err := <-writeErrCh:
			if err == nil {
				t.Fatal("expected blocked Write to fail after Close")
			}
		case <-time.After(1 * time.Second):
			t.Fatal("blocked Write did not unblock after wsConn.Close()")
		}
	})

	t.Run("blocked ping pong write", func(t *testing.T) {
		c1, c2 := net.Pipe()
		defer c2.Close()

		srvConn := newWSConn(c1, nil, 4096)

		// Send a Ping frame without reading the server's Pong response.
		go func() {
			_ = writeMaskedClientFrame(c2, true, wsOpPing, [4]byte{9, 8, 7, 6}, []byte("ping"))
		}()

		readErrCh := make(chan error, 1)
		go func() {
			var buf [16]byte
			_, err := srvConn.Read(buf[:])
			readErrCh <- err
		}()

		// Wait for Read to consume the Ping and block writing the Pong frame.
		time.Sleep(25 * time.Millisecond)

		closeDone := make(chan error, 1)
		go func() {
			closeDone <- srvConn.Close()
		}()

		select {
		case <-closeDone:
		case <-time.After(1 * time.Second):
			t.Fatal("wsConn.Close() deadlocked while Pong write was blocked")
		}

		select {
		case err := <-readErrCh:
			if err == nil {
				t.Fatal("expected blocked Read/Pong to fail after Close")
			}
		case <-time.After(1 * time.Second):
			t.Fatal("blocked Read/Pong did not unblock after wsConn.Close()")
		}
	})
}

func TestWebSocketMQTT311EndToEnd(t *testing.T) {
	srv := NewServer(Config{MaxPacketSize: 64 << 10})
	defer srv.Stop()

	httpSrv := httptest.NewServer(srv.WebSocketHandler())
	defer httpSrv.Close()

	rawConn, err := net.DialTimeout("tcp", httpSrv.Listener.Addr().String(), 2*time.Second)
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	defer rawConn.Close()
	_ = rawConn.SetDeadline(time.Now().Add(5 * time.Second))

	// Perform RFC 6455 HTTP upgrade handshake.
	req := "GET /mqtt HTTP/1.1\r\n" +
		"Host: localhost\r\n" +
		"Upgrade: websocket\r\n" +
		"Connection: Upgrade\r\n" +
		"Sec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\n" +
		"Sec-WebSocket-Version: 13\r\n" +
		"Sec-WebSocket-Protocol: mqttv3.1, mqtt\r\n\r\n"
	if _, err := io.WriteString(rawConn, req); err != nil {
		t.Fatalf("write upgrade: %v", err)
	}

	br := bufio.NewReader(rawConn)
	resp, err := http.ReadResponse(br, &http.Request{Method: http.MethodGet})
	if err != nil {
		t.Fatalf("ReadResponse: %v", err)
	}
	if resp.StatusCode != http.StatusSwitchingProtocols {
		t.Fatalf("status = %d, want 101", resp.StatusCode)
	}
	if got := resp.Header.Get("Sec-WebSocket-Accept"); got != "s3pPLMBiTxaQ9kYGzzhZRbK+xOo=" {
		t.Fatalf("Sec-WebSocket-Accept = %q", got)
	}
	if got := resp.Header.Get("Sec-WebSocket-Protocol"); got != "mqtt" {
		t.Fatalf("Sec-WebSocket-Protocol = %q, want mqtt", got)
	}

	mask := [4]byte{0xde, 0xad, 0xbe, 0xef}

	// Send MQTT 3.1.1 CONNECT inside masked binary WS frame.
	connBytes, err := EncodePacket(&ConnectPacket{
		ProtocolName:  "MQTT",
		ProtocolLevel: ProtocolMQTT311,
		CleanStart:    true,
		KeepAlive:     30,
		ClientID:      "ws-client-1",
	}, ProtocolMQTT311)
	if err != nil {
		t.Fatalf("EncodePacket CONNECT: %v", err)
	}
	if err := writeMaskedClientFrame(rawConn, true, wsOpBinary, mask, connBytes); err != nil {
		t.Fatalf("write CONNECT frame: %v", err)
	}

	// Read CONNACK from unmasked WS binary frame.
	_, op, framePayload, err := readServerFrame(br)
	if err != nil {
		t.Fatalf("read CONNACK frame: %v", err)
	}
	if op != wsOpBinary {
		t.Fatalf("opcode = %d, want binary", op)
	}
	pkt, err := ReadPacket(bufio.NewReader(bytes.NewReader(framePayload)), ProtocolMQTT311, DefaultMaxPacketSize)
	if err != nil {
		t.Fatalf("ReadPacket CONNACK: %v", err)
	}
	connAck, ok := pkt.(*ConnAckPacket)
	if !ok || connAck.ReasonCode != ConnAckAccepted {
		t.Fatalf("unexpected CONNACK: %#v", pkt)
	}

	// Subscribe to "sensors/+/temp".
	subBytes, err := EncodePacket(&SubscribePacket{
		PacketID: 1,
		Subscriptions: []Subscription{
			{TopicFilter: "sensors/+/temp", QoS: 0},
		},
	}, ProtocolMQTT311)
	if err != nil {
		t.Fatalf("EncodePacket SUBSCRIBE: %v", err)
	}
	if err := writeMaskedClientFrame(rawConn, true, wsOpBinary, mask, subBytes); err != nil {
		t.Fatalf("write SUBSCRIBE frame: %v", err)
	}
	_, _, subAckPayload, err := readServerFrame(br)
	if err != nil {
		t.Fatalf("read SUBACK frame: %v", err)
	}
	pkt, err = ReadPacket(bufio.NewReader(bytes.NewReader(subAckPayload)), ProtocolMQTT311, DefaultMaxPacketSize)
	if err != nil {
		t.Fatalf("ReadPacket SUBACK: %v", err)
	}
	if _, ok := pkt.(*SubAckPacket); !ok {
		t.Fatalf("expected SUBACK, got %T", pkt)
	}

	// Publish internally and verify delivery over WebSocket.
	delivered := srv.PublishInternal("sensors/room1/temp", []byte("22.5"), 0, false)
	if delivered != 1 {
		t.Fatalf("PublishInternal delivered = %d, want 1", delivered)
	}
	_, _, pubPayload, err := readServerFrame(br)
	if err != nil {
		t.Fatalf("read PUBLISH frame: %v", err)
	}
	pkt, err = ReadPacket(bufio.NewReader(bytes.NewReader(pubPayload)), ProtocolMQTT311, DefaultMaxPacketSize)
	if err != nil {
		t.Fatalf("ReadPacket PUBLISH: %v", err)
	}
	pub, ok := pkt.(*PublishPacket)
	if !ok || pub.Topic != "sensors/room1/temp" || string(pub.Payload) != "22.5" {
		t.Fatalf("unexpected PUBLISH: %#v", pkt)
	}

	// Verify ClientViews includes the WebSocket client.
	views := srv.ClientViews()
	if len(views) != 1 || views[0].ClientID != "ws-client-1" || !strings.Contains(strings.Join(views[0].Subscriptions, ","), "sensors/+/temp") {
		t.Fatalf("unexpected ClientViews: %#v", views)
	}

	// Send DISCONNECT cleanly.
	discBytes, _ := EncodePacket(&DisconnectPacket{}, ProtocolMQTT311)
	_ = writeMaskedClientFrame(rawConn, true, wsOpBinary, mask, discBytes)
}

func BenchmarkWSFrameRoundTrip(b *testing.B) {
	c1, c2 := net.Pipe()
	defer c1.Close()
	defer c2.Close()

	srvConn := newWSConn(c1, nil, DefaultMaxWSFrameSize)
	payload := bytes.Repeat([]byte("a"), 256)
	mask := [4]byte{0x11, 0x22, 0x33, 0x44}

	// Pre-build a masked client frame so we measure wsConn Read + Write cleanly.
	var clientFrame bytes.Buffer
	_ = writeMaskedClientFrame(&clientFrame, true, wsOpBinary, mask, payload)
	rawClientFrame := clientFrame.Bytes()

	done := make(chan struct{})
	go func() {
		defer close(done)
		var hdr [4]byte
		respBuf := make([]byte, len(payload))
		for i := 0; i < b.N; i++ {
			if _, err := c2.Write(rawClientFrame); err != nil {
				return
			}
			// Read server's unmasked 256-byte frame (4-byte header + 256 payload).
			if _, err := io.ReadFull(c2, hdr[:4]); err != nil {
				return
			}
			if _, err := io.ReadFull(c2, respBuf); err != nil {
				return
			}
		}
	}()

	readBuf := make([]byte, len(payload))
	b.ReportAllocs()
	b.SetBytes(int64(len(payload) * 2))
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, err := io.ReadFull(srvConn, readBuf); err != nil {
			b.Fatalf("ReadFull: %v", err)
		}
		if _, err := srvConn.Write(readBuf); err != nil {
			b.Fatalf("Write: %v", err)
		}
	}
	b.StopTimer()
	<-done
}
