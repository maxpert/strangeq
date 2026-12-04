package main

import (
	"bufio"
	"bytes"
	"context"
	"encoding/base64"
	"encoding/binary"
	"encoding/json"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"regexp"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	hdrhistogram "github.com/HdrHistogram/hdrhistogram-go"
	"github.com/maxpert/amqp-go/mqtt"
)

// testBench is a bench whose window is [begin+1s, begin+2s) for a run that
// began one second ago.
func testBench(cfg config) *bench {
	if cfg.size == 0 {
		cfg.size = 64
	}
	if cfg.topic == "" {
		cfg.topic = "bench/t"
	}
	if cfg.publishers == 0 {
		cfg.publishers = 1
	}
	if cfg.window == 0 {
		cfg.window = 4
	}
	b := &bench{cfg: &cfg, abort: context.Background(), published: make([]atomic.Uint64, cfg.streams())}
	b.begin = time.Now().Add(-time.Second)
	b.measureStart, b.end = b.begin.Add(time.Second), b.begin.Add(2*time.Second)
	return b
}

func addSubscriber(b *bench, atMostOnce bool) *subscriber {
	s := &subscriber{
		done:    make(chan struct{}),
		tracker: newDeliveryTracker(len(b.published), b.measureStart, b.end, atMostOnce),
	}
	b.subs = append(b.subs, s)
	return s
}

func TestPubAckAcceptedInAnyOrder(t *testing.T) {
	b := testBench(config{window: 3})
	p := newMQTTPublisher(b, &client{}, 0)
	wire, err := p.appendBatch(nil, make([]byte, b.cfg.size), 1, 3)
	if err != nil || len(wire) == 0 {
		t.Fatalf("appendBatch: %v", err)
	}
	// Acknowledge the highest sequence first, then the rest.
	order := map[uint64]uint16{}
	for id, seq := range p.outstanding {
		order[seq] = id
	}
	for _, seq := range []uint64{3, 1, 2} {
		if err := p.handleAck(&mqtt.PubAckPacket{PacketID: order[seq]}, time.Now()); err != nil {
			t.Fatalf("PUBACK for sequence %d: %v", seq, err)
		}
		if seq == 3 && p.ackedPrefix() != 0 {
			t.Fatalf("prefix %d after acking only sequence 3", p.ackedPrefix())
		}
	}
	if p.ackedPrefix() != 3 || b.confirmed.Load() != 3 || len(p.free) != 3 || len(p.outstanding) != 0 {
		t.Fatalf("prefix=%d confirmed=%d free=%d outstanding=%d", p.ackedPrefix(), b.confirmed.Load(), len(p.free), len(p.outstanding))
	}
}

func TestPubAckForUnknownIDRejected(t *testing.T) {
	b := testBench(config{window: 2})
	p := newMQTTPublisher(b, &client{}, 0)
	if _, err := p.appendBatch(nil, make([]byte, b.cfg.size), 1, 1); err != nil {
		t.Fatal(err)
	}
	var id uint16
	for k := range p.outstanding {
		id = k
	}
	if err := p.handleAck(&mqtt.PubAckPacket{PacketID: id}, time.Now()); err != nil {
		t.Fatal(err)
	}
	// The same id again, and an id never sent, are both protocol errors.
	for _, bad := range []uint16{id, 77} {
		err := p.handleAck(&mqtt.PubAckPacket{PacketID: bad}, time.Now())
		if err == nil || !strings.Contains(err.Error(), "not outstanding") {
			t.Fatalf("PUBACK id %d: %v, want not-outstanding error", bad, err)
		}
	}
	if err := p.handleAck(&mqtt.PubAckPacket{PacketID: id, ReasonCode: 0x80}, time.Now()); err == nil || b.nacked.Load() != 1 {
		t.Fatalf("failure reason code: err=%v nacked=%d", err, b.nacked.Load())
	}
}

func TestDueCountBatchesOnlyDueMessages(t *testing.T) {
	b := testBench(config{rate: 1000})
	now := b.begin.Add(2500 * time.Microsecond) // sequences 1..3 due at 0, 1, 2 ms
	for limit, want := range map[int]int{16: 3, 2: 2, 1: 1} {
		if got, err := b.dueCount(0, 1, limit, now); err != nil || got != want {
			t.Errorf("limit %d: %d %v, want %d", limit, got, err, want)
		}
	}
	// Nothing due yet still sends the one the caller waited for.
	if got, _ := b.dueCount(0, 10, 16, now); got != 1 {
		t.Errorf("first-due batch %d, want 1", got)
	}
	unpaced := testBench(config{})
	if got, _ := unpaced.dueCount(0, 1, 16, time.Now()); got != 16 {
		t.Errorf("unpaced batch %d, want the window", got)
	}
}

func TestStampCarriesScheduledAndActualTime(t *testing.T) {
	b := testBench(config{rate: 1000, randomBody: true})
	payload := make([]byte, b.cfg.size)
	if err := b.stamp(payload, 0, 3); err != nil {
		t.Fatal(err)
	}
	sched := int64(binary.BigEndian.Uint64(payload[16:24]))
	actual := int64(binary.BigEndian.Uint64(payload[24:32]))
	if want := b.begin.Add(2 * time.Millisecond).UnixNano(); sched != want {
		t.Fatalf("scheduled %d, want the due time %d", sched, want)
	}
	if actual < b.begin.Add(time.Second).UnixNano() {
		t.Fatalf("actual %d is not the send time", actual)
	}
	if !bytes.Equal(payload[payloadHeader:], b.payloadBody(0, 3)) || b.published[0].Load() != 3 {
		t.Fatal("body or published sequence not stamped")
	}
	unpaced := testBench(config{})
	if err := unpaced.stamp(payload, 0, 1); err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(payload[16:24], payload[24:32]) {
		t.Fatal("without -rate scheduled must equal actual")
	}
}

func histTotal(bars [][2]int64) (n int64) {
	for _, b := range bars {
		n += b[1]
	}
	return n
}

func TestLatencyOnlyForMessagesScheduledInWindow(t *testing.T) {
	b := testBench(config{})
	tr := addSubscriber(b, false).tracker
	ms := func(d int) time.Time { return b.begin.Add(time.Duration(d) * time.Millisecond) }
	tr.observe(0, 1, ms(900), ms(900), ms(1100))   // scheduled in warm-up, arrives in window
	tr.observe(0, 2, ms(1000), ms(1003), ms(1010)) // in window: 10 ms scheduled, 7 ms actual
	tr.observe(0, 3, ms(1999), ms(1999), ms(2500)) // in window, arrives in the drain
	tr.observe(0, 4, ms(2000), ms(2000), ms(2001)) // scheduled at the window end
	sched := hdrhistogram.New(latencyMinMicros, latencyMaxMicros, 3)
	actual := hdrhistogram.New(latencyMinMicros, latencyMaxMicros, 3)
	tr.mergeLatency(sched, actual)
	if sched.TotalCount() != 2 || actual.TotalCount() != 2 {
		t.Fatalf("samples sched=%d actual=%d, want 2 each", sched.TotalCount(), actual.TotalCount())
	}
	if sched.Min() < 9990 || actual.Min() > 7010 || sched.Max() < 500_000 {
		t.Fatalf("sched min=%d max=%d actual min=%d", sched.Min(), sched.Max(), actual.Min())
	}
	if got := tr.snapshot().consumedInWindow; got != 2 {
		t.Fatalf("consumed in window %d, want 2", got)
	}
	out := bars(sched)
	if histTotal(out) != 2 || out[0][0] < 9990 || out[0][0] > 10020 {
		t.Fatalf("bars %v", out)
	}
}

func TestTrackerDuplicatesReorderAndGaps(t *testing.T) {
	b := testBench(config{publishers: 2})
	tr := addSubscriber(b, false).tracker
	now := time.Now()
	tr.observe(0, 1, now, now, now)
	tr.observe(0, 1, now, now, now) // duplicate
	tr.observe(0, 3, now, now, now) // a gap is not a reorder
	tr.observe(1, 1, now, now, now)
	tr.setExpected([]uint64{3, 2})
	s := tr.snapshot()
	if tr.total.Load() != 4 || tr.uniqueCount.Load() != 3 || s.missing != 2 || s.duplicates != 1 || s.reordered != 0 || tr.complete() {
		t.Fatalf("partial stats %+v complete=%v", s, tr.complete())
	}
	tr.observe(0, 2, now, now, now) // arrives after 3: reordered
	tr.observe(1, 2, now, now, now)
	s = tr.snapshot()
	if s.missing != 0 || s.reordered != 1 || !tr.complete() || s.expected != 5 {
		t.Fatalf("final stats %+v complete=%v", s, tr.complete())
	}
}

func TestSeqSetMissingAcrossWords(t *testing.T) {
	s := newSeqSet()
	for _, seq := range []uint64{1, 2, 63, 64, 65, 200} {
		s.add(seq)
	}
	for upTo, want := range map[uint64]uint64{2: 0, 64: 60, 65: 60, 199: 194, 200: 194, 300: 294} {
		if got := s.missing(upTo); got != want {
			t.Errorf("missing(%d) = %d, want %d", upTo, got, want)
		}
	}
}

func TestMaxLagPausesPublishers(t *testing.T) {
	b := testBench(config{maxLag: 5})
	b.end = time.Now().Add(time.Minute)
	sub := addSubscriber(b, false)
	b.confirmed.Store(10)
	released := make(chan struct{})
	go func() {
		b.awaitLag()
		close(released)
	}()
	select {
	case <-released:
		t.Fatal("publisher was not paused at lag 10 > 5")
	case <-time.After(50 * time.Millisecond):
	}
	sub.tracker.progress.Store(5) // lag 5: within the bound
	select {
	case <-released:
	case <-time.After(2 * time.Second):
		t.Fatal("publisher stayed paused at lag 5")
	}
}

func TestLagUsesLeastSubscriberAndAtMostOncePosition(t *testing.T) {
	b := testBench(config{})
	fast, slow := addSubscriber(b, false), addSubscriber(b, false)
	b.confirmed.Store(10)
	fast.tracker.progress.Store(10)
	slow.tracker.progress.Store(4)
	if got := b.lag(); got != 6 {
		t.Fatalf("lag %d, want 6 (acked minus the slowest subscriber)", got)
	}
	lossy := addSubscriber(testBench(config{}), true).tracker
	now := time.Now()
	lossy.observe(0, 1, now, now, now)
	lossy.observe(0, 4, now, now, now) // 2 and 3 lost
	if got := lossy.progress.Load(); got != 4 {
		t.Fatalf("at-most-once progress %d, want position 4", got)
	}
}

// fakeBroker accepts MQTT connections, CONNACKs and SUBACKs, and never
// acknowledges a PUBLISH.
func fakeBroker(t *testing.T) string {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = ln.Close() })
	go func() {
		for {
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			t.Cleanup(func() { _ = conn.Close() })
			go func() {
				r := bufio.NewReader(conn)
				for {
					p, err := mqtt.ReadPacket(r, protocol, maxPacketBytes)
					if err != nil {
						return
					}
					switch p := p.(type) {
					case *mqtt.ConnectPacket:
						_ = mqtt.WritePacket(conn, &mqtt.ConnAckPacket{}, protocol)
					case *mqtt.SubscribePacket:
						_ = mqtt.WritePacket(conn, &mqtt.SubAckPacket{
							PacketID: p.PacketID, ReasonCodes: []byte{p.Subscriptions[0].QoS},
						}, protocol)
					}
				}
			}()
		}
	}()
	return ln.Addr().String()
}

// A stall ends the run: the run and its drain are an hour long, so the run
// returns only because the stall stopped it.
func TestStallTimeoutReportsAndStops(t *testing.T) {
	cfg := config{
		endpoint: fakeBroker(t), transport: "tcp", wsPath: "/mqtt", httpAPI: "strangeq",
		publishers: 1, window: 4, size: 64, subscribers: 1, subQoS: 1,
		duration: time.Hour, drainTimeout: time.Hour, stall: 300 * time.Millisecond,
	}
	done := make(chan report, 1)
	go func() { done <- run(&cfg, io.Discard) }()
	var rep report
	select {
	case rep = <-done:
	case <-time.After(30 * time.Second):
		t.Fatal("the stall did not stop the run")
	}
	if !rep.Stalled || rep.exitCode() != 3 || len(rep.Fail) != 1 || !strings.Contains(rep.Fail[0], "stalled") {
		t.Fatalf("report stalled=%v exit=%d fail=%v", rep.Stalled, rep.exitCode(), rep.Fail)
	}
	if rep.Total.Published != 4 || rep.Total.Confirmed != 0 || rep.Total.Unconfirmed != 4 {
		t.Fatalf("totals %+v", rep.Total)
	}
}

func TestEndSessionSendsSessionExpiryZero(t *testing.T) {
	conn, peer := net.Pipe()
	defer conn.Close()
	defer peer.Close()
	go func() { _ = endSession(newClient(conn)) }()
	_ = peer.SetDeadline(time.Now().Add(2 * time.Second))
	p, err := mqtt.ReadPacket(bufio.NewReader(peer), protocol, maxPacketBytes)
	if err != nil {
		t.Fatal(err)
	}
	d, ok := p.(*mqtt.DisconnectPacket)
	if !ok || d.ReasonCode != mqtt.ReasonSuccess || d.Properties.SessionExpiryInterval == nil ||
		*d.Properties.SessionExpiryInterval != 0 {
		t.Fatalf("got %T %+v, want DISCONNECT with Session Expiry Interval 0", p, p)
	}
}

func TestWSFrameIsMaskedWithLengthEncodings(t *testing.T) {
	for _, n := range []int{0, 5, 125, 126, 200, 65535, 70000} {
		payload := bytes.Repeat([]byte{0xA5, 0x01, 0x7f}, n/3+1)[:n]
		frame := appendWSFrame(nil, wsOpBinary, payload)
		if frame[0] != 0x80|wsOpBinary || frame[1]&0x80 == 0 {
			t.Fatalf("n=%d: header %#x %#x, want FIN binary and MASK", n, frame[0], frame[1])
		}
		hdr, length := 2, uint64(frame[1]&0x7f)
		switch length {
		case 126:
			length, hdr = uint64(binary.BigEndian.Uint16(frame[2:4])), 4
		case 127:
			length, hdr = binary.BigEndian.Uint64(frame[2:10]), 10
		}
		if length != uint64(n) || len(frame) != hdr+4+n {
			t.Fatalf("n=%d: length %d frame %d", n, length, len(frame))
		}
		mask, body := frame[hdr:hdr+4], append([]byte(nil), frame[hdr+4:]...)
		for i := range body {
			body[i] ^= mask[i&3]
		}
		if !bytes.Equal(body, payload) {
			t.Fatalf("n=%d: unmasked body differs", n)
		}
	}
}

func serverFrame(opcode byte, fin bool, payload []byte) []byte {
	b0 := opcode
	if fin {
		b0 |= 0x80
	}
	return append([]byte{b0, byte(len(payload))}, payload...)
}

// readClientFrame reads one masked client frame (small payloads only).
func readClientFrame(t *testing.T, r io.Reader) (byte, []byte) {
	t.Helper()
	var hdr [6]byte
	if _, err := io.ReadFull(r, hdr[:]); err != nil {
		t.Fatal(err)
	}
	if hdr[1]&0x80 == 0 || hdr[1]&0x7f > 125 {
		t.Fatalf("client frame header %#x", hdr[:2])
	}
	body := make([]byte, hdr[1]&0x7f)
	if _, err := io.ReadFull(r, body); err != nil {
		t.Fatal(err)
	}
	for i := range body {
		body[i] ^= hdr[2+i&3]
	}
	return hdr[0] & 0x0f, body
}

func TestWSReadJoinsFragmentsAnswersPingAndClose(t *testing.T) {
	conn, peer := net.Pipe()
	defer conn.Close()
	defer peer.Close()
	_ = conn.SetDeadline(time.Now().Add(5 * time.Second))
	_ = peer.SetDeadline(time.Now().Add(5 * time.Second))
	ws := &wsConn{Conn: conn, br: bufio.NewReader(conn)}
	go func() {
		_, _ = peer.Write(serverFrame(wsOpBinary, false, []byte("ab")))
		_, _ = peer.Write(serverFrame(wsOpPing, true, []byte("hi")))
	}()
	got := make([]byte, 4)
	if _, err := io.ReadFull(ws, got[:2]); err != nil || string(got[:2]) != "ab" {
		t.Fatalf("first fragment %q %v", got[:2], err)
	}
	readDone := make(chan error, 1)
	go func() {
		_, err := io.ReadFull(ws, got[2:])
		readDone <- err
	}()
	if op, body := readClientFrame(t, peer); op != wsOpPong || string(body) != "hi" {
		t.Fatalf("reply to ping: op %#x %q", op, body)
	}
	_, _ = peer.Write(serverFrame(wsOpContinuation, true, []byte("cd")))
	if err := <-readDone; err != nil || string(got) != "abcd" {
		t.Fatalf("joined %q %v", got, err)
	}
	go func() { _, _ = peer.Write(serverFrame(wsOpClose, true, []byte{0x03, 0xE8, 'x'})) }()
	go func() { readDone <- func() error { _, err := ws.Read(got); return err }() }()
	if op, body := readClientFrame(t, peer); op != wsOpClose || !bytes.Equal(body, []byte{0x03, 0xE8}) {
		t.Fatalf("reply to close: op %#x %v", op, body)
	}
	if err := <-readDone; !errors.Is(err, io.EOF) {
		t.Fatalf("read after close: %v", err)
	}
}

func TestWSRejectsProtocolViolations(t *testing.T) {
	cases := map[string][]byte{
		"masked server frame":   {0x82, 0x81, 1, 2, 3, 4, 'x'},
		"continuation first":    serverFrame(wsOpContinuation, true, []byte("x")),
		"text frame":            serverFrame(0x1, true, []byte("x")),
		"fragmented control":    serverFrame(wsOpPing, false, nil),
		"binary inside message": append(serverFrame(wsOpBinary, false, []byte("a")), serverFrame(wsOpBinary, true, []byte("b"))...),
	}
	for name, wire := range cases {
		ws := &wsConn{br: bufio.NewReader(bytes.NewReader(wire))}
		_, err := io.ReadAll(ws)
		if !errors.Is(err, errWSProtocol) {
			t.Errorf("%s: %v, want protocol error", name, err)
		}
	}
}

func TestWSUpgradeHandshake(t *testing.T) {
	for _, tc := range []struct {
		name, protocol string
		badAccept, ok  bool
	}{{"ok", "mqtt", false, true}, {"wrong accept", "mqtt", true, false}, {"no subprotocol", "", false, false}} {
		conn, peer := net.Pipe()
		go func() {
			req, err := http.ReadRequest(bufio.NewReader(peer))
			if err != nil {
				return
			}
			accept := wsAccept(req.Header.Get("Sec-WebSocket-Key"))
			if tc.badAccept {
				accept = wsAccept("other")
			}
			resp := "HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: " + accept + "\r\n"
			if p := req.Header.Get("Sec-WebSocket-Protocol"); tc.protocol != "" && p == "mqtt" && req.URL.Path == "/mqtt" &&
				req.Header.Get("Sec-WebSocket-Version") == "13" {
				resp += "Sec-WebSocket-Protocol: " + tc.protocol + "\r\n"
			}
			_, _ = peer.Write([]byte(resp + "\r\n"))
		}()
		_, err := upgradeWebSocket(conn, "broker:15675", "/mqtt")
		if (err == nil) != tc.ok {
			t.Errorf("%s: %v", tc.name, err)
		}
		_ = conn.Close()
		_ = peer.Close()
	}
}

// The embedded StrangeQ WebSocket server unmasks what the client sends and
// rejects unmasked frames, so an echo through it proves the client framing.
func TestWSRoundTripThroughServerUpgrade(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := mqtt.UpgradeWebSocket(w, r)
		if err != nil {
			return
		}
		defer conn.Close()
		_, _ = io.Copy(conn, conn)
	}))
	defer srv.Close()
	ws, err := dialWebSocket(strings.TrimPrefix(srv.URL, "http://"), "/mqtt")
	if err != nil {
		t.Fatal(err)
	}
	defer ws.Close()
	_ = ws.SetDeadline(time.Now().Add(5 * time.Second))
	c := newClient(ws)
	var wire []byte
	for id := uint16(1); id <= 3; id++ {
		if wire, err = c.appendPacket(wire, &mqtt.PubAckPacket{PacketID: id}); err != nil {
			t.Fatal(err)
		}
	}
	if err := c.flush(wire); err != nil {
		t.Fatal(err)
	}
	for id := uint16(1); id <= 3; id++ {
		p, err := c.read()
		if ack, ok := p.(*mqtt.PubAckPacket); err != nil || !ok || ack.PacketID != id {
			t.Fatalf("echo %d: %T %v", id, p, err)
		}
	}
}

func TestHTTPPublishAckRules(t *testing.T) {
	t.Setenv("MQTT_BENCH_USERNAME", "bench")
	t.Setenv("MQTT_BENCH_PASSWORD", "secret")
	var status int
	var reply string
	var gotURI string
	var gotBody map[string]any
	var gotAuth bool
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotURI = r.RequestURI
		user, pass, ok := r.BasicAuth()
		gotAuth = ok && user == "bench" && pass == "secret" && r.Method == http.MethodPost
		gotBody = nil
		_ = json.NewDecoder(r.Body).Decode(&gotBody)
		w.WriteHeader(status)
		_, _ = io.WriteString(w, reply)
	}))
	defer srv.Close()
	endpoint := strings.TrimPrefix(srv.URL, "http://")

	payload := []byte{0, 1, 2, 0xff}
	rmq := newHTTPPublisher(testBench(config{pubTransport: "http", pubEndpoint: endpoint, httpAPI: "rabbitmq-mgmt", topic: "a/b.c", drainTimeout: time.Second}), 0)
	body, _ := rmq.body(payload)
	for _, tc := range []struct {
		status int
		reply  string
		ok     bool
		want   string
	}{
		{200, `{"routed":true}`, true, ""},
		{200, `{"routed":false}`, false, "routed:false"},
		{200, `{}`, false, "HTTP publish"},
		{201, `{"routed":true}`, false, "201"},
		{503, `{"error":"alarm"}`, false, "503"},
	} {
		status, reply = tc.status, tc.reply
		err := rmq.post(body)
		if (err == nil) != tc.ok || (err != nil && !strings.Contains(err.Error(), tc.want)) {
			t.Errorf("rabbitmq-mgmt %d %s: %v", tc.status, tc.reply, err)
		}
	}
	if gotURI != "/api/exchanges/%2F/amq.topic/publish" || !gotAuth {
		t.Fatalf("request URI %q auth %v", gotURI, gotAuth)
	}
	props, _ := gotBody["properties"].(map[string]any)
	if gotBody["routing_key"] != "a.b/c" || gotBody["payload_encoding"] != "base64" ||
		gotBody["payload"] != base64.StdEncoding.EncodeToString(payload) || props["delivery_mode"] != 2.0 {
		t.Fatalf("management body %v", gotBody)
	}
	if rmq.b.nacked.Load() != 4 {
		t.Fatalf("nacked %d, want 4", rmq.b.nacked.Load())
	}

	sq := newHTTPPublisher(testBench(config{pubTransport: "http", pubEndpoint: endpoint, httpAPI: "strangeq", topic: "a/b", drainTimeout: time.Second}), 0)
	body, _ = sq.body(payload)
	for code, ok := range map[int]bool{200: true, 202: true, 400: false, 503: false} {
		status, reply = code, `{}`
		if err := sq.post(body); (err == nil) != ok {
			t.Errorf("strangeq %d: %v", code, err)
		}
	}
	if gotURI != "/publish" || gotBody["topic"] != "a/b" || gotBody["qos"] != 1.0 || gotBody["payload_encoding"] != "base64" {
		t.Fatalf("strangeq request %q %v", gotURI, gotBody)
	}
}

func TestMQTTTopicToAMQPRoutingKey(t *testing.T) {
	if got := mqttToAMQP("strangeq-bench/window/1.5"); got != "strangeq-bench.window.1/5" {
		t.Fatalf("got %q", got)
	}
}

func TestReadSSEDispatchesMessageEvents(t *testing.T) {
	stream := ": connected\n\n" +
		"event: message\ndata: {\"a\":1}\n\n" +
		"event: other\ndata: skip\n\n" +
		"data: line1\r\ndata:line2\r\n\r\n" +
		"event: message\n\n" // no data: not dispatched
	var got []string
	err := readSSE(bufio.NewReader(strings.NewReader(stream)), func(data []byte) error {
		got = append(got, string(data))
		return nil
	})
	if !errors.Is(err, io.EOF) || strings.Join(got, "|") != `{"a":1}|line1`+"\n"+`line2` {
		t.Fatalf("events %q err %v", got, err)
	}
}

func TestDeliverSSEDecodesBothPayloadEncodings(t *testing.T) {
	b := testBench(config{})
	tr := addSubscriber(b, true).tracker
	payload := make([]byte, b.cfg.size)
	for seq := uint64(1); seq <= 2; seq++ {
		if err := b.stamp(payload, 0, seq); err != nil {
			t.Fatal(err)
		}
		msg := sseMessage{Topic: b.cfg.topic, Payload: base64.StdEncoding.EncodeToString(payload), PayloadEncoding: "base64"}
		if seq == 2 {
			// All header bytes below 0x80: StrangeQ sends it as a UTF-8 string.
			for i := 16; i < 32; i++ {
				payload[i] &= 0x7f
			}
			msg = sseMessage{Topic: b.cfg.topic, Payload: string(payload), PayloadEncoding: "utf8"}
		}
		data, _ := json.Marshal(msg)
		if err := b.deliverSSE(tr, data); err != nil {
			t.Fatalf("seq %d: %v", seq, err)
		}
	}
	if n := tr.uniqueCount.Load(); n != 2 {
		t.Fatalf("delivered %d, want 2", n)
	}
	bad, _ := json.Marshal(sseMessage{Topic: b.cfg.topic, Payload: "x", PayloadEncoding: "gzip"})
	if err := b.deliverSSE(tr, bad); err == nil {
		t.Fatal("unknown payload_encoding accepted")
	}
}

// Loss is a metric for at-most-once subscribers and a failure for QoS 1.
func TestAtMostOnceLossIsReportedNotFailed(t *testing.T) {
	for _, atMostOnce := range []bool{true, false} {
		cfg := config{subQoS: 1}
		if atMostOnce {
			cfg.subQoS = 0
		}
		b := testBench(cfg)
		tr := addSubscriber(b, atMostOnce).tracker
		now := time.Now()
		tr.observe(0, 1, now, now, now)
		tr.observe(0, 3, now, now, now)
		tr.observe(0, 4, now, now, now)
		tr.setExpected([]uint64{4})
		b.sent.Store(4)
		b.confirmed.Store(4)
		rep := newReport(b.cfg)
		b.fill(&rep, &monitor{}, now)
		fail := b.gates(&rep, true)
		if rep.Total.Missing != 1 || rep.Total.Reordered != 0 || rep.Loss.Expected != 4 ||
			rep.Loss.ReceivedUnique != 3 || rep.Loss.Fraction != 0.25 {
			t.Fatalf("atMostOnce=%v: total %+v loss %+v", atMostOnce, rep.Total, rep.Loss)
		}
		if atMostOnce && (rep.Total.Lost != 0 || len(fail) != 0) {
			t.Fatalf("at-most-once loss failed the run: lost=%d %v", rep.Total.Lost, fail)
		}
		if !atMostOnce && (rep.Total.Lost != 1 || len(fail) != 1) {
			t.Fatalf("QoS 1 loss passed: lost=%d %v", rep.Total.Lost, fail)
		}
	}
}

// An at-most-once subscriber settles quietPeriod after the later of the work's
// end and its last receive; a QoS 1 subscriber missing messages never settles.
func TestAtMostOnceDrainEndsAfterQuietPeriod(t *testing.T) {
	b := testBench(config{subQoS: 0})
	tr := addSubscriber(b, true).tracker
	tr.setExpected([]uint64{5}) // never all delivered
	workEnd := time.Unix(1000, 0)
	for _, c := range []struct {
		now         time.Time
		lastReceive int64 // 0: nothing received
		settled     bool
		why         string
	}{
		{workEnd.Add(quietPeriod - time.Nanosecond), 0, false, "quiet for less than quietPeriod after the work ended"},
		{workEnd.Add(quietPeriod), 0, true, "quiet for quietPeriod after the work ended"},
		{workEnd.Add(quietPeriod), workEnd.Add(time.Second).UnixNano(), false, "a receive after the work ended restarts the quiet period"},
		{workEnd.Add(time.Second + quietPeriod), workEnd.Add(time.Second).UnixNano(), true, "quiet for quietPeriod after the last receive"},
	} {
		tr.lastReceive.Store(c.lastReceive)
		if settled, drained := b.drainState(c.now, workEnd); settled != c.settled || !drained {
			t.Fatalf("%s: settled=%v drained=%v", c.why, settled, drained)
		}
	}
	tr.lastReceive.Store(0)
	if !b.awaitDrain(time.Now().Add(-quietPeriod)) {
		t.Fatal("a quiet at-most-once subscriber did not settle")
	}
	q := testBench(config{subQoS: 1})
	addSubscriber(q, false).tracker.setExpected([]uint64{5})
	if settled, _ := q.drainState(workEnd.Add(time.Hour), workEnd); settled {
		t.Fatal("a QoS 1 subscriber missing messages settled")
	}
	if q.awaitDrain(time.Now().Add(-time.Hour)) {
		t.Fatal("a QoS 1 subscriber missing messages drained after its drain timeout")
	}
}

func TestRandomBodyVerification(t *testing.T) {
	b := testBench(config{randomBody: true, size: 2048})
	tr := addSubscriber(b, false).tracker
	payload := make([]byte, b.cfg.size)
	if err := b.stamp(payload, 0, 1); err != nil {
		t.Fatal(err)
	}
	if err := b.deliver(tr, b.cfg.topic, payload); err != nil {
		t.Fatalf("intact body: %v", err)
	}
	payload[payloadHeader] ^= 1
	if err := b.deliver(tr, b.cfg.topic, payload); err == nil || !strings.Contains(err.Error(), "invalid message body stream=0 sequence=1") {
		t.Fatalf("corrupt body: %v", err)
	}
	binary.BigEndian.PutUint64(payload[8:16], 2) // never published
	if err := b.deliver(tr, b.cfg.topic, payload); err == nil || !strings.Contains(err.Error(), "identity") {
		t.Fatalf("unpublished sequence: %v", err)
	}
	if err := b.deliver(tr, b.cfg.topic, payload[:1024]); err == nil {
		t.Fatal("short delivery accepted")
	}
}

// A random body is a slot of a ring filled once, not a ChaCha8 fill per
// message (32 to 41 us at 64 KiB, on the subscriber's goroutine before its
// PUBACK): at 64 KiB the ring has 256 slots, so a stream's body recurs every
// 256 messages and neighbouring messages differ.
func TestRandomBodyComesFromARing(t *testing.T) {
	b := testBench(config{randomBody: true, size: 65536})
	body := func(stream, seq uint64) []byte {
		payload := make([]byte, b.cfg.size)
		if err := b.stamp(payload, stream, seq); err != nil {
			t.Fatal(err)
		}
		return payload[payloadHeader:]
	}
	first := body(0, 1)
	if !bytes.Equal(first, body(0, 257)) {
		t.Fatal("sequence 257 does not reuse sequence 1's ring slot")
	}
	if bytes.Equal(first, body(0, 2)) {
		t.Fatal("neighbouring sequences share a body")
	}
}

func TestValidateConfig(t *testing.T) {
	ok := config{
		transport: "tcp", wsPath: "/mqtt", httpAPI: "strangeq", publishers: 1, window: 16,
		subscribers: 1, subQoS: 1, duration: time.Second, drainTimeout: time.Second, size: 1024,
	}
	for name, edit := range map[string]func(*config){
		"size below header": func(c *config) { c.size = payloadHeader - 1 },
		"size too big":      func(c *config) { c.size = maxPayloadBytes + 1 },
		"transport":         func(c *config) { c.transport = "http" },
		"sub transport":     func(c *config) { c.subTransport = "http" },
		"pub transport":     func(c *config) { c.pubTransport = "sse" },
		"http api":          func(c *config) { c.httpAPI = "amqp" },
		"sub qos":           func(c *config) { c.subQoS = 2 },
		"subscribers":       func(c *config) { c.subscribers = 0 },
		"max lag":           func(c *config) { c.maxLag = -1 },
		"ws path":           func(c *config) { c.wsPath = "mqtt" },
	} {
		c := ok
		edit(&c)
		if validateConfig(&c) == nil {
			t.Errorf("%s: accepted", name)
		}
	}
	c := ok
	c.size, c.pubTransport, c.window, c.publishers = payloadHeader, "http", 3, 2
	if err := validateConfig(&c); err != nil || c.subTransport != "tcp" || c.pubEndpoint != c.endpoint || c.streams() != 6 {
		t.Fatalf("defaults: %v %+v", err, c)
	}
}

// embeddedBroker serves StrangeQ's MQTT server on TCP and its HTTP data
// plane (WebSocket /mqtt, POST /publish, GET /subscribe) on another port.
func embeddedBroker(t *testing.T) (tcp, httpAddr string) {
	t.Helper()
	srv := mqtt.NewServer(mqtt.Config{Address: "127.0.0.1:0"})
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	go func() { _ = srv.Serve(ln) }()
	h := httptest.NewServer(mqtt.NewHTTPServer(mqtt.HTTPConfig{Server: srv}).Handler())
	t.Cleanup(func() {
		h.CloseClientConnections()
		h.Close()
		_ = srv.Close()
	})
	return ln.Addr().String(), strings.TrimPrefix(h.URL, "http://")
}

func TestEndToEndTransports(t *testing.T) {
	tcp, web := embeddedBroker(t)
	base := config{
		endpoint: tcp, transport: "tcp", wsPath: "/mqtt", httpAPI: "strangeq",
		publishers: 2, window: 4, size: 256, subscribers: 1, subQoS: 1, rate: 2000,
		warmup: 100 * time.Millisecond, duration: 300 * time.Millisecond, drainTimeout: 5 * time.Second,
		randomBody: true,
	}
	for name, edit := range map[string]func(*config){
		"tcp fan-out": func(c *config) { c.subscribers = 2; c.warmup = 800 * time.Millisecond },
		"ws":          func(c *config) { c.transport, c.endpoint = "ws", web },
		"http to sse": func(c *config) {
			c.pubTransport, c.pubEndpoint, c.subTransport, c.subEndpoint, c.window, c.rate = "http", web, "sse", web, 2, 500
		},
		"tcp qos0 sub":  func(c *config) { c.subQoS = 0 },
		"unpaced to ws": func(c *config) { c.rate, c.subTransport, c.subEndpoint, c.maxLag = 0, "ws", web, 200 },
	} {
		t.Run(name, func(t *testing.T) {
			cfg := base
			edit(&cfg)
			var stdout bytes.Buffer
			rep := run(&cfg, &stdout)
			if rep.exitCode() != 0 || !rep.Drained || len(rep.Fail) != 0 {
				t.Fatalf("exit %d drained %v fail %v", rep.exitCode(), rep.Drained, rep.Fail)
			}
			tot := rep.Total
			if tot.Confirmed == 0 || tot.Consumed != tot.Confirmed*uint64(cfg.subscribers) || tot.Missing != 0 ||
				rep.Loss.Fraction != 0 || rep.Window.Published == 0 || rep.Window.Consumed == 0 {
				t.Fatalf("total %+v window %+v loss %+v", tot, rep.Window, rep.Loss)
			}
			if histTotal(rep.LatSchedUs) == 0 || histTotal(rep.LatSchedUs) != histTotal(rep.LatActualUs) {
				t.Fatalf("latency bars sched %v actual %v", rep.LatSchedUs, rep.LatActualUs)
			}
			if cfg.subscribers == 2 {
				if !regexp.MustCompile(`(?m)^\[1s\]  sent: \d+/s  recv: \d+/s`).Match(stdout.Bytes()) ||
					len(rep.Series.Sent) == 0 || rep.Series.Recv[0] == 0 {
					t.Fatalf("progress %q series %+v", stdout.String(), rep.Series)
				}
			}
			line, _ := json.Marshal(rep)
			var decoded map[string]any
			if json.Unmarshal(line, &decoded) != nil || decoded["schema"] != 2.0 || decoded["tool"] != "mqtt-window-bench" {
				t.Fatalf("json %s", line)
			}
		})
	}
}

// BenchmarkDeliverRandomBody64K is the subscriber's per-message cost before its
// PUBACK at 64 KiB: identity, body check and tracking.
func BenchmarkDeliverRandomBody64K(b *testing.B) {
	bench := testBench(config{randomBody: true, size: 65536})
	tr := addSubscriber(bench, false).tracker
	payload := make([]byte, bench.cfg.size)
	if err := bench.stamp(payload, 0, 1); err != nil {
		b.Fatal(err)
	}
	b.SetBytes(int64(len(payload)))
	b.ReportAllocs()
	for b.Loop() {
		if err := bench.deliver(tr, bench.cfg.topic, payload); err != nil {
			b.Fatal(err)
		}
	}
}
