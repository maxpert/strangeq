package main

import (
	"bufio"
	"bytes"
	"encoding/binary"
	"net"
	"strings"
	"testing"
	"time"

	"github.com/maxpert/amqp-go/mqtt"
)

func TestDeliveryTrackerUsesExactPublisherSequences(t *testing.T) {
	tracker := newDeliveryTracker(2)
	tracker.observe(0, 1, time.Millisecond, true)
	tracker.observe(0, 1, 2*time.Millisecond, true) // duplicate cannot mask a missing ID
	tracker.observe(0, 3, 3*time.Millisecond, true) // first arrival skips sequence 2
	tracker.observe(1, 1, 4*time.Millisecond, false)
	tracker.setExpected([]uint64{3, 2})

	stats := tracker.snapshot()
	if stats.received != 4 || stats.unique != 3 || stats.missing != 2 || stats.duplicates != 1 || stats.reordered != 1 {
		t.Fatalf("unexpected partial stats: %+v", stats)
	}
	select {
	case <-tracker.done:
		t.Fatal("tracker completed while exact sequence IDs were missing")
	default:
	}

	if tracker.observe(0, 2, 5*time.Millisecond, true) {
		t.Fatal("completed before publisher 1 sequence 2")
	}
	if !tracker.observe(1, 2, 6*time.Millisecond, false) {
		t.Fatal("did not complete after every expected sequence arrived")
	}
	stats = tracker.snapshot()
	if stats.missing != 0 || stats.duplicates != 1 || stats.reordered != 1 {
		t.Fatalf("unexpected final stats: %+v", stats)
	}
	if stats.inWindow != 3 || stats.p99 != 5*time.Millisecond {
		t.Fatalf("window stats: count=%d p99=%s, want 3 and 5ms", stats.inWindow, stats.p99)
	}
}

func TestSetExpectedCompletesAlreadyDeliveredWork(t *testing.T) {
	tracker := newDeliveryTracker(1)
	tracker.observe(0, 1, time.Millisecond, false)
	tracker.setExpected([]uint64{1})
	select {
	case <-tracker.done:
	default:
		t.Fatal("expected completion when target is set after delivery")
	}
}

func TestRandomBodyVerificationRejectsCorruption(t *testing.T) {
	conn, peer := net.Pipe()
	defer conn.Close()
	defer peer.Close()
	if err := conn.SetDeadline(time.Now().Add(time.Second)); err != nil {
		t.Fatal(err)
	}
	if err := peer.SetDeadline(time.Now().Add(time.Second)); err != nil {
		t.Fatal(err)
	}
	cfg := config{topic: "bench", publishers: 1, size: 2048, randomBody: true}
	payload := make([]byte, cfg.size)
	binary.BigEndian.PutUint64(payload[8:16], 1)
	fillPayloadBody(payload[payloadHeader:], 0, 1)
	payload[payloadHeader] ^= 1
	sent := make(chan error, 1)
	go func() {
		sent <- mqtt.WritePacket(peer, &mqtt.PublishPacket{
			Topic: cfg.topic, QoS: 1, PacketID: 1, Payload: payload,
		}, protocol)
	}()
	sub := &client{Conn: conn, reader: bufio.NewReader(conn)}
	numbers := benchmarkNumbers{publishers: 1}
	err := receiveLoop(sub, &cfg, numbers, time.Now(), time.Now(), newDeliveryTracker(1))
	if err == nil || !strings.Contains(err.Error(), "invalid message body publisher=0 sequence=1") {
		t.Fatalf("receiveLoop returned %v, want corrupt body error", err)
	}
	if err := <-sent; err != nil {
		t.Fatal(err)
	}
}

// Nearest-rank: the smallest sample with at least pct% of samples at or below it.
func TestNearestRank(t *testing.T) {
	ms := func(v ...int) []time.Duration {
		out := make([]time.Duration, len(v))
		for i, x := range v {
			out[i] = time.Duration(x) * time.Millisecond
		}
		return out
	}
	hundred := make([]int, 100)
	for i := range hundred {
		hundred[i] = i + 1
	}
	cases := []struct {
		sorted []time.Duration
		pct    int
		want   time.Duration
	}{
		{ms(7), 50, 7 * time.Millisecond},
		{ms(7), 99, 7 * time.Millisecond},
		{ms(1, 2), 50, 1 * time.Millisecond},
		{ms(1, 2, 3), 50, 2 * time.Millisecond},
		{ms(1, 2, 3, 4), 50, 2 * time.Millisecond},
		{ms(hundred...), 50, 50 * time.Millisecond},
		{ms(hundred...), 99, 99 * time.Millisecond},
		{ms(hundred...), 100, 100 * time.Millisecond},
	}
	for _, c := range cases {
		if got := nearestRank(c.sorted, c.pct); got != c.want {
			t.Errorf("nearestRank(n=%d, p%d) = %s, want %s", len(c.sorted), c.pct, got, c.want)
		}
	}
}

// The snapshot's p50 and p99 both come from the in-window samples, sorted,
// by the same nearest-rank rule, and reach the JSON result.
func TestSnapshotP50AndP99(t *testing.T) {
	tracker := newDeliveryTracker(1)
	for seq := uint64(1); seq <= 200; seq++ {
		// Out of order latencies prove the snapshot sorts; 101..200 fall
		// outside the window and must not count.
		latency := time.Duration(101-seq) * time.Millisecond
		if seq > 100 {
			latency = time.Hour
		}
		tracker.observe(0, seq, latency, seq <= 100)
	}
	stats := tracker.snapshot()
	if stats.p50 != 50*time.Millisecond || stats.p99 != 99*time.Millisecond {
		t.Fatalf("p50=%s p99=%s, want 50ms and 99ms", stats.p50, stats.p99)
	}
	out := resultFrom(&config{publishers: 1, window: 1, duration: time.Second}, stats, time.Now(), time.Now(), time.Now(), 0, 0, true)
	if out.P50Milliseconds != 50 || out.P99Milliseconds != 99 {
		t.Fatalf("result p50_ms=%v p99_ms=%v, want 50 and 99", out.P50Milliseconds, out.P99Milliseconds)
	}
}

func TestValidateConfigSize(t *testing.T) {
	ok := config{publishers: 1, window: 16, duration: time.Second, drainTimeout: time.Second, size: 1024}
	for size, bad := range map[int]bool{
		payloadHeader - 1: true, payloadHeader: false, 1024: false, 65536: false,
		maxPayloadBytes: false, maxPayloadBytes + 1: true,
	} {
		c := ok
		c.size = size
		if _, err := validateConfig(&c); (err != nil) != bad {
			t.Errorf("size %d: %v, want error=%v", size, err, bad)
		}
	}
}

// A 64 KiB run publishes, decodes and verifies 64 KiB payloads, and refuses a
// delivery of any other length.
func TestPayloadSizeOnTheWire(t *testing.T) {
	cfg := config{topic: "bench", publishers: 1, window: 2, size: 65536, randomBody: true}
	numbers := benchmarkNumbers{publishers: 1}
	payload := make([]byte, cfg.size)
	wire, n, err := appendPublishBatch(nil, payload, &cfg, numbers, 0, cfg.topic, time.Now(), time.Now().Add(time.Hour), 0)
	if err != nil || n != 2 {
		t.Fatalf("appendPublishBatch: n=%d err=%v", n, err)
	}
	r := bufio.NewReader(bytes.NewReader(wire))
	packet, err := mqtt.ReadPacket(r, protocol, maxPacketBytes)
	if err != nil {
		t.Fatal(err)
	}
	publish, _, sequence, _, err := decodeDelivery(packet, &cfg, numbers)
	if err != nil || sequence != 1 || len(publish.Payload) != 65536 {
		t.Fatalf("decode: seq=%d err=%v", sequence, err)
	}
	short := &mqtt.PublishPacket{Topic: cfg.topic, QoS: 1, PacketID: 1, Payload: publish.Payload[:1024]}
	if _, _, _, _, err := decodeDelivery(short, &cfg, numbers); err == nil {
		t.Fatal("a 1 KiB delivery passed a 64 KiB run")
	}
	if got := resultFrom(&cfg, deliveryStats{}, time.Now(), time.Now(), time.Now(), 0, 0, true).MessageBytes; got != 65536 {
		t.Fatalf("message_bytes %d, want 65536", got)
	}
}

// An intact random body of a non-default size verifies and is acknowledged.
func TestRandomBodyVerificationAcceptsIntactBody(t *testing.T) {
	conn, peer := net.Pipe()
	defer conn.Close()
	defer peer.Close()
	deadline := time.Now().Add(2 * time.Second)
	if err := conn.SetDeadline(deadline); err != nil {
		t.Fatal(err)
	}
	if err := peer.SetDeadline(deadline); err != nil {
		t.Fatal(err)
	}
	cfg := config{topic: "bench", publishers: 1, size: 2048, randomBody: true}
	payload := make([]byte, cfg.size)
	binary.BigEndian.PutUint64(payload[8:16], 1)
	fillPayloadBody(payload[payloadHeader:], 0, 1)
	acked := make(chan error, 1)
	go func() {
		if err := mqtt.WritePacket(peer, &mqtt.PublishPacket{
			Topic: cfg.topic, QoS: 1, PacketID: 1, Payload: payload,
		}, protocol); err != nil {
			acked <- err
			return
		}
		_, err := mqtt.ReadPacket(bufio.NewReader(peer), protocol, maxPacketBytes)
		acked <- err
	}()
	tracker := newDeliveryTracker(1)
	tracker.setExpected([]uint64{1})
	sub := &client{Conn: conn, reader: bufio.NewReader(conn)}
	if err := receiveLoop(sub, &cfg, benchmarkNumbers{publishers: 1}, time.Now(), time.Now(), tracker); err != nil {
		t.Fatalf("receiveLoop: %v", err)
	}
	if err := <-acked; err != nil {
		t.Fatal(err)
	}
	if s := tracker.snapshot(); s.unique != 1 || s.missing != 0 {
		t.Fatalf("tracker %+v, want the one message", s)
	}
}
