package mqtt

import (
	"bytes"
	"fmt"
	"testing"
)

func benchmarkPublish1KiB() *PublishPacket {
	return &PublishPacket{
		QoS:      1,
		Topic:    "tenants/acme/devices/device-0042/telemetry",
		PacketID: 42,
		Properties: Properties{
			ContentType: "application/octet-stream",
		},
		Payload: bytes.Repeat([]byte{0x5a}, 1024),
	}
}

func BenchmarkPublishEncode1KiB(b *testing.B) {
	publish := benchmarkPublish1KiB()
	b.ReportAllocs()
	b.SetBytes(int64(len(publish.Payload)))
	for b.Loop() {
		if _, err := EncodePacket(publish, ProtocolMQTT50); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkPublishRead1KiB(b *testing.B) {
	wire, err := EncodePacket(benchmarkPublish1KiB(), ProtocolMQTT50)
	if err != nil {
		b.Fatal(err)
	}
	var reader bytes.Reader

	b.ReportAllocs()
	b.SetBytes(int64(len(wire)))
	for b.Loop() {
		reader.Reset(wire)
		if _, err := ReadPacket(&reader, ProtocolMQTT50, DefaultMaxPacketSize); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkTopicMatch(b *testing.B) {
	const targetTopic = "tenants/acme/devices/device-0042/telemetry"
	trie := NewTopicTrie()
	for i := range 1000 {
		clientID := fmt.Sprintf("device-%04d", i)
		filter := fmt.Sprintf("tenants/acme/devices/%s/telemetry", clientID)
		if !trie.Subscribe(clientID, filter, 1) {
			b.Fatalf("subscribe %q failed", filter)
		}
	}
	if !trie.Subscribe("fleet-monitor", "tenants/acme/devices/+/telemetry", 1) {
		b.Fatal("wildcard subscribe failed")
	}
	if !trie.Subscribe("audit", "tenants/acme/#", 0) {
		b.Fatal("multi-level wildcard subscribe failed")
	}

	wantMatches := len(trie.Match(targetTopic))
	if wantMatches != 3 {
		b.Fatalf("match setup returned %d matches, want 3", wantMatches)
	}

	b.ReportAllocs()
	for b.Loop() {
		matches := trie.Match(targetTopic)
		if len(matches) != wantMatches {
			b.Fatalf("Match returned %d entries, want %d", len(matches), wantMatches)
		}
	}
	b.ReportMetric(float64(wantMatches), "matches/op")
}
