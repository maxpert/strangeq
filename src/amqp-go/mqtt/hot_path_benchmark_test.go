package mqtt

import (
	"bytes"
	"fmt"
	"net"
	"testing"
	"time"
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
		if !trie.Subscribe(clientID, filter, SubscriptionOptions{QoS: 1}) {
			b.Fatalf("subscribe %q failed", filter)
		}
	}
	if !trie.Subscribe("fleet-monitor", "tenants/acme/devices/+/telemetry", SubscriptionOptions{QoS: 1}) {
		b.Fatal("wildcard subscribe failed")
	}
	if !trie.Subscribe("audit", "tenants/acme/#", SubscriptionOptions{QoS: 0}) {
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

// discardConn accepts every write, so a write benchmark measures the session.
type discardConn struct{ net.Conn }

func (discardConn) Write(b []byte) (int, error)      { return len(b), nil }
func (discardConn) SetWriteDeadline(time.Time) error { return nil }

// BenchmarkReplyPubAck is the reader's PUBACK write.
func BenchmarkReplyPubAck(b *testing.B) {
	session := &clientSession{conn: discardConn{}, outbox: newPublishOutbox(1), protocolLevel: ProtocolMQTT50}
	ack := &PubAckPacket{PacketID: 1}
	b.ReportAllocs()
	for b.Loop() {
		if err := session.writePacket(ack); err != nil {
			b.Fatal(err)
		}
	}
}

// BenchmarkWriteQueued16 is one writer round of 16 small PUBLISH packets.
func BenchmarkWriteQueued16(b *testing.B) {
	session := &clientSession{conn: discardConn{}, outbox: newPublishOutbox(1), protocolLevel: ProtocolMQTT50}
	packets := make([]*PublishPacket, 16)
	for i := range packets {
		packets[i] = &PublishPacket{Topic: "sensors/a/temp", Payload: make([]byte, 64)}
	}
	var batch []byte
	b.ReportAllocs()
	for b.Loop() {
		var err error
		batch, _, err = session.writeQueued(packets, batch[:0])
		if err != nil {
			b.Fatal(err)
		}
	}
}
