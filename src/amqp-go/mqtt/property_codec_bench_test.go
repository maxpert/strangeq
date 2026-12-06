package mqtt

import (
	"bytes"
	"testing"
)

// benchmarkPublishWithProperties is a 1 KiB QoS 1 PUBLISH carrying the
// properties a request/reply or tagged producer sends: every PUBLISH wire
// type (byte, uint16, uint32, varint, string, binary, string pair).
func benchmarkPublishWithProperties() *PublishPacket {
	return &PublishPacket{
		QoS:      1,
		Topic:    "tenants/acme/devices/device-0042/telemetry",
		PacketID: 42,
		Properties: Properties{
			PayloadFormatIndicator:  bPtr(1),
			MessageExpiryInterval:   u32Ptr(3600),
			ContentType:             "application/json",
			ResponseTopic:           "tenants/acme/replies/device-0042",
			CorrelationData:         []byte("req-0000000042"),
			SubscriptionIdentifiers: []uint32{7},
			TopicAlias:              u16Ptr(12),
			UserProperties: []UserProperty{
				{Key: "trace-id", Value: "4bf92f3577b34da6a3ce929d0e0e4736"},
				{Key: "tenant", Value: "acme"},
			},
		},
		Payload: bytes.Repeat([]byte{0x5a}, 1024),
	}
}

// benchmarkConnAckWithProperties is a CONNACK carrying the server's
// capability properties.
func benchmarkConnAckWithProperties() *ConnAckPacket {
	return &ConnAckPacket{
		ReasonCode: ReasonSuccess,
		Properties: Properties{
			SessionExpiryInterval: u32Ptr(3600),
			AssignedClientID:      "sq-0000000000000042",
			ServerKeepAlive:       u16Ptr(60),
			ReceiveMaximum:        u16Ptr(1024),
			TopicAliasMaximum:     u16Ptr(64),
			MaximumQoS:            bPtr(1),
			RetainAvailable:       bPtr(1),
			MaximumPacketSize:     u32Ptr(1 << 20),
			WildcardSubAvailable:  bPtr(1),
			SubIDAvailable:        bPtr(1),
			SharedSubAvailable:    bPtr(1),
		},
	}
}

func BenchmarkPublishPropertiesEncode1KiB(b *testing.B) {
	benchmarkEncodePacket(b, benchmarkPublishWithProperties())
}

func BenchmarkPublishPropertiesRead1KiB(b *testing.B) {
	benchmarkReadPacket(b, benchmarkPublishWithProperties())
}

func BenchmarkConnAckPropertiesEncode(b *testing.B) {
	benchmarkEncodePacket(b, benchmarkConnAckWithProperties())
}

func BenchmarkConnAckPropertiesRead(b *testing.B) {
	benchmarkReadPacket(b, benchmarkConnAckWithProperties())
}

// BenchmarkConnectPropertiesRead decodes a CONNECT property block that
// mixes general and CONNECT-only properties.
func BenchmarkConnectPropertiesRead(b *testing.B) {
	method := "SCRAM-SHA-256"
	benchmarkReadPacket(b, &ConnectPacket{
		ProtocolName: "MQTT", ProtocolLevel: ProtocolMQTT50, CleanStart: true, KeepAlive: 60,
		ClientID: "device-0042",
		Properties: Properties{
			SessionExpiryInterval: u32Ptr(3600),
			ReceiveMaximum:        u16Ptr(128),
			MaximumPacketSize:     u32Ptr(1 << 20),
			TopicAliasMaximum:     u16Ptr(16),
			UserProperties:        []UserProperty{{Key: "region", Value: "us-east-1"}},
		},
		AuthenticationMethod: &method,
	})
}

func benchmarkEncodePacket(b *testing.B, pkt Packet) {
	b.ReportAllocs()
	for b.Loop() {
		if _, err := EncodePacket(pkt, ProtocolMQTT50); err != nil {
			b.Fatal(err)
		}
	}
}

func benchmarkReadPacket(b *testing.B, pkt Packet) {
	wire, err := EncodePacket(pkt, ProtocolMQTT50)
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

// BenchmarkPublishPropertyBlockRead decodes only the property block of
// benchmarkPublishWithProperties.
func BenchmarkPublishPropertyBlockRead(b *testing.B) {
	benchmarkPropertyBlockRead(b, &benchmarkPublishWithProperties().Properties)
}

// BenchmarkConnAckPropertyBlockRead decodes only the property block of
// benchmarkConnAckWithProperties.
func BenchmarkConnAckPropertyBlockRead(b *testing.B) {
	benchmarkPropertyBlockRead(b, &benchmarkConnAckWithProperties().Properties)
}

func benchmarkPropertyBlockRead(b *testing.B, props *Properties) {
	block, err := encodeProperties(nil, *props)
	if err != nil {
		b.Fatal(err)
	}
	b.ReportAllocs()
	b.SetBytes(int64(len(block)))
	for b.Loop() {
		r := reader{b: block}
		if _, err := r.readProperties(); err != nil {
			b.Fatal(err)
		}
	}
}
