package server

import (
	"bytes"
	"fmt"
	"testing"

	"github.com/maxpert/amqp-go/internal/clusterpayload"
	"github.com/maxpert/amqp-go/protocol"
)

// BenchmarkDecodeStoredClusterMessage compiles against the base commit too, so
// the same file measures both sides of the borrowed-delivery change.
func BenchmarkDecodeStoredClusterMessage(b *testing.B) {
	for _, size := range []int{1 << 10, 64 << 10} {
		message := &protocol.Message{
			Exchange: "events", RoutingKey: "orders.created", Body: bytes.Repeat([]byte("payload-"), size/8),
			ContentType: "application/json", DeliveryMode: 2, MessageID: "id-1",
			Headers: map[string]interface{}{"tenant": "a", "attempt": int32(3)},
		}
		header, err := encodeClusterMessageHeader(message)
		if err != nil {
			b.Fatal(err)
		}
		raw := append(bytes.Clone(header), message.Body...)
		cases := []struct {
			name   string
			data   []byte
			packed bool
		}{{"raw", raw, false}}
		if packedBody := clusterpayload.Pack(message.Body); packedBody != nil {
			packedHeader := bytes.Clone(header)
			packedHeader[0] = clusterpayload.PackedEnvelope
			cases = append(cases, struct {
				name   string
				data   []byte
				packed bool
			}{"packed", append(packedHeader, packedBody...), true})
		}
		for _, tc := range cases {
			b.Run(fmt.Sprintf("%s/%dB", tc.name, size), func(b *testing.B) {
				b.ReportAllocs()
				b.SetBytes(int64(len(message.Body)))
				for b.Loop() {
					decoded, err := decodeStoredClusterMessage(tc.data, tc.packed)
					if err != nil {
						b.Fatal(err)
					}
					decoded.ReleaseBody()
				}
			})
		}
	}
}
