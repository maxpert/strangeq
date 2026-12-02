package mqtt

import (
	"bytes"
	"encoding/json"
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/tinylib/msgp/msgp"
)

func TestOfflineMessageMsgpRoundTrip(t *testing.T) {
	payload := bytes.Repeat([]byte{0, 128, 255, 42}, 256)
	indicator, zero16, zero32 := byte(0), uint16(0), uint32(0)
	want := OfflineMessage{
		Topic: "plant/ø/<sensor>/\"\\", Payload: payload, QoS: 2, Retain: true, ExpiresAtUnixNS: 42,
		Properties: Properties{
			PayloadFormatIndicator: &indicator, MessageExpiryInterval: &zero32, ContentType: "application/octet-stream",
			ResponseTopic: "reply", CorrelationData: []byte{0, 128, 255}, SubscriptionIdentifiers: []uint32{0, 7},
			SessionExpiryInterval: &zero32, AssignedClientID: "client", ServerKeepAlive: &zero16, WillDelayInterval: &zero32,
			ReasonString: "reason", ReceiveMaximum: &zero16, TopicAliasMaximum: &zero16, TopicAlias: &zero16,
			MaximumQoS: &indicator, RetainAvailable: &indicator, MaximumPacketSize: &zero32,
			WildcardSubAvailable: &indicator, SubIDAvailable: &indicator, SharedSubAvailable: &indicator,
			UserProperties: []UserProperty{{Key: "repeat", Value: "first"}, {Key: "repeat", Value: "second"}},
		},
	}
	msg := want
	msg.DeliveryID, msg.QueueMessageID, msg.Redelivered = 123, 456, true
	body, err := marshalOfflineMessage(&msg)
	require.NoError(t, err)
	require.True(t, bytes.Contains(body, payload), "the payload is stored directly as binary")

	got, err := unmarshalOfflineMessage(offlineMsgpContentType, body)
	require.NoError(t, err)
	clear(body) // The delivery must own its fields after the claim releases the journal buffer.
	require.Equal(t, want, got)
}

func TestOfflineMessageReadsHistoricalJSON(t *testing.T) {
	message := OfflineMessage{Topic: "jobs", Payload: []byte{0, 255}, QoS: 1}
	for _, wire := range []string{
		`{"Topic":"jobs","Payload":"AP8=","QoS":1}`,
		`{"Topic":"jobs","Payload":"AP8=","QoS":1,"Retain":false,"Properties":{"UserProperties":null},"ExpiresAtUnixNS":0}`,
	} {
		got, err := unmarshalOfflineMessage(offlineJSONContentType, []byte(wire))
		require.NoError(t, err)
		require.Equal(t, message, got)
	}
}

func TestOfflineMessageMsgpRejectsMalformedRecords(t *testing.T) {
	msg := OfflineMessage{Topic: "jobs", Payload: []byte{1}, QoS: 1}
	body, err := marshalOfflineMessage(&msg)
	require.NoError(t, err)
	_, err = unmarshalOfflineMessage(offlineMsgpContentType, append(body, 0xc0))
	require.ErrorContains(t, err, "trailing bytes")
	_, err = unmarshalOfflineMessage(offlineMsgpContentType, body[:len(body)-1])
	require.Error(t, err)
	_, err = unmarshalOfflineMessage("application/octet-stream", body)
	require.ErrorContains(t, err, "unknown offline message content type")

	wire := msgp.AppendMapHeader(nil, 1)
	wire = msgp.AppendString(wire, "u")
	wire = msgp.AppendArrayHeader(wire, 1_000_000)
	_, err = unmarshalOfflineMessage(offlineMsgpContentType, wire)
	require.Error(t, err, "a corrupt length field must fail before allocating its claimed entries")
}

func BenchmarkOfflineMessage1KiB(b *testing.B) {
	msg := OfflineMessage{Topic: "plant/sensor", Payload: make([]byte, 1024), QoS: 1}
	for _, codec := range []struct {
		name, contentType string
		marshal           func(*OfflineMessage) ([]byte, error)
	}{
		{"msgp", offlineMsgpContentType, marshalOfflineMessage},
		{"json", offlineJSONContentType, func(msg *OfflineMessage) ([]byte, error) { return json.Marshal(msg) }},
	} {
		wire, err := codec.marshal(&msg)
		require.NoError(b, err)
		b.Run(codec.name+"/encode", func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				_, err := codec.marshal(&msg)
				if err != nil {
					b.Fatal(err)
				}
			}
			b.ReportMetric(float64(len(wire)), "wire-B")
		})
		b.Run(codec.name+"/decode", func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				_, err := unmarshalOfflineMessage(codec.contentType, wire)
				if err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}
