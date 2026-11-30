package mqtt

import (
	"encoding/json"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestOfflineJSONInteroperatesWithGeneralCodec(t *testing.T) {
	cases := map[string]OfflineMessage{
		"binary payload": {Topic: "plant/sensor", Payload: []byte{1, 127, 0, 255}, QoS: 1},
		"escaped topic":  {Topic: "plant/ø/<sensor>/\"\\", Payload: []byte{}, QoS: 2},
		"nil payload":    {Topic: "plant/nil", QoS: 1},
		"long topic":     {Topic: strings.Repeat("ø", 200), Payload: []byte{1, 2}, QoS: 1},
		"invalid UTF-8":  {Topic: "plant/\xff", Payload: []byte{0}, QoS: 1},
		"metadata": {
			Topic: "plant/temperature", Payload: []byte("23"), QoS: 1, Retain: true, ExpiresAtUnixNS: 42,
			Properties: Properties{ContentType: "text/plain", CorrelationData: []byte{8, 0}},
		},
	}
	for label, msg := range cases {
		t.Run(label, func(t *testing.T) {
			legacy, err := json.Marshal(msg)
			require.NoError(t, err)
			current, err := marshalOfflineJSON(msg)
			require.NoError(t, err)
			require.JSONEq(t, string(legacy), string(current))

			var want OfflineMessage
			require.NoError(t, json.Unmarshal(legacy, &want))
			for _, wire := range [][]byte{legacy, current} {
				var general, fast OfflineMessage
				require.NoError(t, json.Unmarshal(wire, &general))
				require.Equal(t, want, general)
				require.NoError(t, unmarshalOfflineJSON(wire, &fast))
				require.Equal(t, want, fast)
			}
		})
	}
}

func TestOfflineJSONPreservesFieldsAbsentFromRecord(t *testing.T) {
	wire := []byte(`{"Topic":"sensor","Payload":"AQ==","QoS":1}`)
	before := OfflineMessage{
		Retain: true, ExpiresAtUnixNS: 42,
		Properties: Properties{ContentType: "text/plain"},
	}
	want, got := before, before
	require.NoError(t, json.Unmarshal(wire, &want))
	require.NoError(t, unmarshalOfflineJSON(wire, &got))
	require.Equal(t, want, got)
}

func TestOfflineJSONAlternateAndInvalidRecords(t *testing.T) {
	for _, wire := range []string{
		`{ "QoS": 1, "Payload": "AQ==", "Topic": "sensor" }`,
		`{"Topic":"sensor","Payload":"\/w==","QoS":1}`,
		`{"Topic":"sensor","Payload":"AQ==","QoS":1,"Retain":false,"Properties":{}}`,
		`{"Topic":"sensor","Payload":"!","QoS":1}`,
		"{\"Topic\":\"sensor\",\"Payload\":\"AQ\rID\",\"QoS\":1}",
		"{\"Topic\":\"sensor\",\"Payload\":\"AQI\r=\",\"QoS\":1}",
		"{\"Topic\":\"sensor\",\"Payload\":\"AQ==\n\",\"QoS\":1}",
		"{\"Topic\":\"sensor/\xff\",\"Payload\":\"AQ==\",\"QoS\":1}",
	} {
		var want, got OfflineMessage
		wantErr := json.Unmarshal([]byte(wire), &want)
		gotErr := unmarshalOfflineJSON([]byte(wire), &got)
		if wantErr != nil {
			require.Error(t, gotErr, "%q", wire)
			continue
		}
		require.NoError(t, gotErr, "%q", wire)
		require.Equal(t, want, got)
	}
}

func BenchmarkOfflineJSON1KiB(b *testing.B) {
	msg := OfflineMessage{Topic: "plant/sensor", Payload: make([]byte, 1024), QoS: 1}
	wire, err := json.Marshal(msg)
	require.NoError(b, err)
	for _, codec := range []struct {
		name      string
		marshal   func(OfflineMessage) ([]byte, error)
		unmarshal func([]byte, *OfflineMessage) error
	}{
		{"general", func(msg OfflineMessage) ([]byte, error) { return json.Marshal(msg) },
			func(wire []byte, msg *OfflineMessage) error { return json.Unmarshal(wire, msg) }},
		{"offline", marshalOfflineJSON, unmarshalOfflineJSON},
	} {
		b.Run(codec.name+"/encode", func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				if _, err := codec.marshal(msg); err != nil {
					b.Fatal(err)
				}
			}
		})
		b.Run(codec.name+"/decode", func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				var got OfflineMessage
				if err := codec.unmarshal(wire, &got); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}
