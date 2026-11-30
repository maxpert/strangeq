package mqtt

import (
	"bytes"
	"encoding/base64"
	"encoding/json"
	"encoding/json/jsontext"
	"reflect"
)

const (
	offlineTopicPrefix   = `{"Topic":`
	offlinePayloadPrefix = `,"Payload":"`
	offlineQoSPrefix     = `","QoS":`
)

// The usual QoS 1 record has no optional metadata. Its payload can be encoded
// straight into the stored JSON instead of through a temporary marshal buffer.
func marshalOfflineJSON(msg OfflineMessage) ([]byte, error) {
	if msg.Payload == nil || msg.QoS > 2 || msg.Retain || msg.ExpiresAtUnixNS != 0 ||
		!reflect.ValueOf(msg.Properties).IsZero() {
		return json.Marshal(msg)
	}
	payloadSize := base64.StdEncoding.EncodedLen(len(msg.Payload))
	wire := make([]byte, 0, len(offlineTopicPrefix)+len(msg.Topic)+2+
		len(offlinePayloadPrefix)+payloadSize+len(offlineQoSPrefix)+2)
	wire = append(wire, offlineTopicPrefix...)
	wire, err := jsontext.AppendQuote(wire, msg.Topic)
	if err != nil {
		return json.Marshal(msg)
	}
	wire = append(wire, offlinePayloadPrefix...)
	wire = base64.StdEncoding.AppendEncode(wire, msg.Payload)
	wire = append(wire, offlineQoSPrefix...)
	return append(wire, '0'+msg.QoS, '}'), nil
}

// Recognize the exact three-field record shape and decode its Base64 string
// directly. The general JSON decoder handles older records, optional metadata,
// alternate whitespace, and escaped payload strings.
func unmarshalOfflineJSON(wire []byte, msg *OfflineMessage) error {
	fields, ok := bytes.CutPrefix(wire, []byte(offlineTopicPrefix))
	suffixBytes := len(offlineQoSPrefix) + 2
	if !ok || len(fields) < 2+len(offlinePayloadPrefix)+suffixBytes ||
		fields[0] != '"' || fields[len(fields)-1] != '}' {
		return json.Unmarshal(wire, msg)
	}
	qos := fields[len(fields)-2] - '0'
	fields, ok = bytes.CutSuffix(fields[:len(fields)-2], []byte(offlineQoSPrefix))
	if !ok || qos > 2 {
		return json.Unmarshal(wire, msg)
	}
	topic, encoded, ok := bytes.Cut(fields, []byte(offlinePayloadPrefix))
	if !ok {
		return json.Unmarshal(wire, msg)
	}
	var topicBuffer [128]byte
	topicName, err := jsontext.AppendUnquote(topicBuffer[:0], topic)
	if err != nil {
		return json.Unmarshal(wire, msg)
	}
	payload, err := base64.StdEncoding.AppendDecode(make([]byte, 0, base64.StdEncoding.DecodedLen(len(encoded))), encoded)
	// Base64 can ignore CR/LF, which is invalid in an unescaped JSON string.
	if err != nil || base64.StdEncoding.EncodedLen(len(payload)) != len(encoded) {
		return json.Unmarshal(wire, msg)
	}
	msg.Topic, msg.Payload, msg.QoS = string(topicName), payload, qos
	return nil
}
