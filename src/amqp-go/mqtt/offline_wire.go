package mqtt

import (
	"encoding/json"
	"errors"
	"fmt"
	"reflect"

	"github.com/maxpert/amqp-go/internal/wirebound"
)

//go:generate go run github.com/tinylib/msgp@v1.6.5 -file offline_wire.go -o offline_wire_gen.go -io=false -tests=false -unexported

const (
	offlineMsgpContentType = "application/vnd.strangeq.mqtt+msgp"
	offlineJSONContentType = "application/vnd.strangeq.mqtt+json"
)

type offlineMessageWire struct {
	Topic           string                 `msg:"t"`
	Payload         []byte                 `msg:"p"`
	QoS             byte                   `msg:"q"`
	Retain          bool                   `msg:"r,omitempty"`
	Properties      *offlineProperties     `msg:"m,omitempty"`
	UserProperties  *offlineUserProperties `msg:"u,omitempty"`
	ExpiresAtUnixNS int64                  `msg:"e,omitempty"`
	Filters         *offlineFilters        `msg:"b,omitempty"`
}

// Keep the layout convertible to Properties so additions are checked at compile time.
type offlineProperties struct {
	PayloadFormatIndicator  *byte    `msg:"f,omitempty"`
	MessageExpiryInterval   *uint32  `msg:"e,omitempty"`
	ContentType             string   `msg:"c,omitempty"`
	ResponseTopic           string   `msg:"r,omitempty"`
	CorrelationData         []byte   `msg:"d,omitempty"`
	SubscriptionIdentifiers []uint32 `msg:"s,omitempty"`
	SessionExpiryInterval   *uint32  `msg:"x,omitempty"`
	AssignedClientID        string   `msg:"a,omitempty"`
	ServerKeepAlive         *uint16  `msg:"k,omitempty"`
	WillDelayInterval       *uint32  `msg:"w,omitempty"`
	ReasonString            string   `msg:"q,omitempty"`
	ReceiveMaximum          *uint16  `msg:"m,omitempty"`
	TopicAliasMaximum       *uint16  `msg:"h,omitempty"`
	TopicAlias              *uint16  `msg:"t,omitempty"`
	MaximumQoS              *byte    `msg:"o,omitempty"`
	RetainAvailable         *byte    `msg:"v,omitempty"`
	// The outer record decodes this list with an allocation bound.
	UserProperties       []UserProperty `msg:"-"`
	MaximumPacketSize    *uint32        `msg:"p,omitempty"`
	WildcardSubAvailable *byte          `msg:"b,omitempty"`
	SubIDAvailable       *byte          `msg:"i,omitempty"`
	SharedSubAvailable   *byte          `msg:"z,omitempty"`
}

// MQTT's maximum remaining length is 2^28-1 bytes. A user property
// occupies at least five bytes, even if both strings are empty.
const maxOfflineUserProperties = MaxRemainingLength / 5

type offlineUserProperties []UserProperty

// UserProperty represents an MQTT 5.0 key-value UTF-8 string pair.
type UserProperty struct {
	Key   string `msg:"k"`
	Value string `msg:"v"`
}

//msgp:ignore offlineUserProperties offlineFilters

// offlineFilters are the subscriber's filters that matched a routed message.
type offlineFilters []string

func (f *offlineFilters) UnmarshalMsg(b []byte) ([]byte, error) {
	items, rest, err := wirebound.ReadStrings(b, MaxRemainingLength)
	*f = items
	return rest, err
}

func (f offlineFilters) MarshalMsg(b []byte) ([]byte, error) {
	return wirebound.AppendStrings(b, f), nil
}

func (f offlineFilters) Msgsize() int {
	return wirebound.StringsSize(f)
}

func (p *offlineUserProperties) UnmarshalMsg(b []byte) ([]byte, error) {
	items, rest, err := wirebound.ReadSlice[UserProperty](b, maxOfflineUserProperties)
	*p = items
	return rest, err
}

func (p offlineUserProperties) MarshalMsg(b []byte) ([]byte, error) {
	return wirebound.AppendSlice[UserProperty](b, p)
}

func (p offlineUserProperties) Msgsize() int {
	return wirebound.SliceSize[UserProperty](p)
}

func marshalOfflineMessage(msg *OfflineMessage) ([]byte, error) {
	wire := offlineMessageWire{
		Topic: msg.Topic, Payload: msg.Payload, QoS: msg.QoS,
		Retain: msg.Retain, ExpiresAtUnixNS: msg.ExpiresAtUnixNS,
	}
	if !reflect.ValueOf(&msg.Properties).Elem().IsZero() {
		wire.Properties = (*offlineProperties)(&msg.Properties)
	}
	if len(msg.Properties.UserProperties) != 0 {
		items := offlineUserProperties(msg.Properties.UserProperties)
		wire.UserProperties = &items
	}
	if len(msg.Filters) != 0 {
		filters := offlineFilters(msg.Filters)
		wire.Filters = &filters
	}
	return wire.MarshalMsg(nil)
}

func unmarshalOfflineMessage(contentType string, body []byte) (OfflineMessage, error) {
	switch contentType {
	case "", offlineJSONContentType:
		// Persisted io8b/io8c queues can contain JSON records.
		var msg OfflineMessage
		err := json.Unmarshal(body, &msg)
		return msg, err
	case offlineMsgpContentType:
	default:
		return OfflineMessage{}, fmt.Errorf("mqtt: unknown offline message content type %q", contentType)
	}
	var wire offlineMessageWire
	rest, err := wire.UnmarshalMsg(body)
	if err != nil {
		return OfflineMessage{}, err
	}
	if len(rest) != 0 {
		return OfflineMessage{}, errors.New("mqtt: trailing bytes in offline message")
	}
	msg := OfflineMessage{
		Topic: wire.Topic, Payload: wire.Payload, QoS: wire.QoS,
		Retain: wire.Retain, ExpiresAtUnixNS: wire.ExpiresAtUnixNS,
	}
	if wire.Properties != nil {
		msg.Properties = Properties(*wire.Properties)
	}
	if wire.UserProperties != nil {
		msg.Properties.UserProperties = *wire.UserProperties
	}
	if wire.Filters != nil {
		msg.Filters = *wire.Filters
	}
	return msg, nil
}
