package mqtt

import (
	"bytes"
	"errors"
	"reflect"
	"testing"
)

// propertyWireCases pins each property Properties holds to its exact wire
// form (identifier, then the value in its MQTT 5.0 §2.2.2.2 wire type), in
// identifier order, which is also the encode order.
var propertyWireCases = []struct {
	name  string
	props Properties
	wire  []byte
}{
	{"payload format indicator", Properties{PayloadFormatIndicator: bPtr(1)}, []byte{0x01, 0x01}},
	{"message expiry interval", Properties{MessageExpiryInterval: u32Ptr(0x01020304)}, []byte{0x02, 0x01, 0x02, 0x03, 0x04}},
	{"content type", Properties{ContentType: "a/b"}, []byte{0x03, 0x00, 0x03, 'a', '/', 'b'}},
	{"response topic", Properties{ResponseTopic: "r/t"}, []byte{0x08, 0x00, 0x03, 'r', '/', 't'}},
	{"correlation data", Properties{CorrelationData: []byte{0x00, 0xFF}}, []byte{0x09, 0x00, 0x02, 0x00, 0xFF}},
	{"subscription identifier", Properties{SubscriptionIdentifiers: []uint32{268435455}}, []byte{0x0B, 0xFF, 0xFF, 0xFF, 0x7F}},
	{"session expiry interval", Properties{SessionExpiryInterval: u32Ptr(3600)}, []byte{0x11, 0x00, 0x00, 0x0E, 0x10}},
	{"assigned client identifier", Properties{AssignedClientID: "id"}, []byte{0x12, 0x00, 0x02, 'i', 'd'}},
	{"server keep alive", Properties{ServerKeepAlive: u16Ptr(0x0102)}, []byte{0x13, 0x01, 0x02}},
	{"will delay interval", Properties{WillDelayInterval: u32Ptr(10)}, []byte{0x18, 0x00, 0x00, 0x00, 0x0A}},
	{"reason string", Properties{ReasonString: "no"}, []byte{0x1F, 0x00, 0x02, 'n', 'o'}},
	{"receive maximum", Properties{ReceiveMaximum: u16Ptr(1)}, []byte{0x21, 0x00, 0x01}},
	{"topic alias maximum", Properties{TopicAliasMaximum: u16Ptr(0)}, []byte{0x22, 0x00, 0x00}},
	{"topic alias", Properties{TopicAlias: u16Ptr(0xFFFF)}, []byte{0x23, 0xFF, 0xFF}},
	{"maximum QoS", Properties{MaximumQoS: bPtr(0)}, []byte{0x24, 0x00}},
	{"retain available", Properties{RetainAvailable: bPtr(1)}, []byte{0x25, 0x01}},
	{"user property", Properties{UserProperties: []UserProperty{{Key: "k", Value: "v"}}}, []byte{0x26, 0x00, 0x01, 'k', 0x00, 0x01, 'v'}},
	{"maximum packet size", Properties{MaximumPacketSize: u32Ptr(1)}, []byte{0x27, 0x00, 0x00, 0x00, 0x01}},
	{"wildcard subscription available", Properties{WildcardSubAvailable: bPtr(0)}, []byte{0x28, 0x00}},
	{"subscription identifiers available", Properties{SubIDAvailable: bPtr(1)}, []byte{0x29, 0x01}},
	{"shared subscription available", Properties{SharedSubAvailable: bPtr(0)}, []byte{0x2A, 0x00}},
}

func decodePropertyList(t *testing.T, list []byte) (Properties, error) {
	t.Helper()
	block, err := EncodeVarint(nil, uint32(len(list)))
	if err != nil {
		t.Fatal(err)
	}
	r := reader{b: append(block, list...)}
	return r.readProperties()
}

func TestPropertyWireFormRoundTrip(t *testing.T) {
	ids := map[byte]bool{}
	for _, tc := range propertyWireCases {
		ids[tc.wire[0]] = true
	}
	// Properties decodes exactly the identifiers the cases cover.
	for id := range 256 {
		var p Properties
		r := reader{b: append([]byte{byte(id)}, make([]byte, 8)...)}
		_ = p.readMessageProperties(&r)
		_ = p.readSessionProperties(&r)
		_ = p.readServerCapabilities(&r)
		handled := r.pos > 0
		if handled != ids[byte(id)] {
			t.Fatalf("property 0x%02x: decoded = %v, covered by a case = %v", id, handled, ids[byte(id)])
		}
	}

	var all Properties
	var allWire []byte
	for _, tc := range propertyWireCases {
		t.Run(tc.name, func(t *testing.T) {
			got, err := encodePropertyList(&tc.props)
			if err != nil || !bytes.Equal(got, tc.wire) {
				t.Fatalf("encode = % x, %v; want % x", got, err, tc.wire)
			}
			decoded, err := decodePropertyList(t, tc.wire)
			if err != nil || !reflect.DeepEqual(decoded, tc.props) {
				t.Fatalf("decode = %+v, %v; want %+v", decoded, err, tc.props)
			}
			// Every proper prefix of the value is a truncated property.
			for n := 1; n < len(tc.wire); n++ {
				if _, err := decodePropertyList(t, tc.wire[:n]); !errors.Is(err, ErrMalformedPacket) {
					t.Fatalf("decode of % x: err = %v, want ErrMalformedPacket", tc.wire[:n], err)
				}
			}
		})
		mergeProperties(&all, &tc.props)
		allWire = append(allWire, tc.wire...)
	}

	// With every property set, encode emits them in identifier order.
	got, err := encodePropertyList(&all)
	if err != nil || !bytes.Equal(got, allWire) {
		t.Fatalf("encode of all properties = % x, %v; want % x", got, err, allWire)
	}
	decoded, err := decodePropertyList(t, allWire)
	if err != nil || !reflect.DeepEqual(decoded, all) {
		t.Fatalf("decode of all properties = %+v, %v; want %+v", decoded, err, all)
	}
}

// mergeProperties copies src's set properties into dst.
func mergeProperties(dst, src *Properties) {
	d, s := reflect.ValueOf(dst).Elem(), reflect.ValueOf(src).Elem()
	for i := range s.NumField() {
		if !s.Field(i).IsZero() {
			d.Field(i).Set(s.Field(i))
		}
	}
}

func TestPropertyDecodeRejectsMalformedValues(t *testing.T) {
	cases := []struct {
		name string
		list []byte
		want error
	}{
		{"receive maximum 0", []byte{PropReceiveMaximum, 0x00, 0x00}, ErrMalformedPacket},
		{"maximum packet size 0", []byte{PropMaximumPacketSize, 0x00, 0x00, 0x00, 0x00}, ErrMalformedPacket},
		{"subscription identifier 0", []byte{PropSubscriptionIdentifier, 0x00}, ErrMalformedPacket},
		{"subscription identifier over 4 bytes", []byte{PropSubscriptionIdentifier, 0xFF, 0xFF, 0xFF, 0xFF, 0x01}, ErrMalformedPacket},
		{"unknown identifier 0x00", []byte{0x00, 0x00}, ErrMalformedPacket},
		{"response information is not decoded", []byte{0x1A, 0x00, 0x01, 'r'}, ErrMalformedPacket},
		{"identifier above 0xFF", []byte{0x80, 0x02, 0x00}, ErrMalformedPacket},
		{"overlong identifier encoding", []byte{0x81, 0x00, 0x01}, ErrMalformedPacket},
		{"invalid UTF-8 content type", []byte{PropContentType, 0x00, 0x01, 0xFF}, ErrInvalidUTF8},
		{"NUL in reason string", []byte{PropReasonString, 0x00, 0x01, 0x00}, ErrInvalidUTF8},
		{"invalid UTF-8 user property value", []byte{PropUserProperty, 0x00, 0x01, 'k', 0x00, 0x01, 0xFF}, ErrInvalidUTF8},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := decodePropertyList(t, tc.list); !errors.Is(err, tc.want) {
				t.Fatalf("err = %v, want %v", err, tc.want)
			}
		})
	}
	// The CONNECT-only properties are unknown outside the CONNECT block.
	for _, id := range []byte{propAuthenticationMethod, propAuthenticationData} {
		if _, err := decodePropertyList(t, []byte{id, 0x00, 0x00}); !errors.Is(err, ErrMalformedPacket) {
			t.Fatalf("property 0x%02x outside CONNECT: err = %v, want ErrMalformedPacket", id, err)
		}
	}
	for _, id := range []byte{propRequestProblemInformation, propRequestResponseInformation} {
		if _, err := decodePropertyList(t, []byte{id, 0x01}); !errors.Is(err, ErrMalformedPacket) {
			t.Fatalf("property 0x%02x outside CONNECT: err = %v, want ErrMalformedPacket", id, err)
		}
	}
}

// TestPropertyRepeats pins how a repeated property codes: the repeatable
// ones encode one property per value and decode accumulating in order, and
// every other one decodes keeping its last value.
func TestPropertyRepeats(t *testing.T) {
	repeatable := Properties{
		SubscriptionIdentifiers: []uint32{5, 6},
		UserProperties:          []UserProperty{{Key: "k", Value: "1"}, {Key: "k", Value: ""}},
	}
	wire := []byte{
		PropSubscriptionIdentifier, 0x05, PropSubscriptionIdentifier, 0x06,
		PropUserProperty, 0x00, 0x01, 'k', 0x00, 0x01, '1', PropUserProperty, 0x00, 0x01, 'k', 0x00, 0x00,
	}
	encoded, err := encodePropertyList(&repeatable)
	if err != nil || !bytes.Equal(encoded, wire) {
		t.Fatalf("encode = % x, %v; want % x", encoded, err, wire)
	}
	if decoded, err := decodePropertyList(t, wire); err != nil || !reflect.DeepEqual(decoded, repeatable) {
		t.Fatalf("decode = %+v, %v; want %+v", decoded, err, repeatable)
	}

	got, err := decodePropertyList(t, []byte{
		PropTopicAlias, 0x00, 0x01, PropTopicAlias, 0x00, 0x02,
		PropContentType, 0x00, 0x01, 'a', PropContentType, 0x00, 0x01, 'b',
		PropSubscriptionIdentifier, 0x05, PropSubscriptionIdentifier, 0x06,
		PropUserProperty, 0x00, 0x01, 'k', 0x00, 0x01, '1', PropUserProperty, 0x00, 0x01, 'k', 0x00, 0x01, '2',
	})
	want := Properties{
		TopicAlias: u16Ptr(2), ContentType: "b", SubscriptionIdentifiers: []uint32{5, 6},
		UserProperties: []UserProperty{{Key: "k", Value: "1"}, {Key: "k", Value: "2"}},
	}
	if err != nil || !reflect.DeepEqual(got, want) {
		t.Fatalf("decode = %+v, %v; want %+v", got, err, want)
	}
}

func TestPropertyEncodeRejectsOversizedValues(t *testing.T) {
	long := string(make([]byte, 1<<16))
	if _, err := encodePropertyList(&Properties{ReasonString: long}); !errors.Is(err, ErrMalformedPacket) {
		t.Fatalf("oversized reason string: err = %v, want ErrMalformedPacket", err)
	}
	if _, err := encodePropertyList(&Properties{ContentType: "\xff"}); !errors.Is(err, ErrInvalidUTF8) {
		t.Fatalf("invalid UTF-8 content type: err = %v, want ErrInvalidUTF8", err)
	}
	if _, err := encodePropertyList(&Properties{UserProperties: []UserProperty{{Key: "k", Value: "\x00"}}}); !errors.Is(err, ErrInvalidUTF8) {
		t.Fatalf("NUL user property value: err = %v, want ErrInvalidUTF8", err)
	}
	if _, err := encodePropertyList(&Properties{CorrelationData: make([]byte, 1<<16)}); !errors.Is(err, ErrMalformedPacket) {
		t.Fatalf("oversized correlation data: err = %v, want ErrMalformedPacket", err)
	}
	if _, err := encodePropertyList(&Properties{SubscriptionIdentifiers: []uint32{MaxRemainingLength + 1}}); !errors.Is(err, ErrMalformedRemainingLength) {
		t.Fatalf("oversized subscription identifier: err = %v, want ErrMalformedRemainingLength", err)
	}
}

// TestPropertyBlockRejectsOversizedList checks the block length bound before
// it is narrowed to a varint. The list is never written, so its pages are
// never touched.
func TestPropertyBlockRejectsOversizedList(t *testing.T) {
	if _, err := appendPropertyBlock(nil, make([]byte, MaxRemainingLength+1)); !errors.Is(err, ErrPacketTooLarge) {
		t.Fatalf("err = %v, want ErrPacketTooLarge", err)
	}
	got, err := appendPropertyBlock([]byte{0xAA}, []byte{PropMaximumQoS, 1})
	if err != nil || !bytes.Equal(got, []byte{0xAA, 0x02, PropMaximumQoS, 1}) {
		t.Fatalf("appendPropertyBlock = % x, %v", got, err)
	}
}
