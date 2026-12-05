package mqtt

import (
	"bufio"
	"bytes"
	"errors"
	"io"
	"reflect"
	"runtime"
	"testing"
)

func u16Ptr(v uint16) *uint16 { return &v }
func u32Ptr(v uint32) *uint32 { return &v }
func bPtr(v byte) *byte       { return &v }

func TestVarintRoundTripAndBoundaries(t *testing.T) {
	cases := []struct {
		val uint32
		raw []byte
	}{
		{0, []byte{0x00}},
		{127, []byte{0x7F}},
		{128, []byte{0x80, 0x01}},
		{16383, []byte{0xFF, 0x7F}},
		{16384, []byte{0x80, 0x80, 0x01}},
		{2097151, []byte{0xFF, 0xFF, 0x7F}},
		{2097152, []byte{0x80, 0x80, 0x80, 0x01}},
		{MaxRemainingLength, []byte{0xFF, 0xFF, 0xFF, 0x7F}},
	}
	for _, tc := range cases {
		enc, err := EncodeVarint(nil, tc.val)
		if err != nil {
			t.Fatalf("EncodeVarint(%d): %v", tc.val, err)
		}
		if !bytes.Equal(enc, tc.raw) {
			t.Fatalf("EncodeVarint(%d) = %x, want %x", tc.val, enc, tc.raw)
		}
		got, n, err := DecodeVarint(enc)
		if err != nil {
			t.Fatalf("DecodeVarint(%x): %v", enc, err)
		}
		if got != tc.val || n != len(tc.raw) {
			t.Fatalf("DecodeVarint(%x) = (%d, %d), want (%d, %d)", enc, got, n, tc.val, len(tc.raw))
		}
		gotR, nR, err := ReadVarint(bytes.NewReader(enc))
		if err != nil || gotR != tc.val || nR != len(tc.raw) {
			t.Fatalf("ReadVarint(%x) = (%d, %d, %v), want (%d, %d, nil)", enc, gotR, nR, err, tc.val, len(tc.raw))
		}
	}

	// Out-of-bounds value.
	if _, err := EncodeVarint(nil, MaxRemainingLength+1); !errors.Is(err, ErrMalformedRemainingLength) {
		t.Fatalf("EncodeVarint(max+1) err = %v, want ErrMalformedRemainingLength", err)
	}

	// 5-byte malformed varint.
	if _, _, err := DecodeVarint([]byte{0x80, 0x80, 0x80, 0x80, 0x01}); !errors.Is(err, ErrMalformedRemainingLength) {
		t.Fatalf("DecodeVarint(5-byte) err = %v, want ErrMalformedRemainingLength", err)
	}

	// Non-canonical (overlong) varint.
	if _, _, err := DecodeVarint([]byte{0x80, 0x00}); !errors.Is(err, ErrMalformedRemainingLength) {
		t.Fatalf("DecodeVarint(overlong) err = %v, want ErrMalformedRemainingLength", err)
	}

	// Truncated varint.
	if _, _, err := DecodeVarint([]byte{0x80, 0x80}); !errors.Is(err, io.ErrUnexpectedEOF) {
		t.Fatalf("DecodeVarint(truncated) err = %v, want ErrUnexpectedEOF", err)
	}
}

func TestCodecRoundTrip_MQTT311(t *testing.T) {
	packets := []Packet{
		&ConnectPacket{
			ProtocolName:  "MQTT",
			ProtocolLevel: ProtocolMQTT311,
			CleanStart:    true,
			WillFlag:      true,
			WillQoS:       1,
			WillRetain:    true,
			UsernameFlag:  true,
			PasswordFlag:  true,
			KeepAlive:     60,
			ClientID:      "client-311",
			WillTopic:     "devices/client-311/status",
			WillPayload:   []byte("offline"),
			Username:      "alice",
			Password:      []byte("secret"),
		},
		&ConnAckPacket{SessionPresent: true, ReasonCode: ConnAckAccepted},
		&PublishPacket{QoS: 0, Retain: false, Topic: "sensors/temp", Payload: []byte("21.5")},
		&PublishPacket{Dup: true, QoS: 1, Retain: true, Topic: "sensors/temp", PacketID: 42, Payload: []byte("22.0")},
		&PublishPacket{QoS: 2, Topic: "orders/new", PacketID: 99, Payload: []byte{0x00, 0x01, 0xFF}},
		&PubAckPacket{PacketID: 42},
		&PubRecPacket{PacketID: 99},
		&PubRelPacket{PacketID: 99},
		&PubCompPacket{PacketID: 99},
		&SubscribePacket{
			PacketID: 7,
			Subscriptions: []Subscription{
				{TopicFilter: "sensors/+", QoS: 1},
				{TopicFilter: "alerts/#", QoS: 2},
			},
		},
		&SubAckPacket{PacketID: 7, ReasonCodes: []byte{1, SubAckFailure}},
		&UnsubscribePacket{PacketID: 8, TopicFilters: []string{"sensors/+", "alerts/#"}},
		&UnsubAckPacket{PacketID: 8},
		&PingReqPacket{},
		&PingRespPacket{},
		&DisconnectPacket{},
	}

	for _, want := range packets {
		raw, err := EncodePacket(want, ProtocolMQTT311)
		if err != nil {
			t.Fatalf("EncodePacket(%T): %v", want, err)
		}
		got, n, err := DecodePacket(raw, ProtocolMQTT311, DefaultMaxPacketSize)
		if err != nil {
			t.Fatalf("DecodePacket(%T): %v", want, err)
		}
		if n != len(raw) {
			t.Fatalf("DecodePacket(%T) consumed %d, want %d", want, n, len(raw))
		}
		if !reflect.DeepEqual(got, want) {
			t.Fatalf("DecodePacket(%T) mismatch:\ngot:  %#v\nwant: %#v", want, got, want)
		}

		// Also verify streaming ReadPacket / WritePacket.
		var buf bytes.Buffer
		if err := WritePacket(&buf, want, ProtocolMQTT311); err != nil {
			t.Fatalf("WritePacket(%T): %v", want, err)
		}
		gotStream, err := ReadPacket(&buf, ProtocolMQTT311, DefaultMaxPacketSize)
		if err != nil {
			t.Fatalf("ReadPacket(%T): %v", want, err)
		}
		if !reflect.DeepEqual(gotStream, want) {
			t.Fatalf("ReadPacket(%T) mismatch:\ngot:  %#v\nwant: %#v", want, gotStream, want)
		}
	}
}

func TestCodecRoundTrip_MQTT50(t *testing.T) {
	packets := []Packet{
		&ConnectPacket{
			ProtocolName:  "MQTT",
			ProtocolLevel: ProtocolMQTT50,
			CleanStart:    true,
			WillFlag:      true,
			WillQoS:       2,
			WillRetain:    true,
			UsernameFlag:  true,
			PasswordFlag:  true,
			KeepAlive:     30,
			Properties: Properties{
				SessionExpiryInterval: u32Ptr(3600),
				ReceiveMaximum:        u16Ptr(64),
				MaximumPacketSize:     u32Ptr(1024 * 1024),
				UserProperties: []UserProperty{
					{Key: "env", Value: "prod"},
					{Key: "region", Value: "us-east-1"},
				},
			},
			ClientID: "client-50",
			WillProperties: Properties{
				WillDelayInterval:     u32Ptr(10),
				MessageExpiryInterval: u32Ptr(120),
				UserProperties:        []UserProperty{{Key: "will", Value: "true"}},
			},
			WillTopic:   "status/client-50",
			WillPayload: []byte("gone"),
			Username:    "bob",
			Password:    []byte("hunter2"),
		},
		&ConnAckPacket{
			SessionPresent: false,
			ReasonCode:     ReasonSuccess,
			Properties: Properties{
				SessionExpiryInterval: u32Ptr(3600),
				ReceiveMaximum:        u16Ptr(128),
				SharedSubAvailable:    bPtr(1),
				AssignedClientID:      "sq-1",
			},
		},
		&PublishPacket{
			QoS:      1,
			Retain:   true,
			Topic:    "telemetry/gpu",
			PacketID: 101,
			Properties: Properties{
				PayloadFormatIndicator: bPtr(1),
				MessageExpiryInterval:  u32Ptr(60),
				ContentType:            "application/json",
				ResponseTopic:          "reply/gpu",
				CorrelationData:        []byte("req-77"),
				// One per matching subscription that has an identifier (§3.3.2.3.8).
				SubscriptionIdentifiers: []uint32{3, 268435455},
				UserProperties:          []UserProperty{{Key: "trace", Value: "abc"}},
			},
			Payload: []byte(`{"temp":65}`),
		},
		&PubAckPacket{
			PacketID:   101,
			ReasonCode: ReasonNotAuthorized,
			Properties: Properties{ReasonString: "acl denied"},
		},
		&PubRecPacket{PacketID: 102, ReasonCode: ReasonSuccess},
		&PubRelPacket{PacketID: 102, ReasonCode: ReasonPacketIDNotFound},
		&PubCompPacket{PacketID: 102, ReasonCode: ReasonSuccess},
		&SubscribePacket{
			PacketID: 201,
			Properties: Properties{
				SubscriptionIdentifiers: []uint32{17},
				UserProperties:          []UserProperty{{Key: "sub", Value: "v5"}},
			},
			Subscriptions: []Subscription{
				{TopicFilter: "$share/workers/jobs/+", QoS: 1, NoLocal: false, RetainAsPublished: true, RetainHandling: 2},
			},
		},
		&SubAckPacket{
			PacketID:    201,
			Properties:  Properties{ReasonString: "partial"},
			ReasonCodes: []byte{ReasonGrantedQoS1, ReasonNotAuthorized},
		},
		&UnsubscribePacket{
			PacketID:     202,
			Properties:   Properties{UserProperties: []UserProperty{{Key: "k", Value: "v"}}},
			TopicFilters: []string{"$share/workers/jobs/+"},
		},
		&UnsubAckPacket{
			PacketID:    202,
			Properties:  Properties{ReasonString: "ok"},
			ReasonCodes: []byte{ReasonSuccess, ReasonNoSubscriptionExisted},
		},
		&PingReqPacket{},
		&PingRespPacket{},
		&DisconnectPacket{
			ReasonCode: ReasonSessionTakenOver,
			Properties: Properties{
				SessionExpiryInterval: u32Ptr(0),
				ReasonString:          "taken over",
			},
		},
	}

	for _, want := range packets {
		raw, err := EncodePacket(want, ProtocolMQTT50)
		if err != nil {
			t.Fatalf("EncodePacket(%T): %v", want, err)
		}
		got, n, err := DecodePacket(raw, ProtocolMQTT50, DefaultMaxPacketSize)
		if err != nil {
			t.Fatalf("DecodePacket(%T): %v", want, err)
		}
		if n != len(raw) {
			t.Fatalf("DecodePacket(%T) consumed %d, want %d", want, n, len(raw))
		}
		if !reflect.DeepEqual(got, want) {
			t.Fatalf("DecodePacket(%T) mismatch:\ngot:  %#v\nwant: %#v", want, got, want)
		}
	}
}

func TestCodecMalformedAndOversizedFrames(t *testing.T) {
	// Oversized packet rejected BEFORE allocating body.
	bigHeader := []byte{PacketPUBLISH << 4, 0xFF, 0xFF, 0xFF, 0x7F}
	if _, err := ReadPacket(bytes.NewReader(bigHeader), ProtocolMQTT311, 1024); !errors.Is(err, ErrPacketTooLarge) {
		t.Fatalf("ReadPacket(oversized) err = %v, want ErrPacketTooLarge", err)
	}
	if _, _, err := DecodePacket(bigHeader, ProtocolMQTT311, 1024); !errors.Is(err, ErrPacketTooLarge) {
		t.Fatalf("DecodePacket(oversized) err = %v, want ErrPacketTooLarge", err)
	}

	badFrames := []struct {
		name  string
		level byte
		raw   []byte
	}{
		{"invalid packet type 0", ProtocolMQTT311, []byte{0x00, 0x00}},
		{"invalid packet type 15", ProtocolMQTT311, []byte{0xF0, 0x00}},
		{"CONNECT bad flags", ProtocolMQTT311, []byte{0x11, 0x00}},
		{"PUBREL bad flags", ProtocolMQTT311, []byte{0x60, 0x02, 0x00, 0x01}},
		{"SUBSCRIBE bad flags", ProtocolMQTT311, []byte{0x80, 0x05, 0x00, 0x01, 0x00, 0x01, 'a'}},
		{"UNSUBSCRIBE bad flags", ProtocolMQTT311, []byte{0xA0, 0x05, 0x00, 0x01, 0x00, 0x01, 'a'}},
		{"PUBLISH QoS 3", ProtocolMQTT311, []byte{0x36, 0x04, 0x00, 0x01, 'a', 0x00}},
		{"PUBLISH QoS 0 with DUP", ProtocolMQTT311, []byte{0x38, 0x03, 0x00, 0x01, 'a'}},
		{"PUBLISH QoS 1 zero packet ID", ProtocolMQTT311, []byte{0x32, 0x05, 0x00, 0x01, 'a', 0x00, 0x00}},
		{"PINGREQ non-zero length", ProtocolMQTT311, []byte{0xC0, 0x01, 0x00}},
		{"DISCONNECT 3.1.1 non-zero length", ProtocolMQTT311, []byte{0xE0, 0x01, 0x00}},
		{"PUBLISH invalid UTF-8 topic", ProtocolMQTT311, []byte{0x30, 0x04, 0x00, 0x02, 0xFF, 0xFE}},
		{"PUBLISH NUL byte in topic", ProtocolMQTT311, []byte{0x30, 0x04, 0x00, 0x02, 'a', 0x00}},
		{"MQTT 5.0 unknown property ID", ProtocolMQTT50, []byte{0x20, 0x05, 0x00, 0x00, 0x02, 0x7F, 0x01}},
		{"MQTT 5.0 truncated property ID > 0xFF", ProtocolMQTT50, []byte{0x20, 0x06, 0x00, 0x00, 0x03, 0x81, 0x02, 0x01}},
		{"MQTT 5.0 SubscriptionIdentifier=0", ProtocolMQTT50, []byte{0x82, 0x09, 0x00, 0x01, 0x02, PropSubscriptionIdentifier, 0x00, 0x00, 0x01, 'a', 0x00}},
		{"MQTT 5.0 ReceiveMaximum=0", ProtocolMQTT50, []byte{0x20, 0x06, 0x00, 0x00, 0x03, PropReceiveMaximum, 0x00, 0x00}},
		{"SUBSCRIBE empty filters", ProtocolMQTT311, []byte{0x82, 0x02, 0x00, 0x01}},
		{"MQTT 5.0 SUBSCRIBE two SubscriptionIdentifiers", ProtocolMQTT50, []byte{0x82, 0x0B, 0x00, 0x01, 0x04, PropSubscriptionIdentifier, 0x01, PropSubscriptionIdentifier, 0x02, 0x00, 0x01, 'a', 0x00}},
	}
	for _, tc := range badFrames {
		if _, _, err := DecodePacket(tc.raw, tc.level, DefaultMaxPacketSize); err == nil {
			t.Fatalf("case %q: expected error, got nil", tc.name)
		}
	}

	// Specific ErrMalformedPacket assertions for property ID > 0xFF and SubscriptionIdentifier == 0.
	if _, _, err := DecodePacket([]byte{0x20, 0x06, 0x00, 0x00, 0x03, 0x81, 0x02, 0x01}, ProtocolMQTT50, DefaultMaxPacketSize); !errors.Is(err, ErrMalformedPacket) {
		t.Fatalf("property ID > 0xFF err = %v, want ErrMalformedPacket", err)
	}
	if _, _, err := DecodePacket([]byte{0x82, 0x09, 0x00, 0x01, 0x02, PropSubscriptionIdentifier, 0x00, 0x00, 0x01, 'a', 0x00}, ProtocolMQTT50, DefaultMaxPacketSize); !errors.Is(err, ErrMalformedPacket) {
		t.Fatalf("SubscriptionIdentifier=0 err = %v, want ErrMalformedPacket", err)
	}

	// Truncated header claiming 8 MiB remaining length must fail with ErrUnexpectedEOF
	// via incremental read (no upfront 8 MiB allocation).
	truncatedHuge := []byte{PacketPUBLISH << 4, 0x80, 0x80, 0x80, 0x04}
	if _, err := ReadPacket(bytes.NewReader(truncatedHuge), ProtocolMQTT311, DefaultMaxPacketSize); !errors.Is(err, io.ErrUnexpectedEOF) {
		t.Fatalf("ReadPacket(truncated huge) err = %v, want io.ErrUnexpectedEOF", err)
	}
}

func FuzzDecodePacket(f *testing.F) {
	// Seed with valid MQTT 3.1.1 and 5.0 packets.
	seeds := []struct {
		level byte
		pkt   Packet
	}{
		{ProtocolMQTT311, &ConnectPacket{ProtocolName: "MQTT", ProtocolLevel: 4, CleanStart: true, ClientID: "c1"}},
		{ProtocolMQTT50, &ConnectPacket{ProtocolName: "MQTT", ProtocolLevel: 5, CleanStart: true, ClientID: "c2", Properties: Properties{SessionExpiryInterval: u32Ptr(10)}}},
		{ProtocolMQTT311, &PublishPacket{QoS: 1, Topic: "a/b", PacketID: 1, Payload: []byte("hi")}},
		{ProtocolMQTT50, &PublishPacket{QoS: 2, Topic: "a/b", PacketID: 2, Properties: Properties{MessageExpiryInterval: u32Ptr(5)}, Payload: []byte("hi")}},
		{ProtocolMQTT311, &SubscribePacket{PacketID: 3, Subscriptions: []Subscription{{TopicFilter: "a/+", QoS: 1}}}},
		{ProtocolMQTT50, &DisconnectPacket{ReasonCode: ReasonSuccess}},
	}
	for _, s := range seeds {
		if raw, err := EncodePacket(s.pkt, s.level); err == nil {
			f.Add(s.level, raw)
		}
	}

	f.Fuzz(func(t *testing.T, level byte, data []byte) {
		if level != ProtocolMQTT311 && level != ProtocolMQTT50 {
			level = ProtocolMQTT50
		}
		pkt, n, err := DecodePacket(data, level, 64*1024)
		if err != nil {
			return
		}
		if n <= 0 || n > len(data) {
			t.Fatalf("invalid consumed length %d for len %d", n, len(data))
		}
		// Re-encoding a successfully decoded packet must not panic.
		if _, err := EncodePacket(pkt, level); err != nil {
			// CONNECT may carry an arbitrary protocol level that DecodePacket parsed; only assert for 4/5.
			if cp, ok := pkt.(*ConnectPacket); !ok || cp.ProtocolLevel == 4 || cp.ProtocolLevel == 5 {
				t.Fatalf("re-encode failed for %T: %v", pkt, err)
			}
		}
	})
}

// A 64 KiB PUBLISH body is allocated once at its advertised size and read in
// place. The growing read it replaced allocated about twice the body and
// copied it once more.
func TestReadPacketAllocatesLargePublishBodyOnce(t *testing.T) {
	const payload = 64 << 10
	wire, err := EncodePacket(&PublishPacket{Topic: "t/large", QoS: 1, PacketID: 1, Payload: make([]byte, payload)}, ProtocolMQTT50)
	if err != nil {
		t.Fatal(err)
	}
	src := bytes.NewReader(nil)
	reader := bufio.NewReaderSize(src, 8<<10)
	read := func() {
		src.Reset(wire)
		reader.Reset(src)
		if _, err := ReadPacket(reader, ProtocolMQTT50, DefaultMaxPacketSize); err != nil {
			t.Fatal(err)
		}
	}
	read()
	const reads = 64
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	for i := 0; i < reads; i++ {
		read()
	}
	runtime.ReadMemStats(&after)
	perRead := (after.TotalAlloc - before.TotalAlloc) / reads
	if perRead > payload+payload/2 {
		t.Fatalf("one 64 KiB PUBLISH read allocated %d bytes; want the body once (at most %d)", perRead, payload+payload/2)
	}
}

// connect50WithProps returns an MQTT 5.0 CONNECT for client "c" whose
// property list is props.
func connect50WithProps(t *testing.T, props []byte) []byte {
	t.Helper()
	body := []byte{0x00, 0x04, 'M', 'Q', 'T', 'T', ProtocolMQTT50, 0x02, 0x00, 0x3C}
	body, err := EncodeVarint(body, uint32(len(props)))
	if err != nil {
		t.Fatal(err)
	}
	body = append(body, props...)
	body = append(body, 0x00, 0x01, 'c')
	frame, err := EncodeVarint([]byte{PacketCONNECT << 4}, uint32(len(body)))
	if err != nil {
		t.Fatal(err)
	}
	return append(frame, body...)
}

// TestDecodeConnectOnlyProperties covers the MQTT 5.0 §3.1.2.11 properties
// that only a CONNECT carries, decoded as RabbitMQ 4.4's
// rabbit_mqtt_packet:parse_prop/3 does: Request Problem Information (0x17)
// and Request Response Information (0x19) are accepted with any value,
// Authentication Data (0x16) is accepted with or without a method, a repeated
// property keeps its last value, Authentication Method (0x15) is surfaced so
// the broker can refuse it, and none is valid outside CONNECT.
func TestDecodeConnectOnlyProperties(t *testing.T) {
	krb, gss, raw := "KRB", "GSS", "\xff\x00"
	accepted := []struct {
		name       string
		props      []byte
		authMethod *string
	}{
		{"request problem information 0", []byte{propRequestProblemInformation, 0}, nil},
		{"request problem information 1", []byte{propRequestProblemInformation, 1}, nil},
		{"request problem information 2", []byte{propRequestProblemInformation, 2}, nil},
		{"request response information 0", []byte{propRequestResponseInformation, 0}, nil},
		{"request response information 1", []byte{propRequestResponseInformation, 1}, nil},
		{"request response information 0xFF", []byte{propRequestResponseInformation, 0xFF}, nil},
		{"both beside receive maximum", []byte{PropReceiveMaximum, 0x00, 0x0A, propRequestProblemInformation, 1, propRequestResponseInformation, 0}, nil},
		{"request problem information twice", []byte{propRequestProblemInformation, 1, propRequestProblemInformation, 0}, nil},
		{"request response information twice", []byte{propRequestResponseInformation, 0, propRequestResponseInformation, 1}, nil},
		{"authentication data without method", []byte{propAuthenticationData, 0x00, 0x01, 0xAB}, nil},
		{"authentication data twice without method", []byte{propAuthenticationData, 0x00, 0x01, 0xAB, propAuthenticationData, 0x00, 0x00}, nil},
		{"authentication method", []byte{propAuthenticationMethod, 0x00, 0x03, 'K', 'R', 'B'}, &krb},
		{"authentication method and data", []byte{propAuthenticationMethod, 0x00, 0x03, 'K', 'R', 'B', propAuthenticationData, 0x00, 0x02, 0xAB, 0xCD}, &krb},
		{"authentication method with invalid UTF-8 and a NUL", []byte{propAuthenticationMethod, 0x00, 0x02, 0xFF, 0x00}, &raw},
		{"authentication method twice keeps the last", []byte{propAuthenticationMethod, 0x00, 0x03, 'K', 'R', 'B', propAuthenticationMethod, 0x00, 0x03, 'G', 'S', 'S'}, &gss},
	}
	for _, tc := range accepted {
		t.Run(tc.name, func(t *testing.T) {
			pkt, _, err := DecodePacket(connect50WithProps(t, tc.props), ProtocolMQTT311, 0)
			if err != nil {
				t.Fatalf("DecodePacket: %v", err)
			}
			cp := pkt.(*ConnectPacket)
			if cp.ClientID != "c" {
				t.Fatalf("ClientID = %q, want c", cp.ClientID)
			}
			if !reflect.DeepEqual(cp.AuthenticationMethod, tc.authMethod) {
				t.Fatalf("AuthenticationMethod = %v, want %v", cp.AuthenticationMethod, tc.authMethod)
			}
		})
	}

	rejected := []struct {
		name  string
		props []byte
	}{
		{"response information (0x1A) is not a CONNECT property", []byte{0x1A, 0x00, 0x01, 'r'}},
		{"server reference (0x1C) is not a CONNECT property", []byte{0x1C, 0x00, 0x01, 'r'}},
		{"truncated request problem information", []byte{propRequestProblemInformation}},
		{"truncated authentication method", []byte{propAuthenticationMethod, 0x00, 0x03, 'K'}},
		{"truncated authentication data", []byte{propAuthenticationData, 0x00, 0x02, 0xAB}},
	}
	for _, tc := range rejected {
		t.Run(tc.name, func(t *testing.T) {
			if _, _, err := DecodePacket(connect50WithProps(t, tc.props), ProtocolMQTT311, 0); !errors.Is(err, ErrMalformedPacket) {
				t.Fatalf("DecodePacket err = %v, want ErrMalformedPacket", err)
			}
		})
	}

	// The CONNECT-only properties stay invalid in every other property block:
	// here a CONNACK and the Will properties of a CONNECT.
	connack := []byte{PacketCONNACK << 4, 0x05, 0x00, 0x00, 0x02, propRequestProblemInformation, 1}
	if _, _, err := DecodePacket(connack, ProtocolMQTT50, 0); !errors.Is(err, ErrMalformedPacket) {
		t.Fatalf("CONNACK with 0x17: err = %v, want ErrMalformedPacket", err)
	}
	will := []byte{0x00, 0x04, 'M', 'Q', 'T', 'T', ProtocolMQTT50, 0x06, 0x00, 0x3C, 0x00, 0x00, 0x01, 'c',
		0x02, propRequestProblemInformation, 1, 0x00, 0x01, 'w', 0x00, 0x00}
	frame := append([]byte{PacketCONNECT << 4, byte(len(will))}, will...)
	if _, _, err := DecodePacket(frame, ProtocolMQTT311, 0); !errors.Is(err, ErrMalformedPacket) {
		t.Fatalf("Will properties with 0x17: err = %v, want ErrMalformedPacket", err)
	}
}

func TestEncodeConnectAuthenticationMethodRoundTrip(t *testing.T) {
	method := "SCRAM-SHA-256"
	in := &ConnectPacket{ProtocolName: "MQTT", ProtocolLevel: ProtocolMQTT50, CleanStart: true, ClientID: "c",
		Properties: Properties{ReceiveMaximum: u16Ptr(10)}, AuthenticationMethod: &method}
	raw, err := EncodePacket(in, ProtocolMQTT50)
	if err != nil {
		t.Fatalf("EncodePacket: %v", err)
	}
	pkt, _, err := DecodePacket(raw, ProtocolMQTT311, 0)
	if err != nil {
		t.Fatalf("DecodePacket: %v", err)
	}
	if !reflect.DeepEqual(pkt, in) {
		t.Fatalf("round trip = %+v, want %+v", pkt, in)
	}
}
