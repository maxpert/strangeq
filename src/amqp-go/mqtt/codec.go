package mqtt

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"io"
	"math"
	"strings"
	"unicode/utf8"
)

// EncodeVarint encodes v (0..MaxRemainingLength) into MQTT variable-byte integer format.
func EncodeVarint(dst []byte, v uint32) ([]byte, error) {
	if v > MaxRemainingLength {
		return nil, ErrMalformedRemainingLength
	}
	for {
		b := byte(v & 0x7F)
		v >>= 7
		if v > 0 {
			b |= 0x80
		}
		dst = append(dst, b)
		if v == 0 {
			return dst, nil
		}
	}
}

// DecodeVarint decodes an MQTT variable-byte integer from data, returning value and bytes consumed.
func DecodeVarint(data []byte) (uint32, int, error) {
	var val uint32
	var shift uint
	for i := 0; i < 4; i++ {
		if i >= len(data) {
			return 0, 0, io.ErrUnexpectedEOF
		}
		b := data[i]
		// Reject non-canonical (overlong) varint encodings like 0x80 0x00.
		if i > 0 && b == 0 {
			return 0, 0, ErrMalformedRemainingLength
		}
		val |= uint32(b&0x7F) << shift
		if (b & 0x80) == 0 {
			return val, i + 1, nil
		}
		shift += 7
	}
	return 0, 0, ErrMalformedRemainingLength
}

// ReadVarint reads an MQTT variable-byte integer from r, returning value and bytes read.
func ReadVarint(r io.Reader) (uint32, int, error) {
	var val uint32
	var shift uint
	var buf [1]byte
	for i := 0; i < 4; i++ {
		if _, err := io.ReadFull(r, buf[:]); err != nil {
			return 0, i, err
		}
		b := buf[0]
		if i > 0 && b == 0 {
			return 0, i + 1, ErrMalformedRemainingLength
		}
		val |= uint32(b&0x7F) << shift
		if (b & 0x80) == 0 {
			return val, i + 1, nil
		}
		shift += 7
	}
	return 0, 4, ErrMalformedRemainingLength
}

// exactReadBytes is the largest packet body allocated at its advertised
// size before the bytes arrive, as AMQP allocates a frame up to frame_max.
// A larger body grows with the received bytes, so a peer cannot make the
// broker commit memory it never sends.
const exactReadBytes = 128 << 10

// ReadPacket reads and decodes a single MQTT control packet from r.
// For CONNECT packets, protocolLevel is read from the packet itself.
// If maxPacketSize <= 0, DefaultMaxPacketSize (16 MiB) is used.
func ReadPacket(r io.Reader, protocolLevel byte, maxPacketSize int) (Packet, error) {
	if maxPacketSize <= 0 {
		maxPacketSize = DefaultMaxPacketSize
	}

	var hdr [1]byte
	if _, err := io.ReadFull(r, hdr[:]); err != nil {
		return nil, err
	}

	remLen, varintBytes, err := ReadVarint(r)
	if err != nil {
		if err == io.EOF {
			return nil, io.ErrUnexpectedEOF
		}
		return nil, err
	}

	totalSize := 1 + varintBytes + int(remLen)
	if totalSize > maxPacketSize {
		return nil, fmt.Errorf("%w: size %d exceeds limit %d", ErrPacketTooLarge, totalSize, maxPacketSize)
	}

	var body []byte
	if remLen > 0 && remLen <= exactReadBytes {
		body = make([]byte, remLen)
		if _, err := io.ReadFull(r, body); err != nil {
			if err == io.EOF {
				err = io.ErrUnexpectedEOF
			}
			return nil, err
		}
	} else if remLen > 0 {
		// For large frames grow with received bytes instead of allocating the
		// entire advertised body before the sender transmits any of it.
		body, err = io.ReadAll(io.LimitReader(r, int64(remLen)))
		if err != nil {
			return nil, err
		}
		if len(body) < int(remLen) {
			return nil, io.ErrUnexpectedEOF
		}
	}

	return decodeBody(hdr[0], body, protocolLevel, true)
}

// DecodePacket decodes a single MQTT control packet from data, returning the packet and total bytes consumed.
// If maxPacketSize <= 0, DefaultMaxPacketSize (16 MiB) is used.
func DecodePacket(data []byte, protocolLevel byte, maxPacketSize int) (Packet, int, error) {
	if maxPacketSize <= 0 {
		maxPacketSize = DefaultMaxPacketSize
	}
	if len(data) < 2 {
		return nil, 0, io.ErrUnexpectedEOF
	}
	header := data[0]
	remLen, n, err := DecodeVarint(data[1:])
	if err != nil {
		return nil, 0, err
	}
	totalSize := 1 + n + int(remLen)
	if totalSize > maxPacketSize {
		return nil, 0, fmt.Errorf("%w: size %d exceeds limit %d", ErrPacketTooLarge, totalSize, maxPacketSize)
	}
	if len(data) < totalSize {
		return nil, 0, io.ErrUnexpectedEOF
	}
	pkt, err := decodeBody(header, data[1+n:totalSize], protocolLevel, false)
	if err != nil {
		return nil, 0, err
	}
	return pkt, totalSize, nil
}

// WritePacket encodes pkt and writes it to w.
func WritePacket(w io.Writer, pkt Packet, protocolLevel byte) error {
	raw, err := EncodePacket(pkt, protocolLevel)
	if err != nil {
		return err
	}
	_, err = w.Write(raw)
	return err
}

// EncodePacket encodes pkt to its MQTT wire representation for the given protocolLevel.
func EncodePacket(pkt Packet, protocolLevel byte) ([]byte, error) {
	if pkt == nil {
		return nil, ErrMalformedPacket
	}

	var flags byte
	var body []byte
	var err error

	switch p := pkt.(type) {
	case *ConnectPacket:
		body, err = encodeConnect(p)
	case *ConnAckPacket:
		body, err = encodeConnAck(p, protocolLevel)
	case *PublishPacket:
		return encodePublishPacket(p, protocolLevel, true)
	case *PubAckPacket:
		body, err = encodePubAckLike(p.PacketID, p.ReasonCode, p.Properties, protocolLevel)
	case *PubRecPacket:
		body, err = encodePubAckLike(p.PacketID, p.ReasonCode, p.Properties, protocolLevel)
	case *PubRelPacket:
		flags = 0x02
		body, err = encodePubAckLike(p.PacketID, p.ReasonCode, p.Properties, protocolLevel)
	case *PubCompPacket:
		body, err = encodePubAckLike(p.PacketID, p.ReasonCode, p.Properties, protocolLevel)
	case *SubscribePacket:
		flags = 0x02
		body, err = encodeSubscribe(p, protocolLevel)
	case *SubAckPacket:
		body, err = encodeSubAck(p, protocolLevel)
	case *UnsubscribePacket:
		flags = 0x02
		body, err = encodeUnsubscribe(p, protocolLevel)
	case *UnsubAckPacket:
		body, err = encodeUnsubAck(p, protocolLevel)
	case *PingReqPacket:
		// empty body
	case *PingRespPacket:
		// empty body
	case *DisconnectPacket:
		body, err = encodeDisconnect(p, protocolLevel)
	default:
		return nil, ErrUnsupportedPacketType
	}
	if err != nil {
		return nil, err
	}
	if len(body) > MaxRemainingLength {
		return nil, ErrPacketTooLarge
	}

	out := make([]byte, 0, 5+len(body))
	out = append(out, (pkt.Type()<<4)|(flags&0x0F))
	out, err = EncodeVarint(out, uint32(len(body)))
	if err != nil {
		return nil, err
	}
	out = append(out, body...)
	return out, nil
}

//nolint:gocyclo // Packet-type dispatch mirrors the MQTT wire grammar and keeps flag validation local.
func decodeBody(header byte, body []byte, protocolLevel byte, ownsBody bool) (Packet, error) {
	pktType := header >> 4
	flags := header & 0x0F

	switch pktType {
	case PacketCONNECT:
		if flags != 0 {
			return nil, fmt.Errorf("%w: invalid CONNECT flags 0x%02x", ErrMalformedPacket, flags)
		}
		return decodeConnect(body)
	case PacketCONNACK:
		if flags != 0 {
			return nil, fmt.Errorf("%w: invalid CONNACK flags 0x%02x", ErrMalformedPacket, flags)
		}
		return decodeConnAck(body, protocolLevel)
	case PacketPUBLISH:
		return decodePublish(flags, body, protocolLevel, ownsBody)
	case PacketPUBACK:
		if flags != 0 {
			return nil, fmt.Errorf("%w: invalid PUBACK flags 0x%02x", ErrMalformedPacket, flags)
		}
		id, rc, props, err := decodePubAckLike(body, protocolLevel)
		if err != nil {
			return nil, err
		}
		return &PubAckPacket{PacketID: id, ReasonCode: rc, Properties: props}, nil
	case PacketPUBREC:
		if flags != 0 {
			return nil, fmt.Errorf("%w: invalid PUBREC flags 0x%02x", ErrMalformedPacket, flags)
		}
		id, rc, props, err := decodePubAckLike(body, protocolLevel)
		if err != nil {
			return nil, err
		}
		return &PubRecPacket{PacketID: id, ReasonCode: rc, Properties: props}, nil
	case PacketPUBREL:
		if flags != 0x02 {
			return nil, fmt.Errorf("%w: invalid PUBREL flags 0x%02x", ErrMalformedPacket, flags)
		}
		id, rc, props, err := decodePubAckLike(body, protocolLevel)
		if err != nil {
			return nil, err
		}
		return &PubRelPacket{PacketID: id, ReasonCode: rc, Properties: props}, nil
	case PacketPUBCOMP:
		if flags != 0 {
			return nil, fmt.Errorf("%w: invalid PUBCOMP flags 0x%02x", ErrMalformedPacket, flags)
		}
		id, rc, props, err := decodePubAckLike(body, protocolLevel)
		if err != nil {
			return nil, err
		}
		return &PubCompPacket{PacketID: id, ReasonCode: rc, Properties: props}, nil
	case PacketSUBSCRIBE:
		if flags != 0x02 {
			return nil, fmt.Errorf("%w: invalid SUBSCRIBE flags 0x%02x", ErrMalformedPacket, flags)
		}
		return decodeSubscribe(body, protocolLevel)
	case PacketSUBACK:
		if flags != 0 {
			return nil, fmt.Errorf("%w: invalid SUBACK flags 0x%02x", ErrMalformedPacket, flags)
		}
		return decodeSubAck(body, protocolLevel)
	case PacketUNSUBSCRIBE:
		if flags != 0x02 {
			return nil, fmt.Errorf("%w: invalid UNSUBSCRIBE flags 0x%02x", ErrMalformedPacket, flags)
		}
		return decodeUnsubscribe(body, protocolLevel)
	case PacketUNSUBACK:
		if flags != 0 {
			return nil, fmt.Errorf("%w: invalid UNSUBACK flags 0x%02x", ErrMalformedPacket, flags)
		}
		return decodeUnsubAck(body, protocolLevel)
	case PacketPINGREQ:
		if flags != 0 || len(body) != 0 {
			return nil, fmt.Errorf("%w: invalid PINGREQ", ErrMalformedPacket)
		}
		return &PingReqPacket{}, nil
	case PacketPINGRESP:
		if flags != 0 || len(body) != 0 {
			return nil, fmt.Errorf("%w: invalid PINGRESP", ErrMalformedPacket)
		}
		return &PingRespPacket{}, nil
	case PacketDISCONNECT:
		if flags != 0 {
			return nil, fmt.Errorf("%w: invalid DISCONNECT flags 0x%02x", ErrMalformedPacket, flags)
		}
		return decodeDisconnect(body, protocolLevel)
	default:
		return nil, fmt.Errorf("%w: %d", ErrUnsupportedPacketType, pktType)
	}
}

// --- Primitive readers/writers ---

type reader struct {
	b   []byte
	pos int
}

func (r *reader) remaining() int { return len(r.b) - r.pos }

func (r *reader) readByte() (byte, error) {
	if r.remaining() < 1 {
		return 0, fmt.Errorf("%w: unexpected end of packet", ErrMalformedPacket)
	}
	v := r.b[r.pos]
	r.pos++
	return v, nil
}

func (r *reader) readUint16() (uint16, error) {
	if r.remaining() < 2 {
		return 0, fmt.Errorf("%w: unexpected end of packet", ErrMalformedPacket)
	}
	v := binary.BigEndian.Uint16(r.b[r.pos:])
	r.pos += 2
	return v, nil
}

func (r *reader) readUint32() (uint32, error) {
	if r.remaining() < 4 {
		return 0, fmt.Errorf("%w: unexpected end of packet", ErrMalformedPacket)
	}
	v := binary.BigEndian.Uint32(r.b[r.pos:])
	r.pos += 4
	return v, nil
}

func (r *reader) readVarint() (uint32, error) {
	v, n, err := DecodeVarint(r.b[r.pos:])
	if err != nil {
		return 0, fmt.Errorf("%w: %v", ErrMalformedPacket, err)
	}
	r.pos += n
	return v, nil
}

func (r *reader) readBytes() ([]byte, error) {
	n, err := r.readUint16()
	if err != nil {
		return nil, err
	}
	if r.remaining() < int(n) {
		return nil, fmt.Errorf("%w: truncated binary field", ErrMalformedPacket)
	}
	out := append([]byte(nil), r.b[r.pos:r.pos+int(n)]...)
	r.pos += int(n)
	return out, nil
}

func (r *reader) readString() (string, error) {
	n, err := r.readUint16()
	if err != nil {
		return "", err
	}
	if r.remaining() < int(n) {
		return "", fmt.Errorf("%w: truncated string field", ErrMalformedPacket)
	}
	raw := r.b[r.pos : r.pos+int(n)]
	r.pos += int(n)
	if !utf8.Valid(raw) || bytes.IndexByte(raw, 0) >= 0 {
		return "", ErrInvalidUTF8
	}
	return string(raw), nil
}

func appendUint16(dst []byte, v uint16) []byte {
	return binary.BigEndian.AppendUint16(dst, v)
}

func appendUint32(dst []byte, v uint32) []byte {
	return binary.BigEndian.AppendUint32(dst, v)
}

func appendBytes(dst []byte, b []byte) ([]byte, error) {
	if len(b) > math.MaxUint16 {
		return nil, fmt.Errorf("%w: binary field length %d exceeds 65535", ErrMalformedPacket, len(b))
	}
	dst = appendUint16(dst, uint16(len(b)))
	return append(dst, b...), nil
}

func appendString(dst []byte, s string) ([]byte, error) {
	if len(s) > math.MaxUint16 {
		return nil, fmt.Errorf("%w: string length %d exceeds 65535", ErrMalformedPacket, len(s))
	}
	if !utf8.ValidString(s) || strings.IndexByte(s, 0) >= 0 {
		return nil, ErrInvalidUTF8
	}
	dst = appendUint16(dst, uint16(len(s)))
	return append(dst, s...), nil
}

// --- MQTT 5.0 Properties ---

func encodeProperties(dst []byte, p Properties) ([]byte, error) {
	buf, err := encodePropertyList(&p)
	if err != nil {
		return nil, err
	}
	return appendPropertyBlock(dst, buf)
}

// appendPropertyBlock appends a property block: the length, then the
// already encoded property list.
func appendPropertyBlock(dst, list []byte) ([]byte, error) {
	n := len(list)
	if n > MaxRemainingLength {
		return nil, ErrPacketTooLarge
	}
	dst, err := EncodeVarint(dst, uint32(n))
	if err != nil {
		return nil, err
	}
	return append(dst, list...), nil
}

// encodePropertyList encodes p's properties without the block length,
// in property identifier order. Each property is written by the helper for
// its wire type (MQTT 5.0 §2.2.2.2); an unset property is omitted.
func encodePropertyList(p *Properties) ([]byte, error) {
	var buf []byte
	var err error
	buf = appendByteProperty(buf, PropPayloadFormatIndicator, p.PayloadFormatIndicator)
	buf = appendUint32Property(buf, PropMessageExpiryInterval, p.MessageExpiryInterval)
	if buf, err = appendStringProperty(buf, PropContentType, p.ContentType); err != nil {
		return nil, err
	}
	if buf, err = appendStringProperty(buf, PropResponseTopic, p.ResponseTopic); err != nil {
		return nil, err
	}
	if buf, err = appendBinaryProperty(buf, PropCorrelationData, p.CorrelationData); err != nil {
		return nil, err
	}
	if buf, err = appendSubscriptionIdentifiers(buf, p.SubscriptionIdentifiers); err != nil {
		return nil, err
	}
	buf = appendUint32Property(buf, PropSessionExpiryInterval, p.SessionExpiryInterval)
	if buf, err = appendStringProperty(buf, PropAssignedClientID, p.AssignedClientID); err != nil {
		return nil, err
	}
	buf = appendUint16Property(buf, PropServerKeepAlive, p.ServerKeepAlive)
	buf = appendUint32Property(buf, PropWillDelayInterval, p.WillDelayInterval)
	if buf, err = appendStringProperty(buf, PropReasonString, p.ReasonString); err != nil {
		return nil, err
	}
	buf = appendUint16Property(buf, PropReceiveMaximum, p.ReceiveMaximum)
	buf = appendUint16Property(buf, PropTopicAliasMaximum, p.TopicAliasMaximum)
	buf = appendUint16Property(buf, PropTopicAlias, p.TopicAlias)
	buf = appendByteProperty(buf, PropMaximumQoS, p.MaximumQoS)
	buf = appendByteProperty(buf, PropRetainAvailable, p.RetainAvailable)
	if buf, err = appendUserProperties(buf, p.UserProperties); err != nil {
		return nil, err
	}
	buf = appendUint32Property(buf, PropMaximumPacketSize, p.MaximumPacketSize)
	buf = appendByteProperty(buf, PropWildcardSubAvailable, p.WildcardSubAvailable)
	buf = appendByteProperty(buf, PropSubIDAvailable, p.SubIDAvailable)
	buf = appendByteProperty(buf, PropSharedSubAvailable, p.SharedSubAvailable)
	return buf, nil
}

func appendByteProperty(buf []byte, id byte, v *byte) []byte {
	if v == nil {
		return buf
	}
	return append(buf, id, *v)
}

func appendUint16Property(buf []byte, id byte, v *uint16) []byte {
	if v == nil {
		return buf
	}
	return appendUint16(append(buf, id), *v)
}

func appendUint32Property(buf []byte, id byte, v *uint32) []byte {
	if v == nil {
		return buf
	}
	return appendUint32(append(buf, id), *v)
}

func appendStringProperty(buf []byte, id byte, s string) ([]byte, error) {
	if s == "" {
		return buf, nil
	}
	return appendString(append(buf, id), s)
}

func appendBinaryProperty(buf []byte, id byte, b []byte) ([]byte, error) {
	if len(b) == 0 {
		return buf, nil
	}
	return appendBytes(append(buf, id), b)
}

// appendSubscriptionIdentifiers writes one Subscription Identifier property
// per value; the property may repeat on an outbound PUBLISH (§3.3.2.3.8).
func appendSubscriptionIdentifiers(buf []byte, ids []uint32) ([]byte, error) {
	var err error
	for _, id := range ids {
		if buf, err = EncodeVarint(append(buf, PropSubscriptionIdentifier), id); err != nil {
			return nil, err
		}
	}
	return buf, nil
}

// appendUserProperties writes one User Property (a UTF-8 string pair) per
// entry, in order.
func appendUserProperties(buf []byte, ups []UserProperty) ([]byte, error) {
	var err error
	for _, up := range ups {
		if buf, err = appendString(append(buf, PropUserProperty), up.Key); err != nil {
			return nil, err
		}
		if buf, err = appendString(buf, up.Value); err != nil {
			return nil, err
		}
	}
	return buf, nil
}

func (r *reader) readProperties() (Properties, error) {
	return r.readPropertiesOf(nil)
}

// connectOnlyProperties collects the properties MQTT 5.0 allows only in a
// CONNECT property block (§3.1.2.11): Authentication Method (0x15),
// Authentication Data (0x16), Request Problem Information (0x17) and Request
// Response Information (0x19). It follows RabbitMQ 4.4's
// rabbit_mqtt_packet:parse_prop/3, which parses the four for CONNECT only,
// checks no value, keeps the last of a repeated property, and acts on the
// Authentication Method alone.
type connectOnlyProperties struct {
	authMethod *string
}

// read decodes one CONNECT-only property. It reports false for an id that
// is not one of them.
func (c *connectOnlyProperties) read(r *reader, id byte) (bool, error) {
	switch id {
	case propAuthenticationMethod:
		// Raw bytes, not a checked UTF-8 string: RabbitMQ takes the value
		// as a binary, so a method with invalid UTF-8 or a NUL still gets
		// Bad authentication method rather than a malformed close.
		v, err := r.readBytes()
		if err != nil {
			return true, err
		}
		method := string(v)
		c.authMethod = &method
	case propAuthenticationData:
		if _, err := r.readBytes(); err != nil {
			return true, err
		}
	case propRequestProblemInformation, propRequestResponseInformation:
		if _, err := r.readByte(); err != nil {
			return true, err
		}
	default:
		return false, nil
	}
	return true, nil
}

// readPropertiesOf reads a property block. connect is non-nil only for the
// CONNECT property block, which may also carry the CONNECT-only properties.
//
// Properties are read in runs: readMessageProperties,
// readSessionProperties and readServerCapabilities each read properties of
// their group until the next one belongs to another, so a block is decoded
// in a few calls rather than one per property. A property no group holds
// goes to readOtherProperty. A repeated property keeps its last value,
// except Subscription Identifier and User Property, which accumulate.
func (r *reader) readPropertiesOf(connect *connectOnlyProperties) (Properties, error) {
	var props Properties
	propLen, err := r.readVarint()
	if err != nil {
		return props, err
	}
	if int(propLen) > r.remaining() {
		return props, fmt.Errorf("%w: property length %d exceeds remaining %d", ErrMalformedPacket, propLen, r.remaining())
	}
	end := r.pos + int(propLen)
	sub := reader{b: r.b[:end], pos: r.pos}
	for sub.pos < end {
		start := sub.pos
		if err := props.readMessageProperties(&sub); err != nil {
			return props, err
		}
		if err := props.readSessionProperties(&sub); err != nil {
			return props, err
		}
		if err := props.readServerCapabilities(&sub); err != nil {
			return props, err
		}
		if sub.pos == start {
			if err := sub.readOtherProperty(connect); err != nil {
				return props, err
			}
		}
	}
	r.pos = end
	return props, nil
}

// readOtherProperty reads a property that Properties does not hold: a
// CONNECT-only one when connect is non-nil, else an error.
func (r *reader) readOtherProperty(connect *connectOnlyProperties) error {
	id, err := r.readVarint()
	if err != nil {
		return err
	}
	if id > 0xFF {
		return fmt.Errorf("%w: unknown property id 0x%x", ErrMalformedPacket, id)
	}
	if connect != nil {
		if handled, err := connect.read(r, byte(id)); handled {
			return err
		}
	}
	return fmt.Errorf("%w: unknown property id 0x%02x", ErrMalformedPacket, id)
}

// The group readers below match the next property's identifier on its
// first byte. An identifier is a variable byte integer, and one of a
// property Properties holds (all below 0x80) is a single byte: a longer
// encoding either has a value of at least 0x80 or is overlong, which
// DecodeVarint rejects. So any other first byte ends the run, and
// readOtherProperty reads or rejects it.

// readMessageProperties reads a run of properties that describe an
// application message, as a PUBLISH or a Will carries them (§3.3.2.3,
// §3.1.3.2), plus User Property, which any packet may carry.
func (p *Properties) readMessageProperties(r *reader) error {
	for r.remaining() > 0 {
		var err error
		switch id := r.b[r.pos]; id {
		case PropPayloadFormatIndicator:
			err = r.skipID().readByteInto(&p.PayloadFormatIndicator)
		case PropMessageExpiryInterval:
			err = r.skipID().readUint32Into(&p.MessageExpiryInterval)
		case PropContentType:
			err = r.skipID().readStringInto(&p.ContentType)
		case PropResponseTopic:
			err = r.skipID().readStringInto(&p.ResponseTopic)
		case PropCorrelationData:
			err = r.skipID().readBytesInto(&p.CorrelationData)
		case PropSubscriptionIdentifier:
			err = r.skipID().appendSubscriptionIdentifier(&p.SubscriptionIdentifiers)
		case PropTopicAlias:
			err = r.skipID().readUint16Into(&p.TopicAlias)
		case PropWillDelayInterval:
			err = r.skipID().readUint32Into(&p.WillDelayInterval)
		case PropUserProperty:
			err = r.skipID().appendUserProperty(&p.UserProperties)
		default:
			return nil
		}
		if err != nil {
			return err
		}
	}
	return nil
}

// readSessionProperties reads a run of properties that set up or report on
// the session and its limits, as CONNECT, CONNACK and DISCONNECT carry them,
// plus Reason String.
func (p *Properties) readSessionProperties(r *reader) error {
	for r.remaining() > 0 {
		var err error
		switch id := r.b[r.pos]; id {
		case PropSessionExpiryInterval:
			err = r.skipID().readUint32Into(&p.SessionExpiryInterval)
		case PropAssignedClientID:
			err = r.skipID().readStringInto(&p.AssignedClientID)
		case PropServerKeepAlive:
			err = r.skipID().readUint16Into(&p.ServerKeepAlive)
		case PropReasonString:
			err = r.skipID().readStringInto(&p.ReasonString)
		case PropReceiveMaximum:
			err = r.skipID().readNonZeroUint16Into(&p.ReceiveMaximum, "receive maximum")
		case PropTopicAliasMaximum:
			err = r.skipID().readUint16Into(&p.TopicAliasMaximum)
		case PropMaximumPacketSize:
			err = r.skipID().readNonZeroUint32Into(&p.MaximumPacketSize, "maximum packet size")
		default:
			return nil
		}
		if err != nil {
			return err
		}
	}
	return nil
}

// readServerCapabilities reads a run of the one-byte capability properties
// a CONNACK carries (§3.2.2.3).
func (p *Properties) readServerCapabilities(r *reader) error {
	for r.remaining() > 0 {
		var err error
		switch id := r.b[r.pos]; id {
		case PropMaximumQoS:
			err = r.skipID().readByteInto(&p.MaximumQoS)
		case PropRetainAvailable:
			err = r.skipID().readByteInto(&p.RetainAvailable)
		case PropWildcardSubAvailable:
			err = r.skipID().readByteInto(&p.WildcardSubAvailable)
		case PropSubIDAvailable:
			err = r.skipID().readByteInto(&p.SubIDAvailable)
		case PropSharedSubAvailable:
			err = r.skipID().readByteInto(&p.SharedSubAvailable)
		default:
			return nil
		}
		if err != nil {
			return err
		}
	}
	return nil
}

// skipID advances past the one-byte property identifier a group reader
// matched.
func (r *reader) skipID() *reader {
	r.pos++
	return r
}

// The read*Into helpers decode one property value and store it in dst only
// when it decodes.

func (r *reader) readByteInto(dst **byte) error {
	v, err := r.readByte()
	if err != nil {
		return err
	}
	*dst = &v
	return nil
}

func (r *reader) readUint16Into(dst **uint16) error {
	v, err := r.readUint16()
	if err != nil {
		return err
	}
	*dst = &v
	return nil
}

func (r *reader) readNonZeroUint16Into(dst **uint16, name string) error {
	v, err := r.readUint16()
	if err != nil {
		return err
	}
	if v == 0 {
		return fmt.Errorf("%w: %s must not be 0", ErrMalformedPacket, name)
	}
	*dst = &v
	return nil
}

func (r *reader) readUint32Into(dst **uint32) error {
	v, err := r.readUint32()
	if err != nil {
		return err
	}
	*dst = &v
	return nil
}

func (r *reader) readNonZeroUint32Into(dst **uint32, name string) error {
	v, err := r.readUint32()
	if err != nil {
		return err
	}
	if v == 0 {
		return fmt.Errorf("%w: %s must not be 0", ErrMalformedPacket, name)
	}
	*dst = &v
	return nil
}

func (r *reader) readStringInto(dst *string) error {
	v, err := r.readString()
	if err != nil {
		return err
	}
	*dst = v
	return nil
}

func (r *reader) readBytesInto(dst *[]byte) error {
	v, err := r.readBytes()
	if err != nil {
		return err
	}
	*dst = v
	return nil
}

func (r *reader) appendSubscriptionIdentifier(dst *[]uint32) error {
	v, err := r.readVarint()
	if err != nil {
		return err
	}
	if v == 0 {
		return fmt.Errorf("%w: subscription identifier must not be 0", ErrMalformedPacket)
	}
	*dst = append(*dst, v)
	return nil
}

func (r *reader) appendUserProperty(dst *[]UserProperty) error {
	k, err := r.readString()
	if err != nil {
		return err
	}
	v, err := r.readString()
	if err != nil {
		return err
	}
	*dst = append(*dst, UserProperty{Key: k, Value: v})
	return nil
}

// --- Packet encoders & decoders ---

func encodeConnect(p *ConnectPacket) ([]byte, error) {
	protoName := p.ProtocolName
	if protoName == "" {
		protoName = "MQTT"
	}
	level := p.ProtocolLevel
	if level == 0 {
		level = ProtocolMQTT311
	}
	if p.WillQoS > 2 {
		return nil, ErrInvalidQoS
	}

	var buf []byte
	var err error
	if buf, err = appendString(buf, protoName); err != nil {
		return nil, err
	}
	buf = append(buf, level)

	var flags byte
	if p.CleanStart {
		flags |= 0x02
	}
	if p.WillFlag {
		flags |= 0x04
		flags |= (p.WillQoS & 0x03) << 3
		if p.WillRetain {
			flags |= 0x20
		}
	}
	if p.PasswordFlag || len(p.Password) > 0 {
		flags |= 0x40
	}
	if p.UsernameFlag || p.Username != "" {
		flags |= 0x80
	}
	buf = append(buf, flags)
	buf = appendUint16(buf, p.KeepAlive)

	if level == ProtocolMQTT50 {
		list, err := encodePropertyList(&p.Properties)
		if err != nil {
			return nil, err
		}
		if p.AuthenticationMethod != nil {
			list = append(list, propAuthenticationMethod)
			if list, err = appendBytes(list, []byte(*p.AuthenticationMethod)); err != nil {
				return nil, err
			}
		}
		if buf, err = appendPropertyBlock(buf, list); err != nil {
			return nil, err
		}
	}

	if buf, err = appendString(buf, p.ClientID); err != nil {
		return nil, err
	}
	if p.WillFlag {
		if level == ProtocolMQTT50 {
			if buf, err = encodeProperties(buf, p.WillProperties); err != nil {
				return nil, err
			}
		}
		if buf, err = appendString(buf, p.WillTopic); err != nil {
			return nil, err
		}
		if buf, err = appendBytes(buf, p.WillPayload); err != nil {
			return nil, err
		}
	}
	if (flags & 0x80) != 0 {
		if buf, err = appendString(buf, p.Username); err != nil {
			return nil, err
		}
	}
	if (flags & 0x40) != 0 {
		if buf, err = appendBytes(buf, p.Password); err != nil {
			return nil, err
		}
	}
	return buf, nil
}

func decodeConnect(body []byte) (*ConnectPacket, error) {
	r := &reader{b: body}
	protoName, err := r.readString()
	if err != nil {
		return nil, err
	}
	level, err := r.readByte()
	if err != nil {
		return nil, err
	}
	flags, err := r.readByte()
	if err != nil {
		return nil, err
	}
	// Reserved bit 0 MUST be 0 (MQTT 3.1.1 §3.1.2.3, MQTT 5.0 §3.1.2.3).
	if (flags & 0x01) != 0 {
		return nil, fmt.Errorf("%w: CONNECT reserved flag bit set", ErrMalformedPacket)
	}
	keepAlive, err := r.readUint16()
	if err != nil {
		return nil, err
	}

	p := &ConnectPacket{
		ProtocolName:  protoName,
		ProtocolLevel: level,
		CleanStart:    (flags & 0x02) != 0,
		WillFlag:      (flags & 0x04) != 0,
		WillQoS:       (flags >> 3) & 0x03,
		WillRetain:    (flags & 0x20) != 0,
		PasswordFlag:  (flags & 0x40) != 0,
		UsernameFlag:  (flags & 0x80) != 0,
		KeepAlive:     keepAlive,
	}

	if !p.WillFlag && (p.WillQoS != 0 || p.WillRetain) {
		return nil, fmt.Errorf("%w: will QoS/retain set without will flag", ErrMalformedPacket)
	}
	if p.WillQoS > 2 {
		return nil, ErrInvalidQoS
	}
	if level == ProtocolMQTT311 && p.PasswordFlag && !p.UsernameFlag {
		return nil, fmt.Errorf("%w: password flag set without username flag in MQTT 3.1.1", ErrMalformedPacket)
	}

	if level == ProtocolMQTT50 {
		var connectOnly connectOnlyProperties
		p.Properties, err = r.readPropertiesOf(&connectOnly)
		if err != nil {
			return nil, err
		}
		p.AuthenticationMethod = connectOnly.authMethod
	}

	p.ClientID, err = r.readString()
	if err != nil {
		return nil, err
	}
	if p.WillFlag {
		if level == ProtocolMQTT50 {
			p.WillProperties, err = r.readProperties()
			if err != nil {
				return nil, err
			}
		}
		p.WillTopic, err = r.readString()
		if err != nil {
			return nil, err
		}
		p.WillPayload, err = r.readBytes()
		if err != nil {
			return nil, err
		}
	}
	if p.UsernameFlag {
		p.Username, err = r.readString()
		if err != nil {
			return nil, err
		}
	}
	if p.PasswordFlag {
		p.Password, err = r.readBytes()
		if err != nil {
			return nil, err
		}
	}
	if r.remaining() != 0 {
		return nil, fmt.Errorf("%w: trailing bytes in CONNECT", ErrMalformedPacket)
	}
	return p, nil
}

func encodeConnAck(p *ConnAckPacket, protocolLevel byte) ([]byte, error) {
	var flags byte
	if p.SessionPresent {
		flags = 0x01
	}
	buf := []byte{flags, p.ReasonCode}
	if protocolLevel == ProtocolMQTT50 {
		return encodeProperties(buf, p.Properties)
	}
	return buf, nil
}

func decodeConnAck(body []byte, protocolLevel byte) (*ConnAckPacket, error) {
	r := &reader{b: body}
	flags, err := r.readByte()
	if err != nil {
		return nil, err
	}
	if (flags & 0xFE) != 0 {
		return nil, fmt.Errorf("%w: invalid CONNACK flags 0x%02x", ErrMalformedPacket, flags)
	}
	rc, err := r.readByte()
	if err != nil {
		return nil, err
	}
	p := &ConnAckPacket{
		SessionPresent: (flags & 0x01) != 0,
		ReasonCode:     rc,
	}
	if protocolLevel == ProtocolMQTT50 {
		p.Properties, err = r.readProperties()
		if err != nil {
			return nil, err
		}
	}
	if r.remaining() != 0 {
		return nil, fmt.Errorf("%w: trailing bytes in CONNACK", ErrMalformedPacket)
	}
	return p, nil
}

func encodePublish(buf []byte, p *PublishPacket, protocolLevel byte) ([]byte, error) {
	var err error
	if buf, err = appendString(buf, p.Topic); err != nil {
		return nil, err
	}
	if p.QoS > 0 {
		if p.PacketID == 0 {
			return nil, fmt.Errorf("%w: PUBLISH QoS %d requires non-zero packet ID", ErrMalformedPacket, p.QoS)
		}
		buf = appendUint16(buf, p.PacketID)
	}
	if protocolLevel == ProtocolMQTT50 {
		if buf, err = encodeProperties(buf, p.Properties); err != nil {
			return nil, err
		}
	}
	return buf, nil
}

const publishHeaderReserve = 5

// encodePublishPacket encodes a PUBLISH. With withPayload false it returns
// only the fixed and variable header, whose remaining length still counts the
// payload, so the caller can write the payload from its own buffer.
func encodePublishPacket(p *PublishPacket, protocolLevel byte, withPayload bool) ([]byte, error) {
	if p.QoS > 2 {
		return nil, ErrInvalidQoS
	}
	flags := (p.QoS & 0x03) << 1
	if p.Dup {
		flags |= 0x08
	}
	if p.Retain {
		flags |= 0x01
	}
	if len(p.Payload) > MaxRemainingLength {
		return nil, ErrPacketTooLarge
	}
	// Reserve the largest fixed header so the variable header and payload are
	// appended once and returned without copying them again.
	capacity := publishHeaderReserve + len(p.Topic) + 5
	if withPayload {
		capacity += len(p.Payload)
	}
	body, err := encodePublish(make([]byte, publishHeaderReserve, capacity), p, protocolLevel)
	if err != nil {
		return nil, err
	}
	if withPayload {
		body = append(body, p.Payload...)
	}
	remainingLength := len(body) - publishHeaderReserve
	if !withPayload {
		remainingLength += len(p.Payload)
	}
	if remainingLength > MaxRemainingLength {
		return nil, ErrPacketTooLarge
	}
	var header [publishHeaderReserve]byte
	header[0] = PacketPUBLISH<<4 | flags
	rawHeader, err := EncodeVarint(
		header[:1],
		uint32(remainingLength), // #nosec G115 -- remainingLength is checked against MaxRemainingLength above.
	)
	if err != nil {
		return nil, err
	}
	start := publishHeaderReserve - len(rawHeader)
	copy(body[start:], rawHeader)
	return body[start:], nil
}

func decodePublish(flags byte, body []byte, protocolLevel byte, ownsBody bool) (*PublishPacket, error) {
	qos := (flags >> 1) & 0x03
	if qos > 2 {
		return nil, ErrInvalidQoS
	}
	dup := (flags & 0x08) != 0
	if qos == 0 && dup {
		return nil, fmt.Errorf("%w: DUP flag must be 0 for QoS 0 PUBLISH", ErrMalformedPacket)
	}

	r := &reader{b: body}
	topic, err := r.readString()
	if err != nil {
		return nil, err
	}
	var pktID uint16
	if qos > 0 {
		pktID, err = r.readUint16()
		if err != nil {
			return nil, err
		}
		if pktID == 0 {
			return nil, fmt.Errorf("%w: PUBLISH QoS %d has zero packet ID", ErrMalformedPacket, qos)
		}
	}
	var props Properties
	if protocolLevel == ProtocolMQTT50 {
		props, err = r.readProperties()
		if err != nil {
			return nil, err
		}
	}
	var payload []byte
	if r.pos < len(body) {
		payload = body[r.pos:len(body):len(body)]
		if !ownsBody {
			payload = bytes.Clone(payload)
		}
	}
	return &PublishPacket{
		Dup:        dup,
		QoS:        qos,
		Retain:     (flags & 0x01) != 0,
		Topic:      topic,
		PacketID:   pktID,
		Properties: props,
		Payload:    payload,
	}, nil
}

// appendBarePubAck encodes an acknowledgment for a decoded PUBLISH.
// Its packet ID has already been validated and the reply has no properties.
func appendBarePubAck(dst []byte, packetID uint16, reason byte) []byte {
	if reason == ReasonSuccess {
		return appendUint16(append(dst, PacketPUBACK<<4, 2), packetID)
	}
	dst = appendUint16(append(dst, PacketPUBACK<<4, 3), packetID)
	return append(dst, reason)
}

func encodePubAckLike(pktID uint16, reasonCode byte, props Properties, protocolLevel byte) ([]byte, error) {
	if pktID == 0 {
		return nil, fmt.Errorf("%w: zero packet ID", ErrMalformedPacket)
	}
	buf := appendUint16(nil, pktID)
	if protocolLevel == ProtocolMQTT50 {
		propBytes, err := encodeProperties(nil, props)
		if err != nil {
			return nil, err
		}
		// In MQTT 5.0, if reasonCode == 0x00 and no properties, we may omit reasonCode & properties.
		if reasonCode != ReasonSuccess || len(propBytes) > 1 {
			buf = append(buf, reasonCode)
			if len(propBytes) > 1 {
				buf = append(buf, propBytes...)
			}
		}
	}
	return buf, nil
}

func decodePubAckLike(body []byte, protocolLevel byte) (uint16, byte, Properties, error) {
	r := &reader{b: body}
	pktID, err := r.readUint16()
	if err != nil {
		return 0, 0, Properties{}, err
	}
	if pktID == 0 {
		return 0, 0, Properties{}, fmt.Errorf("%w: zero packet ID", ErrMalformedPacket)
	}
	if protocolLevel != ProtocolMQTT50 {
		if r.remaining() != 0 {
			return 0, 0, Properties{}, fmt.Errorf("%w: trailing bytes in ACK packet", ErrMalformedPacket)
		}
		return pktID, ReasonSuccess, Properties{}, nil
	}
	if r.remaining() == 0 {
		return pktID, ReasonSuccess, Properties{}, nil
	}
	rc, err := r.readByte()
	if err != nil {
		return 0, 0, Properties{}, err
	}
	var props Properties
	if r.remaining() > 0 {
		props, err = r.readProperties()
		if err != nil {
			return 0, 0, Properties{}, err
		}
	}
	if r.remaining() != 0 {
		return 0, 0, Properties{}, fmt.Errorf("%w: trailing bytes in MQTT 5.0 ACK packet", ErrMalformedPacket)
	}
	return pktID, rc, props, nil
}

func encodeSubscribe(p *SubscribePacket, protocolLevel byte) ([]byte, error) {
	if p.PacketID == 0 || len(p.Subscriptions) == 0 {
		return nil, fmt.Errorf("%w: SUBSCRIBE requires non-zero packet ID and at least one filter", ErrMalformedPacket)
	}
	buf := appendUint16(nil, p.PacketID)
	var err error
	if protocolLevel == ProtocolMQTT50 {
		if buf, err = encodeProperties(buf, p.Properties); err != nil {
			return nil, err
		}
	}
	for _, sub := range p.Subscriptions {
		if sub.QoS > 2 {
			return nil, ErrInvalidQoS
		}
		if buf, err = appendString(buf, sub.TopicFilter); err != nil {
			return nil, err
		}
		opts := sub.QoS & 0x03
		if protocolLevel == ProtocolMQTT50 {
			if sub.NoLocal {
				opts |= 0x04
			}
			if sub.RetainAsPublished {
				opts |= 0x08
			}
			opts |= (sub.RetainHandling & 0x03) << 4
		}
		buf = append(buf, opts)
	}
	return buf, nil
}

func decodeSubscribe(body []byte, protocolLevel byte) (*SubscribePacket, error) {
	r := &reader{b: body}
	pktID, err := r.readUint16()
	if err != nil {
		return nil, err
	}
	if pktID == 0 {
		return nil, fmt.Errorf("%w: SUBSCRIBE zero packet ID", ErrMalformedPacket)
	}
	p := &SubscribePacket{PacketID: pktID}
	if protocolLevel == ProtocolMQTT50 {
		p.Properties, err = r.readProperties()
		if err != nil {
			return nil, err
		}
		// MQTT 5 §3.8.2.1.2: more than one Subscription Identifier is a
		// protocol error.
		if len(p.Properties.SubscriptionIdentifiers) > 1 {
			return nil, fmt.Errorf("%w: SUBSCRIBE carries %d subscription identifiers", ErrMalformedPacket, len(p.Properties.SubscriptionIdentifiers))
		}
	}
	for r.remaining() > 0 {
		filter, err := r.readString()
		if err != nil {
			return nil, err
		}
		opts, err := r.readByte()
		if err != nil {
			return nil, err
		}
		if protocolLevel != ProtocolMQTT50 && (opts&0xFC) != 0 {
			return nil, fmt.Errorf("%w: reserved SUBSCRIBE option bits set in MQTT 3.1.1", ErrMalformedPacket)
		}
		if protocolLevel == ProtocolMQTT50 && (opts&0xC0) != 0 {
			return nil, fmt.Errorf("%w: reserved SUBSCRIBE option bits set in MQTT 5.0", ErrMalformedPacket)
		}
		qos := opts & 0x03
		if qos > 2 {
			return nil, ErrInvalidQoS
		}
		sub := Subscription{
			TopicFilter: filter,
			QoS:         qos,
		}
		if protocolLevel == ProtocolMQTT50 {
			sub.NoLocal = (opts & 0x04) != 0
			sub.RetainAsPublished = (opts & 0x08) != 0
			sub.RetainHandling = (opts >> 4) & 0x03
			if sub.RetainHandling > 2 {
				return nil, fmt.Errorf("%w: invalid retain handling %d", ErrMalformedPacket, sub.RetainHandling)
			}
		}
		p.Subscriptions = append(p.Subscriptions, sub)
	}
	if len(p.Subscriptions) == 0 {
		return nil, fmt.Errorf("%w: SUBSCRIBE contains no topic filters", ErrMalformedPacket)
	}
	return p, nil
}

func encodeSubAck(p *SubAckPacket, protocolLevel byte) ([]byte, error) {
	if p.PacketID == 0 || len(p.ReasonCodes) == 0 {
		return nil, fmt.Errorf("%w: SUBACK requires non-zero packet ID and reason codes", ErrMalformedPacket)
	}
	buf := appendUint16(nil, p.PacketID)
	var err error
	if protocolLevel == ProtocolMQTT50 {
		if buf, err = encodeProperties(buf, p.Properties); err != nil {
			return nil, err
		}
	}
	buf = append(buf, p.ReasonCodes...)
	return buf, nil
}

func decodeSubAck(body []byte, protocolLevel byte) (*SubAckPacket, error) {
	r := &reader{b: body}
	pktID, err := r.readUint16()
	if err != nil {
		return nil, err
	}
	if pktID == 0 {
		return nil, fmt.Errorf("%w: SUBACK zero packet ID", ErrMalformedPacket)
	}
	p := &SubAckPacket{PacketID: pktID}
	if protocolLevel == ProtocolMQTT50 {
		p.Properties, err = r.readProperties()
		if err != nil {
			return nil, err
		}
	}
	if r.remaining() == 0 {
		return nil, fmt.Errorf("%w: SUBACK has no reason codes", ErrMalformedPacket)
	}
	p.ReasonCodes = append([]byte(nil), r.b[r.pos:]...)
	return p, nil
}

func encodeUnsubscribe(p *UnsubscribePacket, protocolLevel byte) ([]byte, error) {
	if p.PacketID == 0 || len(p.TopicFilters) == 0 {
		return nil, fmt.Errorf("%w: UNSUBSCRIBE requires non-zero packet ID and filters", ErrMalformedPacket)
	}
	buf := appendUint16(nil, p.PacketID)
	var err error
	if protocolLevel == ProtocolMQTT50 {
		if buf, err = encodeProperties(buf, p.Properties); err != nil {
			return nil, err
		}
	}
	for _, f := range p.TopicFilters {
		if buf, err = appendString(buf, f); err != nil {
			return nil, err
		}
	}
	return buf, nil
}

func decodeUnsubscribe(body []byte, protocolLevel byte) (*UnsubscribePacket, error) {
	r := &reader{b: body}
	pktID, err := r.readUint16()
	if err != nil {
		return nil, err
	}
	if pktID == 0 {
		return nil, fmt.Errorf("%w: UNSUBSCRIBE zero packet ID", ErrMalformedPacket)
	}
	p := &UnsubscribePacket{PacketID: pktID}
	if protocolLevel == ProtocolMQTT50 {
		p.Properties, err = r.readProperties()
		if err != nil {
			return nil, err
		}
	}
	for r.remaining() > 0 {
		f, err := r.readString()
		if err != nil {
			return nil, err
		}
		p.TopicFilters = append(p.TopicFilters, f)
	}
	if len(p.TopicFilters) == 0 {
		return nil, fmt.Errorf("%w: UNSUBSCRIBE has no topic filters", ErrMalformedPacket)
	}
	return p, nil
}

func encodeUnsubAck(p *UnsubAckPacket, protocolLevel byte) ([]byte, error) {
	if p.PacketID == 0 {
		return nil, fmt.Errorf("%w: UNSUBACK zero packet ID", ErrMalformedPacket)
	}
	buf := appendUint16(nil, p.PacketID)
	var err error
	if protocolLevel == ProtocolMQTT50 {
		if buf, err = encodeProperties(buf, p.Properties); err != nil {
			return nil, err
		}
		buf = append(buf, p.ReasonCodes...)
	}
	return buf, nil
}

func decodeUnsubAck(body []byte, protocolLevel byte) (*UnsubAckPacket, error) {
	r := &reader{b: body}
	pktID, err := r.readUint16()
	if err != nil {
		return nil, err
	}
	if pktID == 0 {
		return nil, fmt.Errorf("%w: UNSUBACK zero packet ID", ErrMalformedPacket)
	}
	p := &UnsubAckPacket{PacketID: pktID}
	if protocolLevel == ProtocolMQTT50 {
		p.Properties, err = r.readProperties()
		if err != nil {
			return nil, err
		}
		if r.remaining() == 0 {
			return nil, fmt.Errorf("%w: MQTT 5.0 UNSUBACK requires reason codes", ErrMalformedPacket)
		}
		p.ReasonCodes = append([]byte(nil), r.b[r.pos:]...)
		return p, nil
	}
	if r.remaining() != 0 {
		return nil, fmt.Errorf("%w: trailing bytes in MQTT 3.1.1 UNSUBACK", ErrMalformedPacket)
	}
	return p, nil
}

func encodeDisconnect(p *DisconnectPacket, protocolLevel byte) ([]byte, error) {
	if protocolLevel != ProtocolMQTT50 {
		return nil, nil
	}
	propBytes, err := encodeProperties(nil, p.Properties)
	if err != nil {
		return nil, err
	}
	if p.ReasonCode == ReasonSuccess && len(propBytes) <= 1 {
		return nil, nil
	}
	buf := []byte{p.ReasonCode}
	if len(propBytes) > 1 {
		buf = append(buf, propBytes...)
	}
	return buf, nil
}

func decodeDisconnect(body []byte, protocolLevel byte) (*DisconnectPacket, error) {
	if protocolLevel != ProtocolMQTT50 {
		if len(body) != 0 {
			return nil, fmt.Errorf("%w: MQTT 3.1.1 DISCONNECT must have empty body", ErrMalformedPacket)
		}
		return &DisconnectPacket{}, nil
	}
	if len(body) == 0 {
		return &DisconnectPacket{ReasonCode: ReasonSuccess}, nil
	}
	r := &reader{b: body}
	rc, err := r.readByte()
	if err != nil {
		return nil, err
	}
	var props Properties
	if r.remaining() > 0 {
		props, err = r.readProperties()
		if err != nil {
			return nil, err
		}
	}
	if r.remaining() != 0 {
		return nil, fmt.Errorf("%w: trailing bytes in DISCONNECT", ErrMalformedPacket)
	}
	return &DisconnectPacket{ReasonCode: rc, Properties: props}, nil
}
