package mqtt

import "errors"

// Protocol levels supported by the broker.
const (
	ProtocolMQTT311 byte = 4
	ProtocolMQTT50  byte = 5
)

// DefaultMaxPacketSize is the default maximum MQTT packet size (16 MiB).
const DefaultMaxPacketSize = 16 * 1024 * 1024

// DefaultPrefetch is the mqtt.prefetch default. RabbitMQ's is 10; StrangeQ
// moves to it together with freeing a session queue's credit at PUBACK
// receipt, as RabbitMQ does, since at 10 a credit freed only at ack commit
// costs the large-message cells.
const DefaultPrefetch = 16

// MaxRemainingLength is the maximum MQTT remaining length (256 MiB - 1).
const MaxRemainingLength = 268435455

// MQTT control packet types (fixed header high nibble).
const (
	PacketCONNECT     byte = 1
	PacketCONNACK     byte = 2
	PacketPUBLISH     byte = 3
	PacketPUBACK      byte = 4
	PacketPUBREC      byte = 5
	PacketPUBREL      byte = 6
	PacketPUBCOMP     byte = 7
	PacketSUBSCRIBE   byte = 8
	PacketSUBACK      byte = 9
	PacketUNSUBSCRIBE byte = 10
	PacketUNSUBACK    byte = 11
	PacketPINGREQ     byte = 12
	PacketPINGRESP    byte = 13
	PacketDISCONNECT  byte = 14
)

// MQTT 3.1.1 CONNACK return codes.
const (
	ConnAckAccepted             byte = 0x00
	ConnAckUnacceptableProtocol byte = 0x01
	ConnAckIdentifierRejected   byte = 0x02
	ConnAckServerUnavailable    byte = 0x03
	ConnAckBadUsernameOrPass    byte = 0x04
	ConnAckNotAuthorized        byte = 0x05
)

// MQTT 3.1.1 SUBACK failure code.
const SubAckFailure byte = 0x80

// MQTT 5.0 Reason Codes.
const (
	ReasonSuccess                    byte = 0x00
	ReasonGrantedQoS0                byte = 0x00
	ReasonGrantedQoS1                byte = 0x01
	ReasonGrantedQoS2                byte = 0x02
	ReasonDisconnectWithWill         byte = 0x04
	ReasonNoMatchingSubscribers      byte = 0x10
	ReasonNoSubscriptionExisted      byte = 0x11
	ReasonUnspecifiedError           byte = 0x80
	ReasonMalformedPacket            byte = 0x81
	ReasonProtocolError              byte = 0x82
	ReasonImplSpecificError          byte = 0x83
	ReasonUnsupportedProtocolVersion byte = 0x84
	ReasonClientIDNotValid           byte = 0x85
	ReasonBadUserNameOrPassword      byte = 0x86
	ReasonNotAuthorized              byte = 0x87
	ReasonServerUnavailable          byte = 0x88
	ReasonBadAuthenticationMethod    byte = 0x8C
	ReasonKeepAliveTimeout           byte = 0x8D
	ReasonSessionTakenOver           byte = 0x8E
	ReasonTopicFilterInvalid         byte = 0x8F
	ReasonTopicNameInvalid           byte = 0x90
	ReasonPacketIDInUse              byte = 0x91
	ReasonPacketIDNotFound           byte = 0x92
	ReasonPacketTooLarge             byte = 0x95
	ReasonAdministrativeAction       byte = 0x98
	ReasonRetainNotSupported         byte = 0x9A
	ReasonQoSNotSupported            byte = 0x9B
	ReasonSharedSubsNotSupported     byte = 0x9E
)

// MQTT 5.0 Property Identifiers.
const (
	PropPayloadFormatIndicator byte = 0x01
	PropMessageExpiryInterval  byte = 0x02
	PropContentType            byte = 0x03
	PropResponseTopic          byte = 0x08
	PropCorrelationData        byte = 0x09
	PropSubscriptionIdentifier byte = 0x0B
	PropSessionExpiryInterval  byte = 0x11
	PropAssignedClientID       byte = 0x12
	PropServerKeepAlive        byte = 0x13
	PropWillDelayInterval      byte = 0x18
	PropReasonString           byte = 0x1F
	PropReceiveMaximum         byte = 0x21
	PropTopicAliasMaximum      byte = 0x22
	PropTopicAlias             byte = 0x23
	PropMaximumQoS             byte = 0x24
	PropRetainAvailable        byte = 0x25
	PropUserProperty           byte = 0x26
	PropMaximumPacketSize      byte = 0x27
	PropWildcardSubAvailable   byte = 0x28
	PropSubIDAvailable         byte = 0x29
	PropSharedSubAvailable     byte = 0x2A

	// CONNECT-only properties, decoded into ConnectPacket rather than Properties.
	propAuthenticationMethod       byte = 0x15
	propAuthenticationData         byte = 0x16
	propRequestProblemInformation  byte = 0x17
	propRequestResponseInformation byte = 0x19
)

// Codec errors.
var (
	ErrMalformedPacket          = errors.New("mqtt: malformed packet")
	ErrMalformedRemainingLength = errors.New("mqtt: malformed remaining length")
	ErrPacketTooLarge           = errors.New("mqtt: packet exceeds maximum size")
	ErrUnsupportedProtocol      = errors.New("mqtt: unsupported protocol level")
	ErrUnsupportedPacketType    = errors.New("mqtt: unsupported packet type")
	ErrInvalidUTF8              = errors.New("mqtt: invalid UTF-8 string")
	ErrInvalidQoS               = errors.New("mqtt: invalid QoS level")
)

// Properties holds MQTT 5.0 packet properties.
type Properties struct {
	PayloadFormatIndicator *byte
	MessageExpiryInterval  *uint32
	ContentType            string
	ResponseTopic          string
	CorrelationData        []byte
	// SubscriptionIdentifiers holds one value on SUBSCRIBE and, on an
	// outbound PUBLISH, one per matching subscription that has one.
	SubscriptionIdentifiers []uint32
	SessionExpiryInterval   *uint32
	AssignedClientID        string
	ServerKeepAlive         *uint16
	WillDelayInterval       *uint32
	ReasonString            string
	ReceiveMaximum          *uint16
	TopicAliasMaximum       *uint16
	TopicAlias              *uint16
	MaximumQoS              *byte
	RetainAvailable         *byte
	UserProperties          []UserProperty
	MaximumPacketSize       *uint32
	WildcardSubAvailable    *byte
	SubIDAvailable          *byte
	SharedSubAvailable      *byte
}

// Clone returns a deep copy of Properties.
func (p Properties) Clone() Properties {
	cp := p
	if p.PayloadFormatIndicator != nil {
		v := *p.PayloadFormatIndicator
		cp.PayloadFormatIndicator = &v
	}
	if p.MessageExpiryInterval != nil {
		v := *p.MessageExpiryInterval
		cp.MessageExpiryInterval = &v
	}
	if p.CorrelationData != nil {
		cp.CorrelationData = append([]byte(nil), p.CorrelationData...)
	}
	if p.SubscriptionIdentifiers != nil {
		cp.SubscriptionIdentifiers = append([]uint32(nil), p.SubscriptionIdentifiers...)
	}
	if p.SessionExpiryInterval != nil {
		v := *p.SessionExpiryInterval
		cp.SessionExpiryInterval = &v
	}
	if p.ServerKeepAlive != nil {
		v := *p.ServerKeepAlive
		cp.ServerKeepAlive = &v
	}
	if p.WillDelayInterval != nil {
		v := *p.WillDelayInterval
		cp.WillDelayInterval = &v
	}
	if p.ReceiveMaximum != nil {
		v := *p.ReceiveMaximum
		cp.ReceiveMaximum = &v
	}
	if p.TopicAliasMaximum != nil {
		v := *p.TopicAliasMaximum
		cp.TopicAliasMaximum = &v
	}
	if p.TopicAlias != nil {
		v := *p.TopicAlias
		cp.TopicAlias = &v
	}
	if p.MaximumQoS != nil {
		v := *p.MaximumQoS
		cp.MaximumQoS = &v
	}
	if p.RetainAvailable != nil {
		v := *p.RetainAvailable
		cp.RetainAvailable = &v
	}
	if p.UserProperties != nil {
		cp.UserProperties = append([]UserProperty(nil), p.UserProperties...)
	}
	if p.MaximumPacketSize != nil {
		v := *p.MaximumPacketSize
		cp.MaximumPacketSize = &v
	}
	if p.WildcardSubAvailable != nil {
		v := *p.WildcardSubAvailable
		cp.WildcardSubAvailable = &v
	}
	if p.SubIDAvailable != nil {
		v := *p.SubIDAvailable
		cp.SubIDAvailable = &v
	}
	if p.SharedSubAvailable != nil {
		v := *p.SharedSubAvailable
		cp.SharedSubAvailable = &v
	}
	return cp
}

// Packet is implemented by all MQTT control packet structs.
type Packet interface {
	Type() byte
}

// ConnectPacket represents an MQTT CONNECT packet.
type ConnectPacket struct {
	ProtocolName   string
	ProtocolLevel  byte
	CleanStart     bool
	WillFlag       bool
	WillQoS        byte
	WillRetain     bool
	UsernameFlag   bool
	PasswordFlag   bool
	KeepAlive      uint16
	Properties     Properties
	ClientID       string
	WillProperties Properties
	WillTopic      string
	WillPayload    []byte
	Username       string
	Password       []byte

	// AuthenticationMethod is the MQTT 5.0 CONNECT Authentication Method
	// (0x15), nil when absent. The broker supports no enhanced
	// authentication, so a CONNECT that names one is refused.
	AuthenticationMethod *string
}

func (*ConnectPacket) Type() byte { return PacketCONNECT }

// ConnAckPacket represents an MQTT CONNACK packet.
type ConnAckPacket struct {
	SessionPresent bool
	ReasonCode     byte
	Properties     Properties
}

func (*ConnAckPacket) Type() byte { return PacketCONNACK }

// PublishPacket represents an MQTT PUBLISH packet.
type PublishPacket struct {
	Dup        bool
	QoS        byte
	Retain     bool
	Topic      string
	PacketID   uint16
	Properties Properties
	Payload    []byte

	// offlineQoS0 is the session-queue delivery of a QoS 0 PUBLISH, settled
	// once the packet is written; 0 for any other PUBLISH.
	offlineQoS0 uint64
}

func (*PublishPacket) Type() byte { return PacketPUBLISH }

// PubAckPacket represents an MQTT PUBACK packet.
type PubAckPacket struct {
	PacketID   uint16
	ReasonCode byte
	Properties Properties
}

func (*PubAckPacket) Type() byte { return PacketPUBACK }

// PubRecPacket represents an MQTT PUBREC packet.
type PubRecPacket struct {
	PacketID   uint16
	ReasonCode byte
	Properties Properties
}

func (*PubRecPacket) Type() byte { return PacketPUBREC }

// PubRelPacket represents an MQTT PUBREL packet.
type PubRelPacket struct {
	PacketID   uint16
	ReasonCode byte
	Properties Properties
}

func (*PubRelPacket) Type() byte { return PacketPUBREL }

// PubCompPacket represents an MQTT PUBCOMP packet.
type PubCompPacket struct {
	PacketID   uint16
	ReasonCode byte
	Properties Properties
}

func (*PubCompPacket) Type() byte { return PacketPUBCOMP }

// Subscription represents a single topic filter entry in a SUBSCRIBE packet.
type Subscription struct {
	TopicFilter       string
	QoS               byte
	NoLocal           bool
	RetainAsPublished bool
	RetainHandling    byte
}

// SubscribePacket represents an MQTT SUBSCRIBE packet.
type SubscribePacket struct {
	PacketID      uint16
	Properties    Properties
	Subscriptions []Subscription
}

func (*SubscribePacket) Type() byte { return PacketSUBSCRIBE }

// SubAckPacket represents an MQTT SUBACK packet.
type SubAckPacket struct {
	PacketID    uint16
	Properties  Properties
	ReasonCodes []byte
}

func (*SubAckPacket) Type() byte { return PacketSUBACK }

// UnsubscribePacket represents an MQTT UNSUBSCRIBE packet.
type UnsubscribePacket struct {
	PacketID     uint16
	Properties   Properties
	TopicFilters []string
}

func (*UnsubscribePacket) Type() byte { return PacketUNSUBSCRIBE }

// UnsubAckPacket represents an MQTT UNSUBACK packet.
type UnsubAckPacket struct {
	PacketID    uint16
	Properties  Properties
	ReasonCodes []byte
}

func (*UnsubAckPacket) Type() byte { return PacketUNSUBACK }

// PingReqPacket represents an MQTT PINGREQ packet.
type PingReqPacket struct{}

func (*PingReqPacket) Type() byte { return PacketPINGREQ }

// PingRespPacket represents an MQTT PINGRESP packet.
type PingRespPacket struct{}

func (*PingRespPacket) Type() byte { return PacketPINGRESP }

// DisconnectPacket represents an MQTT DISCONNECT packet.
type DisconnectPacket struct {
	ReasonCode byte
	Properties Properties
}

func (*DisconnectPacket) Type() byte { return PacketDISCONNECT }
