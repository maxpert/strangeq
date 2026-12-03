package clustermqtt

import (
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"strconv"

	"github.com/tinylib/msgp/msgp"
)

// OfflineSessionQueuePrefix identifies the durable queue backing a session.
const OfflineSessionQueuePrefix = "\x00mqtt.session."

// SessionQueueName is the bounded internal name of the durable queue backing
// generation of clientID's session. Generation zero names legacy queues
// written before queue fencing was introduced.
func SessionQueueName(clientID string, generation uint64) string {
	if generation == 0 {
		return OfflineSessionQueuePrefix + clientID
	}
	sum := sha256.Sum256([]byte(clientID))
	return OfflineSessionQueuePrefix + "g." + hex.EncodeToString(sum[:]) + "." + strconv.FormatUint(generation, 10)
}

// Op identifies the mutation encoded in a Command.
type Op uint8

const (
	OpClaimSession       Op = 1
	OpDisconnectSession  Op = 2
	OpSetSubscription    Op = 3
	OpRemoveSubscription Op = 4
	OpRecordQoS2Inbound  Op = 5
	OpReleaseQoS2Inbound Op = 6
	OpSetRetained        Op = 7
	OpExpire             Op = 8
	// OpRecoveryFence is a read-after-commit synchronization point. It does
	// not mutate state; its reply carries the leader's applied machine epoch.
	OpRecoveryFence       Op = 9
	OpRecordQoS2Outgoing  Op = 10
	OpAdvanceQoS2Outgoing Op = 11
	OpReleaseQoS2Outgoing Op = 12
	// OpSetEphemeral records whether a node has ephemeral (SSE) subscribers.
	// A flagged node is sent every publish and matches it locally.
	OpSetEphemeral Op = 13
)

// SessionNeverExpires indicates that a disconnected session never expires
// (MQTT 3.1.1 CleanSession=false or MQTT 5.0 SessionExpiryInterval=0xFFFFFFFF).
// A SessionExpiryNS of 0 means expire immediately upon disconnect; > 0 is a
// nanosecond duration after disconnect.
const SessionNeverExpires int64 = -1

// Default hard memory caps enforced by Machine.Apply.
const (
	DefaultMaxSessions                = 100_000
	DefaultMaxRetainedMessages        = 100_000
	DefaultMaxRetainedBytes     int64 = 64 * 1024 * 1024 // 64 MiB
	DefaultMaxSubscriptionsPer        = 1_024
	DefaultMaxQoS2InflightPer         = 4_096
	DefaultMaxQoS2OutgoingBytes int64 = 32 * 1024 * 1024
	MaxCommandBytes                   = 16*1024*1024 + 64*1024
	MaxSnapshotBytes                  = 128 * 1024 * 1024
)

// Limits configures the hard caps enforced deterministically inside Apply and Restore.
type Limits struct {
	MaxSessions                int
	MaxRetainedMessages        int
	MaxRetainedBytes           int64
	MaxSubscriptionsPerSession int
	MaxQoS2InflightPerSession  int
	MaxQoS2OutgoingBytes       int64
}

// DefaultLimits returns the production default hard caps.
func DefaultLimits() Limits {
	return Limits{
		MaxSessions:                DefaultMaxSessions,
		MaxRetainedMessages:        DefaultMaxRetainedMessages,
		MaxRetainedBytes:           DefaultMaxRetainedBytes,
		MaxSubscriptionsPerSession: DefaultMaxSubscriptionsPer,
		MaxQoS2InflightPerSession:  DefaultMaxQoS2InflightPer,
		MaxQoS2OutgoingBytes:       DefaultMaxQoS2OutgoingBytes,
	}
}

func (l Limits) normalized() Limits {
	def := DefaultLimits()
	if l.MaxSessions <= 0 {
		l.MaxSessions = def.MaxSessions
	} else if l.MaxSessions > maxWireSessions {
		l.MaxSessions = maxWireSessions
	}
	if l.MaxRetainedMessages <= 0 {
		l.MaxRetainedMessages = def.MaxRetainedMessages
	} else if l.MaxRetainedMessages > maxWireRetained {
		l.MaxRetainedMessages = maxWireRetained
	}
	if l.MaxRetainedBytes <= 0 {
		l.MaxRetainedBytes = def.MaxRetainedBytes
	}
	if l.MaxSubscriptionsPerSession <= 0 {
		l.MaxSubscriptionsPerSession = def.MaxSubscriptionsPerSession
	} else if l.MaxSubscriptionsPerSession > maxWireSubscriptions {
		l.MaxSubscriptionsPerSession = maxWireSubscriptions
	}
	if l.MaxQoS2InflightPerSession <= 0 {
		l.MaxQoS2InflightPerSession = def.MaxQoS2InflightPerSession
	} else if l.MaxQoS2InflightPerSession > maxWireQoS2PIDs {
		l.MaxQoS2InflightPerSession = maxWireQoS2PIDs
	}
	if l.MaxQoS2OutgoingBytes <= 0 {
		l.MaxQoS2OutgoingBytes = def.MaxQoS2OutgoingBytes
	}
	return l
}

var (
	ErrInvalidCommand               = errors.New("clustermqtt: invalid command")
	ErrTrailingBytes                = errors.New("clustermqtt: trailing bytes after wire payload")
	ErrSessionNotFound              = errors.New("clustermqtt: session not found")
	ErrMaxSessionsExceeded          = errors.New("clustermqtt: max sessions limit exceeded")
	ErrMaxRetainedMessagesExceeded  = errors.New("clustermqtt: max retained messages limit exceeded")
	ErrMaxRetainedBytesExceeded     = errors.New("clustermqtt: max retained bytes limit exceeded")
	ErrMaxSubscriptionsExceeded     = errors.New("clustermqtt: max subscriptions per session exceeded")
	ErrMaxQoS2InflightExceeded      = errors.New("clustermqtt: max QoS 2 inflight per session exceeded")
	ErrMaxQoS2OutgoingBytesExceeded = errors.New("clustermqtt: max outgoing QoS 2 bytes exceeded")
	ErrSnapshotTooLarge             = errors.New("clustermqtt: snapshot exceeds size limit")
	ErrUnsupportedSnapshotVersion   = errors.New("clustermqtt: unsupported snapshot version")
)

// WillRecord holds a session's Last Will and Testament message.
type WillRecord struct {
	Username         string
	Topic            string
	Payload          []byte
	QoS              byte
	Retain           bool
	DelayIntervalSec uint32
	PayloadFormat    byte
	HasPayloadFormat bool
	ContentType      string
	ResponseTopic    string
	CorrelationData  []byte
	MessageExpirySec uint32
	HasMessageExpiry bool
	UserProperties   []WillUserProperty
}

// WillUserProperty preserves one ordered MQTT User Property pair.
type WillUserProperty struct {
	Key   string
	Value string
}

func cloneWill(w *WillRecord) *WillRecord {
	if w == nil {
		return nil
	}
	cp := *w
	if w.Payload != nil {
		cp.Payload = append([]byte(nil), w.Payload...)
	}
	if w.CorrelationData != nil {
		cp.CorrelationData = append([]byte(nil), w.CorrelationData...)
	}
	if w.UserProperties != nil {
		cp.UserProperties = append([]WillUserProperty(nil), w.UserProperties...)
	}
	return &cp
}

func willToWire(w *WillRecord) *willWire {
	if w == nil {
		return nil
	}
	return &willWire{
		Username:         w.Username,
		Topic:            w.Topic,
		Payload:          append([]byte(nil), w.Payload...),
		QoS:              w.QoS,
		Retain:           w.Retain,
		DelayIntervalSec: w.DelayIntervalSec,
		PayloadFormat:    w.PayloadFormat,
		HasPayloadFormat: w.HasPayloadFormat,
		ContentType:      w.ContentType,
		ResponseTopic:    w.ResponseTopic,
		CorrelationData:  append([]byte(nil), w.CorrelationData...),
		MessageExpirySec: w.MessageExpirySec,
		HasMessageExpiry: w.HasMessageExpiry,
		UserProperties:   willUserPropertiesToWire(w.UserProperties),
	}
}

func willFromWire(w *willWire) *WillRecord {
	if w == nil {
		return nil
	}
	return &WillRecord{
		Username:         w.Username,
		Topic:            w.Topic,
		Payload:          append([]byte(nil), w.Payload...),
		QoS:              w.QoS,
		Retain:           w.Retain,
		DelayIntervalSec: w.DelayIntervalSec,
		PayloadFormat:    w.PayloadFormat,
		HasPayloadFormat: w.HasPayloadFormat,
		ContentType:      w.ContentType,
		ResponseTopic:    w.ResponseTopic,
		CorrelationData:  append([]byte(nil), w.CorrelationData...),
		MessageExpirySec: w.MessageExpirySec,
		HasMessageExpiry: w.HasMessageExpiry,
		UserProperties:   willUserPropertiesFromWire(w.UserProperties),
	}
}

func willUserPropertiesToWire(in []WillUserProperty) willUserPropertyList {
	if len(in) == 0 {
		return nil
	}
	out := make(willUserPropertyList, len(in))
	for i := range in {
		out[i] = willUserPropertyWire{Key: in[i].Key, Value: in[i].Value}
	}
	return out
}

func willUserPropertiesFromWire(in willUserPropertyList) []WillUserProperty {
	if len(in) == 0 {
		return nil
	}
	out := make([]WillUserProperty, len(in))
	for i := range in {
		out[i] = WillUserProperty{Key: in[i].Key, Value: in[i].Value}
	}
	return out
}

// SubscriptionRecord stores one MQTT subscription belonging to a session.
type SubscriptionRecord struct {
	Filter            string
	QoS               byte
	NoLocal           bool
	RetainAsPublished bool
	RetainHandling    byte
	SubID             uint32
}

func subToWire(s SubscriptionRecord) subscriptionWire {
	return subscriptionWire{
		Filter:            s.Filter,
		QoS:               s.QoS,
		NoLocal:           s.NoLocal,
		RetainAsPublished: s.RetainAsPublished,
		RetainHandling:    s.RetainHandling,
		SubID:             s.SubID,
	}
}

func subFromWire(w subscriptionWire) SubscriptionRecord {
	return SubscriptionRecord{
		Filter:            w.Filter,
		QoS:               w.QoS,
		NoLocal:           w.NoLocal,
		RetainAsPublished: w.RetainAsPublished,
		RetainHandling:    w.RetainHandling,
		SubID:             w.SubID,
	}
}

// SessionRecord is the immutable replicated state of one MQTT client session.
type SessionRecord struct {
	ClientID         string
	OwnerNodeID      uint64
	Epoch            uint64
	QueueGeneration  uint64
	CleanSession     bool
	Connected        bool
	SessionExpiryNS  int64
	DisconnectedAtNS int64
	WillPublishAtNS  int64
	WillPublishing   bool
	WillLeaseUntilNS int64
	WillAttemptID    uint64
	Will             *WillRecord
	Subscriptions    map[string]SubscriptionRecord
	QoS2InboundPIDs  map[uint16]struct{}
	QoS2Outgoing     map[uint16]QoS2OutgoingRecord
	UpdatedAtNS      int64
}

const (
	QoS2OutgoingUnsent  byte = 1
	QoS2OutgoingPublish byte = 2
	QoS2OutgoingPubRel  byte = 3
)

// QoS2OutgoingRecord is an assigned shared-subscription delivery whose QoS 2
// exchange must continue on a resumed persistent session. Publish is an opaque
// MQTT-layer encoding so the replicated state machine need not understand MQTT
// properties.
type QoS2OutgoingRecord struct {
	PacketID     uint16
	Sequence     uint64
	Stage        byte
	SharedFilter string
	ExpiresAtNS  int64
	Publish      []byte
}

func cloneQoS2Outgoing(r QoS2OutgoingRecord) QoS2OutgoingRecord {
	r.Publish = append([]byte(nil), r.Publish...)
	return r
}

func qos2OutgoingRecordBytes(r QoS2OutgoingRecord) int64 {
	return int64(len(r.SharedFilter) + len(r.Publish))
}

func qos2OutgoingSessionBytes(records map[uint16]QoS2OutgoingRecord) int64 {
	var total int64
	for _, record := range records {
		total += qos2OutgoingRecordBytes(record)
	}
	return total
}

func qos2OutgoingToWire(r QoS2OutgoingRecord) qos2OutgoingWire {
	return qos2OutgoingWire(r)
}

func qos2OutgoingFromWire(r qos2OutgoingWire) QoS2OutgoingRecord {
	// The wire decoder already copied Publish out of the encoded input.
	return QoS2OutgoingRecord(r)
}

// RetainedRecord is the immutable replicated state of one retained MQTT message.
type RetainedRecord struct {
	Topic            string
	Payload          []byte
	QoS              byte
	ExpiresAtNS      int64
	PayloadFormat    byte
	HasPayloadFormat bool
	ContentType      string
	ResponseTopic    string
	CorrelationData  []byte
	UpdatedAtNS      int64
	UserProperties   []WillUserProperty
}

func cloneRetained(r *RetainedRecord) *RetainedRecord {
	if r == nil {
		return nil
	}
	cp := *r
	if r.Payload != nil {
		cp.Payload = append([]byte(nil), r.Payload...)
	}
	if r.CorrelationData != nil {
		cp.CorrelationData = append([]byte(nil), r.CorrelationData...)
	}
	cp.UserProperties = append([]WillUserProperty(nil), r.UserProperties...)
	return &cp
}

// retainedRecordBytes returns the deterministic byte footprint accounted against MaxRetainedBytes.
func retainedRecordBytes(r *RetainedRecord) int64 {
	if r == nil {
		return 0
	}
	bytes := int64(len(r.Topic) + len(r.Payload) + len(r.ContentType) + len(r.ResponseTopic) + len(r.CorrelationData))
	for _, property := range r.UserProperties {
		// Include an upper bound for the MessagePack pair wrapper in the
		// retained-byte budget, including pairs with empty strings.
		overhead := msgp.MapHeaderSize + 4 + 2*msgp.StringPrefixSize
		bytes += int64(overhead + len(property.Key) + len(property.Value))
	}
	return bytes
}

// ClaimSessionCmd claims or takes over an MQTT client session on OwnerNodeID.
type ClaimSessionCmd struct {
	ClientID        string
	OwnerNodeID     uint64
	CleanSession    bool
	SessionExpiryNS int64
	Will            *WillRecord
	NowUnixNS       int64
	WillAttemptID   uint64
	// QueueShards and LocalQueueShards place a new session's queue on a
	// shard OwnerNodeID leads, as RabbitMQ's default client-local
	// queue_leader_locator places a queue's leader on the declaring node.
	// LocalQueueShards is strictly increasing; both zero places by epoch alone.
	QueueShards      uint64
	LocalQueueShards []uint64
}

// DisconnectSessionCmd disconnects a session if its epoch matches Epoch.
type DisconnectSessionCmd struct {
	ClientID  string
	Epoch     uint64
	NowUnixNS int64
	ClearWill bool
	// RecoverWill retains an otherwise immediately-expiring session until its
	// stored Will has been published and acknowledged with ClearWill.
	RecoverWill              bool
	ResetWillPublishing      bool
	ReleaseWillPublishing    bool
	WillAttemptID            uint64
	HasSessionExpiryOverride bool
	SessionExpiryNS          int64
}

// SetSubscriptionCmd inserts or updates a subscription on a session.
type SetSubscriptionCmd struct {
	ClientID     string
	Epoch        uint64
	Subscription SubscriptionRecord
	NowUnixNS    int64
}

// RemoveSubscriptionCmd removes a subscription filter from a session.
type RemoveSubscriptionCmd struct {
	ClientID  string
	Epoch     uint64
	Filter    string
	NowUnixNS int64
}

// QoS2InboundCmd records or releases an inbound QoS 2 packet ID for a session.
type QoS2InboundCmd struct {
	ClientID  string
	Epoch     uint64
	PacketID  uint16
	NowUnixNS int64
}

// QoS2OutgoingCmd records, advances, or releases one assigned outgoing QoS 2 exchange.
type QoS2OutgoingCmd struct {
	ClientID  string
	Epoch     uint64
	Record    QoS2OutgoingRecord
	PacketID  uint16
	Stage     byte
	NowUnixNS int64
}

// SetRetainedCmd sets or deletes (when len(Payload) == 0) a retained message.
type SetRetainedCmd struct {
	Topic            string
	Payload          []byte
	QoS              byte
	ExpiresAtNS      int64
	PayloadFormat    byte
	HasPayloadFormat bool
	ContentType      string
	ResponseTopic    string
	CorrelationData  []byte
	NowUnixNS        int64
	UserProperties   []WillUserProperty
}

// ExpireCmd deterministically evicts expired retained messages and expired disconnected sessions.
type ExpireCmd struct {
	NowUnixNS int64
}

// SetEphemeralCmd sets or clears NodeID's "has ephemeral subscribers" flag.
type SetEphemeralCmd struct {
	NodeID uint64
	Active bool
}

// Command is a single Raft-replicated MQTT state machine mutation.
type Command struct {
	Op                  Op
	ClaimSession        *ClaimSessionCmd
	DisconnectSession   *DisconnectSessionCmd
	SetSubscription     *SetSubscriptionCmd
	RemoveSubscription  *RemoveSubscriptionCmd
	RecordQoS2Inbound   *QoS2InboundCmd
	ReleaseQoS2Inbound  *QoS2InboundCmd
	RecordQoS2Outgoing  *QoS2OutgoingCmd
	AdvanceQoS2Outgoing *QoS2OutgoingCmd
	ReleaseQoS2Outgoing *QoS2OutgoingCmd
	SetRetained         *SetRetainedCmd
	Expire              *ExpireCmd
	SetEphemeral        *SetEphemeralCmd
}

// Reply is the encoded result returned by Machine.Apply.
type Reply struct {
	Epoch               uint64
	Error               string
	SessionEpoch        uint64
	QueueGeneration     uint64
	PrevQueueGeneration uint64
	PrevOwnerNodeID     uint64
	PrevEpoch           uint64
	PrevConnected       bool
	SessionPresent      bool
	SessionDeleted      bool
	Fenced              bool
	Duplicate           bool
	ExpiredSessions     uint32
	ExpiredRetained     uint32
	Subscriptions       []SubscriptionRecord
	QoS2InboundPIDs     []uint16
	QoS2Outgoing        []QoS2OutgoingRecord
	ExpiredQueues       []QueueIdentity
	Will                *WillRecord
	WillPublishAtNS     int64
	WillRequired        bool
	WillAttemptID       uint64
}

// QueueIdentity identifies the durable offline queue owned by one logical
// session. Generation zero is reserved for snapshots written before queue
// fencing and therefore names the legacy client-ID queue.
type QueueIdentity struct {
	ClientID   string
	Generation uint64
}

// ChangeKind classifies committed state changes delivered to Machine's onChange callback.
type ChangeKind uint8

const (
	ChangeSessionClaimed ChangeKind = iota + 1
	ChangeSessionDisconnected
	ChangeSubscriptionSet
	ChangeSubscriptionRemoved
	ChangeQoS2Recorded
	ChangeQoS2Released
	ChangeRetainedSet
	ChangeRetainedDeleted
	ChangeExpired
	ChangeRestore
	ChangeEphemeral
)

// ChangeEvent describes a committed mutation or snapshot restore on Machine.
type ChangeEvent struct {
	Kind           ChangeKind
	Epoch          uint64
	SessionEpoch   uint64
	ClientID       string
	Topic          string
	Retained       *RetainedRecord
	ExpiredTopics  []string
	ExpiredClients []string
}

func encodeWire(m msgp.Marshaler) ([]byte, error) {
	return m.MarshalMsg(nil)
}

func decodeWire(raw []byte, m msgp.Unmarshaler) error {
	rest, err := m.UnmarshalMsg(raw)
	if err != nil {
		return err
	}
	if len(rest) != 0 {
		return ErrTrailingBytes
	}
	return nil
}

// EncodeCommand serializes a Command using bounded msgp wire format.
func EncodeCommand(cmd Command) ([]byte, error) {
	w := commandWire{Op: uint8(cmd.Op)}
	switch cmd.Op {
	case OpClaimSession:
		if cmd.ClaimSession == nil {
			return nil, fmt.Errorf("%w: missing ClaimSession payload", ErrInvalidCommand)
		}
		c := cmd.ClaimSession
		w.ClaimSession = &claimSessionWire{
			ClientID:         c.ClientID,
			OwnerNodeID:      c.OwnerNodeID,
			CleanSession:     c.CleanSession,
			SessionExpiryNS:  c.SessionExpiryNS,
			Will:             willToWire(c.Will),
			NowUnixNS:        c.NowUnixNS,
			WillAttemptID:    c.WillAttemptID,
			QueueShards:      c.QueueShards,
			LocalQueueShards: c.LocalQueueShards,
		}
	case OpDisconnectSession:
		if cmd.DisconnectSession == nil {
			return nil, fmt.Errorf("%w: missing DisconnectSession payload", ErrInvalidCommand)
		}
		d := cmd.DisconnectSession
		w.DisconnectSession = &disconnectSessionWire{
			ClientID:                 d.ClientID,
			Epoch:                    d.Epoch,
			NowUnixNS:                d.NowUnixNS,
			ClearWill:                d.ClearWill,
			RecoverWill:              d.RecoverWill,
			ResetWillPublishing:      d.ResetWillPublishing,
			ReleaseWillPublishing:    d.ReleaseWillPublishing,
			WillAttemptID:            d.WillAttemptID,
			HasSessionExpiryOverride: d.HasSessionExpiryOverride,
			SessionExpiryNS:          d.SessionExpiryNS,
		}
	case OpSetSubscription:
		if cmd.SetSubscription == nil {
			return nil, fmt.Errorf("%w: missing SetSubscription payload", ErrInvalidCommand)
		}
		s := cmd.SetSubscription
		w.SetSubscription = &setSubscriptionWire{
			ClientID:     s.ClientID,
			Epoch:        s.Epoch,
			Subscription: subToWire(s.Subscription),
			NowUnixNS:    s.NowUnixNS,
		}
	case OpRemoveSubscription:
		if cmd.RemoveSubscription == nil {
			return nil, fmt.Errorf("%w: missing RemoveSubscription payload", ErrInvalidCommand)
		}
		r := cmd.RemoveSubscription
		w.RemoveSubscription = &removeSubscriptionWire{
			ClientID:  r.ClientID,
			Epoch:     r.Epoch,
			Filter:    r.Filter,
			NowUnixNS: r.NowUnixNS,
		}
	case OpRecordQoS2Inbound:
		if cmd.RecordQoS2Inbound == nil {
			return nil, fmt.Errorf("%w: missing RecordQoS2Inbound payload", ErrInvalidCommand)
		}
		q := cmd.RecordQoS2Inbound
		w.RecordQoS2Inbound = &qos2InboundWire{
			ClientID:  q.ClientID,
			Epoch:     q.Epoch,
			PacketID:  q.PacketID,
			NowUnixNS: q.NowUnixNS,
		}
	case OpReleaseQoS2Inbound:
		if cmd.ReleaseQoS2Inbound == nil {
			return nil, fmt.Errorf("%w: missing ReleaseQoS2Inbound payload", ErrInvalidCommand)
		}
		q := cmd.ReleaseQoS2Inbound
		w.ReleaseQoS2Inbound = &qos2InboundWire{
			ClientID:  q.ClientID,
			Epoch:     q.Epoch,
			PacketID:  q.PacketID,
			NowUnixNS: q.NowUnixNS,
		}
	case OpRecordQoS2Outgoing:
		if cmd.RecordQoS2Outgoing == nil {
			return nil, fmt.Errorf("%w: missing RecordQoS2Outgoing payload", ErrInvalidCommand)
		}
		q := cmd.RecordQoS2Outgoing
		r := qos2OutgoingToWire(q.Record)
		w.RecordQoS2Outgoing = &qos2OutgoingCmdWire{ClientID: q.ClientID, Epoch: q.Epoch, Record: &r, NowUnixNS: q.NowUnixNS}
	case OpAdvanceQoS2Outgoing:
		if cmd.AdvanceQoS2Outgoing == nil {
			return nil, fmt.Errorf("%w: missing AdvanceQoS2Outgoing payload", ErrInvalidCommand)
		}
		q := cmd.AdvanceQoS2Outgoing
		w.AdvanceQoS2Outgoing = &qos2OutgoingCmdWire{
			ClientID:  q.ClientID,
			Epoch:     q.Epoch,
			PacketID:  q.PacketID,
			Stage:     q.Stage,
			NowUnixNS: q.NowUnixNS,
		}
	case OpReleaseQoS2Outgoing:
		if cmd.ReleaseQoS2Outgoing == nil {
			return nil, fmt.Errorf("%w: missing ReleaseQoS2Outgoing payload", ErrInvalidCommand)
		}
		q := cmd.ReleaseQoS2Outgoing
		w.ReleaseQoS2Outgoing = &qos2OutgoingCmdWire{ClientID: q.ClientID, Epoch: q.Epoch, PacketID: q.PacketID, NowUnixNS: q.NowUnixNS}
	case OpSetRetained:
		if cmd.SetRetained == nil {
			return nil, fmt.Errorf("%w: missing SetRetained payload", ErrInvalidCommand)
		}
		r := cmd.SetRetained
		w.SetRetained = &setRetainedWire{
			Topic:            r.Topic,
			Payload:          r.Payload,
			QoS:              r.QoS,
			ExpiresAtNS:      r.ExpiresAtNS,
			PayloadFormat:    r.PayloadFormat,
			HasPayloadFormat: r.HasPayloadFormat,
			ContentType:      r.ContentType,
			ResponseTopic:    r.ResponseTopic,
			CorrelationData:  r.CorrelationData,
			UserProperties:   willUserPropertiesToWire(r.UserProperties),
			NowUnixNS:        r.NowUnixNS,
		}
	case OpExpire:
		if cmd.Expire == nil {
			return nil, fmt.Errorf("%w: missing Expire payload", ErrInvalidCommand)
		}
		w.Expire = &expireWire{NowUnixNS: cmd.Expire.NowUnixNS}
	case OpSetEphemeral:
		if cmd.SetEphemeral == nil || cmd.SetEphemeral.NodeID == 0 {
			return nil, fmt.Errorf("%w: missing SetEphemeral payload", ErrInvalidCommand)
		}
		w.SetEphemeral = &setEphemeralWire{NodeID: cmd.SetEphemeral.NodeID, Active: cmd.SetEphemeral.Active}
	case OpRecoveryFence:
		// No payload.
	default:
		return nil, fmt.Errorf("%w: unknown op %d", ErrInvalidCommand, cmd.Op)
	}
	raw, err := encodeWire(&w)
	if err != nil {
		return nil, err
	}
	if len(raw) > MaxCommandBytes {
		return nil, fmt.Errorf("%w: command size %d exceeds limit %d", ErrInvalidCommand, len(raw), MaxCommandBytes)
	}
	return raw, nil
}

// DecodeCommand deserializes a bounded msgp Command.
func DecodeCommand(raw []byte) (Command, error) {
	if len(raw) == 0 || len(raw) > MaxCommandBytes {
		return Command{}, fmt.Errorf("%w: invalid command length %d", ErrInvalidCommand, len(raw))
	}
	var w commandWire
	if err := decodeWire(raw, &w); err != nil {
		return Command{}, fmt.Errorf("%w: %v", ErrInvalidCommand, err)
	}
	cmd := Command{Op: Op(w.Op)}
	switch cmd.Op {
	case OpClaimSession:
		if w.ClaimSession == nil {
			return Command{}, fmt.Errorf("%w: missing ClaimSession payload", ErrInvalidCommand)
		}
		c := w.ClaimSession
		cmd.ClaimSession = &ClaimSessionCmd{
			ClientID:         c.ClientID,
			OwnerNodeID:      c.OwnerNodeID,
			CleanSession:     c.CleanSession,
			SessionExpiryNS:  c.SessionExpiryNS,
			Will:             willFromWire(c.Will),
			NowUnixNS:        c.NowUnixNS,
			WillAttemptID:    c.WillAttemptID,
			QueueShards:      c.QueueShards,
			LocalQueueShards: c.LocalQueueShards,
		}
	case OpDisconnectSession:
		if w.DisconnectSession == nil {
			return Command{}, fmt.Errorf("%w: missing DisconnectSession payload", ErrInvalidCommand)
		}
		d := w.DisconnectSession
		cmd.DisconnectSession = &DisconnectSessionCmd{
			ClientID:                 d.ClientID,
			Epoch:                    d.Epoch,
			NowUnixNS:                d.NowUnixNS,
			ClearWill:                d.ClearWill,
			RecoverWill:              d.RecoverWill,
			ResetWillPublishing:      d.ResetWillPublishing,
			ReleaseWillPublishing:    d.ReleaseWillPublishing,
			WillAttemptID:            d.WillAttemptID,
			HasSessionExpiryOverride: d.HasSessionExpiryOverride,
			SessionExpiryNS:          d.SessionExpiryNS,
		}
	case OpSetSubscription:
		if w.SetSubscription == nil {
			return Command{}, fmt.Errorf("%w: missing SetSubscription payload", ErrInvalidCommand)
		}
		s := w.SetSubscription
		cmd.SetSubscription = &SetSubscriptionCmd{
			ClientID:     s.ClientID,
			Epoch:        s.Epoch,
			Subscription: subFromWire(s.Subscription),
			NowUnixNS:    s.NowUnixNS,
		}
	case OpRemoveSubscription:
		if w.RemoveSubscription == nil {
			return Command{}, fmt.Errorf("%w: missing RemoveSubscription payload", ErrInvalidCommand)
		}
		r := w.RemoveSubscription
		cmd.RemoveSubscription = &RemoveSubscriptionCmd{
			ClientID:  r.ClientID,
			Epoch:     r.Epoch,
			Filter:    r.Filter,
			NowUnixNS: r.NowUnixNS,
		}
	case OpRecordQoS2Inbound:
		if w.RecordQoS2Inbound == nil {
			return Command{}, fmt.Errorf("%w: missing RecordQoS2Inbound payload", ErrInvalidCommand)
		}
		q := w.RecordQoS2Inbound
		cmd.RecordQoS2Inbound = &QoS2InboundCmd{
			ClientID:  q.ClientID,
			Epoch:     q.Epoch,
			PacketID:  q.PacketID,
			NowUnixNS: q.NowUnixNS,
		}
	case OpReleaseQoS2Inbound:
		if w.ReleaseQoS2Inbound == nil {
			return Command{}, fmt.Errorf("%w: missing ReleaseQoS2Inbound payload", ErrInvalidCommand)
		}
		q := w.ReleaseQoS2Inbound
		cmd.ReleaseQoS2Inbound = &QoS2InboundCmd{
			ClientID:  q.ClientID,
			Epoch:     q.Epoch,
			PacketID:  q.PacketID,
			NowUnixNS: q.NowUnixNS,
		}
	case OpRecordQoS2Outgoing:
		if w.RecordQoS2Outgoing == nil || w.RecordQoS2Outgoing.Record == nil {
			return Command{}, fmt.Errorf("%w: missing RecordQoS2Outgoing payload", ErrInvalidCommand)
		}
		q := w.RecordQoS2Outgoing
		cmd.RecordQoS2Outgoing = &QoS2OutgoingCmd{
			ClientID:  q.ClientID,
			Epoch:     q.Epoch,
			Record:    qos2OutgoingFromWire(*q.Record),
			NowUnixNS: q.NowUnixNS,
		}
	case OpAdvanceQoS2Outgoing:
		if w.AdvanceQoS2Outgoing == nil {
			return Command{}, fmt.Errorf("%w: missing AdvanceQoS2Outgoing payload", ErrInvalidCommand)
		}
		q := w.AdvanceQoS2Outgoing
		cmd.AdvanceQoS2Outgoing = &QoS2OutgoingCmd{
			ClientID:  q.ClientID,
			Epoch:     q.Epoch,
			PacketID:  q.PacketID,
			Stage:     q.Stage,
			NowUnixNS: q.NowUnixNS,
		}
	case OpReleaseQoS2Outgoing:
		if w.ReleaseQoS2Outgoing == nil {
			return Command{}, fmt.Errorf("%w: missing ReleaseQoS2Outgoing payload", ErrInvalidCommand)
		}
		q := w.ReleaseQoS2Outgoing
		cmd.ReleaseQoS2Outgoing = &QoS2OutgoingCmd{ClientID: q.ClientID, Epoch: q.Epoch, PacketID: q.PacketID, NowUnixNS: q.NowUnixNS}
	case OpSetRetained:
		if w.SetRetained == nil {
			return Command{}, fmt.Errorf("%w: missing SetRetained payload", ErrInvalidCommand)
		}
		r := w.SetRetained
		cmd.SetRetained = &SetRetainedCmd{
			Topic:            r.Topic,
			Payload:          r.Payload,
			QoS:              r.QoS,
			ExpiresAtNS:      r.ExpiresAtNS,
			PayloadFormat:    r.PayloadFormat,
			HasPayloadFormat: r.HasPayloadFormat,
			ContentType:      r.ContentType,
			ResponseTopic:    r.ResponseTopic,
			CorrelationData:  r.CorrelationData,
			UserProperties:   willUserPropertiesFromWire(r.UserProperties),
			NowUnixNS:        r.NowUnixNS,
		}
	case OpExpire:
		if w.Expire == nil {
			return Command{}, fmt.Errorf("%w: missing Expire payload", ErrInvalidCommand)
		}
		cmd.Expire = &ExpireCmd{NowUnixNS: w.Expire.NowUnixNS}
	case OpSetEphemeral:
		if w.SetEphemeral == nil || w.SetEphemeral.NodeID == 0 {
			return Command{}, fmt.Errorf("%w: missing SetEphemeral payload", ErrInvalidCommand)
		}
		cmd.SetEphemeral = &SetEphemeralCmd{NodeID: w.SetEphemeral.NodeID, Active: w.SetEphemeral.Active}
	case OpRecoveryFence:
		// No payload.
	default:
		return Command{}, fmt.Errorf("%w: unknown op %d", ErrInvalidCommand, cmd.Op)
	}
	return cmd, nil
}

// EncodeReply serializes a Reply to bounded msgp wire format.
func EncodeReply(r Reply) []byte {
	var subs subscriptionList
	if len(r.Subscriptions) > 0 {
		subs = make(subscriptionList, len(r.Subscriptions))
		for i, sub := range r.Subscriptions {
			subs[i] = subToWire(sub)
		}
	}
	var pids uint16List
	if len(r.QoS2InboundPIDs) > 0 {
		pids = append(uint16List(nil), r.QoS2InboundPIDs...)
	}
	var outgoing qos2OutgoingList
	if len(r.QoS2Outgoing) > 0 {
		outgoing = make(qos2OutgoingList, len(r.QoS2Outgoing))
		for i, record := range r.QoS2Outgoing {
			outgoing[i] = qos2OutgoingToWire(record)
		}
	}
	var expiredQueues queueIdentityList
	if len(r.ExpiredQueues) > 0 {
		expiredQueues = make(queueIdentityList, len(r.ExpiredQueues))
		for i, q := range r.ExpiredQueues {
			expiredQueues[i] = queueIdentityWire(q)
		}
	}
	w := replyWire{
		Epoch:               r.Epoch,
		Error:               r.Error,
		SessionEpoch:        r.SessionEpoch,
		QueueGeneration:     r.QueueGeneration,
		PrevQueueGeneration: r.PrevQueueGeneration,
		PrevOwnerNodeID:     r.PrevOwnerNodeID,
		PrevEpoch:           r.PrevEpoch,
		PrevConnected:       r.PrevConnected,
		SessionPresent:      r.SessionPresent,
		SessionDeleted:      r.SessionDeleted,
		Fenced:              r.Fenced,
		Duplicate:           r.Duplicate,
		ExpiredSessions:     r.ExpiredSessions,
		ExpiredRetained:     r.ExpiredRetained,
		Subscriptions:       subs,
		QoS2InboundPIDs:     pids,
		QoS2Outgoing:        outgoing,
		ExpiredQueues:       expiredQueues,
		Will:                willToWire(r.Will),
		WillPublishAtNS:     r.WillPublishAtNS,
		WillRequired:        r.WillRequired,
		WillAttemptID:       r.WillAttemptID,
	}
	raw, err := encodeWire(&w)
	if err != nil {
		// replyWire only holds primitives, strings, and bounded slices; MarshalMsg cannot fail.
		panic(fmt.Sprintf("clustermqtt: encode reply: %v", err))
	}
	return raw
}

// DecodeReply deserializes a Reply from bounded msgp wire format.
func DecodeReply(raw []byte) (Reply, error) {
	var w replyWire
	if err := decodeWire(raw, &w); err != nil {
		return Reply{}, err
	}
	var subs []SubscriptionRecord
	if len(w.Subscriptions) > 0 {
		subs = make([]SubscriptionRecord, len(w.Subscriptions))
		for i, subW := range w.Subscriptions {
			subs[i] = subFromWire(subW)
		}
	}
	var pids []uint16
	if len(w.QoS2InboundPIDs) > 0 {
		pids = append([]uint16(nil), w.QoS2InboundPIDs...)
	}
	var outgoing []QoS2OutgoingRecord
	if len(w.QoS2Outgoing) > 0 {
		outgoing = make([]QoS2OutgoingRecord, len(w.QoS2Outgoing))
		for i, record := range w.QoS2Outgoing {
			outgoing[i] = qos2OutgoingFromWire(record)
		}
	}
	var expiredQueues []QueueIdentity
	if len(w.ExpiredQueues) > 0 {
		expiredQueues = make([]QueueIdentity, len(w.ExpiredQueues))
		for i, q := range w.ExpiredQueues {
			expiredQueues[i] = QueueIdentity(q)
		}
	}
	return Reply{
		Epoch:               w.Epoch,
		Error:               w.Error,
		SessionEpoch:        w.SessionEpoch,
		QueueGeneration:     w.QueueGeneration,
		PrevQueueGeneration: w.PrevQueueGeneration,
		PrevOwnerNodeID:     w.PrevOwnerNodeID,
		PrevEpoch:           w.PrevEpoch,
		PrevConnected:       w.PrevConnected,
		SessionPresent:      w.SessionPresent,
		SessionDeleted:      w.SessionDeleted,
		Fenced:              w.Fenced,
		Duplicate:           w.Duplicate,
		ExpiredSessions:     w.ExpiredSessions,
		ExpiredRetained:     w.ExpiredRetained,
		Subscriptions:       subs,
		QoS2InboundPIDs:     pids,
		QoS2Outgoing:        outgoing,
		ExpiredQueues:       expiredQueues,
		Will:                willFromWire(w.Will),
		WillPublishAtNS:     w.WillPublishAtNS,
		WillRequired:        w.WillRequired,
		WillAttemptID:       w.WillAttemptID,
	}, nil
}
