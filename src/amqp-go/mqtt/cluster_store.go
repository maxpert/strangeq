package mqtt

import (
	"context"
	"errors"
	"fmt"
	"sync/atomic"
	"time"

	"github.com/maxpert/amqp-go/internal/clustermqtt"
)

// Offline queue naming prefixes for durable clusterqueue-backed MQTT queues.
const (
	OfflineSessionQueuePrefix = "\x00mqtt.session."
	SharedSubQueuePrefix      = "\x00mqtt.share."
)

var (
	ErrClusterStoreConfig = errors.New("mqtt: cluster store requires machine and submitter")
	ErrOfflineStoreNil    = errors.New("mqtt: offline queue store is not configured")
	ErrInvalidTopic       = errors.New("mqtt: invalid topic name")
	ErrInvalidSharedSub   = errors.New("mqtt: invalid shared subscription")
)

// OfflineSessionQueueName returns the internal durable queue name backing a
// persistent MQTT client session's offline QoS 1/2 messages.
func OfflineSessionQueueName(clientID string) string {
	return OfflineSessionQueuePrefix + clientID
}

// SharedSubQueueName returns the internal durable queue name backing an MQTT 5.0
// shared subscription group ($share/{shareName}/{filter}).
func SharedSubQueueName(shareName, filter string) string {
	return SharedSubQueuePrefix + shareName + "." + filter
}

// MQTTSubmitter proposes encoded clustermqtt commands to the MQTT Raft group.
// Satisfied directly by *cluster.Node.
type MQTTSubmitter interface {
	SubmitMQTT(ctx context.Context, cmd []byte) ([]byte, error)
}

// OfflineMessage represents a single QoS 1/2 PUBLISH persisted for an offline
// persistent MQTT session or a shared subscription group.
type OfflineMessage struct {
	Topic           string
	Payload         []byte
	QoS             byte
	Retain          bool
	Properties      Properties
	ExpiresAtUnixNS int64
}

// OfflineQueueStore abstracts the durable clusterqueue / ClusterBroker backend
// used for MQTT offline session queues (\x00mqtt.session.<clientID>) and shared
// subscription queues (\x00mqtt.share.<group>.<filter>).
type OfflineQueueStore interface {
	EnsureQueue(ctx context.Context, queueName string, args map[string]any) error
	DeleteQueue(ctx context.Context, queueName string) error
	Enqueue(ctx context.Context, queueName string, msg OfflineMessage, ttl time.Duration) error
	Drain(ctx context.Context, queueName string, maxCount int) ([]OfflineMessage, error)
}

// ClaimSessionRequest describes a client CONNECT session claim on this node.
type ClaimSessionRequest struct {
	ClientID        string
	CleanSession    bool
	SessionExpiryNS int64
	Will            *clustermqtt.WillRecord
	NowUnixNS       int64
}

// ClaimSessionResult returns the committed session epoch, takeover metadata,
// and any restored persistent session state.
type ClaimSessionResult struct {
	Epoch           uint64
	PrevOwnerNodeID uint64
	PrevEpoch       uint64
	PrevConnected   bool
	SessionPresent  bool
	Subscriptions   map[string]clustermqtt.SubscriptionRecord
	QoS2InboundPIDs map[uint16]struct{}
}

// DisconnectRequest describes a client disconnect fenced by Epoch.
type DisconnectRequest struct {
	ClientID                 string
	Epoch                    uint64
	CleanSession             bool
	ClearWill                bool
	HasSessionExpiryOverride bool
	SessionExpiryNS          int64
	NowUnixNS                int64
}

// PersistentSessionStore is the clean persistence boundary for clustered MQTT
// sessions, retained messages, and offline QoS 1/2 queues.
type PersistentSessionStore interface {
	ClaimSession(ctx context.Context, req ClaimSessionRequest) (ClaimSessionResult, error)
	Disconnect(ctx context.Context, req DisconnectRequest) (fenced bool, err error)
	SaveSubscription(ctx context.Context, clientID string, epoch uint64, sub clustermqtt.SubscriptionRecord, nowUnixNS int64) (fenced bool, err error)
	RemoveSubscription(ctx context.Context, clientID string, epoch uint64, filter string, nowUnixNS int64) (fenced bool, err error)
	RecordQoS2Inbound(ctx context.Context, clientID string, epoch uint64, packetID uint16, nowUnixNS int64) (duplicate, fenced bool, err error)
	ReleaseQoS2Inbound(ctx context.Context, clientID string, epoch uint64, packetID uint16, nowUnixNS int64) (fenced bool, err error)
	EnqueueOffline(ctx context.Context, clientID string, msg OfflineMessage) error
	DrainOffline(ctx context.Context, clientID string, maxCount int) ([]OfflineMessage, error)
	EnqueueShared(ctx context.Context, shareName, filter string, msg OfflineMessage) error
	DrainShared(ctx context.Context, shareName, filter string, maxCount int) ([]OfflineMessage, error)
	SetRetained(ctx context.Context, msg RetainedMessage) error
	MatchRetained(filter string, nowUnixNS int64) []RetainedMessage
	GetRetained(topic string, nowUnixNS int64) (RetainedMessage, bool)
	Expire(ctx context.Context, nowUnixNS int64) (expiredSessions, expiredRetained uint32, err error)
	Session(clientID string) (*clustermqtt.SessionRecord, bool)
}

// Compile-time check that ClusterSessionStore satisfies PersistentSessionStore.
var _ PersistentSessionStore = (*ClusterSessionStore)(nil)

// ClusterStoreConfig configures a ClusterSessionStore.
type ClusterStoreConfig struct {
	NodeID            uint64
	Machine           *clustermqtt.Machine
	Submitter         MQTTSubmitter
	OfflineQueues     OfflineQueueStore
	DefaultMessageTTL time.Duration
	Now               func() time.Time
}

// ClusterSessionStore wraps clustermqtt.Machine, an MQTTSubmitter, an optional
// OfflineQueueStore, and a local in-memory RetainedStore trie synced via OnChange
// for 0-RTT wildcard SUBSCRIBE queries.
type ClusterSessionStore struct {
	nodeID            uint64
	machine           *clustermqtt.Machine
	submitter         MQTTSubmitter
	offline           OfflineQueueStore
	defaultMessageTTL time.Duration
	now               func() time.Time

	retained atomic.Pointer[RetainedStore]
}

// NewClusterSessionStore creates a ClusterSessionStore and hydrates its local
// retained-message trie from the current Machine snapshot.
func NewClusterSessionStore(cfg ClusterStoreConfig) (*ClusterSessionStore, error) {
	if cfg.Machine == nil || cfg.Submitter == nil {
		return nil, ErrClusterStoreConfig
	}
	if cfg.Now == nil {
		cfg.Now = time.Now
	}
	s := &ClusterSessionStore{
		nodeID:            cfg.NodeID,
		machine:           cfg.Machine,
		submitter:         cfg.Submitter,
		offline:           cfg.OfflineQueues,
		defaultMessageTTL: cfg.DefaultMessageTTL,
		now:               cfg.Now,
	}
	s.rebuildRetainedTrie()
	return s, nil
}

// OnChange keeps the local RetainedStore trie synchronized with committed Raft
// mutations and snapshot restores. Install it via node.SetMQTTOnChange(store.OnChange).
// It runs on the Raft apply goroutine and never blocks on I/O.
func (s *ClusterSessionStore) OnChange(ev clustermqtt.ChangeEvent) {
	switch ev.Kind {
	case clustermqtt.ChangeRetainedSet:
		if ev.Retained != nil {
			s.retained.Load().Set(ev.Topic, retainedRecordToMessage(ev.Retained))
		}
	case clustermqtt.ChangeRetainedDeleted:
		s.retained.Load().Delete(ev.Topic)
	case clustermqtt.ChangeExpired:
		rs := s.retained.Load()
		for _, topic := range ev.ExpiredTopics {
			rs.Delete(topic)
		}
	case clustermqtt.ChangeRestore:
		s.rebuildRetainedTrie()
	}
}

func (s *ClusterSessionStore) rebuildRetainedTrie() {
	rs := NewRetainedStore()
	view := s.machine.View()
	if view != nil {
		for _, rec := range view.Retained {
			rs.Set(rec.Topic, retainedRecordToMessage(rec))
		}
	}
	s.retained.Store(rs)
}

func retainedRecordToMessage(rec *clustermqtt.RetainedRecord) RetainedMessage {
	var props Properties
	if rec.HasPayloadFormat {
		pf := rec.PayloadFormat
		props.PayloadFormatIndicator = &pf
	}
	props.ContentType = rec.ContentType
	props.ResponseTopic = rec.ResponseTopic
	if len(rec.CorrelationData) > 0 {
		props.CorrelationData = append([]byte(nil), rec.CorrelationData...)
	}
	return RetainedMessage{
		Topic:           rec.Topic,
		Payload:         append([]byte(nil), rec.Payload...),
		QoS:             rec.QoS,
		Properties:      props,
		TimestampUnixNS: rec.UpdatedAtNS,
		ExpiresAtUnixNS: rec.ExpiresAtNS,
	}
}

func (s *ClusterSessionStore) submit(ctx context.Context, cmd clustermqtt.Command) (clustermqtt.Reply, error) {
	raw, err := clustermqtt.EncodeCommand(cmd)
	if err != nil {
		return clustermqtt.Reply{}, err
	}
	out, err := s.submitter.SubmitMQTT(ctx, raw)
	if err != nil {
		return clustermqtt.Reply{}, err
	}
	rep, err := clustermqtt.DecodeReply(out)
	if err != nil {
		return clustermqtt.Reply{}, err
	}
	if rep.Error != "" {
		return rep, errors.New(rep.Error)
	}
	return rep, nil
}

func (s *ClusterSessionStore) nowNS(override int64) int64 {
	if override > 0 {
		return override
	}
	return s.now().UnixNano()
}

// ClaimSession atomically claims or takes over a client session in Raft,
// returning previous ownership info (for cross-node takeover without firing LWT)
// and managing the durable offline session queue when OfflineQueues is configured.
func (s *ClusterSessionStore) ClaimSession(ctx context.Context, req ClaimSessionRequest) (ClaimSessionResult, error) {
	nowNS := s.nowNS(req.NowUnixNS)
	rep, err := s.submit(ctx, clustermqtt.Command{
		Op: clustermqtt.OpClaimSession,
		ClaimSession: &clustermqtt.ClaimSessionCmd{
			ClientID:        req.ClientID,
			OwnerNodeID:     s.nodeID,
			CleanSession:    req.CleanSession,
			SessionExpiryNS: req.SessionExpiryNS,
			Will:            req.Will,
			NowUnixNS:       nowNS,
		},
	})
	if err != nil {
		return ClaimSessionResult{}, err
	}

	res := ClaimSessionResult{
		Epoch:           rep.SessionEpoch,
		PrevOwnerNodeID: rep.PrevOwnerNodeID,
		PrevEpoch:       rep.PrevEpoch,
		PrevConnected:   rep.PrevConnected,
		SessionPresent:  rep.SessionPresent,
	}
	if len(rep.Subscriptions) > 0 {
		res.Subscriptions = make(map[string]clustermqtt.SubscriptionRecord, len(rep.Subscriptions))
		for _, sub := range rep.Subscriptions {
			res.Subscriptions[sub.Filter] = sub
		}
	}
	if len(rep.QoS2InboundPIDs) > 0 {
		res.QoS2InboundPIDs = make(map[uint16]struct{}, len(rep.QoS2InboundPIDs))
		for _, pid := range rep.QoS2InboundPIDs {
			res.QoS2InboundPIDs[pid] = struct{}{}
		}
	}

	if s.offline != nil {
		qName := OfflineSessionQueueName(req.ClientID)
		var offlineErr error
		if req.CleanSession {
			if err := s.offline.DeleteQueue(ctx, qName); err != nil {
				offlineErr = fmt.Errorf("mqtt: delete clean-session offline queue: %w", err)
			}
		} else {
			args := s.offlineQueueArgs(req.SessionExpiryNS)
			if err := s.offline.EnsureQueue(ctx, qName, args); err != nil {
				offlineErr = fmt.Errorf("mqtt: ensure offline queue: %w", err)
			}
		}
		if offlineErr != nil {
			// Best-effort fenced rollback so the session is not stranded as Connected=true.
			// Still return res (with res.Epoch = rep.SessionEpoch) so callers know the committed epoch.
			rollbackCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
			defer cancel()
			_, _ = s.submit(rollbackCtx, clustermqtt.Command{
				Op: clustermqtt.OpDisconnectSession,
				DisconnectSession: &clustermqtt.DisconnectSessionCmd{
					ClientID:  req.ClientID,
					Epoch:     rep.SessionEpoch,
					NowUnixNS: nowNS,
					ClearWill: true,
				},
			})
			return res, offlineErr
		}
	}

	return res, nil
}

func (s *ClusterSessionStore) offlineQueueArgs(sessionExpiryNS int64) map[string]any {
	args := make(map[string]any, 2)
	if sessionExpiryNS > 0 {
		expMS := sessionExpiryNS / int64(time.Millisecond)
		if expMS <= 0 {
			expMS = 1
		}
		args["x-expires"] = expMS
	}
	if s.defaultMessageTTL > 0 {
		args["x-message-ttl"] = s.defaultMessageTTL.Milliseconds()
	}
	return args
}

// Disconnect marks a session disconnected (or deletes it if clean) fenced by Epoch.
// If another node has already taken over the session, fenced=true is returned and
// no state is mutated (preventing stale LWT or queue deletion).
func (s *ClusterSessionStore) Disconnect(ctx context.Context, req DisconnectRequest) (bool, error) {
	rep, err := s.submit(ctx, clustermqtt.Command{
		Op: clustermqtt.OpDisconnectSession,
		DisconnectSession: &clustermqtt.DisconnectSessionCmd{
			ClientID:                 req.ClientID,
			Epoch:                    req.Epoch,
			NowUnixNS:                s.nowNS(req.NowUnixNS),
			ClearWill:                req.ClearWill,
			HasSessionExpiryOverride: req.HasSessionExpiryOverride,
			SessionExpiryNS:          req.SessionExpiryNS,
		},
	})
	if err != nil {
		return false, err
	}
	if rep.Fenced {
		return true, nil
	}
	if s.offline != nil && rep.SessionDeleted {
		_ = s.offline.DeleteQueue(ctx, OfflineSessionQueueName(req.ClientID))
	}
	return false, nil
}

// SaveSubscription persists a session subscription in Raft, fenced by epoch.
func (s *ClusterSessionStore) SaveSubscription(ctx context.Context, clientID string, epoch uint64, sub clustermqtt.SubscriptionRecord, nowUnixNS int64) (bool, error) {
	rep, err := s.submit(ctx, clustermqtt.Command{
		Op: clustermqtt.OpSetSubscription,
		SetSubscription: &clustermqtt.SetSubscriptionCmd{
			ClientID:     clientID,
			Epoch:        epoch,
			Subscription: sub,
			NowUnixNS:    s.nowNS(nowUnixNS),
		},
	})
	if err != nil {
		return false, err
	}
	return rep.Fenced, nil
}

// RemoveSubscription removes a session subscription in Raft, fenced by epoch.
func (s *ClusterSessionStore) RemoveSubscription(ctx context.Context, clientID string, epoch uint64, filter string, nowUnixNS int64) (bool, error) {
	rep, err := s.submit(ctx, clustermqtt.Command{
		Op: clustermqtt.OpRemoveSubscription,
		RemoveSubscription: &clustermqtt.RemoveSubscriptionCmd{
			ClientID:  clientID,
			Epoch:     epoch,
			Filter:    filter,
			NowUnixNS: s.nowNS(nowUnixNS),
		},
	})
	if err != nil {
		return false, err
	}
	return rep.Fenced, nil
}

// RecordQoS2Inbound records an inbound QoS 2 packet ID in Raft, returning
// (duplicate, fenced, err).
func (s *ClusterSessionStore) RecordQoS2Inbound(ctx context.Context, clientID string, epoch uint64, packetID uint16, nowUnixNS int64) (bool, bool, error) {
	rep, err := s.submit(ctx, clustermqtt.Command{
		Op: clustermqtt.OpRecordQoS2Inbound,
		RecordQoS2Inbound: &clustermqtt.QoS2InboundCmd{
			ClientID:  clientID,
			Epoch:     epoch,
			PacketID:  packetID,
			NowUnixNS: s.nowNS(nowUnixNS),
		},
	})
	if err != nil {
		return false, false, err
	}
	return rep.Duplicate, rep.Fenced, nil
}

// ReleaseQoS2Inbound releases an inbound QoS 2 packet ID in Raft after PUBREL.
func (s *ClusterSessionStore) ReleaseQoS2Inbound(ctx context.Context, clientID string, epoch uint64, packetID uint16, nowUnixNS int64) (bool, error) {
	rep, err := s.submit(ctx, clustermqtt.Command{
		Op: clustermqtt.OpReleaseQoS2Inbound,
		ReleaseQoS2Inbound: &clustermqtt.QoS2InboundCmd{
			ClientID:  clientID,
			Epoch:     epoch,
			PacketID:  packetID,
			NowUnixNS: s.nowNS(nowUnixNS),
		},
	})
	if err != nil {
		return false, err
	}
	return rep.Fenced, nil
}

// EnqueueOffline appends a QoS 1/2 message to the client's durable offline queue.
// QoS 0 messages are ignored per MQTT specification.
func (s *ClusterSessionStore) EnqueueOffline(ctx context.Context, clientID string, msg OfflineMessage) error {
	if msg.QoS == 0 {
		return nil
	}
	if s.offline == nil {
		return ErrOfflineStoreNil
	}
	ttl := s.messageTTL(msg.ExpiresAtUnixNS)
	return s.offline.Enqueue(ctx, OfflineSessionQueueName(clientID), msg, ttl)
}

// DrainOffline pops up to maxCount queued offline messages for clientID in FIFO order.
func (s *ClusterSessionStore) DrainOffline(ctx context.Context, clientID string, maxCount int) ([]OfflineMessage, error) {
	if s.offline == nil {
		return nil, ErrOfflineStoreNil
	}
	return s.offline.Drain(ctx, OfflineSessionQueueName(clientID), maxCount)
}

// EnqueueShared enqueues a message into the durable shared-subscription queue
// for $share/{shareName}/{filter}.
func (s *ClusterSessionStore) EnqueueShared(ctx context.Context, shareName, filter string, msg OfflineMessage) error {
	if shareName == "" || !IsValidTopicFilter(filter) {
		return ErrInvalidSharedSub
	}
	if s.offline == nil {
		return ErrOfflineStoreNil
	}
	qName := SharedSubQueueName(shareName, filter)
	if err := s.offline.EnsureQueue(ctx, qName, s.offlineQueueArgs(0)); err != nil {
		return err
	}
	return s.offline.Enqueue(ctx, qName, msg, s.messageTTL(msg.ExpiresAtUnixNS))
}

// DrainShared pops up to maxCount messages from a shared-subscription queue.
func (s *ClusterSessionStore) DrainShared(ctx context.Context, shareName, filter string, maxCount int) ([]OfflineMessage, error) {
	if shareName == "" || !IsValidTopicFilter(filter) {
		return nil, ErrInvalidSharedSub
	}
	if s.offline == nil {
		return nil, ErrOfflineStoreNil
	}
	return s.offline.Drain(ctx, SharedSubQueueName(shareName, filter), maxCount)
}

func (s *ClusterSessionStore) messageTTL(expiresAtUnixNS int64) time.Duration {
	if expiresAtUnixNS > 0 {
		rem := time.Duration(expiresAtUnixNS - s.now().UnixNano())
		if rem <= 0 {
			return time.Millisecond
		}
		return rem
	}
	return s.defaultMessageTTL
}

// SetRetained replicates a retained message (or deletes it when len(msg.Payload) == 0)
// through the MQTT Raft group. The local RetainedStore trie updates on Apply via OnChange.
func (s *ClusterSessionStore) SetRetained(ctx context.Context, msg RetainedMessage) error {
	if !IsValidTopicName(msg.Topic) {
		return ErrInvalidTopic
	}
	var pf byte
	var hasPF bool
	if msg.Properties.PayloadFormatIndicator != nil {
		pf = *msg.Properties.PayloadFormatIndicator
		hasPF = true
	}
	_, err := s.submit(ctx, clustermqtt.Command{
		Op: clustermqtt.OpSetRetained,
		SetRetained: &clustermqtt.SetRetainedCmd{
			Topic:            msg.Topic,
			Payload:          msg.Payload,
			QoS:              msg.QoS,
			ExpiresAtNS:      msg.ExpiresAtUnixNS,
			PayloadFormat:    pf,
			HasPayloadFormat: hasPF,
			ContentType:      msg.Properties.ContentType,
			ResponseTopic:    msg.Properties.ResponseTopic,
			CorrelationData:  msg.Properties.CorrelationData,
			NowUnixNS:        s.nowNS(msg.TimestampUnixNS),
		},
	})
	return err
}

// MatchRetained performs a 0-RTT local trie wildcard match against committed
// retained messages.
func (s *ClusterSessionStore) MatchRetained(filter string, nowUnixNS int64) []RetainedMessage {
	return s.retained.Load().Match(filter, nowUnixNS)
}

// GetRetained performs a 0-RTT exact-topic lookup against committed retained messages.
func (s *ClusterSessionStore) GetRetained(topic string, nowUnixNS int64) (RetainedMessage, bool) {
	return s.retained.Load().Get(topic, nowUnixNS)
}

// Expire proposes a deterministic expiry sweep at nowUnixNS through Raft.
func (s *ClusterSessionStore) Expire(ctx context.Context, nowUnixNS int64) (uint32, uint32, error) {
	rep, err := s.submit(ctx, clustermqtt.Command{
		Op:     clustermqtt.OpExpire,
		Expire: &clustermqtt.ExpireCmd{NowUnixNS: s.nowNS(nowUnixNS)},
	})
	if err != nil {
		return 0, 0, err
	}
	return rep.ExpiredSessions, rep.ExpiredRetained, nil
}

// Session returns a defensive snapshot copy of the committed session record.
func (s *ClusterSessionStore) Session(clientID string) (*clustermqtt.SessionRecord, bool) {
	return s.machine.Session(clientID)
}
