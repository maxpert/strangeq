package clustermqtt

import (
	"cmp"
	"fmt"
	"maps"
	"math"
	"slices"
	"sync"

	"github.com/maxpert/amqp-go/internal/clusterraft"
)

// Compile-time assertion that Machine implements clusterraft.Machine.
var _ clusterraft.Machine = (*Machine)(nil)

// Machine is a deterministic Raft state machine for clustered MQTT sessions
// and retained messages. Apply and Restore execute serially in Raft log order
// with zero wall-clock or random calls; concurrent readers access committed
// state safely under RLock via Session, Retained, counts, or View.
type Machine struct {
	mu            sync.RWMutex
	epoch         uint64
	sessions      map[string]*SessionRecord
	retained      map[string]*RetainedRecord
	retainedBytes int64

	limits   Limits
	onChange func(ChangeEvent)
}

// NewMachine initializes an empty MQTT state machine with DefaultLimits().
// If onChange is non-nil, it is invoked synchronously after every mutating
// Apply or Restore on the Raft apply goroutine and must not block.
func NewMachine(onChange func(ChangeEvent)) *Machine {
	return NewMachineWithLimits(DefaultLimits(), onChange)
}

// NewMachineWithLimits initializes an empty MQTT state machine with custom hard caps.
func NewMachineWithLimits(limits Limits, onChange func(ChangeEvent)) *Machine {
	return &Machine{
		sessions: make(map[string]*SessionRecord),
		retained: make(map[string]*RetainedRecord),
		limits:   limits.normalized(),
		onChange: onChange,
	}
}

// View returns a defensive point-in-time snapshot copy of the full state.
func (m *Machine) View() *SnapshotView {
	m.mu.RLock()
	defer m.mu.RUnlock()

	sessions := make(map[string]*SessionRecord, len(m.sessions))
	for k, v := range m.sessions {
		sessions[k] = cloneSessionDeep(v)
	}
	retained := make(map[string]*RetainedRecord, len(m.retained))
	for k, v := range m.retained {
		retained[k] = cloneRetained(v)
	}
	return &SnapshotView{
		Epoch:         m.epoch,
		Sessions:      sessions,
		Retained:      retained,
		RetainedBytes: m.retainedBytes,
	}
}

// Session returns a defensive copy of the session record for clientID, if present.
func (m *Machine) Session(clientID string) (*SessionRecord, bool) {
	m.mu.RLock()
	defer m.mu.RUnlock()

	s, ok := m.sessions[clientID]
	if !ok {
		return nil, false
	}
	return cloneSessionDeep(s), true
}

// Retained returns a defensive copy of the retained record for topic, if present.
func (m *Machine) Retained(topic string) (*RetainedRecord, bool) {
	m.mu.RLock()
	defer m.mu.RUnlock()

	r, ok := m.retained[topic]
	if !ok {
		return nil, false
	}
	return cloneRetained(r), true
}

// SessionCount returns the number of tracked MQTT sessions.
func (m *Machine) SessionCount() int {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return len(m.sessions)
}

// RetainedCount returns the number of stored retained messages.
func (m *Machine) RetainedCount() int {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return len(m.retained)
}

// RetainedBytes returns the total accounted byte footprint of stored retained messages.
func (m *Machine) RetainedBytes() int64 {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.retainedBytes
}

// Epoch returns the current monotonic state machine epoch.
func (m *Machine) Epoch() uint64 {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.epoch
}

// Limits returns the active hard caps enforced by the state machine.
func (m *Machine) Limits() Limits {
	return m.limits
}

// Apply executes a single Raft-committed command deterministically and returns
// an encoded Reply.
func (m *Machine) Apply(raw []byte) []byte {
	cmd, err := DecodeCommand(raw)
	if err != nil {
		m.mu.RLock()
		ep := m.epoch
		m.mu.RUnlock()
		return EncodeReply(Reply{Epoch: ep, Error: err.Error()})
	}

	m.mu.Lock()
	var (
		mutated bool
		reply   Reply
		event   ChangeEvent
	)

	switch cmd.Op {
	case OpClaimSession:
		mutated, reply, event, err = m.applyClaimSessionLocked(cmd.ClaimSession)
	case OpDisconnectSession:
		mutated, reply, event, err = m.applyDisconnectSessionLocked(cmd.DisconnectSession)
	case OpSetSubscription:
		mutated, reply, event, err = m.applySetSubscriptionLocked(cmd.SetSubscription)
	case OpRemoveSubscription:
		mutated, reply, event, err = m.applyRemoveSubscriptionLocked(cmd.RemoveSubscription)
	case OpRecordQoS2Inbound:
		mutated, reply, event, err = m.applyRecordQoS2InboundLocked(cmd.RecordQoS2Inbound)
	case OpReleaseQoS2Inbound:
		mutated, reply, event, err = m.applyReleaseQoS2InboundLocked(cmd.ReleaseQoS2Inbound)
	case OpSetRetained:
		mutated, reply, event, err = m.applySetRetainedLocked(cmd.SetRetained)
	case OpExpire:
		mutated, reply, event, err = m.applyExpireLocked(cmd.Expire)
	default:
		err = fmt.Errorf("%w: unknown op %d", ErrInvalidCommand, cmd.Op)
	}

	if err != nil {
		ep := m.epoch
		m.mu.Unlock()
		return EncodeReply(Reply{Epoch: ep, Error: err.Error()})
	}
	if !mutated {
		reply.Epoch = m.epoch
		m.mu.Unlock()
		return EncodeReply(reply)
	}

	m.epoch++
	reply.Epoch = m.epoch
	event.Epoch = m.epoch
	m.mu.Unlock()

	if m.onChange != nil {
		m.onChange(event)
	}
	return EncodeReply(reply)
}

// Snapshot serializes the current state deterministically for Raft compaction/transfer.
func (m *Machine) Snapshot() ([]byte, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return encodeSnapshotLocked(m.epoch, m.sessions, m.retained)
}

// Restore replaces the state machine contents from a Raft snapshot.
func (m *Machine) Restore(data []byte) error {
	view, err := decodeSnapshot(data, m.limits)
	if err != nil {
		return err
	}
	m.mu.Lock()
	m.epoch = view.Epoch
	m.sessions = view.Sessions
	m.retained = view.Retained
	m.retainedBytes = view.RetainedBytes
	m.mu.Unlock()

	if m.onChange != nil {
		m.onChange(ChangeEvent{Kind: ChangeRestore, Epoch: view.Epoch})
	}
	return nil
}

func isSessionExpired(s *SessionRecord, nowUnixNS int64) bool {
	if s == nil || s.Connected || s.SessionExpiryNS < 0 || s.DisconnectedAtNS <= 0 {
		return false
	}
	if s.SessionExpiryNS == 0 {
		return true
	}
	if s.DisconnectedAtNS > math.MaxInt64-s.SessionExpiryNS {
		return false
	}
	return nowUnixNS >= s.DisconnectedAtNS+s.SessionExpiryNS
}

func cloneSessionDeep(s *SessionRecord) *SessionRecord {
	if s == nil {
		return nil
	}
	cp := *s
	cp.Will = cloneWill(s.Will)
	cp.Subscriptions = maps.Clone(s.Subscriptions)
	cp.QoS2InboundPIDs = maps.Clone(s.QoS2InboundPIDs)
	return &cp
}

func (m *Machine) applyClaimSessionLocked(c *ClaimSessionCmd) (bool, Reply, ChangeEvent, error) {
	if c == nil || c.ClientID == "" || c.OwnerNodeID == 0 {
		return false, Reply{}, ChangeEvent{}, fmt.Errorf("%w: claim session requires client ID and owner node ID", ErrInvalidCommand)
	}
	if c.Will != nil && (c.Will.Topic == "" || c.Will.QoS > 2) {
		return false, Reply{}, ChangeEvent{}, fmt.Errorf("%w: invalid will record", ErrInvalidCommand)
	}

	existing := m.sessions[c.ClientID]
	if existing == nil && len(m.sessions) >= m.limits.MaxSessions {
		return false, Reply{}, ChangeEvent{}, ErrMaxSessionsExceeded
	}

	var (
		newEpoch       uint64 = 1
		prevOwner      uint64
		prevEpoch      uint64
		prevConnected  bool
		sessionPresent bool
		subs           map[string]SubscriptionRecord
		pids           map[uint16]struct{}
		replySubs      []SubscriptionRecord
		replyPIDs      []uint16
	)

	if existing != nil {
		prevOwner = existing.OwnerNodeID
		prevEpoch = existing.Epoch
		prevConnected = existing.Connected
		newEpoch = existing.Epoch + 1

		expired := isSessionExpired(existing, c.NowUnixNS)
		if !c.CleanSession && !expired {
			sessionPresent = true
			subs = existing.Subscriptions
			pids = existing.QoS2InboundPIDs

			if len(subs) > 0 {
				replySubs = make([]SubscriptionRecord, 0, len(subs))
				for _, sub := range subs {
					replySubs = append(replySubs, sub)
				}
				slices.SortFunc(replySubs, func(a, b SubscriptionRecord) int {
					return cmp.Compare(a.Filter, b.Filter)
				})
			}
			if len(pids) > 0 {
				replyPIDs = make([]uint16, 0, len(pids))
				for pid := range pids {
					replyPIDs = append(replyPIDs, pid)
				}
				slices.Sort(replyPIDs)
			}
		}
	}
	if subs == nil {
		subs = make(map[string]SubscriptionRecord)
	}
	if pids == nil {
		pids = make(map[uint16]struct{})
	}

	m.sessions[c.ClientID] = &SessionRecord{
		ClientID:         c.ClientID,
		OwnerNodeID:      c.OwnerNodeID,
		Epoch:            newEpoch,
		CleanSession:     c.CleanSession,
		Connected:        true,
		SessionExpiryNS:  c.SessionExpiryNS,
		DisconnectedAtNS: 0,
		Will:             cloneWill(c.Will),
		Subscriptions:    subs,
		QoS2InboundPIDs:  pids,
		UpdatedAtNS:      c.NowUnixNS,
	}

	return true, Reply{
		SessionEpoch:    newEpoch,
		PrevOwnerNodeID: prevOwner,
		PrevEpoch:       prevEpoch,
		PrevConnected:   prevConnected,
		SessionPresent:  sessionPresent,
		Subscriptions:   replySubs,
		QoS2InboundPIDs: replyPIDs,
	}, ChangeEvent{
		Kind:     ChangeSessionClaimed,
		ClientID: c.ClientID,
	}, nil
}

func (m *Machine) applyDisconnectSessionLocked(d *DisconnectSessionCmd) (bool, Reply, ChangeEvent, error) {
	if d == nil || d.ClientID == "" {
		return false, Reply{}, ChangeEvent{}, fmt.Errorf("%w: disconnect requires client ID", ErrInvalidCommand)
	}
	existing := m.sessions[d.ClientID]
	if existing == nil {
		return false, Reply{}, ChangeEvent{}, nil
	}
	if d.Epoch != existing.Epoch {
		return false, Reply{SessionEpoch: existing.Epoch, Fenced: true}, ChangeEvent{}, nil
	}

	expiryNS := existing.SessionExpiryNS
	if d.HasSessionExpiryOverride {
		expiryNS = d.SessionExpiryNS
	}

	var sessionDeleted bool
	if expiryNS == 0 {
		delete(m.sessions, d.ClientID)
		sessionDeleted = true
	} else {
		existing.Connected = false
		existing.SessionExpiryNS = expiryNS
		existing.DisconnectedAtNS = d.NowUnixNS
		existing.UpdatedAtNS = d.NowUnixNS
		if d.ClearWill {
			existing.Will = nil
		}
	}

	return true, Reply{
		SessionEpoch:   existing.Epoch,
		SessionDeleted: sessionDeleted,
	}, ChangeEvent{
		Kind:     ChangeSessionDisconnected,
		ClientID: d.ClientID,
	}, nil
}

func (m *Machine) applySetSubscriptionLocked(s *SetSubscriptionCmd) (bool, Reply, ChangeEvent, error) {
	if s == nil || s.ClientID == "" || s.Subscription.Filter == "" || s.Subscription.QoS > 2 {
		return false, Reply{}, ChangeEvent{}, fmt.Errorf("%w: invalid set subscription command", ErrInvalidCommand)
	}
	existing := m.sessions[s.ClientID]
	if existing == nil {
		return false, Reply{}, ChangeEvent{}, ErrSessionNotFound
	}
	if s.Epoch != existing.Epoch {
		return false, Reply{SessionEpoch: existing.Epoch, Fenced: true}, ChangeEvent{}, nil
	}
	if _, exists := existing.Subscriptions[s.Subscription.Filter]; !exists && len(existing.Subscriptions) >= m.limits.MaxSubscriptionsPerSession {
		return false, Reply{}, ChangeEvent{}, ErrMaxSubscriptionsExceeded
	}

	if existing.Subscriptions == nil {
		existing.Subscriptions = make(map[string]SubscriptionRecord, 1)
	}
	existing.Subscriptions[s.Subscription.Filter] = s.Subscription
	existing.UpdatedAtNS = s.NowUnixNS

	return true, Reply{SessionEpoch: existing.Epoch}, ChangeEvent{
		Kind:     ChangeSubscriptionSet,
		ClientID: s.ClientID,
		Topic:    s.Subscription.Filter,
	}, nil
}

func (m *Machine) applyRemoveSubscriptionLocked(r *RemoveSubscriptionCmd) (bool, Reply, ChangeEvent, error) {
	if r == nil || r.ClientID == "" || r.Filter == "" {
		return false, Reply{}, ChangeEvent{}, fmt.Errorf("%w: invalid remove subscription command", ErrInvalidCommand)
	}
	existing := m.sessions[r.ClientID]
	if existing == nil {
		return false, Reply{}, ChangeEvent{}, ErrSessionNotFound
	}
	if r.Epoch != existing.Epoch {
		return false, Reply{SessionEpoch: existing.Epoch, Fenced: true}, ChangeEvent{}, nil
	}
	if _, exists := existing.Subscriptions[r.Filter]; !exists {
		return false, Reply{SessionEpoch: existing.Epoch}, ChangeEvent{}, nil
	}

	delete(existing.Subscriptions, r.Filter)
	existing.UpdatedAtNS = r.NowUnixNS

	return true, Reply{SessionEpoch: existing.Epoch}, ChangeEvent{
		Kind:     ChangeSubscriptionRemoved,
		ClientID: r.ClientID,
		Topic:    r.Filter,
	}, nil
}

func (m *Machine) applyRecordQoS2InboundLocked(q *QoS2InboundCmd) (bool, Reply, ChangeEvent, error) {
	if q == nil || q.ClientID == "" || q.PacketID == 0 {
		return false, Reply{}, ChangeEvent{}, fmt.Errorf("%w: invalid record QoS 2 inbound command", ErrInvalidCommand)
	}
	existing := m.sessions[q.ClientID]
	if existing == nil {
		return false, Reply{}, ChangeEvent{}, ErrSessionNotFound
	}
	if q.Epoch != existing.Epoch {
		return false, Reply{SessionEpoch: existing.Epoch, Fenced: true}, ChangeEvent{}, nil
	}
	if _, dup := existing.QoS2InboundPIDs[q.PacketID]; dup {
		return false, Reply{SessionEpoch: existing.Epoch, Duplicate: true}, ChangeEvent{}, nil
	}
	if len(existing.QoS2InboundPIDs) >= m.limits.MaxQoS2InflightPerSession {
		return false, Reply{}, ChangeEvent{}, ErrMaxQoS2InflightExceeded
	}

	if existing.QoS2InboundPIDs == nil {
		existing.QoS2InboundPIDs = make(map[uint16]struct{}, 1)
	}
	existing.QoS2InboundPIDs[q.PacketID] = struct{}{}
	existing.UpdatedAtNS = q.NowUnixNS

	return true, Reply{SessionEpoch: existing.Epoch}, ChangeEvent{
		Kind:     ChangeQoS2Recorded,
		ClientID: q.ClientID,
	}, nil
}

func (m *Machine) applyReleaseQoS2InboundLocked(q *QoS2InboundCmd) (bool, Reply, ChangeEvent, error) {
	if q == nil || q.ClientID == "" || q.PacketID == 0 {
		return false, Reply{}, ChangeEvent{}, fmt.Errorf("%w: invalid release QoS 2 inbound command", ErrInvalidCommand)
	}
	existing := m.sessions[q.ClientID]
	if existing == nil {
		return false, Reply{}, ChangeEvent{}, ErrSessionNotFound
	}
	if q.Epoch != existing.Epoch {
		return false, Reply{SessionEpoch: existing.Epoch, Fenced: true}, ChangeEvent{}, nil
	}
	if _, exists := existing.QoS2InboundPIDs[q.PacketID]; !exists {
		return false, Reply{SessionEpoch: existing.Epoch}, ChangeEvent{}, nil
	}

	delete(existing.QoS2InboundPIDs, q.PacketID)
	existing.UpdatedAtNS = q.NowUnixNS

	return true, Reply{SessionEpoch: existing.Epoch}, ChangeEvent{
		Kind:     ChangeQoS2Released,
		ClientID: q.ClientID,
	}, nil
}

func (m *Machine) applySetRetainedLocked(r *SetRetainedCmd) (bool, Reply, ChangeEvent, error) {
	if r == nil || r.Topic == "" || r.QoS > 2 {
		return false, Reply{}, ChangeEvent{}, fmt.Errorf("%w: invalid set retained command", ErrInvalidCommand)
	}

	old := m.retained[r.Topic]
	oldSize := retainedRecordBytes(old)

	// Per MQTT §3.3.1.3, empty payload deletes the retained message for Topic.
	if len(r.Payload) == 0 {
		if old == nil {
			return false, Reply{}, ChangeEvent{}, nil
		}
		delete(m.retained, r.Topic)
		m.retainedBytes -= oldSize
		return true, Reply{}, ChangeEvent{
			Kind:  ChangeRetainedDeleted,
			Topic: r.Topic,
		}, nil
	}

	if old == nil && len(m.retained) >= m.limits.MaxRetainedMessages {
		return false, Reply{}, ChangeEvent{}, ErrMaxRetainedMessagesExceeded
	}

	rec := &RetainedRecord{
		Topic:            r.Topic,
		Payload:          append([]byte(nil), r.Payload...),
		QoS:              r.QoS,
		ExpiresAtNS:      r.ExpiresAtNS,
		PayloadFormat:    r.PayloadFormat,
		HasPayloadFormat: r.HasPayloadFormat,
		ContentType:      r.ContentType,
		ResponseTopic:    r.ResponseTopic,
		CorrelationData:  append([]byte(nil), r.CorrelationData...),
		UpdatedAtNS:      r.NowUnixNS,
	}
	newSize := retainedRecordBytes(rec)
	newTotal := m.retainedBytes - oldSize + newSize
	if newTotal > m.limits.MaxRetainedBytes {
		return false, Reply{}, ChangeEvent{}, ErrMaxRetainedBytesExceeded
	}

	m.retained[r.Topic] = rec
	m.retainedBytes = newTotal

	return true, Reply{}, ChangeEvent{
		Kind:     ChangeRetainedSet,
		Topic:    r.Topic,
		Retained: rec,
	}, nil
}

func (m *Machine) applyExpireLocked(e *ExpireCmd) (bool, Reply, ChangeEvent, error) {
	if e == nil {
		return false, Reply{}, ChangeEvent{}, fmt.Errorf("%w: missing expire payload", ErrInvalidCommand)
	}

	var expiredTopics []string
	var freedBytes int64
	for topic, r := range m.retained {
		if r.ExpiresAtNS > 0 && e.NowUnixNS >= r.ExpiresAtNS {
			expiredTopics = append(expiredTopics, topic)
			freedBytes += retainedRecordBytes(r)
		}
	}

	var expiredClients []string
	for clientID, s := range m.sessions {
		if isSessionExpired(s, e.NowUnixNS) {
			expiredClients = append(expiredClients, clientID)
		}
	}

	if len(expiredTopics) == 0 && len(expiredClients) == 0 {
		return false, Reply{}, ChangeEvent{}, nil
	}

	slices.SortFunc(expiredTopics, cmp.Compare[string])
	slices.SortFunc(expiredClients, cmp.Compare[string])

	for _, topic := range expiredTopics {
		delete(m.retained, topic)
	}
	m.retainedBytes -= freedBytes

	for _, clientID := range expiredClients {
		delete(m.sessions, clientID)
	}

	return true, Reply{
		ExpiredSessions: uint32(len(expiredClients)),
		ExpiredRetained: uint32(len(expiredTopics)),
	}, ChangeEvent{
		Kind:           ChangeExpired,
		ExpiredTopics:  expiredTopics,
		ExpiredClients: expiredClients,
	}, nil
}
