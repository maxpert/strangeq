package clustermqtt

import (
	"cmp"
	"fmt"
	"maps"
	"math"
	"slices"
	"sync/atomic"

	"github.com/maxpert/amqp-go/internal/clusterraft"
)

// Compile-time assertion that Machine implements clusterraft.Machine.
var _ clusterraft.Machine = (*Machine)(nil)

// Machine is a deterministic Raft state machine for clustered MQTT sessions
// and retained messages. Apply and Restore execute serially in Raft log order
// with zero wall-clock or random calls; concurrent readers access committed
// state lock-free via View().
type Machine struct {
	current  atomic.Pointer[SnapshotView]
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
	m := &Machine{
		limits:   limits.normalized(),
		onChange: onChange,
	}
	m.current.Store(newEmptyView())
	return m
}

// View returns the current immutable SnapshotView via a single atomic load.
func (m *Machine) View() *SnapshotView {
	return m.current.Load()
}

// Epoch returns the current monotonic state machine epoch.
func (m *Machine) Epoch() uint64 {
	return m.current.Load().Epoch
}

// Limits returns the active hard caps enforced by the state machine.
func (m *Machine) Limits() Limits {
	return m.limits
}

// Apply executes a single Raft-committed command deterministically and returns
// an encoded Reply.
func (m *Machine) Apply(raw []byte) []byte {
	cur := m.current.Load()
	cmd, err := DecodeCommand(raw)
	if err != nil {
		return EncodeReply(Reply{Epoch: cur.Epoch, Error: err.Error()})
	}

	var (
		next  *SnapshotView
		reply Reply
		event ChangeEvent
	)

	switch cmd.Op {
	case OpClaimSession:
		next, reply, event, err = m.applyClaimSession(cur, cmd.ClaimSession)
	case OpDisconnectSession:
		next, reply, event, err = m.applyDisconnectSession(cur, cmd.DisconnectSession)
	case OpSetSubscription:
		next, reply, event, err = m.applySetSubscription(cur, cmd.SetSubscription)
	case OpRemoveSubscription:
		next, reply, event, err = m.applyRemoveSubscription(cur, cmd.RemoveSubscription)
	case OpRecordQoS2Inbound:
		next, reply, event, err = m.applyRecordQoS2Inbound(cur, cmd.RecordQoS2Inbound)
	case OpReleaseQoS2Inbound:
		next, reply, event, err = m.applyReleaseQoS2Inbound(cur, cmd.ReleaseQoS2Inbound)
	case OpSetRetained:
		next, reply, event, err = m.applySetRetained(cur, cmd.SetRetained)
	case OpExpire:
		next, reply, event, err = m.applyExpire(cur, cmd.Expire)
	default:
		err = fmt.Errorf("%w: unknown op %d", ErrInvalidCommand, cmd.Op)
	}

	if err != nil {
		return EncodeReply(Reply{Epoch: cur.Epoch, Error: err.Error()})
	}
	if next == nil {
		reply.Epoch = cur.Epoch
		return EncodeReply(reply)
	}

	m.current.Store(next)
	reply.Epoch = next.Epoch
	event.Epoch = next.Epoch
	if m.onChange != nil {
		m.onChange(event)
	}
	return EncodeReply(reply)
}

// Snapshot serializes the current state deterministically for Raft compaction/transfer.
func (m *Machine) Snapshot() ([]byte, error) {
	return encodeSnapshot(m.current.Load())
}

// Restore replaces the state machine contents from a Raft snapshot.
func (m *Machine) Restore(data []byte) error {
	view, err := decodeSnapshot(data, m.limits)
	if err != nil {
		return err
	}
	m.current.Store(view)
	if m.onChange != nil {
		m.onChange(ChangeEvent{Kind: ChangeRestore, Epoch: view.Epoch})
	}
	return nil
}

func isSessionExpired(s *SessionRecord, nowUnixNS int64) bool {
	if s == nil || s.Connected || s.SessionExpiryNS <= 0 || s.DisconnectedAtNS <= 0 {
		return false
	}
	if s.DisconnectedAtNS > math.MaxInt64-s.SessionExpiryNS {
		return false
	}
	return nowUnixNS >= s.DisconnectedAtNS+s.SessionExpiryNS
}

func cloneViewSessions(cur *SnapshotView) *SnapshotView {
	return &SnapshotView{
		Epoch:         cur.Epoch + 1,
		Sessions:      maps.Clone(cur.Sessions),
		Retained:      cur.Retained,
		RetainedBytes: cur.RetainedBytes,
	}
}

func cloneViewRetained(cur *SnapshotView) *SnapshotView {
	return &SnapshotView{
		Epoch:         cur.Epoch + 1,
		Sessions:      cur.Sessions,
		Retained:      maps.Clone(cur.Retained),
		RetainedBytes: cur.RetainedBytes,
	}
}

func cloneSessionShallow(s *SessionRecord) *SessionRecord {
	cp := *s
	cp.Will = cloneWill(s.Will)
	return &cp
}

func (m *Machine) applyClaimSession(cur *SnapshotView, c *ClaimSessionCmd) (*SnapshotView, Reply, ChangeEvent, error) {
	if c == nil || c.ClientID == "" || c.OwnerNodeID == 0 {
		return nil, Reply{}, ChangeEvent{}, fmt.Errorf("%w: claim session requires client ID and owner node ID", ErrInvalidCommand)
	}
	if c.Will != nil && (c.Will.Topic == "" || c.Will.QoS > 2) {
		return nil, Reply{}, ChangeEvent{}, fmt.Errorf("%w: invalid will record", ErrInvalidCommand)
	}

	existing := cur.Sessions[c.ClientID]
	if existing == nil && len(cur.Sessions) >= m.limits.MaxSessions {
		return nil, Reply{}, ChangeEvent{}, ErrMaxSessionsExceeded
	}

	var (
		newEpoch       uint64 = 1
		prevOwner      uint64
		prevEpoch      uint64
		prevConnected  bool
		sessionPresent bool
		subs           map[string]SubscriptionRecord
		pids           map[uint16]struct{}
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
		}
	}
	if subs == nil {
		subs = make(map[string]SubscriptionRecord)
	}
	if pids == nil {
		pids = make(map[uint16]struct{})
	}

	rec := &SessionRecord{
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

	next := cloneViewSessions(cur)
	next.Sessions[c.ClientID] = rec

	return next, Reply{
		SessionEpoch:    newEpoch,
		PrevOwnerNodeID: prevOwner,
		PrevEpoch:       prevEpoch,
		PrevConnected:   prevConnected,
		SessionPresent:  sessionPresent,
	}, ChangeEvent{
		Kind:     ChangeSessionClaimed,
		ClientID: c.ClientID,
	}, nil
}

func (m *Machine) applyDisconnectSession(cur *SnapshotView, d *DisconnectSessionCmd) (*SnapshotView, Reply, ChangeEvent, error) {
	if d == nil || d.ClientID == "" {
		return nil, Reply{}, ChangeEvent{}, fmt.Errorf("%w: disconnect requires client ID", ErrInvalidCommand)
	}
	existing := cur.Sessions[d.ClientID]
	if existing == nil {
		return nil, Reply{}, ChangeEvent{}, nil
	}
	if d.Epoch != existing.Epoch {
		return nil, Reply{SessionEpoch: existing.Epoch, Fenced: true}, ChangeEvent{}, nil
	}

	expiryNS := existing.SessionExpiryNS
	if d.HasSessionExpiryOverride {
		expiryNS = d.SessionExpiryNS
	}

	next := cloneViewSessions(cur)
	if existing.CleanSession && expiryNS <= 0 {
		delete(next.Sessions, d.ClientID)
	} else {
		cp := cloneSessionShallow(existing)
		cp.Connected = false
		cp.SessionExpiryNS = expiryNS
		cp.DisconnectedAtNS = d.NowUnixNS
		cp.UpdatedAtNS = d.NowUnixNS
		if d.ClearWill {
			cp.Will = nil
		}
		next.Sessions[d.ClientID] = cp
	}

	return next, Reply{SessionEpoch: existing.Epoch}, ChangeEvent{
		Kind:     ChangeSessionDisconnected,
		ClientID: d.ClientID,
	}, nil
}

func (m *Machine) applySetSubscription(cur *SnapshotView, s *SetSubscriptionCmd) (*SnapshotView, Reply, ChangeEvent, error) {
	if s == nil || s.ClientID == "" || s.Subscription.Filter == "" || s.Subscription.QoS > 2 {
		return nil, Reply{}, ChangeEvent{}, fmt.Errorf("%w: invalid set subscription command", ErrInvalidCommand)
	}
	existing := cur.Sessions[s.ClientID]
	if existing == nil {
		return nil, Reply{}, ChangeEvent{}, ErrSessionNotFound
	}
	if s.Epoch != 0 && s.Epoch != existing.Epoch {
		return nil, Reply{SessionEpoch: existing.Epoch, Fenced: true}, ChangeEvent{}, nil
	}
	if _, exists := existing.Subscriptions[s.Subscription.Filter]; !exists && len(existing.Subscriptions) >= m.limits.MaxSubscriptionsPerSession {
		return nil, Reply{}, ChangeEvent{}, ErrMaxSubscriptionsExceeded
	}

	cp := cloneSessionShallow(existing)
	cp.Subscriptions = maps.Clone(existing.Subscriptions)
	if cp.Subscriptions == nil {
		cp.Subscriptions = make(map[string]SubscriptionRecord, 1)
	}
	cp.Subscriptions[s.Subscription.Filter] = s.Subscription
	cp.UpdatedAtNS = s.NowUnixNS

	next := cloneViewSessions(cur)
	next.Sessions[s.ClientID] = cp

	return next, Reply{SessionEpoch: existing.Epoch}, ChangeEvent{
		Kind:     ChangeSubscriptionSet,
		ClientID: s.ClientID,
		Topic:    s.Subscription.Filter,
	}, nil
}

func (m *Machine) applyRemoveSubscription(cur *SnapshotView, r *RemoveSubscriptionCmd) (*SnapshotView, Reply, ChangeEvent, error) {
	if r == nil || r.ClientID == "" || r.Filter == "" {
		return nil, Reply{}, ChangeEvent{}, fmt.Errorf("%w: invalid remove subscription command", ErrInvalidCommand)
	}
	existing := cur.Sessions[r.ClientID]
	if existing == nil {
		return nil, Reply{}, ChangeEvent{}, ErrSessionNotFound
	}
	if r.Epoch != 0 && r.Epoch != existing.Epoch {
		return nil, Reply{SessionEpoch: existing.Epoch, Fenced: true}, ChangeEvent{}, nil
	}
	if _, exists := existing.Subscriptions[r.Filter]; !exists {
		return nil, Reply{SessionEpoch: existing.Epoch}, ChangeEvent{}, nil
	}

	cp := cloneSessionShallow(existing)
	cp.Subscriptions = maps.Clone(existing.Subscriptions)
	delete(cp.Subscriptions, r.Filter)
	cp.UpdatedAtNS = r.NowUnixNS

	next := cloneViewSessions(cur)
	next.Sessions[r.ClientID] = cp

	return next, Reply{SessionEpoch: existing.Epoch}, ChangeEvent{
		Kind:     ChangeSubscriptionRemoved,
		ClientID: r.ClientID,
		Topic:    r.Filter,
	}, nil
}

func (m *Machine) applyRecordQoS2Inbound(cur *SnapshotView, q *QoS2InboundCmd) (*SnapshotView, Reply, ChangeEvent, error) {
	if q == nil || q.ClientID == "" || q.PacketID == 0 {
		return nil, Reply{}, ChangeEvent{}, fmt.Errorf("%w: invalid record QoS 2 inbound command", ErrInvalidCommand)
	}
	existing := cur.Sessions[q.ClientID]
	if existing == nil {
		return nil, Reply{}, ChangeEvent{}, ErrSessionNotFound
	}
	if q.Epoch != 0 && q.Epoch != existing.Epoch {
		return nil, Reply{SessionEpoch: existing.Epoch, Fenced: true}, ChangeEvent{}, nil
	}
	if _, dup := existing.QoS2InboundPIDs[q.PacketID]; dup {
		return nil, Reply{SessionEpoch: existing.Epoch, Duplicate: true}, ChangeEvent{}, nil
	}
	if len(existing.QoS2InboundPIDs) >= m.limits.MaxQoS2InflightPerSession {
		return nil, Reply{}, ChangeEvent{}, ErrMaxQoS2InflightExceeded
	}

	cp := cloneSessionShallow(existing)
	cp.QoS2InboundPIDs = maps.Clone(existing.QoS2InboundPIDs)
	if cp.QoS2InboundPIDs == nil {
		cp.QoS2InboundPIDs = make(map[uint16]struct{}, 1)
	}
	cp.QoS2InboundPIDs[q.PacketID] = struct{}{}
	cp.UpdatedAtNS = q.NowUnixNS

	next := cloneViewSessions(cur)
	next.Sessions[q.ClientID] = cp

	return next, Reply{SessionEpoch: existing.Epoch}, ChangeEvent{
		Kind:     ChangeQoS2Recorded,
		ClientID: q.ClientID,
	}, nil
}

func (m *Machine) applyReleaseQoS2Inbound(cur *SnapshotView, q *QoS2InboundCmd) (*SnapshotView, Reply, ChangeEvent, error) {
	if q == nil || q.ClientID == "" || q.PacketID == 0 {
		return nil, Reply{}, ChangeEvent{}, fmt.Errorf("%w: invalid release QoS 2 inbound command", ErrInvalidCommand)
	}
	existing := cur.Sessions[q.ClientID]
	if existing == nil {
		return nil, Reply{}, ChangeEvent{}, ErrSessionNotFound
	}
	if q.Epoch != 0 && q.Epoch != existing.Epoch {
		return nil, Reply{SessionEpoch: existing.Epoch, Fenced: true}, ChangeEvent{}, nil
	}
	if _, exists := existing.QoS2InboundPIDs[q.PacketID]; !exists {
		return nil, Reply{SessionEpoch: existing.Epoch}, ChangeEvent{}, nil
	}

	cp := cloneSessionShallow(existing)
	cp.QoS2InboundPIDs = maps.Clone(existing.QoS2InboundPIDs)
	delete(cp.QoS2InboundPIDs, q.PacketID)
	cp.UpdatedAtNS = q.NowUnixNS

	next := cloneViewSessions(cur)
	next.Sessions[q.ClientID] = cp

	return next, Reply{SessionEpoch: existing.Epoch}, ChangeEvent{
		Kind:     ChangeQoS2Released,
		ClientID: q.ClientID,
	}, nil
}

func (m *Machine) applySetRetained(cur *SnapshotView, r *SetRetainedCmd) (*SnapshotView, Reply, ChangeEvent, error) {
	if r == nil || r.Topic == "" || r.QoS > 2 {
		return nil, Reply{}, ChangeEvent{}, fmt.Errorf("%w: invalid set retained command", ErrInvalidCommand)
	}

	old := cur.Retained[r.Topic]
	oldSize := retainedRecordBytes(old)

	// Per MQTT §3.3.1.3, empty payload deletes the retained message for Topic.
	if len(r.Payload) == 0 {
		if old == nil {
			return nil, Reply{}, ChangeEvent{}, nil
		}
		next := cloneViewRetained(cur)
		delete(next.Retained, r.Topic)
		next.RetainedBytes = cur.RetainedBytes - oldSize
		return next, Reply{}, ChangeEvent{
			Kind:  ChangeRetainedDeleted,
			Topic: r.Topic,
		}, nil
	}

	if old == nil && len(cur.Retained) >= m.limits.MaxRetainedMessages {
		return nil, Reply{}, ChangeEvent{}, ErrMaxRetainedMessagesExceeded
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
	newTotal := cur.RetainedBytes - oldSize + newSize
	if newTotal > m.limits.MaxRetainedBytes {
		return nil, Reply{}, ChangeEvent{}, ErrMaxRetainedBytesExceeded
	}

	next := cloneViewRetained(cur)
	next.Retained[r.Topic] = rec
	next.RetainedBytes = newTotal

	return next, Reply{}, ChangeEvent{
		Kind:     ChangeRetainedSet,
		Topic:    r.Topic,
		Retained: rec,
	}, nil
}

func (m *Machine) applyExpire(cur *SnapshotView, e *ExpireCmd) (*SnapshotView, Reply, ChangeEvent, error) {
	if e == nil {
		return nil, Reply{}, ChangeEvent{}, fmt.Errorf("%w: missing expire payload", ErrInvalidCommand)
	}

	var expiredTopics []string
	var freedBytes int64
	for topic, r := range cur.Retained {
		if r.ExpiresAtNS > 0 && e.NowUnixNS >= r.ExpiresAtNS {
			expiredTopics = append(expiredTopics, topic)
			freedBytes += retainedRecordBytes(r)
		}
	}

	var expiredClients []string
	for clientID, s := range cur.Sessions {
		if isSessionExpired(s, e.NowUnixNS) {
			expiredClients = append(expiredClients, clientID)
		}
	}

	if len(expiredTopics) == 0 && len(expiredClients) == 0 {
		return nil, Reply{}, ChangeEvent{}, nil
	}

	slices.SortFunc(expiredTopics, cmp.Compare[string])
	slices.SortFunc(expiredClients, cmp.Compare[string])

	next := &SnapshotView{
		Epoch:         cur.Epoch + 1,
		Sessions:      cur.Sessions,
		Retained:      cur.Retained,
		RetainedBytes: cur.RetainedBytes - freedBytes,
	}
	if len(expiredTopics) > 0 {
		next.Retained = maps.Clone(cur.Retained)
		for _, topic := range expiredTopics {
			delete(next.Retained, topic)
		}
	}
	if len(expiredClients) > 0 {
		next.Sessions = maps.Clone(cur.Sessions)
		for _, clientID := range expiredClients {
			delete(next.Sessions, clientID)
		}
	}

	return next, Reply{
		ExpiredSessions: uint32(len(expiredClients)),
		ExpiredRetained: uint32(len(expiredTopics)),
	}, ChangeEvent{
		Kind:           ChangeExpired,
		ExpiredTopics:  expiredTopics,
		ExpiredClients: expiredClients,
	}, nil
}
