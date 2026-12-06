package clustermqtt

import (
	"cmp"
	"container/heap"
	"fmt"
	"maps"
	"math"
	"slices"
	"sync"
	"time"

	"github.com/maxpert/amqp-go/internal/clusterqueue"
	"github.com/maxpert/amqp-go/internal/clusterraft"
)

// Compile-time assertion that Machine implements clusterraft.Machine.
var _ clusterraft.Machine = (*Machine)(nil)

// Machine is a deterministic Raft state machine for clustered MQTT sessions
// and retained messages. Apply and Restore execute serially in Raft log order
// with zero wall-clock or random calls; concurrent readers access committed
// state safely under RLock via Session, Retained, counts, or View.
type Machine struct {
	mu                sync.RWMutex
	epoch             uint64
	sessions          map[string]*SessionRecord
	subscriptions     *subscriptionIndex
	retained          map[string]*RetainedRecord
	retainedBytes     int64
	qos2OutgoingBytes int64
	expiries          expiryHeap
	retainedExpiries  map[string]*expiryItem
	sessionExpiries   map[string]*expiryItem
	// ephemeral holds the nodes with ephemeral (SSE) subscribers.
	ephemeral map[uint64]struct{}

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
		sessions:         make(map[string]*SessionRecord),
		subscriptions:    newSubscriptionIndex(),
		retained:         make(map[string]*RetainedRecord),
		retainedExpiries: make(map[string]*expiryItem),
		sessionExpiries:  make(map[string]*expiryItem),
		ephemeral:        make(map[uint64]struct{}),
		limits:           limits.normalized(),
		onChange:         onChange,
	}
}

type expiryKind uint8

const (
	expiryRetained expiryKind = iota
	expirySession
)

type expiryItem struct {
	deadline int64
	kind     expiryKind
	key      string
	index    int
}

type expiryHeap []*expiryItem

func (h expiryHeap) Len() int { return len(h) }
func (h expiryHeap) Less(i, j int) bool {
	if h[i].deadline != h[j].deadline {
		return h[i].deadline < h[j].deadline
	}
	if h[i].kind != h[j].kind {
		return h[i].kind < h[j].kind
	}
	return h[i].key < h[j].key
}
func (h expiryHeap) Swap(i, j int) {
	h[i], h[j] = h[j], h[i]
	h[i].index = i
	h[j].index = j
}
func (h *expiryHeap) Push(value any) {
	item := value.(*expiryItem)
	item.index = len(*h)
	*h = append(*h, item)
}
func (h *expiryHeap) Pop() any {
	old := *h
	last := len(old) - 1
	item := old[last]
	old[last] = nil
	item.index = -1
	*h = old[:last]
	return item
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
		Epoch:             m.epoch,
		Sessions:          sessions,
		Retained:          retained,
		RetainedBytes:     m.retainedBytes,
		QoS2OutgoingBytes: m.qos2OutgoingBytes,
		Ephemeral:         maps.Clone(m.ephemeral),
	}
}

// EphemeralNodes appends to dst the nodes flagged as having ephemeral
// subscribers, in ascending order.
func (m *Machine) EphemeralNodes(dst []uint64) []uint64 {
	m.mu.RLock()
	for id := range m.ephemeral {
		dst = append(dst, id)
	}
	m.mu.RUnlock()
	slices.Sort(dst)
	return dst
}

// VisitRetained visits retained records under a read lock. The callback must
// neither mutate the records nor hold on to references after returning.
func (m *Machine) VisitRetained(visit func(*RetainedRecord)) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	for _, retained := range m.retained {
		visit(retained)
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

// SessionEpoch reports the latest local session epoch for a client.
func (m *Machine) SessionEpoch(clientID string) uint64 {
	m.mu.RLock()
	defer m.mu.RUnlock()
	if session := m.sessions[clientID]; session != nil {
		return session.Epoch
	}
	return 0
}

// SessionSuperseded checks ownership after the local replica has applied the
// claim. A stale follower view cannot fence a newly accepted connection.
func (m *Machine) SessionSuperseded(clientID string, sessionEpoch, claimEpoch uint64) bool {
	m.mu.RLock()
	defer m.mu.RUnlock()
	if m.epoch < claimEpoch {
		return false
	}
	record := m.sessions[clientID]
	return record == nil || record.Epoch != sessionEpoch || !record.Connected
}

// SessionQueueSuperseded reports whether a claim's queue generation is no
// longer its session's: the session is gone, or a later claim started a new
// generation. Like SessionSuperseded it answers false until the local replica
// has applied the claim. Generations are never issued twice, so the queue of
// a superseded generation is one nothing references any more.
func (m *Machine) SessionQueueSuperseded(clientID string, queueGeneration, claimEpoch uint64) bool {
	m.mu.RLock()
	defer m.mu.RUnlock()
	if m.epoch < claimEpoch {
		return false
	}
	record := m.sessions[clientID]
	return record == nil || record.QueueGeneration != queueGeneration
}

// VisitSessions calls visit with session state under a read lock. The
// callback must neither mutate records nor retain references to them.
func (m *Machine) VisitSessions(visit func(*SessionRecord)) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	for _, session := range m.sessions {
		visit(session)
	}
}

// VisitMatchingSessions visits sessions with a matching regular subscription,
// persistent or connected, once per session queue the topic reaches. The derived topic index avoids a full
// session-table scan. The callback must neither mutate records nor retain them.
func (m *Machine) VisitMatchingSessions(topic string, visit func(*SessionRecord, SubscriptionMatch)) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	if m.subscriptions == nil {
		return
	}
	var scratch [16]subscriptionMatch
	for _, match := range m.subscriptions.match(topic, scratch[:0]) {
		if session := m.sessions[match.clientID]; session != nil {
			visit(session, match.SubscriptionMatch)
		}
	}
}

// SessionOwner reports the node a session is connected to; connected is false
// when the session is unknown or disconnected.
func (m *Machine) SessionOwner(clientID string) (owner uint64, connected bool) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	if session := m.sessions[clientID]; session != nil && session.Connected {
		return session.OwnerNodeID, true
	}
	return 0, false
}

// MatchSharedSubscriptions selects one connected member from every matching
// shared group. Membership is kept sorted on mutation, so selection is O(1)
// per matched group. nextSequence is called exactly once when a group matches
// and must not call back into Machine.
func (m *Machine) MatchSharedSubscriptions(topic string, nextSequence func() uint64) []SharedSubscriptionMatch {
	m.mu.RLock()
	defer m.mu.RUnlock()
	if m.subscriptions == nil || nextSequence == nil {
		return nil
	}
	return m.subscriptions.matchShared(topic, nextSequence)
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

// NextExpiryDeadline returns the earliest retained-message or unprotected
// disconnected-session expiry deadline in the committed local state.
func (m *Machine) NextExpiryDeadline() (int64, bool) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	if len(m.expiries) == 0 {
		return 0, false
	}
	return m.expiries[0].deadline, true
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
	case OpRecordQoS2Outgoing:
		mutated, reply, event, err = m.applyRecordQoS2OutgoingLocked(cmd.RecordQoS2Outgoing)
	case OpAdvanceQoS2Outgoing:
		mutated, reply, event, err = m.applyAdvanceQoS2OutgoingLocked(cmd.AdvanceQoS2Outgoing)
	case OpReleaseQoS2Outgoing:
		mutated, reply, event, err = m.applyReleaseQoS2OutgoingLocked(cmd.ReleaseQoS2Outgoing)
	case OpSetRetained:
		mutated, reply, event, err = m.applySetRetainedLocked(cmd.SetRetained)
	case OpExpire:
		mutated, reply, event, err = m.applyExpireLocked(cmd.Expire)
	case OpSetEphemeral:
		mutated, event, err = m.applySetEphemeralLocked(cmd.SetEphemeral)
	case OpRecoveryFence:
		// The reply epoch lets a submitting follower wait until its local
		// machine has applied every mutation visible to the leader.
		mutated = false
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

	switch event.Kind {
	case ChangeSessionClaimed, ChangeSessionDisconnected:
		m.subscriptions.replaceSession(event.ClientID, m.sessions[event.ClientID])
	case ChangeSubscriptionSet, ChangeSubscriptionRemoved:
		m.subscriptions.updateFilter(event.ClientID, m.sessions[event.ClientID], event.Topic)
	case ChangeExpired:
		for _, clientID := range event.ExpiredClients {
			m.subscriptions.replaceSession(clientID, nil)
		}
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
	state := captureSnapshotLocked(m.epoch, m.sessions, m.retained, m.ephemeral)
	m.mu.RUnlock()
	return encodeSnapshot(&state)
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
	m.subscriptions = newSubscriptionIndex()
	for clientID, session := range m.sessions {
		m.subscriptions.replaceSession(clientID, session)
	}
	m.retained = view.Retained
	m.ephemeral = view.Ephemeral
	m.retainedBytes = view.RetainedBytes
	m.qos2OutgoingBytes = view.QoS2OutgoingBytes
	m.rebuildExpiriesLocked()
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

func sessionExpiryDeadline(s *SessionRecord) (int64, bool) {
	// A stored Will is a durable publication in progress. Session expiry only
	// becomes eligible after the Will is acknowledged and cleared.
	if s == nil || s.Connected || s.Will != nil || s.SessionExpiryNS < 0 || s.DisconnectedAtNS <= 0 {
		return 0, false
	}
	if s.SessionExpiryNS == 0 {
		return s.DisconnectedAtNS, true
	}
	if s.DisconnectedAtNS > math.MaxInt64-s.SessionExpiryNS {
		return 0, false
	}
	return s.DisconnectedAtNS + s.SessionExpiryNS, true
}

func (m *Machine) expiryItems(kind expiryKind) map[string]*expiryItem {
	if kind == expiryRetained {
		return m.retainedExpiries
	}
	return m.sessionExpiries
}

func (m *Machine) setExpiryLocked(kind expiryKind, key string, deadline int64, enabled bool) {
	items := m.expiryItems(kind)
	if item := items[key]; item != nil {
		if !enabled {
			heap.Remove(&m.expiries, item.index)
			delete(items, key)
			return
		}
		if item.deadline != deadline {
			item.deadline = deadline
			heap.Fix(&m.expiries, item.index)
		}
		return
	}
	if !enabled {
		return
	}
	item := &expiryItem{deadline: deadline, kind: kind, key: key}
	items[key] = item
	heap.Push(&m.expiries, item)
}

func (m *Machine) refreshSessionExpiryLocked(clientID string) {
	deadline, ok := sessionExpiryDeadline(m.sessions[clientID])
	m.setExpiryLocked(expirySession, clientID, deadline, ok)
}

func (m *Machine) refreshRetainedExpiryLocked(topic string) {
	record := m.retained[topic]
	if record == nil || record.ExpiresAtNS <= 0 {
		m.setExpiryLocked(expiryRetained, topic, 0, false)
		return
	}
	m.setExpiryLocked(expiryRetained, topic, record.ExpiresAtNS, true)
}

func (m *Machine) rebuildExpiriesLocked() {
	m.expiries = nil
	m.retainedExpiries = make(map[string]*expiryItem)
	m.sessionExpiries = make(map[string]*expiryItem)
	for topic := range m.retained {
		m.refreshRetainedExpiryLocked(topic)
	}
	for clientID := range m.sessions {
		m.refreshSessionExpiryLocked(clientID)
	}
}

func willPublishDeadline(disconnectedAtNS, sessionExpiryNS int64, delaySec uint32) int64 {
	delayNS := int64(delaySec) * int64(time.Second)
	deadline := disconnectedAtNS
	if disconnectedAtNS <= math.MaxInt64-delayNS {
		deadline += delayNS
	} else {
		deadline = math.MaxInt64
	}
	if sessionExpiryNS >= 0 {
		expiryDeadline := disconnectedAtNS
		if disconnectedAtNS <= math.MaxInt64-sessionExpiryNS {
			expiryDeadline += sessionExpiryNS
		} else {
			expiryDeadline = math.MaxInt64
		}
		if expiryDeadline < deadline {
			deadline = expiryDeadline
		}
	}
	return deadline
}

const willPublishLeaseNS = int64(30 * time.Second)

func willLeaseDeadline(nowNS int64) int64 {
	if nowNS > math.MaxInt64-willPublishLeaseNS {
		return math.MaxInt64
	}
	return nowNS + willPublishLeaseNS
}

func cloneSessionDeep(s *SessionRecord) *SessionRecord {
	if s == nil {
		return nil
	}
	cp := *s
	cp.Will = cloneWill(s.Will)
	cp.Subscriptions = maps.Clone(s.Subscriptions)
	cp.QoS2InboundPIDs = maps.Clone(s.QoS2InboundPIDs)
	cp.QoS2Outgoing = make(map[uint16]QoS2OutgoingRecord, len(s.QoS2Outgoing))
	for packetID, record := range s.QoS2Outgoing {
		cp.QoS2Outgoing[packetID] = cloneQoS2Outgoing(record)
	}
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
		newEpoch            uint64
		queueGeneration     uint64
		prevQueueGeneration uint64
		prevOwner           uint64
		prevEpoch           uint64
		prevConnected       bool
		sessionPresent      bool
		subs                map[string]SubscriptionRecord
		pids                map[uint16]struct{}
		outgoing            map[uint16]QoS2OutgoingRecord
		replySubs           []SubscriptionRecord
		replyPIDs           []uint16
		replyOutgoing       []QoS2OutgoingRecord
	)

	if existing != nil {
		prevOwner = existing.OwnerNodeID
		prevEpoch = existing.Epoch
		prevConnected = existing.Connected
		newEpoch = existing.Epoch + 1
		prevQueueGeneration = existing.QueueGeneration

		expired := isSessionExpired(existing, c.NowUnixNS)
		if existing.Will != nil {
			deadlineReached := !existing.Connected && existing.WillPublishAtNS > 0 && c.NowUnixNS >= existing.WillPublishAtNS
			leaseActive := existing.WillPublishing && c.NowUnixNS < existing.WillLeaseUntilNS
			mustPublish := leaseActive || c.CleanSession || expired ||
				existing.SessionExpiryNS == 0 || existing.Will.DelayIntervalSec == 0 || deadlineReached
			if mustPublish {
				alreadyPublishing := leaseActive
				if !alreadyPublishing {
					existing.WillPublishing = true
					existing.WillLeaseUntilNS = willLeaseDeadline(c.NowUnixNS)
					existing.WillAttemptID = c.WillAttemptID
					existing.Connected = false
					if existing.DisconnectedAtNS == 0 {
						existing.DisconnectedAtNS = c.NowUnixNS
					}
					existing.WillPublishAtNS = c.NowUnixNS
					existing.UpdatedAtNS = c.NowUnixNS
				}
				return !alreadyPublishing, Reply{
					SessionEpoch: existing.Epoch, QueueGeneration: existing.QueueGeneration,
					PrevOwnerNodeID: existing.OwnerNodeID, PrevEpoch: existing.Epoch,
					PrevConnected: existing.Connected, Will: cloneWill(existing.Will),
					WillPublishAtNS: existing.WillPublishAtNS, WillRequired: true,
					WillAttemptID: existing.WillAttemptID, Duplicate: alreadyPublishing,
				}, ChangeEvent{Kind: ChangeSessionClaimed, ClientID: c.ClientID, SessionEpoch: existing.Epoch}, nil
			}
		}
		if !c.CleanSession && !expired {
			sessionPresent = true
			queueGeneration = existing.QueueGeneration
			subs = existing.Subscriptions
			pids = existing.QoS2InboundPIDs
			outgoing = existing.QoS2Outgoing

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
			if len(outgoing) > 0 {
				replyOutgoing = make([]QoS2OutgoingRecord, 0, len(outgoing))
				for _, record := range outgoing {
					replyOutgoing = append(replyOutgoing, cloneQoS2Outgoing(record))
				}
				slices.SortFunc(replyOutgoing, func(a, b QoS2OutgoingRecord) int { return cmp.Compare(a.PacketID, b.PacketID) })
			}
		}
	} else {
		// Session epochs must not be reused after the prior record has been
		// deleted: a delayed disconnect carrying an old epoch must stay fenced.
		newEpoch = m.epoch + 1
	}
	if !sessionPresent {
		queueGeneration = newQueueGeneration(m.epoch, c)
		// Apply's increment raises the epoch to the generation, so every
		// later generation is above it: none is ever issued twice.
		m.epoch = queueGeneration - 1
	}
	if subs == nil {
		subs = make(map[string]SubscriptionRecord)
	}
	if pids == nil {
		pids = make(map[uint16]struct{})
	}
	if outgoing == nil {
		outgoing = make(map[uint16]QoS2OutgoingRecord)
	}
	if existing != nil && !sessionPresent {
		m.qos2OutgoingBytes -= qos2OutgoingSessionBytes(existing.QoS2Outgoing)
	}

	m.sessions[c.ClientID] = &SessionRecord{
		ClientID:         c.ClientID,
		OwnerNodeID:      c.OwnerNodeID,
		Epoch:            newEpoch,
		QueueGeneration:  queueGeneration,
		CleanSession:     c.CleanSession,
		Connected:        true,
		SessionExpiryNS:  c.SessionExpiryNS,
		DisconnectedAtNS: 0,
		WillPublishAtNS:  0,
		WillPublishing:   false,
		WillLeaseUntilNS: 0,
		Will:             cloneWill(c.Will),
		Subscriptions:    subs,
		QoS2InboundPIDs:  pids,
		QoS2Outgoing:     outgoing,
		UpdatedAtNS:      c.NowUnixNS,
	}
	m.refreshSessionExpiryLocked(c.ClientID)

	return true, Reply{
		SessionEpoch:        newEpoch,
		QueueGeneration:     queueGeneration,
		PrevQueueGeneration: prevQueueGeneration,
		PrevOwnerNodeID:     prevOwner,
		PrevEpoch:           prevEpoch,
		PrevConnected:       prevConnected,
		SessionPresent:      sessionPresent,
		Subscriptions:       replySubs,
		QoS2InboundPIDs:     replyPIDs,
		QoS2Outgoing:        replyOutgoing,
	}, ChangeEvent{
		Kind:         ChangeSessionClaimed,
		ClientID:     c.ClientID,
		SessionEpoch: newEpoch,
	}, nil
}

// queuePlacementCandidates bounds the generations a claim tries for a queue
// on a shard the claiming node leads. With a third of the shards local, the
// first candidate hits one in three and all of them miss about once in 10^11.
const queuePlacementCandidates = 64

// newQueueGeneration is a new session's queue generation: the first of the
// generations after epoch whose queue lands on one of the claim's local
// shards, or the next epoch if none in queuePlacementCandidates does. The
// state-machine epoch is persisted in snapshots and increases for every
// mutation, and every input is in the log, so all replicas pick the same one.
func newQueueGeneration(epoch uint64, c *ClaimSessionCmd) uint64 {
	if c.QueueShards == 0 || len(c.LocalQueueShards) == 0 {
		return epoch + 1
	}
	for generation := epoch + 1; generation <= epoch+queuePlacementCandidates; generation++ {
		shard := clusterqueue.ShardFor(SessionQueueName(c.ClientID, generation), c.QueueShards)
		if _, local := slices.BinarySearch(c.LocalQueueShards, shard); local {
			return generation
		}
	}
	return epoch + 1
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
	if d.ReleaseWillPublishing {
		if existing.Will == nil || !existing.WillPublishing {
			return false, Reply{SessionEpoch: existing.Epoch, QueueGeneration: existing.QueueGeneration}, ChangeEvent{}, nil
		}
		if d.WillAttemptID == 0 || d.WillAttemptID != existing.WillAttemptID {
			return false, Reply{SessionEpoch: existing.Epoch, Fenced: true, WillAttemptID: existing.WillAttemptID}, ChangeEvent{}, nil
		}
		existing.WillPublishing = false
		existing.WillLeaseUntilNS = 0
		existing.WillAttemptID = 0
		existing.UpdatedAtNS = d.NowUnixNS
		return true, Reply{
			SessionEpoch: existing.Epoch, QueueGeneration: existing.QueueGeneration,
			Will: cloneWill(existing.Will), WillPublishAtNS: existing.WillPublishAtNS,
		}, ChangeEvent{}, nil
	}
	if d.RecoverWill && !existing.Connected {
		if existing.Will == nil {
			return false, Reply{SessionEpoch: existing.Epoch, QueueGeneration: existing.QueueGeneration}, ChangeEvent{}, nil
		}
		if d.ResetWillPublishing {
			if !existing.WillPublishing || d.NowUnixNS >= existing.WillLeaseUntilNS {
				existing.WillPublishing = false
				existing.WillLeaseUntilNS = 0
				existing.WillAttemptID = 0
			}
			existing.UpdatedAtNS = d.NowUnixNS
			return true, Reply{
				SessionEpoch: existing.Epoch, QueueGeneration: existing.QueueGeneration,
				Will: cloneWill(existing.Will), WillPublishAtNS: existing.WillPublishAtNS,
			}, ChangeEvent{}, nil
		}
		if existing.WillPublishing && d.WillAttemptID != 0 && d.WillAttemptID == existing.WillAttemptID {
			existing.WillLeaseUntilNS = willLeaseDeadline(d.NowUnixNS)
			existing.UpdatedAtNS = d.NowUnixNS
			return true, Reply{
				SessionEpoch: existing.Epoch, QueueGeneration: existing.QueueGeneration,
				Will: cloneWill(existing.Will), WillPublishAtNS: existing.WillPublishAtNS,
				WillAttemptID: existing.WillAttemptID,
			}, ChangeEvent{}, nil
		}
		alreadyPublishing := existing.WillPublishing && d.NowUnixNS < existing.WillLeaseUntilNS
		if existing.WillPublishing && !alreadyPublishing {
			existing.WillPublishing = false
			existing.WillLeaseUntilNS = 0
			existing.WillAttemptID = 0
		}
		changed := false
		if existing.WillPublishing || existing.WillPublishAtNS == 0 || d.NowUnixNS >= existing.WillPublishAtNS {
			if !existing.WillPublishing {
				existing.WillPublishing = true
				existing.WillLeaseUntilNS = willLeaseDeadline(d.NowUnixNS)
				existing.WillAttemptID = d.WillAttemptID
				existing.UpdatedAtNS = d.NowUnixNS
				changed = true
			}
		}
		return changed, Reply{
			SessionEpoch: existing.Epoch, QueueGeneration: existing.QueueGeneration,
			Will: cloneWill(existing.Will), WillPublishAtNS: existing.WillPublishAtNS,
			Duplicate: alreadyPublishing, WillAttemptID: existing.WillAttemptID,
		}, ChangeEvent{}, nil
	}

	expiryNS := existing.SessionExpiryNS
	if d.HasSessionExpiryOverride {
		expiryNS = d.SessionExpiryNS
	}
	wasConnected := existing.Connected

	if d.ClearWill {
		if existing.WillPublishing && (d.WillAttemptID == 0 || d.WillAttemptID != existing.WillAttemptID) {
			return false, Reply{SessionEpoch: existing.Epoch, Fenced: true, WillAttemptID: existing.WillAttemptID}, ChangeEvent{}, nil
		}
		existing.Will = nil
		existing.WillPublishAtNS = 0
		existing.WillPublishing = false
		existing.WillLeaseUntilNS = 0
		existing.WillAttemptID = 0
	}

	var sessionDeleted bool
	if expiryNS == 0 && existing.Will == nil {
		m.qos2OutgoingBytes -= qos2OutgoingSessionBytes(existing.QoS2Outgoing)
		delete(m.sessions, d.ClientID)
		m.refreshSessionExpiryLocked(d.ClientID)
		sessionDeleted = true
	} else {
		existing.Connected = false
		existing.SessionExpiryNS = expiryNS
		if wasConnected {
			existing.DisconnectedAtNS = d.NowUnixNS
			if existing.Will != nil {
				existing.WillPublishAtNS = willPublishDeadline(d.NowUnixNS, expiryNS, existing.Will.DelayIntervalSec)
				existing.WillPublishing = false
				existing.WillLeaseUntilNS = 0
				existing.WillAttemptID = 0
			}
		}
		existing.UpdatedAtNS = d.NowUnixNS
		m.refreshSessionExpiryLocked(d.ClientID)
	}

	return true, Reply{
		SessionEpoch:    existing.Epoch,
		QueueGeneration: existing.QueueGeneration,
		SessionDeleted:  sessionDeleted,
		Will:            cloneWill(existing.Will),
		WillPublishAtNS: existing.WillPublishAtNS,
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

func (m *Machine) applyRecordQoS2OutgoingLocked(q *QoS2OutgoingCmd) (bool, Reply, ChangeEvent, error) {
	if q == nil || q.ClientID == "" || q.Record.PacketID == 0 || q.Record.Sequence == 0 ||
		q.Record.Stage != QoS2OutgoingUnsent || q.Record.SharedFilter == "" || len(q.Record.Publish) == 0 {
		return false, Reply{}, ChangeEvent{}, fmt.Errorf("%w: invalid record QoS 2 outgoing command", ErrInvalidCommand)
	}
	existing := m.sessions[q.ClientID]
	if existing == nil {
		return false, Reply{}, ChangeEvent{}, ErrSessionNotFound
	}
	if q.Epoch != existing.Epoch {
		return false, Reply{SessionEpoch: existing.Epoch, Fenced: true}, ChangeEvent{}, nil
	}
	if _, duplicate := existing.QoS2Outgoing[q.Record.PacketID]; duplicate {
		return false, Reply{SessionEpoch: existing.Epoch, Duplicate: true}, ChangeEvent{}, nil
	}
	if len(existing.QoS2Outgoing) >= m.limits.MaxQoS2InflightPerSession {
		return false, Reply{}, ChangeEvent{}, ErrMaxQoS2InflightExceeded
	}
	if existing.QoS2Outgoing == nil {
		existing.QoS2Outgoing = make(map[uint16]QoS2OutgoingRecord, 1)
	}
	recordBytes := qos2OutgoingRecordBytes(q.Record)
	if m.qos2OutgoingBytes > m.limits.MaxQoS2OutgoingBytes-recordBytes {
		return false, Reply{}, ChangeEvent{}, ErrMaxQoS2OutgoingBytesExceeded
	}
	// DecodeCommand already gave this apply operation its own payload buffer.
	existing.QoS2Outgoing[q.Record.PacketID] = q.Record
	m.qos2OutgoingBytes += recordBytes
	existing.UpdatedAtNS = q.NowUnixNS
	return true, Reply{SessionEpoch: existing.Epoch}, ChangeEvent{Kind: ChangeQoS2Recorded, ClientID: q.ClientID}, nil
}

func (m *Machine) applyAdvanceQoS2OutgoingLocked(q *QoS2OutgoingCmd) (bool, Reply, ChangeEvent, error) {
	if q == nil || q.ClientID == "" || q.PacketID == 0 ||
		(q.Stage != QoS2OutgoingPublish && q.Stage != QoS2OutgoingPubRel) {
		return false, Reply{}, ChangeEvent{}, fmt.Errorf("%w: invalid advance QoS 2 outgoing command", ErrInvalidCommand)
	}
	existing := m.sessions[q.ClientID]
	if existing == nil {
		return false, Reply{}, ChangeEvent{}, ErrSessionNotFound
	}
	if q.Epoch != existing.Epoch {
		return false, Reply{SessionEpoch: existing.Epoch, Fenced: true}, ChangeEvent{}, nil
	}
	record, ok := existing.QoS2Outgoing[q.PacketID]
	if !ok || record.Stage == q.Stage {
		return false, Reply{SessionEpoch: existing.Epoch}, ChangeEvent{}, nil
	}
	if (record.Stage == QoS2OutgoingUnsent && q.Stage != QoS2OutgoingPublish) ||
		(record.Stage == QoS2OutgoingPublish && q.Stage != QoS2OutgoingPubRel) ||
		record.Stage == QoS2OutgoingPubRel {
		return false, Reply{}, ChangeEvent{}, fmt.Errorf("%w: invalid outgoing QoS 2 stage transition", ErrInvalidCommand)
	}
	record.Stage = q.Stage
	existing.QoS2Outgoing[q.PacketID] = record
	existing.UpdatedAtNS = q.NowUnixNS
	return true, Reply{SessionEpoch: existing.Epoch}, ChangeEvent{Kind: ChangeQoS2Recorded, ClientID: q.ClientID}, nil
}

func (m *Machine) applyReleaseQoS2OutgoingLocked(q *QoS2OutgoingCmd) (bool, Reply, ChangeEvent, error) {
	if q == nil || q.ClientID == "" || q.PacketID == 0 {
		return false, Reply{}, ChangeEvent{}, fmt.Errorf("%w: invalid release QoS 2 outgoing command", ErrInvalidCommand)
	}
	existing := m.sessions[q.ClientID]
	if existing == nil {
		return false, Reply{}, ChangeEvent{}, ErrSessionNotFound
	}
	if q.Epoch != existing.Epoch {
		return false, Reply{SessionEpoch: existing.Epoch, Fenced: true}, ChangeEvent{}, nil
	}
	if _, ok := existing.QoS2Outgoing[q.PacketID]; !ok {
		return false, Reply{SessionEpoch: existing.Epoch}, ChangeEvent{}, nil
	}
	record := existing.QoS2Outgoing[q.PacketID]
	delete(existing.QoS2Outgoing, q.PacketID)
	m.qos2OutgoingBytes -= qos2OutgoingRecordBytes(record)
	existing.UpdatedAtNS = q.NowUnixNS
	return true, Reply{SessionEpoch: existing.Epoch}, ChangeEvent{Kind: ChangeQoS2Released, ClientID: q.ClientID}, nil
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
		m.refreshRetainedExpiryLocked(r.Topic)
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
		UserProperties:   append([]WillUserProperty(nil), r.UserProperties...),
		UpdatedAtNS:      r.NowUnixNS,
	}
	newSize := retainedRecordBytes(rec)
	newTotal := m.retainedBytes - oldSize + newSize
	if newTotal > m.limits.MaxRetainedBytes {
		return false, Reply{}, ChangeEvent{}, ErrMaxRetainedBytesExceeded
	}

	m.retained[r.Topic] = rec
	m.refreshRetainedExpiryLocked(r.Topic)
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
	var expiredClients []string
	var expiredQueues []QueueIdentity
	var freedBytes int64
	var freedOutgoingBytes int64
	for len(m.expiries) > 0 && m.expiries[0].deadline <= e.NowUnixNS {
		item := heap.Pop(&m.expiries).(*expiryItem)
		delete(m.expiryItems(item.kind), item.key)

		switch item.kind {
		case expiryRetained:
			record := m.retained[item.key]
			if record == nil || record.ExpiresAtNS <= 0 || record.ExpiresAtNS > e.NowUnixNS {
				continue
			}
			expiredTopics = append(expiredTopics, item.key)
			freedBytes += retainedRecordBytes(record)
			delete(m.retained, item.key)
		case expirySession:
			session := m.sessions[item.key]
			if session == nil || session.Will != nil || !isSessionExpired(session, e.NowUnixNS) {
				continue
			}
			expiredClients = append(expiredClients, item.key)
			expiredQueues = append(expiredQueues, QueueIdentity{ClientID: item.key, Generation: session.QueueGeneration})
			freedOutgoingBytes += qos2OutgoingSessionBytes(session.QoS2Outgoing)
			delete(m.sessions, item.key)
		}
	}

	if len(expiredTopics) == 0 && len(expiredClients) == 0 {
		return false, Reply{}, ChangeEvent{}, nil
	}

	slices.SortFunc(expiredTopics, cmp.Compare[string])
	slices.SortFunc(expiredClients, cmp.Compare[string])
	slices.SortFunc(expiredQueues, func(a, b QueueIdentity) int { return cmp.Compare(a.ClientID, b.ClientID) })

	m.retainedBytes -= freedBytes
	m.qos2OutgoingBytes -= freedOutgoingBytes

	return true, Reply{
		ExpiredSessions: uint32(len(expiredClients)),
		ExpiredRetained: uint32(len(expiredTopics)),
		ExpiredQueues:   expiredQueues,
	}, ChangeEvent{
		Kind:           ChangeExpired,
		ExpiredTopics:  expiredTopics,
		ExpiredClients: expiredClients,
	}, nil
}

// applySetEphemeralLocked sets or clears a node's ephemeral flag. Setting a set
// flag or clearing a clear one changes nothing.
func (m *Machine) applySetEphemeralLocked(c *SetEphemeralCmd) (bool, ChangeEvent, error) {
	if c == nil || c.NodeID == 0 {
		return false, ChangeEvent{}, fmt.Errorf("%w: missing SetEphemeral payload", ErrInvalidCommand)
	}
	_, set := m.ephemeral[c.NodeID]
	if set == c.Active {
		return false, ChangeEvent{}, nil
	}
	if c.Active {
		if len(m.ephemeral) >= maxWireIDs {
			return false, ChangeEvent{}, fmt.Errorf("%w: too many ephemeral nodes", ErrInvalidCommand)
		}
		m.ephemeral[c.NodeID] = struct{}{}
	} else {
		delete(m.ephemeral, c.NodeID)
	}
	return true, ChangeEvent{Kind: ChangeEphemeral}, nil
}
