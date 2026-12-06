package mqtt

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"log"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/maxpert/amqp-go/internal/cluster"
	"github.com/maxpert/amqp-go/internal/clustermqtt"
)

// Offline queue naming prefixes for durable clusterqueue-backed MQTT queues.
const OfflineSessionQueuePrefix = clustermqtt.OfflineSessionQueuePrefix

var (
	ErrClusterStoreConfig = errors.New("mqtt: cluster store requires machine and submitter")
	ErrOfflineStoreNil    = errors.New("mqtt: offline queue store is not configured")
	ErrInvalidTopic       = errors.New("mqtt: invalid topic name")
	ErrWillPublishBusy    = errors.New("mqtt: Will publication is owned by another live attempt")
)

// MQTTSubmitter proposes encoded clustermqtt commands to the MQTT Raft group.
// Satisfied directly by *cluster.Node.
type MQTTSubmitter interface {
	SubmitMQTT(ctx context.Context, cmd []byte) ([]byte, error)
}

// OfflineMessage represents a single QoS 1/2 PUBLISH persisted for an offline
// persistent MQTT session.
type OfflineMessage struct {
	// DeliveryID names the current queue reservation. QueueMessageID is the
	// stable durable identity retained across requeue, and Redelivered records
	// whether the queue has exposed this message in an earlier reservation.
	// None are part of the stored message body.
	DeliveryID      uint64 `json:"-"`
	QueueMessageID  uint64 `json:"-"`
	Redelivered     bool   `json:"-"`
	Topic           string
	Payload         []byte
	QoS             byte
	Retain          bool       `json:",omitempty"`
	Properties      Properties `json:",omitzero"`
	ExpiresAtUnixNS int64      `json:",omitempty"`
	// Filters are the subscriber's filters that matched a routed message;
	// delivery resolves RETAIN and Subscription Identifiers from them.
	Filters []string `json:",omitempty"`
}

// OfflineQueueStore abstracts the durable clusterqueue / ClusterBroker backend
// used for MQTT offline session queues (\x00mqtt.session.<clientID>).
type OfflineQueueStore interface {
	EnsureQueue(ctx context.Context, queueName string, args map[string]any) error
	DeleteQueue(ctx context.Context, queueName string) error
	Enqueue(ctx context.Context, queueName string, msg OfflineMessage, ttl time.Duration) error
	Drain(ctx context.Context, queueName string, maxCount int) ([]OfflineMessage, error)
	Ack(ctx context.Context, queueName string, deliveryID uint64) error
	Requeue(ctx context.Context, queueName string, deliveryID uint64) error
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
	ClaimEpoch      uint64
	QueueGeneration uint64
	PrevOwnerNodeID uint64
	PrevEpoch       uint64
	PrevConnected   bool
	SessionPresent  bool
	Subscriptions   map[string]clustermqtt.SubscriptionRecord
	QoS2InboundPIDs map[uint16]struct{}
	QoS2Outgoing    []clustermqtt.QoS2OutgoingRecord
	RequiredWill    *RecoveredWill
	WillReady       bool
}

// DisconnectRequest describes a client disconnect fenced by Epoch.
type DisconnectRequest struct {
	ClientID                 string
	Epoch                    uint64
	ClearWill                bool
	HasSessionExpiryOverride bool
	SessionExpiryNS          int64
	NowUnixNS                int64
	WillAttemptID            uint64
}

// RecoveredWill is a crash-surviving Will publication claimed by this node.
// The Will remains replicated until CompleteRecoveredWill acknowledges that it
// was handled, so a broker crash during publication causes a retry.
type RecoveredWill struct {
	ClientID        string
	Epoch           uint64
	Will            *clustermqtt.WillRecord
	PublishAtUnixNS int64
	AttemptID       uint64
}

// RecoveryBatch bounds startup recovery work and memory. More reports that
// additional owned sessions remain after this batch; sessions without Wills
// still count toward Processed so repeated attempts make forward progress.
type RecoveryBatch struct {
	Wills     []RecoveredWill
	More      bool
	NextAfter string
}

type recoveryCandidate struct {
	clientID  string
	epoch     uint64
	hasWill   bool
	willBytes int
}

const (
	recoveryBatchSize         = 128
	recoveryBatchMaxWills     = 32
	recoveryBatchMaxWillBytes = 16 << 20
)

// OfflineTarget is a disconnected persistent session whose subscription
// matches a published topic.
type OfflineTarget struct {
	ClientID        string
	QueueGeneration uint64
	QoS             byte
	// Filters are the session's filters of that queue that matched.
	Filters []string
}

// PersistentSessionStore is the clean persistence boundary for clustered MQTT
// sessions, retained messages, and offline QoS 1/2 queues.
type PersistentSessionStore interface {
	RecoverOwnedSessions(ctx context.Context, nowUnixNS int64) (RecoveryBatch, error)
	RecoverOwnedSessionsAfter(ctx context.Context, nowUnixNS int64, afterClientID string) (RecoveryBatch, error)
	ClaimSession(ctx context.Context, req ClaimSessionRequest) (ClaimSessionResult, error)
	Disconnect(ctx context.Context, req DisconnectRequest) (fenced bool, err error)
	CompleteRecoveredWill(ctx context.Context, clientID string, epoch uint64, nowUnixNS int64) (fenced bool, err error)
	BeginWillPublish(ctx context.Context, pending RecoveredWill, nowUnixNS int64) (attemptID uint64, ready, fenced bool, err error)
	AbortWillPublish(ctx context.Context, pending RecoveredWill, nowUnixNS int64) (fenced bool, err error)
	CompleteWillPublish(ctx context.Context, pending RecoveredWill, nowUnixNS int64) (fenced bool, err error)
	SaveSubscription(ctx context.Context, clientID string, epoch uint64, sub clustermqtt.SubscriptionRecord, nowUnixNS int64) (fenced bool, err error)
	RemoveSubscription(ctx context.Context, clientID string, epoch uint64, filter string, nowUnixNS int64) (fenced bool, err error)
	RecordQoS2Inbound(ctx context.Context, clientID string, epoch uint64, packetID uint16, nowUnixNS int64) (duplicate, fenced bool, err error)
	ReleaseQoS2Inbound(ctx context.Context, clientID string, epoch uint64, packetID uint16, nowUnixNS int64) (fenced bool, err error)
	RecordQoS2Outgoing(
		ctx context.Context, clientID string, epoch uint64, record clustermqtt.QoS2OutgoingRecord, nowUnixNS int64,
	) (fenced bool, err error)
	AdvanceQoS2Outgoing(
		ctx context.Context, clientID string, epoch uint64, packetID uint16, stage byte, nowUnixNS int64,
	) (fenced bool, err error)
	ReleaseQoS2Outgoing(ctx context.Context, clientID string, epoch uint64, packetID uint16, nowUnixNS int64) (fenced bool, err error)
	EnqueueOffline(ctx context.Context, clientID string, queueGeneration uint64, msg OfflineMessage) error
	DrainOffline(ctx context.Context, clientID string, queueGeneration uint64, maxCount int) ([]OfflineMessage, error)
	AckOffline(ctx context.Context, clientID string, queueGeneration, deliveryID uint64) error
	RequeueOffline(ctx context.Context, clientID string, queueGeneration, deliveryID uint64) error
	SetRetained(ctx context.Context, msg RetainedMessage) error
	GetRetained(topic string, nowUnixNS int64) (RetainedMessage, bool)
	Expire(ctx context.Context, nowUnixNS int64) (expiredSessions, expiredRetained uint32, err error)
	LocalSessionEpoch(clientID string) uint64
	SessionSuperseded(clientID string, sessionEpoch, claimEpoch uint64) bool
	MatchRemote(topic string, pubQoS byte, nowUnixNS int64, shared []SharedTarget, publisher string) RemoteRoute
	SetEphemeral(ctx context.Context, active bool) error
}

// Compile-time check that ClusterSessionStore satisfies PersistentSessionStore.
var _ PersistentSessionStore = (*ClusterSessionStore)(nil)

// ClusterStoreConfig configures a ClusterSessionStore.
// QueuePlacement reports the data shard count and the shards, in increasing
// order, whose leadership the cluster keeps on this node.
type QueuePlacement interface {
	PreferredLocalShards() (uint64, []uint64)
}

type ClusterStoreConfig struct {
	NodeID    uint64
	Machine   *clustermqtt.Machine
	Submitter MQTTSubmitter
	// Placement, when set, puts a new session's queue on a shard this node
	// leads: RabbitMQ's default client-local queue_leader_locator.
	Placement         QueuePlacement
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
	placement         QueuePlacement
	offline           OfflineQueueStore
	defaultMessageTTL time.Duration
	now               func() time.Time

	retained     atomic.Pointer[RetainedStore]
	retainedSync sync.Mutex
	sharedSeq    atomic.Uint64
	willAttempt  atomic.Uint64

	recoveryMu         sync.Mutex
	recoveryCandidates []recoveryCandidate
	recoveryAfter      string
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
		placement:         cfg.Placement,
		offline:           cfg.OfflineQueues,
		defaultMessageTTL: cfg.DefaultMessageTTL,
		now:               cfg.Now,
	}
	s.willAttempt.Store(uint64(cfg.Now().UnixNano()) ^ (cfg.NodeID << 32))
	s.rebuildRetainedTrie()
	return s, nil
}

// OnChange keeps the local RetainedStore trie synchronized with committed Raft
// mutations and snapshot restores. Install it via node.SetMQTTOnChange(store.OnChange).
// It runs on the Raft apply goroutine and never blocks on I/O.
func (s *ClusterSessionStore) OnChange(ev clustermqtt.ChangeEvent) {
	s.retainedSync.Lock()
	defer s.retainedSync.Unlock()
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
	s.machine.VisitRetained(func(rec *clustermqtt.RetainedRecord) {
		rs.Set(rec.Topic, retainedRecordToMessage(rec))
	})
	if current := s.retained.Load(); current != nil {
		current.replaceFrom(rs)
		return
	}
	s.retained.Store(rs)
}

// RetainedStore exposes the local committed retained trie used by management
// and HTTP read paths. The pointer remains stable across snapshot restores.
func (s *ClusterSessionStore) RetainedStore() *RetainedStore { return s.retained.Load() }

// Refresh rebuilds the local retained index after installing OnChange, closing
// the initialization window between the first snapshot read and callback registration.
func (s *ClusterSessionStore) Refresh() {
	s.retainedSync.Lock()
	defer s.retainedSync.Unlock()
	s.rebuildRetainedTrie()
}

// RecoverOwnedSessions fences sessions this node still owned when its previous
// process stopped abruptly and returns their pending Wills. Call it before
// accepting new MQTT connections. A Will remains durable until
// CompleteRecoveredWill, so an interrupted publication is retried. A concurrent
// takeover is protected by the session epoch and is left intact.
func (s *ClusterSessionStore) RecoverOwnedSessions(ctx context.Context, nowUnixNS int64) (RecoveryBatch, error) {
	return s.RecoverOwnedSessionsAfter(ctx, nowUnixNS, "")
}

// RecoverOwnedSessionsAfter returns the next stable ClientID-ordered recovery
// page. A normal cursor sequence consumes one sorted candidate snapshot, so
// later pages do not rescan the session table. Every saved candidate is still
// revalidated by its epoch-fenced command before recovery mutates it.
//
//nolint:gocyclo // Candidate paging and epoch-fenced recovery are one ordered replicated operation.
func (s *ClusterSessionStore) RecoverOwnedSessionsAfter(ctx context.Context, nowUnixNS int64, afterClientID string) (RecoveryBatch, error) {
	s.recoveryMu.Lock()
	defer s.recoveryMu.Unlock()
	if err := s.syncCommitted(ctx); err != nil {
		return RecoveryBatch{}, err
	}
	if afterClientID == "" || s.recoveryCandidates == nil || afterClientID != s.recoveryAfter {
		candidates := make([]recoveryCandidate, 0)
		s.machine.VisitSessions(func(session *clustermqtt.SessionRecord) {
			if session.ClientID > afterClientID && session.OwnerNodeID == s.nodeID && (session.Connected || session.Will != nil) {
				candidates = append(candidates, recoveryCandidate{
					clientID: session.ClientID, epoch: session.Epoch, hasWill: session.Will != nil,
					willBytes: recoveredWillBytes(session.Will),
				})
			}
		})
		slices.SortFunc(candidates, func(a, b recoveryCandidate) int { return cmp.Compare(a.clientID, b.clientID) })
		s.recoveryCandidates = candidates
		s.recoveryAfter = afterClientID
	}
	candidates := s.recoveryCandidates
	pageSize := min(len(candidates), recoveryBatchSize)
	batch := RecoveryBatch{Wills: make([]RecoveredWill, 0)}
	willBytes := 0
	consumed := 0
	for i, session := range candidates[:pageSize] {
		if len(batch.Wills) >= recoveryBatchMaxWills {
			break
		}
		if session.hasWill && len(batch.Wills) > 0 && willBytes+session.willBytes > recoveryBatchMaxWillBytes {
			break
		}
		batch.NextAfter = session.clientID
		rep, err := s.submit(ctx, clustermqtt.Command{
			Op: clustermqtt.OpDisconnectSession,
			DisconnectSession: &clustermqtt.DisconnectSessionCmd{
				ClientID: session.clientID, Epoch: session.epoch,
				NowUnixNS: s.nowNS(nowUnixNS), RecoverWill: session.hasWill,
				ResetWillPublishing: session.hasWill,
			},
		})
		if err != nil {
			s.recoveryCandidates = nil
			s.recoveryAfter = ""
			return batch, err
		}
		consumed = i + 1
		if rep.Fenced || rep.Will == nil {
			continue
		}
		batch.Wills = append(batch.Wills, RecoveredWill{
			ClientID: session.clientID, Epoch: session.epoch, Will: rep.Will,
			PublishAtUnixNS: rep.WillPublishAtNS,
		})
		willBytes += recoveredWillBytes(rep.Will)
		if willBytes >= recoveryBatchMaxWillBytes {
			break
		}
	}
	batch.More = consumed < len(candidates)
	if batch.More {
		s.recoveryCandidates = candidates[consumed:]
		s.recoveryAfter = batch.NextAfter
	} else {
		s.recoveryCandidates = nil
		s.recoveryAfter = ""
	}
	return batch, nil
}

func recoveredWillBytes(w *clustermqtt.WillRecord) int {
	if w == nil {
		return 0
	}
	return len(w.Username) + len(w.Topic) + len(w.Payload) + len(w.ContentType) +
		len(w.ResponseTopic) + len(w.CorrelationData)
}

// The retained store copies the payload and properties when inserting this view.
func retainedRecordToMessage(rec *clustermqtt.RetainedRecord) RetainedMessage {
	var props Properties
	if rec.HasPayloadFormat {
		pf := rec.PayloadFormat
		props.PayloadFormatIndicator = &pf
	}
	props.ContentType = rec.ContentType
	props.ResponseTopic = rec.ResponseTopic
	props.CorrelationData = rec.CorrelationData
	for _, property := range rec.UserProperties {
		props.UserProperties = append(props.UserProperties, UserProperty(property))
	}
	return RetainedMessage{
		Topic:           rec.Topic,
		Payload:         rec.Payload,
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

// syncCommitted establishes a leader commit barrier, then waits until this
// node's local MQTT state machine has applied through the returned machine
// epoch. Recovery must not enumerate a follower snapshot before this point or
// it could miss sessions committed immediately before the process crash.
func (s *ClusterSessionStore) syncCommitted(ctx context.Context) error {
	rep, err := s.submit(ctx, clustermqtt.Command{Op: clustermqtt.OpRecoveryFence})
	if err != nil {
		return err
	}
	if s.machine.Epoch() >= rep.Epoch {
		return nil
	}
	ticker := time.NewTicker(5 * time.Millisecond)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return fmt.Errorf("mqtt: wait for committed recovery state: %w", ctx.Err())
		case <-ticker.C:
			if s.machine.Epoch() >= rep.Epoch {
				return nil
			}
		}
	}
}

// ClaimSession atomically claims or takes over a client session in Raft,
// returning previous ownership info (for cross-node takeover without firing LWT)
// and managing the durable offline session queue when OfflineQueues is configured.
func (s *ClusterSessionStore) ClaimSession(ctx context.Context, req ClaimSessionRequest) (ClaimSessionResult, error) {
	nowNS := s.nowNS(req.NowUnixNS)
	claim := &clustermqtt.ClaimSessionCmd{
		ClientID:        req.ClientID,
		OwnerNodeID:     s.nodeID,
		CleanSession:    req.CleanSession,
		SessionExpiryNS: req.SessionExpiryNS,
		Will:            req.Will,
		NowUnixNS:       nowNS,
		WillAttemptID:   s.willAttempt.Add(1),
	}
	if s.placement != nil {
		claim.QueueShards, claim.LocalQueueShards = s.placement.PreferredLocalShards()
	}
	rep, err := s.submit(ctx, clustermqtt.Command{Op: clustermqtt.OpClaimSession, ClaimSession: claim})
	if err != nil {
		return ClaimSessionResult{}, err
	}

	res := ClaimSessionResult{
		Epoch:           rep.SessionEpoch,
		ClaimEpoch:      rep.Epoch,
		QueueGeneration: rep.QueueGeneration,
		PrevOwnerNodeID: rep.PrevOwnerNodeID,
		PrevEpoch:       rep.PrevEpoch,
		PrevConnected:   rep.PrevConnected,
		SessionPresent:  rep.SessionPresent,
	}
	if rep.WillRequired && rep.Will != nil {
		res.RequiredWill = &RecoveredWill{
			ClientID: req.ClientID, Epoch: rep.SessionEpoch, Will: rep.Will,
			PublishAtUnixNS: rep.WillPublishAtNS,
			AttemptID:       rep.WillAttemptID,
		}
		res.WillReady = !rep.Duplicate
		return res, nil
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
	res.QoS2Outgoing = append([]clustermqtt.QoS2OutgoingRecord(nil), rep.QoS2Outgoing...)

	if s.offline != nil {
		var offlineErr error
		if !res.SessionPresent && (rep.PrevEpoch != 0 || req.CleanSession) {
			previousGeneration := rep.PrevQueueGeneration
			if rep.PrevEpoch == 0 {
				// Preserve clean-start cleanup of pre-fencing orphan queues.
				previousGeneration = 0
			}
			previousQueue := clustermqtt.SessionQueueName(req.ClientID, previousGeneration)
			if err := s.offline.DeleteQueue(ctx, previousQueue); err != nil {
				offlineErr = fmt.Errorf("mqtt: clear previous offline queue: %w", err)
			}
		}
		// MQTT 5 Clean Start only discards a previous session. A nonzero
		// Session Expiry Interval can make this new session persistent.
		if offlineErr == nil && (req.SessionExpiryNS != 0 || res.SessionPresent) {
			if err := s.ensureSessionQueue(ctx, req.ClientID, rep.QueueGeneration, rep.Epoch); err != nil {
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

// ErrSessionQueueSuperseded fails a claim whose session queue generation a
// later claim replaced (a clean-start takeover on another node) or whose
// session was deleted while the claim was declaring the queue.
var ErrSessionQueueSuperseded = errors.New("mqtt: session queue superseded by a later claim")

// declareReplayPause spaces ensureSessionQueue's replays, as the claim loop
// spaces its retries, so an uncertain answer that comes back at once does not
// have every CONNECT in a leader move resubmit to the new leader back to back.
const declareReplayPause = 10 * time.Millisecond

// ensureSessionQueue declares the queue of a claim's generation. A declare
// whose outcome is uncertain (its shard's leader stepped down, as a
// preferred-leader move does) is declared again, declareReplayPause apart,
// until ctx ends: the queue is durable, neither exclusive nor auto-delete, has
// no owner and the same arguments every time, so the replay of one that
// committed answers the queue it created and never makes a second. RabbitMQ's
// metadata commands follow the new leader, so a leader move does not fail the
// CONNECT.
//
// A clean-start takeover elsewhere deletes this generation's queue and starts
// the next. A declare that lands after that delete would make a durable queue
// nothing references and nothing deletes, which RabbitMQ never leaves behind.
// So no declare is sent once the local replica has seen the generation
// superseded. A declare that answers at once is checked again on the local
// replica, which a takeover committed before that declare has nearly always
// reached by then; a superseded answer is final, so it needs no barrier.
// After any uncertain answer (whose declare, or a replay's, may have landed
// after the delete, whatever the loop ended with) the claim is checked again
// behind a commit barrier, which makes the local replica apply every claim
// committed before the last declare answered. Either way the queue of a
// superseded generation is then deleted. Left open for a future reconciler: a
// local replica that has not applied the takeover when a declare answers at
// once, and an uncertain declare still in flight that commits after the
// delete.
func (s *ClusterSessionStore) ensureSessionQueue(ctx context.Context, clientID string, generation, claimEpoch uint64) error {
	qName := clustermqtt.SessionQueueName(clientID, generation)
	uncertain := false
	var err error
	for {
		if s.machine.SessionQueueSuperseded(clientID, generation, claimEpoch) {
			err = ErrSessionQueueSuperseded
			break
		}
		err = s.offline.EnsureQueue(ctx, qName, s.offlineQueueArgs())
		if !errors.Is(err, cluster.ErrUncertain) {
			break
		}
		uncertain = true
		select {
		case <-ctx.Done():
			err = errors.Join(err, ctx.Err())
		case <-time.After(declareReplayPause):
			continue
		}
		break
	}
	if !uncertain && (err != nil || !s.machine.SessionQueueSuperseded(clientID, generation, claimEpoch)) {
		return err
	}
	// The barrier and the delete run even when the replays used up ctx: the
	// queue may exist now, and only this claim knows to check it.
	fenceCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
	defer cancel()
	if uncertain {
		if syncErr := s.syncCommitted(fenceCtx); syncErr != nil {
			return errors.Join(err, fmt.Errorf("mqtt: confirm uncertain session queue declare: %w", syncErr))
		}
		if !s.machine.SessionQueueSuperseded(clientID, generation, claimEpoch) {
			return err
		}
	}
	if deleteErr := s.offline.DeleteQueue(fenceCtx, qName); deleteErr != nil {
		log.Printf("mqtt: WARNING: superseded session queue %q of client %q left behind: %v", qName, clientID, deleteErr)
		return errors.Join(ErrSessionQueueSuperseded, fmt.Errorf("mqtt: delete superseded session queue: %w", deleteErr))
	}
	return ErrSessionQueueSuperseded
}

func (s *ClusterSessionStore) offlineQueueArgs() map[string]any {
	// Session expiry starts at disconnect, whereas AMQP x-expires starts when
	// a queue becomes unused. Applying x-expires here could delete the queue
	// during a long-lived connection, so the replicated expiry sweep deletes
	// session queues explicitly instead.
	args := make(map[string]any, 1)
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
			WillAttemptID:            req.WillAttemptID,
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
		_ = s.offline.DeleteQueue(ctx, clustermqtt.SessionQueueName(req.ClientID, rep.QueueGeneration))
	}
	return false, nil
}

// CompleteRecoveredWill acknowledges a recovered Will after it has been
// handled. Epoch fencing prevents a stale recovery from clearing a new
// connection's Will. Ephemeral sessions are deleted at this point.
func (s *ClusterSessionStore) CompleteRecoveredWill(ctx context.Context, clientID string, epoch uint64, nowUnixNS int64) (bool, error) {
	return s.Disconnect(ctx, DisconnectRequest{
		ClientID: clientID, Epoch: epoch, ClearWill: true,
		NowUnixNS: s.nowNS(nowUnixNS),
	})
}

// BeginWillPublish performs an authoritative epoch/deadline check at the send
// boundary. The replicated publishing bit grants one healthy publisher.
func (s *ClusterSessionStore) BeginWillPublish(
	ctx context.Context,
	pending RecoveredWill,
	nowUnixNS int64,
) (attemptID uint64, ready, fenced bool, err error) {
	nowNS := s.nowNS(nowUnixNS)
	attemptID = pending.AttemptID
	if attemptID == 0 {
		attemptID = s.willAttempt.Add(1)
	}
	rep, err := s.submit(ctx, clustermqtt.Command{
		Op: clustermqtt.OpDisconnectSession,
		DisconnectSession: &clustermqtt.DisconnectSessionCmd{
			ClientID: pending.ClientID, Epoch: pending.Epoch,
			NowUnixNS: nowNS, RecoverWill: true, WillAttemptID: attemptID,
		},
	})
	if err != nil {
		return 0, false, false, err
	}
	if rep.Fenced || rep.Will == nil {
		return 0, false, rep.Fenced, nil
	}
	if rep.Duplicate {
		return rep.WillAttemptID, false, false, ErrWillPublishBusy
	}
	ready = !rep.Duplicate && (rep.WillPublishAtNS == 0 || nowNS >= rep.WillPublishAtNS)
	return rep.WillAttemptID, ready, false, nil
}

// AbortWillPublish releases a failed routing attempt without discarding the
// durable Will, allowing a later authoritative retry or reconnect to win.
func (s *ClusterSessionStore) AbortWillPublish(ctx context.Context, pending RecoveredWill, nowUnixNS int64) (bool, error) {
	rep, err := s.submit(ctx, clustermqtt.Command{
		Op: clustermqtt.OpDisconnectSession,
		DisconnectSession: &clustermqtt.DisconnectSessionCmd{
			ClientID: pending.ClientID, Epoch: pending.Epoch,
			NowUnixNS: s.nowNS(nowUnixNS), ReleaseWillPublishing: true, WillAttemptID: pending.AttemptID,
		},
	})
	if err != nil {
		return false, err
	}
	return rep.Fenced, nil
}

func (s *ClusterSessionStore) CompleteWillPublish(ctx context.Context, pending RecoveredWill, nowUnixNS int64) (bool, error) {
	return s.Disconnect(ctx, DisconnectRequest{
		ClientID: pending.ClientID, Epoch: pending.Epoch, ClearWill: true,
		WillAttemptID: pending.AttemptID, NowUnixNS: s.nowNS(nowUnixNS),
	})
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

func (s *ClusterSessionStore) RecordQoS2Outgoing(
	ctx context.Context,
	clientID string,
	epoch uint64,
	record clustermqtt.QoS2OutgoingRecord,
	nowUnixNS int64,
) (bool, error) {
	rep, err := s.submit(ctx, clustermqtt.Command{Op: clustermqtt.OpRecordQoS2Outgoing, RecordQoS2Outgoing: &clustermqtt.QoS2OutgoingCmd{
		ClientID: clientID, Epoch: epoch, Record: record, NowUnixNS: s.nowNS(nowUnixNS),
	}})
	if err != nil {
		return false, err
	}
	return rep.Fenced, nil
}

func (s *ClusterSessionStore) AdvanceQoS2Outgoing(
	ctx context.Context,
	clientID string,
	epoch uint64,
	packetID uint16,
	stage byte,
	nowUnixNS int64,
) (bool, error) {
	rep, err := s.submit(ctx, clustermqtt.Command{Op: clustermqtt.OpAdvanceQoS2Outgoing, AdvanceQoS2Outgoing: &clustermqtt.QoS2OutgoingCmd{
		ClientID: clientID, Epoch: epoch, PacketID: packetID, Stage: stage, NowUnixNS: s.nowNS(nowUnixNS),
	}})
	if err != nil {
		return false, err
	}
	return rep.Fenced, nil
}

func (s *ClusterSessionStore) ReleaseQoS2Outgoing(
	ctx context.Context,
	clientID string,
	epoch uint64,
	packetID uint16,
	nowUnixNS int64,
) (bool, error) {
	rep, err := s.submit(ctx, clustermqtt.Command{Op: clustermqtt.OpReleaseQoS2Outgoing, ReleaseQoS2Outgoing: &clustermqtt.QoS2OutgoingCmd{
		ClientID: clientID, Epoch: epoch, PacketID: packetID, NowUnixNS: s.nowNS(nowUnixNS),
	}})
	if err != nil {
		return false, err
	}
	return rep.Fenced, nil
}

// EnqueueOffline appends a message of any QoS to the client's durable offline
// queue: RabbitMQ keeps QoS 0 for a session whose expiry is not 0 in a classic
// queue (rabbit_mqtt_processor queue_type/3).
//
//nolint:gocritic // PersistentSessionStore accepts a value snapshot that implementations own.
func (s *ClusterSessionStore) EnqueueOffline(ctx context.Context, clientID string, queueGeneration uint64, msg OfflineMessage) error {
	if s.offline == nil {
		return ErrOfflineStoreNil
	}
	ttl := s.messageTTL(msg.ExpiresAtUnixNS)
	return s.offline.Enqueue(ctx, clustermqtt.SessionQueueName(clientID, queueGeneration), msg, ttl)
}

// DrainOffline pops up to maxCount queued offline messages for clientID in FIFO order.
func (s *ClusterSessionStore) DrainOffline(
	ctx context.Context,
	clientID string,
	queueGeneration uint64,
	maxCount int,
) ([]OfflineMessage, error) {
	if s.offline == nil {
		return nil, ErrOfflineStoreNil
	}
	return s.offline.Drain(ctx, clustermqtt.SessionQueueName(clientID, queueGeneration), maxCount)
}

func (s *ClusterSessionStore) AckOffline(ctx context.Context, clientID string, queueGeneration, deliveryID uint64) error {
	if s.offline == nil {
		return ErrOfflineStoreNil
	}
	return s.offline.Ack(ctx, clustermqtt.SessionQueueName(clientID, queueGeneration), deliveryID)
}

func (s *ClusterSessionStore) AckOfflineBatch(ctx context.Context, clientID string, queueGeneration uint64, deliveryIDs []uint64) error {
	if s.offline == nil {
		return ErrOfflineStoreNil
	}
	queue := clustermqtt.SessionQueueName(clientID, queueGeneration)
	if batch, ok := s.offline.(interface {
		AckBatch(context.Context, string, []uint64) error
	}); ok {
		return batch.AckBatch(ctx, queue, deliveryIDs)
	}
	for _, id := range deliveryIDs {
		if err := s.offline.Ack(ctx, queue, id); err != nil {
			return err
		}
	}
	return nil
}

func (s *ClusterSessionStore) RequeueOffline(ctx context.Context, clientID string, queueGeneration, deliveryID uint64) error {
	if s.offline == nil {
		return ErrOfflineStoreNil
	}
	return s.offline.Requeue(ctx, clustermqtt.SessionQueueName(clientID, queueGeneration), deliveryID)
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
	var userProperties []clustermqtt.WillUserProperty
	for _, property := range msg.Properties.UserProperties {
		userProperties = append(userProperties, clustermqtt.WillUserProperty(property))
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
			UserProperties:   userProperties,
			NowUnixNS:        s.nowNS(msg.TimestampUnixNS),
		},
	})
	return err
}

// GetRetained performs a 0-RTT exact-topic lookup against committed retained messages.
func (s *ClusterSessionStore) GetRetained(topic string, nowUnixNS int64) (RetainedMessage, bool) {
	return s.retained.Load().Get(topic, nowUnixNS)
}

// Expire proposes a deterministic expiry sweep at nowUnixNS through Raft.
func (s *ClusterSessionStore) Expire(ctx context.Context, nowUnixNS int64) (uint32, uint32, error) {
	return s.expireAt(ctx, s.nowNS(nowUnixNS))
}

// ExpireDue proposes an expiry sweep only when the committed local state has a
// configured deadline at or before nowUnixNS. It is intended for periodic
// gateway maintenance; Expire remains the unconditional/manual operation.
func (s *ClusterSessionStore) ExpireDue(
	ctx context.Context,
	nowUnixNS int64,
) (expiredSessions, expiredRetained uint32, err error) {
	nowUnixNS = s.nowNS(nowUnixNS)
	deadline, ok := s.machine.NextExpiryDeadline()
	if !ok || nowUnixNS < deadline {
		return 0, 0, nil
	}
	return s.expireAt(ctx, nowUnixNS)
}

func (s *ClusterSessionStore) expireAt(
	ctx context.Context,
	nowUnixNS int64,
) (expiredSessions, expiredRetained uint32, err error) {
	rep, err := s.submit(ctx, clustermqtt.Command{
		Op:     clustermqtt.OpExpire,
		Expire: &clustermqtt.ExpireCmd{NowUnixNS: nowUnixNS},
	})
	if err != nil {
		return 0, 0, err
	}
	if s.offline != nil {
		for _, queue := range rep.ExpiredQueues {
			if err := s.offline.DeleteQueue(ctx, clustermqtt.SessionQueueName(queue.ClientID, queue.Generation)); err != nil {
				return rep.ExpiredSessions, rep.ExpiredRetained, err
			}
		}
	}
	return rep.ExpiredSessions, rep.ExpiredRetained, nil
}

// Session returns a defensive snapshot copy of the committed session record.
func (s *ClusterSessionStore) Session(clientID string) (*clustermqtt.SessionRecord, bool) {
	return s.machine.Session(clientID)
}

func (s *ClusterSessionStore) LocalSessionEpoch(clientID string) uint64 {
	return s.machine.SessionEpoch(clientID)
}

func (s *ClusterSessionStore) SessionSuperseded(clientID string, sessionEpoch, claimEpoch uint64) bool {
	return s.machine.SessionSuperseded(clientID, sessionEpoch, claimEpoch)
}

// RemoteRoute is what a publish needs beyond this node's own sessions.
type RemoteRoute struct {
	// Durable are the session queues the origin enqueues to.
	Durable []OfflineTarget
	// Nodes are the other nodes the publish is forwarded to, ascending.
	Nodes []uint64
}

// MatchRemote routes a publish on topic at pubQoS to the sessions that are not
// connected to this node; this node's own sessions are matched by its local
// trie, which keeps read-your-writes for them (cluster-arch.md 4.3).
//   - A persistent session, disconnected and unexpired (at any QoS, as
//     RabbitMQ's classic session queue keeps QoS 0), or connected elsewhere
//     at effective QoS 1, is enqueued to by the origin: its one producer. The
//     receiver's live path excludes exactly these (persistentQueued).
//   - Any other connected session (clean, or at effective QoS 0 or 2) is
//     reached by a forward to its owner node, as are the selected shared
//     members owned elsewhere and every other node flagged ephemeral.
//
// A client appears once per session queue the topic reaches, at the highest
// QoS of that queue's matching filters. publisher is the publishing MQTT
// client ("" for none): a queue whose matching filters all have No Local is
// skipped for it (rabbit_mqtt_processor drop_local/2), which a persistent
// session's own Will reaches after its connection is gone.
func (s *ClusterSessionStore) MatchRemote(topic string, pubQoS byte, nowUnixNS int64, shared []SharedTarget, publisher string) RemoteRoute {
	var route RemoteRoute
	nodes := make(map[uint64]struct{})
	s.machine.VisitMatchingSessions(topic, func(session *clustermqtt.SessionRecord, match clustermqtt.SubscriptionMatch) {
		qos := min(pubQoS, match.QoS)
		switch {
		case match.NoLocal && session.ClientID == publisher:
		case session.Connected && session.OwnerNodeID == s.nodeID:
		case session.Connected && !persistentQueued(session.SessionExpiryNS, qos, ""):
			nodes[session.OwnerNodeID] = struct{}{}
		case session.SessionExpiryNS == 0:
		case !session.Connected && session.SessionExpiryNS > 0 && session.DisconnectedAtNS > 0 &&
			nowUnixNS-session.DisconnectedAtNS >= session.SessionExpiryNS:
		default:
			route.Durable = append(route.Durable, OfflineTarget{
				ClientID: session.ClientID, QueueGeneration: session.QueueGeneration, QoS: qos, Filters: match.Filters,
			})
		}
	})
	for _, target := range shared {
		if owner, connected := s.machine.SessionOwner(target.ClientID); connected && owner != s.nodeID {
			nodes[owner] = struct{}{}
		}
	}
	for _, id := range s.machine.EphemeralNodes(nil) {
		if id != s.nodeID {
			nodes[id] = struct{}{}
		}
	}
	for id := range nodes {
		route.Nodes = append(route.Nodes, id)
	}
	slices.Sort(route.Nodes)
	return route
}

// persistentQueued reports whether a delivery at effective qos to a session
// with sessionExpiryNS, through sharedFilter ("" for a regular subscription),
// goes through the session's queue. The origin enqueues those for sessions
// connected elsewhere, and a peer's receiver must not deliver them again.
func persistentQueued(sessionExpiryNS int64, qos byte, sharedFilter string) bool {
	return sharedFilter == "" && qos == 1 && sessionExpiryNS != 0
}

// SetEphemeral records whether this node has ephemeral (SSE) subscribers, so
// that publishes on other nodes are forwarded here.
func (s *ClusterSessionStore) SetEphemeral(ctx context.Context, active bool) error {
	_, err := s.submit(ctx, clustermqtt.Command{
		Op:           clustermqtt.OpSetEphemeral,
		SetEphemeral: &clustermqtt.SetEphemeralCmd{NodeID: s.nodeID, Active: active},
	})
	return err
}

// MatchShared selects one connected member of every matching exact shared
// filter from the replicated session view. Selection happens once at the
// publication origin; the chosen targets are then carried to peers so a group
// cannot be delivered once per broker.
func (s *ClusterSessionStore) MatchShared(topic string) []SharedTarget {
	matches := s.machine.MatchSharedSubscriptions(topic, func() uint64 {
		return s.sharedSeq.Add(1) - 1
	})
	if len(matches) == 0 {
		return nil
	}
	out := make([]SharedTarget, 0, len(matches))
	for _, match := range matches {
		out = append(out, SharedTarget{
			ClientID: match.ClientID,
			Filter:   match.Filter,
			QoS:      match.QoS,
		})
	}
	return out
}
