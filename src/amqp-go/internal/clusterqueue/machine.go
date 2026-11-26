package clusterqueue

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"io"
	"maps"
	"math"
	"slices"
	"unicode/utf8"
)

const (
	maxQueues         = 4096
	maxSessions       = 8192
	maxMessages       = 131072
	maxBodyBytes      = 48 << 20
	maxCommandBytes   = 32 << 20
	maxMessageBytes   = (24 << 20) - 4096
	maxArgumentsBytes = 4096
	maxExpiryBatch    = 128
)

// Machine version 1 admits bodies by reference, so its caps do not
// reflect heap use. Version 0 keeps the original caps.
const (
	MachineVersionIndexed = 1
	maxIndexedMessages    = 2_000_000
	maxIndexedBodyBytes   = 1 << 40
	maxInlineBodyBytes    = 8 << 20
)

// Machine version 2 lets a dead-letter move share the source's journal record
// and replace only its envelope header. maxSplicedBytes caps the replicated
// sum of messageState.Spliced per shard.
const (
	MachineVersionRefMove = 2
	maxSplicedBytes       = 8 << 20
)

// Machine version 3 lets a dead-letter source keep custody of a body that a
// destination on another shard borrows by replicated identity (Lend and
// Release updates).
const MachineVersionCrossLend = 3

// Machine version 4 remembers what each publishing channel stored, so an
// uncertain publish can be fenced and resolved instead of nacked (dedup.go).
const MachineVersionPublishDedup = 4

// Machine version 5 lets one connection keep several publishes and one session
// several commands in flight: the dedup window is 1024 sequences, a tagged
// publish names its predecessor (PublishTag.P, ErrPublishOrder), and a session
// remembers its last sessionRingSize outcomes instead of one.
const MachineVersionPipelines = 5

// Machine version 6 accepts assignment sessions on any machine: an AutoAssign
// open and SetAssignmentCredit, which before were refused unless the machine
// was built for the experimental assignments storage mode. Assignment itself
// is old; only the gate moves.
const MachineVersionPushAssignments = 6

type Machine struct {
	state                   machineState
	assignments             bool
	hotPayloads             *HotPayloadCache
	requireImmutableCommand bool
	// decoded is the decode target of applyCommand. The caller serializes apply,
	// so one inline struct replaces a pool round trip per applied command.
	decoded QueueCommand
}

func NewAssignmentMachine() Machine { return Machine{assignments: true} }

// NewHotPayloadMachine shares a node-wide delivery handoff budget. The cache
// affects only local body materialization, never replicated queue state.
func NewHotPayloadMachine(cache *HotPayloadCache) Machine {
	return Machine{hotPayloads: cache, requireImmutableCommand: true}
}

// DeadLettering is the number of source's dead letters that no destination
// holds yet: staged, planned or partly completed, but not parked on a lend.
// Replicas derive it from replicated state alone, and no snapshot encodes it.
func (m *Machine) DeadLettering(source string) uint64 { return m.state.deadLetterPending[source] }

// AcceptsImmutableJournalCommands opts into the adapter's audited ownership
// capability. The source itself never owns or exposes a command buffer.
func (m *Machine) AcceptsImmutableJournalCommands() bool { return m.hotPayloads != nil }

func NewHotPayloadAssignmentMachine(cache *HotPayloadCache) Machine {
	return Machine{assignments: true, hotPayloads: cache, requireImmutableCommand: true}
}

type machineState struct {
	// Version is omitted from encoded state at 0, so version 0 stays byte for byte.
	Version             uint8 `json:"-" cbor:",omitempty"`
	LastQueue           QueueID
	Queues              map[string]*queueState
	LastDeadLetter      uint64                       `json:",omitempty" cbor:",omitempty"`
	DeadLetters         map[uint64]pendingDeadLetter `json:",omitempty" cbor:",omitempty"`
	BorrowReleases      []BorrowRelease              `json:",omitempty" cbor:",omitempty"`
	deadLetterIDs       []uint64
	parkedIDs           []uint64
	deadLetterPending   map[string]uint64
	borrows             map[borrowKey]struct{}
	releaseIndex        map[borrowKey]int
	borrowedBytes       uint64
	releaseRemoved      int
	deadLetterPlanBytes uint64
	deadLetterCopyBytes uint64
	deadLetterCopySlots uint64
	splicedBytes        uint64
	bodies              uint64
	coldBytes           uint64
	inlineBytes         uint64
	unrefBytes          uint64
	spanLeases          map[[2]int64]*spanLease
	packingSavings      uint64
	messages            uint64
	sessions            uint64

	// DedupTick counts applied ExpireSessions commands at version 4. DedupHorizon
	// is the largest gateway attempt time (ms) of a publish whose dedupe record
	// is gone or was never kept. Enqueuers carries the records in the snapshot
	// header only (sorted by ID); the live state keeps them in enqueuers.
	DedupTick    uint64           `json:",omitempty" cbor:",omitempty"`
	DedupHorizon int64            `json:",omitempty" cbor:",omitempty"`
	Enqueuers    []EnqueuerRecord `json:"-" cbor:",omitempty"`
	CopyKeys     []CopyKey        `json:"-" cbor:",omitempty"`
	enqueuers    map[EnqueuerID]enqueuerState
	copyIndex    map[copyKey]struct{}
}

type queueState struct {
	name                string
	ID                  QueueID
	Spec                QueueSpec
	LastSession         SessionID
	LastMessage         MessageID
	LastAttempt         AttemptID
	LastAssignedSession SessionID `json:",omitempty" cbor:",omitempty"`
	Ready               []messageState
	Sessions            map[SessionID]*sessionState
	unacked             uint64
	consumers           uint64
	pushEligible        []SessionID
}

type sessionState struct {
	Owner            string
	Prefetch         uint32
	Consumer         bool
	AutoAssign       bool      `json:",omitempty" cbor:",omitempty"`
	AssignedThrough  AttemptID `json:",omitempty" cbor:",omitempty"`
	RegisteredCredit uint32    `json:",omitempty" cbor:",omitempty"`
	Deadline         int64
	Sequence         uint64
	LastKey          commandKey
	Last             outcome
	// Ring holds the outcomes before Last from version 5, in the slot
	// Seq%ringSlots (see ring.go).
	Ring    []ringEntry `json:",omitempty" cbor:",omitempty"`
	Flights map[AttemptID]messageState
}

type messageState struct {
	ID                 MessageID
	Body               []byte `json:",omitempty"`
	Redelivered        bool   `json:",omitempty"`
	DeadLetterCopyUsed bool   `json:",omitempty" cbor:",omitempty"`
	DeadLetterReserve  uint16 `json:",omitempty" cbor:",omitempty"`
	Spliced            uint32 `json:"-" cbor:",omitempty"`
	LogicalSize        int    `json:",omitempty" cbor:",omitempty"`
	cold               *journalBody
	// inline marks Body as a local cache of a cold body. It is never encoded.
	inline bool
	// Borrowed marks Body as a borrowed envelope: the body stays at the
	// custodian shard and the message holds only its replicated identity.
	Borrowed bool `json:"-" cbor:",omitempty"`
}

type commandKey struct {
	Kind    QueueCommandKind
	Attempt AttemptID         `json:",omitempty"`
	Hash    [sha256.Size]byte `json:",omitzero"`
}

type outcome struct {
	Message    MessageID `json:",omitempty"`
	Attempt    AttemptID `json:",omitempty"`
	Code       string    `json:",omitempty"`
	Ready      uint64    `json:",omitempty"`
	Settled    uint64    `json:",omitempty" cbor:",omitempty"`
	ClaimCode  string    `json:",omitempty" cbor:",omitempty"`
	BatchFirst AttemptID `json:",omitempty" cbor:",omitempty"`
	BatchCount uint32    `json:",omitempty" cbor:",omitempty"`
}

// Apply executes one committed queue command. The caller serializes machine
// methods in log order for each replica.
func (m *Machine) Apply(data []byte) []byte {
	reply, _ := m.ApplyCommitted(data, true)
	return reply
}

// ApplyCommitted preserves all queue and session transitions. It materializes a
// response only when the local Raft request still has a waiter.
func (m *Machine) ApplyCommitted(data []byte, wantReply bool) ([]byte, error) {
	return m.ApplyJournaled(data, wantReply, nil)
}

// ApplyJournaled may retain a reference to large bodies in source. Source must
// provide immutable command bytes at offset zero for the lifetime of the group.
func (m *Machine) ApplyJournaled(data []byte, wantReply bool, source io.ReaderAt) ([]byte, error) {
	return m.applyCommitted(data, wantReply, source, encodeQueueReply)
}

const minDeferredReplyBytes = 32 << 10

// ApplyJournaledReply applies a command and captures replies of at least
// minDeferredReplyBytes, or any reply that may read a journal body (readsJournal),
// so they are encoded off the group lock. The encoder uses only the captured outcome and its immutable
// payloads. The caller keeps journal sources readable until encoding finishes.
func (m *Machine) ApplyJournaledReply(data []byte, wantReply bool, source io.ReaderAt) (inline []byte, encode func() ([]byte, error), err error) {
	reply := m.applyCommand(data, wantReply, source)
	if reply.storageErr != nil {
		return nil, nil, reply.storageErr
	}
	if !wantReply {
		return nil, nil, nil
	}
	if reply.deliveryBytes()+reply.assignmentPageBytes >= minDeferredReplyBytes || reply.readsJournal() {
		return nil, func() ([]byte, error) { return encodeQueueReply(reply) }, nil
	}
	inline, err = encodeQueueReply(reply)
	return inline, nil, err
}

func (m *Machine) applyCommitted(data []byte, wantReply bool, source io.ReaderAt, encode func(QueueResponse) ([]byte, error)) ([]byte, error) {
	reply := m.applyCommand(data, wantReply, source)
	if reply.storageErr != nil {
		return nil, reply.storageErr
	}
	if !wantReply {
		return nil, nil
	}
	return encode(reply)
}

// MachineVersion reports the replicated version set by UpgradeMachine.
func (m *Machine) MachineVersion() uint8 { return m.state.Version }

func (s *machineState) messageCap() uint64 {
	if s.Version >= MachineVersionIndexed {
		return maxIndexedMessages
	}
	return maxMessages
}

func (s *machineState) bodyCap() uint64 {
	if s.Version >= MachineVersionIndexed {
		return maxIndexedBodyBytes
	}
	return maxBodyBytes
}

func (m *Machine) applyCommand(data []byte, wantReply bool, source io.ReaderAt) QueueResponse {
	if source != nil && m.state.Version >= MachineVersionIndexed {
		if _, ok := hasJournalSpan(source); !ok {
			return QueueResponse{storageErr: errIndexedSourceNeedsSpan}
		}
	}
	if IsAssignmentCommand(data) && !m.assignments && m.state.Version < MachineVersionPushAssignments {
		return failure(ErrInvalidCommand)
	}
	c, err := m.decodeCommand(data)
	if err != nil {
		return failure(ErrInvalidCommand)
	}
	// The validated command body is the suffix of data.
	origin := journalBodyOrigin{source: source, offset: int64(len(data) - len(c.Body)), hotPayloads: m.hotPayloads, state: &m.state}
	if m.hotPayloads != nil {
		origin.hotCommand = immutableHotCommand(data, source)
		if m.requireImmutableCommand && origin.hotCommand == nil {
			// Provenance disappears before peer activation. Production opt-in
			// must then take the checked cold path, without creating a clone.
			origin.hotPayloads = nil
		}
	}
	return m.apply(c, wantReply, origin)
}

func encodeQueueReply(r QueueResponse) ([]byte, error) {
	if r.assignmentPageEncode != nil {
		page, err := r.assignmentPageEncode()
		if err != nil {
			return nil, err
		}
		if len(page) <= MaxSettlementAssignmentPageBytes {
			return encodeFrame(r, page)
		}
		r.AssignmentAfter = nil
	}
	if r.DeliveryBatch {
		return encodeClaimBatchResponse(r)
	}
	delivery := r.Result.Delivery
	frame, err := encodeFrameHeader(r, delivery.bodySize())
	if err != nil {
		return encodeFrame(failure(ErrCapacity), nil)
	}
	return delivery.appendBody(frame)
}

func validQueueName(name string) bool {
	return name != "" && len(name) <= 1024 && utf8.ValidString(name)
}

func (m *Machine) apply(c QueueCommand, wantReply bool, origin journalBodyOrigin) QueueResponse {
	// A predecessor is a version 5 member. A version 4 binary cannot decode it
	// and answers the same, so every replica refuses before any queue lookup.
	if c.CommandDedup != nil && c.Publisher.P != 0 && m.state.Version < MachineVersionPipelines {
		return failure(ErrInvalidCommand)
	}
	switch c.Kind {
	case UpgradeMachine:
		if c.MachineVersion < MachineVersionIndexed || c.MachineVersion > MachineVersionPushAssignments {
			return failure(ErrInvalidCommand)
		}
		if c.MachineVersion >= MachineVersionPipelines && m.state.Version < MachineVersionPipelines {
			m.state.widenEnqueuerWindows()
		}
		m.state.Version = max(m.state.Version, c.MachineVersion)
		return QueueResponse{}
	case UpdateDeadLetter:
		return m.updateDeadLetter(*c.DeadLetter)
	case UpdateDeadLetterBatch:
		return m.applyDeadLetterUpdates(*c.DeadLetterUpdates)
	case ClearBorrowReleases:
		// It names no queue, so it must be decided before the queue name check.
		if m.state.Version < MachineVersionCrossLend {
			return failure(ErrInvalidCommand)
		}
		return m.clearBorrowReleases(c.Body)
	case FencePublishes:
		if m.state.Version < MachineVersionPublishDedup {
			return failure(ErrInvalidCommand)
		}
		return m.fencePublishes(c.PublisherTag())
	case ExpireSessions:
		if c.Deadline <= 0 {
			return failure(ErrInvalidCommand)
		}
		if m.state.Version >= MachineVersionPublishDedup {
			m.state.sweepEnqueuers()
			m.state.sweepCopyKeys()
		}
		return QueueResponse{Count: m.expire(c.Deadline)}
	case ListQueues:
		if !wantReply {
			return QueueResponse{}
		}
		return m.list()
	case MoveDeadLetterRefs:
		// Every replica decides from its replicated version, never from its
		// binary, so an old shard refuses the command identically everywhere.
		if m.state.Version < MachineVersionRefMove {
			return failure(ErrInvalidCommand)
		}
	case PublishBorrowedDeadLetters:
		if m.state.Version < MachineVersionCrossLend {
			return failure(ErrInvalidCommand)
		}
	case PublishDeadLetter, PublishDeadLetterBatch:
		// A keyed copy is a version 4 command. It is refused before the queue
		// lookup so that every replica answers alike.
		if c.copySource() != 0 && m.state.Version < MachineVersionPublishDedup {
			return failure(ErrInvalidCommand)
		}
	case DeclareQueue, DescribeQueue, DeleteQueue, PurgeQueue, OpenQueueSession, RenewQueueSession,
		ReleaseQueueSession, PublishMessage, ClaimMessage, AckMessage, RequeueMessage, DropMessage, SettleBatch,
		PublishBatch, ClaimBatch, AckAndClaim, SetAssignmentCredit:
	default:
		return failure(ErrInvalidCommand)
	}
	if !validQueueName(c.Queue) {
		return failure(ErrInvalidQueueName)
	}

	q := m.state.Queues[c.Queue]
	if c.Kind == DeclareQueue {
		return m.declare(c, q)
	}
	if q == nil {
		return failure(ErrQueueNotFound)
	}
	if c.Kind == DescribeQueue {
		info := q.info(c.Queue)
		info.DeadLettering = m.DeadLettering(c.Queue)
		return QueueResponse{Queue: info}
	}
	usesCurrentQueue := (c.Kind == PublishMessage || c.Kind == PublishBatch || c.Kind == PublishDeadLetter ||
		c.Kind == PublishDeadLetterBatch || c.Kind == MoveDeadLetterRefs || c.Kind == PublishBorrowedDeadLetters) &&
		c.Incarnation == 0 && c.Session == 0
	if c.Incarnation != q.ID && !usesCurrentQueue {
		return failure(ErrQueueIncarnation)
	}

	switch c.Kind {
	case DeleteQueue:
		return m.delete(c, q)
	case PurgeQueue:
		return QueueResponse{Count: m.purge(q)}
	case OpenQueueSession:
		return m.open(c, q)
	case ReleaseQueueSession, RenewQueueSession:
		return m.updateLease(c, q)
	case PublishBatch:
		return m.withDepth(q, m.publishBatch(q, c.Body, origin, c.packedVersion != 0, c.PublisherTag()))
	case PublishDeadLetter:
		return q.withConsumers(m.publishDeadLetter(c, q, origin))
	case PublishDeadLetterBatch:
		return q.withConsumers(m.applyDeadLetterPublishBatch(q, c, origin))
	case MoveDeadLetterRefs:
		return q.withConsumers(m.applyDeadLetterRefMoves(q, c))
	case PublishBorrowedDeadLetters:
		return q.withConsumers(m.applyBorrowedPublish(q, c))
	case PublishMessage:
		if len(c.Body) > maxMessageBytes {
			return failure(ErrCapacity)
		}
		if c.Session == 0 {
			if c.Sequence != 0 {
				return failure(ErrInvalidSequence)
			}
			if c.CommandDedup != nil && !c.Publisher.isZero() {
				return m.withDepth(q, m.publishTagged(q, c.Publisher, c.Body, int(c.logicalSize), origin))
			}
			return m.withDepth(q, m.publish(q, c.Body, origin, int(c.logicalSize)))
		}
	}
	return m.operate(c, q, wantReply, origin)
}

func (m *Machine) declare(c QueueCommand, q *queueState) QueueResponse {
	spec := c.QueueSpec
	if len(spec.Arguments) > maxArgumentsBytes {
		return failure(ErrCapacity)
	}
	if spec.DeadLetter != nil && (!spec.Durable || !spec.DeadLetter.valid()) {
		return failure(ErrInvalidCommand)
	}
	if q != nil {
		old := q.Spec
		if old.Durable != spec.Durable || old.Exclusive != spec.Exclusive || old.AutoDelete != spec.AutoDelete ||
			!bytes.Equal(old.Arguments, spec.Arguments) || !sameDeadLetterPolicy(old.DeadLetter, spec.DeadLetter) {
			return failure(ErrQueueMismatch)
		}
		return QueueResponse{Queue: q.info(c.Queue)}
	}
	if len(m.state.Queues) >= maxQueues {
		return failure(ErrCapacity)
	}
	if m.state.LastQueue == math.MaxUint64 {
		return failure(ErrIDsExhausted)
	}
	m.state.LastQueue++
	q = &queueState{name: c.Queue, ID: m.state.LastQueue, Spec: spec}
	if m.state.Queues == nil {
		m.state.Queues = make(map[string]*queueState)
	}
	m.state.Queues[c.Queue] = q
	return QueueResponse{Queue: q.info(c.Queue)}
}

func (q *queueState) info(name string) QueueInfo {
	next := SessionID(0)
	if q.LastSession != math.MaxUint64 {
		next = q.LastSession + 1
	}
	return QueueInfo{
		Name: name, Incarnation: q.ID, NextSession: next, QueueSpec: q.Spec,
		Ready: uint64(len(q.Ready)), Consumers: q.consumers, Unacknowledged: q.unacked,
	}
}

func (m *Machine) delete(c QueueCommand, q *queueState) QueueResponse {
	if c.IfUnused && q.consumers != 0 {
		return failure(ErrQueueInUse)
	}
	if c.IfEmpty && (len(q.Ready) != 0 || q.unacked != 0) {
		return failure(ErrQueueNotEmpty)
	}
	count := m.purge(q) + q.unacked
	// removeBody appends to the borrow outbox, so replicas must visit flights
	// in the same order.
	for _, id := range slices.Sorted(maps.Keys(q.Sessions)) {
		sess := q.Sessions[id]
		for _, attempt := range slices.Sorted(maps.Keys(sess.Flights)) {
			m.removeBody(sess.Flights[attempt])
		}
	}
	if m.state.Version >= MachineVersionIndexed {
		m.dropDeadLetters(c.Queue)
	}
	m.state.sessions -= uint64(len(q.Sessions))
	delete(m.state.Queues, c.Queue)
	return QueueResponse{Count: count}
}

func (m *Machine) purge(q *queueState) uint64 {
	count := uint64(len(q.Ready))
	for _, message := range q.Ready {
		m.removeBody(message)
	}
	q.Ready = nil
	return count
}

func (m *Machine) open(c QueueCommand, q *queueState) QueueResponse {
	if c.Deadline <= 0 || c.Owner == "" || len(c.Owner) > 128 || (c.Consumer && c.Prefetch == 0) {
		return failure(ErrInvalidCommand)
	}
	if c.Session == 0 {
		return failure(ErrSessionOrder)
	}
	if c.Session <= q.LastSession {
		prior := q.Sessions[c.Session]
		if prior == nil {
			return failure(ErrSessionClosed)
		}
		if prior.Owner != c.Owner || prior.Prefetch != c.Prefetch || prior.Consumer != c.Consumer ||
			prior.AutoAssign != c.AutoAssign {
			return failure(ErrSessionConflict)
		}
		return QueueResponse{Queue: q.info(c.Queue)}
	}
	if c.Session-q.LastSession != 1 {
		return failure(ErrSessionOrder)
	}
	if m.state.sessions >= maxSessions {
		return failure(ErrCapacity)
	}
	if q.Sessions == nil {
		q.Sessions = make(map[SessionID]*sessionState)
	}
	session := &sessionState{
		Owner: c.Owner, Deadline: c.Deadline, Prefetch: c.Prefetch, Consumer: c.Consumer, AutoAssign: c.AutoAssign,
	}
	q.Sessions[c.Session] = session
	q.LastSession = c.Session
	m.state.sessions++
	if c.Consumer {
		q.consumers++
	}
	if session.AutoAssign {
		session.RegisteredCredit = c.Prefetch
		q.addEligibleConsumer(c.Session)
		q.assignReady()
	}
	return QueueResponse{Queue: q.info(c.Queue)}
}

func (q *queueState) session(id SessionID, owner string) (*sessionState, error) {
	if id == 0 || id > q.LastSession {
		return nil, ErrUnknownSession
	}
	sess := q.Sessions[id]
	if sess == nil {
		return nil, ErrSessionClosed
	}
	if owner == "" || sess.Owner != owner {
		return nil, ErrSessionOwner
	}
	return sess, nil
}

func (m *Machine) updateLease(c QueueCommand, q *queueState) QueueResponse {
	sess, err := q.session(c.Session, c.Owner)
	if err != nil {
		if err == ErrSessionClosed && c.Kind == ReleaseQueueSession {
			return QueueResponse{}
		}
		return failure(err)
	}
	if c.Kind == ReleaseQueueSession {
		m.release(q, c.Session, sess)
		q.assignReady()
		return QueueResponse{}
	}
	if c.Deadline <= 0 {
		return failure(ErrInvalidCommand)
	}
	sess.Deadline = max(sess.Deadline, c.Deadline)
	return QueueResponse{}
}

func (m *Machine) release(q *queueState, id SessionID, sess *sessionState) {
	if sess.AutoAssign {
		q.removeEligibleConsumer(id)
	}
	attempts := make([]AttemptID, 0, len(sess.Flights))
	for attempt := range sess.Flights {
		attempts = append(attempts, attempt)
	}
	slices.Sort(attempts)
	for _, attempt := range attempts {
		q.requeue(sess.Flights[attempt])
	}
	q.unacked -= uint64(len(sess.Flights))
	if sess.Consumer {
		q.consumers--
	}
	delete(q.Sessions, id)
	if len(q.Sessions) == 0 {
		q.Sessions = nil
	}
	m.state.sessions--
}

func (m *Machine) queueNames() []string {
	names := make([]string, 0, len(m.state.Queues))
	for name := range m.state.Queues {
		names = append(names, name)
	}
	slices.Sort(names)
	return names
}

func (m *Machine) list() QueueResponse {
	names := m.queueNames()
	out := make([]QueueInfo, 0, len(names))
	for _, name := range names {
		out = append(out, m.state.Queues[name].info(name))
	}
	return QueueResponse{Queues: out}
}

func (m *Machine) expire(cutoff int64) uint64 {
	if m.state.sessions == 0 {
		return 0
	}
	var count uint64
	for _, name := range m.queueNames() {
		q := m.state.Queues[name]
		ids := make([]SessionID, 0)
		for id, sess := range q.Sessions {
			if sess.Deadline <= cutoff {
				ids = append(ids, id)
			}
		}
		slices.Sort(ids)
		for _, id := range ids {
			m.release(q, id, q.Sessions[id])
			count++
			if count == maxExpiryBatch {
				q.assignReady()
				return count
			}
		}
		q.assignReady()
	}
	return count
}

func (m *Machine) publish(q *queueState, body []byte, origin journalBodyOrigin, logical int) QueueResponse {
	return m.publishWithCredit(q, body, origin, logical, deadLetterPublishCredit{})
}

func (m *Machine) publishWithCredit(q *queueState, body []byte, origin journalBodyOrigin, logical int, credit deadLetterPublishCredit) QueueResponse {
	admission, err := m.publishAdmission(q, max(logical, len(body)), credit)
	if err != nil {
		return failure(err)
	}
	message, err := origin.message(q.LastMessage+1, body)
	if err != nil {
		return QueueResponse{storageErr: err}
	}
	m.appendReady(q, message, admission, logical, len(body))
	return QueueResponse{Result: Result{MessageID: q.LastMessage}}
}

// publishAdmission is what a publish of envelopeSize bytes costs and whether it fits.
type publishAdmission struct {
	reserve                    uint16
	size, copyBytes, copySlots uint64
}

func (m *Machine) publishAdmission(q *queueState, envelopeSize int, credit deadLetterPublishCredit) (publishAdmission, error) {
	reserve := q.Spec.DeadLetter.reserve(q.name)
	if reserve != 0 && envelopeSize > maxMessageBytes-int(reserve) {
		return publishAdmission{}, ErrCapacity
	}
	size := uint64(envelopeSize) + uint64(reserve)
	copyBytes, copySlots := deadLetterCopyCredit(size, reserve != 0)
	usedBytes := m.state.bodies + m.state.deadLetterCopyBytes
	usedSlots := m.state.messages + m.state.deadLetterCopySlots
	if (usedBytes+size+copyBytes > m.state.bodyCap()+credit.bodyBytes+credit.copyBytes ||
		usedSlots+1+copySlots > m.state.messageCap()+credit.bodySlots+credit.copySlots) &&
		!m.state.canMoveWithCredit(usedBytes, usedSlots, size, credit) {
		return publishAdmission{}, ErrCapacity
	}
	if q.LastMessage == math.MaxUint64 {
		return publishAdmission{}, ErrIDsExhausted
	}
	return publishAdmission{reserve: reserve, size: size, copyBytes: copyBytes, copySlots: copySlots}, nil
}

// appendReady commits message, which holds stored envelope bytes whose unpacked size is logical.
func (m *Machine) appendReady(q *queueState, message messageState, a publishAdmission, logical, stored int) {
	q.LastMessage++
	message.DeadLetterReserve = a.reserve
	if logical > stored {
		message.LogicalSize = logical
		m.state.packingSavings += uint64(logical - stored)
	}
	q.Ready = append(q.Ready, message)
	if message.cold != nil && !message.inline {
		m.state.coldBytes += uint64(stored)
	}
	if !hasRef(message) {
		m.state.unrefBytes += uint64(stored)
	}
	m.state.splicedBytes += uint64(message.Spliced)
	m.state.bodies += a.size
	m.state.deadLetterCopyBytes += a.copyBytes
	m.state.deadLetterCopySlots += a.copySlots
	m.state.messages++
	q.assignReady()
}

func (m *Machine) removeBody(message messageState) {
	size := uint64(message.logicalBodySize())
	m.state.bodies -= size + uint64(message.DeadLetterReserve)
	m.releaseDeadLetterCopyCredit(message)
	m.state.packingSavings -= size - uint64(message.bodySize())
	m.state.splicedBytes -= uint64(message.Spliced)
	if !hasRef(message) {
		m.state.unrefBytes -= uint64(message.bodySize())
	}
	if message.cold != nil {
		if message.inline {
			m.state.inlineBytes -= uint64(message.bodySize())
		} else {
			m.state.coldBytes -= uint64(message.bodySize())
		}
		message.releaseJournalSource()
	}
	m.state.messages--
	if message.Borrowed {
		m.queueBorrowRelease(message.Body)
	}
}

func (m *Machine) operate(c QueueCommand, q *queueState, wantReply bool, origin journalBodyOrigin) QueueResponse {
	sess, err := q.session(c.Session, c.Owner)
	if err != nil {
		return failure(err)
	}
	if sess.AutoAssign && isPullCommand(c.Kind) || !sess.AutoAssign && c.Kind == SetAssignmentCredit {
		return failure(ErrInvalidCommand)
	}
	switch {
	case c.Sequence == 0:
		return failure(ErrInvalidSequence)
	case c.Sequence < sess.Sequence:
		if m.state.Version < MachineVersionPipelines {
			return failure(ErrStaleSequence)
		}
		return sess.replay(c.Sequence, operateKey(c), wantReply)
	case c.Sequence-sess.Sequence > 1:
		return failure(ErrSequenceGap)
	}
	key := operateKey(c)
	previousAssignment := sess.AssignedThrough
	if c.Sequence == sess.Sequence {
		if key != sess.LastKey {
			return failure(ErrSequenceConflict)
		}
	} else {
		var result outcome
		if c.Kind == PublishMessage {
			reply := m.publish(q, c.Body, origin, 0)
			if reply.storageErr != nil {
				return reply
			}
			result = outcome{Message: reply.Result.MessageID, Code: reply.Code}
		} else {
			result = m.applyOperation(c, q, sess)
		}
		if m.state.Version >= MachineVersionPipelines {
			sess.remember()
		}
		sess.Sequence = c.Sequence
		sess.LastKey = key
		sess.Last = result
		switch c.Kind {
		case AckMessage, RequeueMessage, DropMessage, SettleBatch, SetAssignmentCredit:
			if sess.AutoAssign {
				if len(sess.Flights) < int(sess.RegisteredCredit) {
					q.addEligibleConsumer(c.Session)
				} else {
					q.removeEligibleConsumer(c.Session)
				}
			}
			q.assignReady()
		}
	}
	if wantReply {
		reply := sess.outcome()
		if sess.AutoAssign && c.AssignmentAfter != nil && reply.Code == "" {
			after := max(previousAssignment, *c.AssignmentAfter)
			if sess.AssignedThrough > after {
				m.captureSettlementAssignment(c, q, after, &reply)
			}
		}
		return reply
	}
	return QueueResponse{}
}

// operateKey names the command a session sequence ran, so a replay can be
// told from a different command that reuses the sequence.
func operateKey(c QueueCommand) commandKey {
	key := commandKey{Kind: c.Kind}
	switch c.Kind {
	case PublishMessage:
		key.Hash = sha256.Sum256(c.Body)
	case AckMessage, RequeueMessage, DropMessage:
		key.Attempt = c.Attempt
	case SetAssignmentCredit:
		key.Hash = assignmentCreditKey(c.Prefetch)
	case SettleBatch:
		var ordered [1 + 8*MaxSettlementBatch]byte
		ordered[0] = byte(c.Settlement)
		for i, attempt := range c.Attempts {
			binary.BigEndian.PutUint64(ordered[1+8*i:], uint64(attempt))
		}
		key.Hash = sha256.Sum256(ordered[:1+8*len(c.Attempts)])
	case ClaimBatch:
		var limits [8]byte
		binary.BigEndian.PutUint32(limits[:4], c.ClaimLimit)
		binary.BigEndian.PutUint32(limits[4:], c.ClaimBytes)
		key.Hash = sha256.Sum256(limits[:])
	case AckAndClaim:
		var ordered [8 + 8*MaxSettlementBatch]byte
		binary.BigEndian.PutUint32(ordered[:4], c.ClaimLimit)
		binary.BigEndian.PutUint32(ordered[4:8], c.ClaimBytes)
		for i, attempt := range c.Attempts {
			binary.BigEndian.PutUint64(ordered[8+8*i:], uint64(attempt))
		}
		key.Hash = sha256.Sum256(ordered[:8+8*len(c.Attempts)])
	}
	return key
}

func (sess *sessionState) outcome() QueueResponse {
	return sess.outcomeOf(sess.LastKey, sess.Last)
}

func (sess *sessionState) outcomeOf(key commandKey, last outcome) QueueResponse {
	if key.Kind == AckAndClaim {
		return sess.ackAndClaimOutcome(last)
	}
	if last.BatchCount != 0 {
		return sess.claimBatchOutcome(last)
	}
	if last.Attempt == 0 {
		return QueueResponse{Code: last.Code, Queue: QueueInfo{Ready: last.Ready}, Result: Result{MessageID: last.Message}, Count: last.Settled}
	}
	message := sess.Flights[last.Attempt]
	return QueueResponse{Queue: QueueInfo{Ready: last.Ready}, Result: Result{Delivery: message.delivery(last.Attempt)}}
}

func (m *Machine) applyOperation(c QueueCommand, q *queueState, sess *sessionState) outcome {
	switch c.Kind {
	case SetAssignmentCredit:
		sess.RegisteredCredit = c.Prefetch
		return outcome{}
	case ClaimMessage:
		result := q.claim(sess)
		result.Ready = uint64(len(q.Ready))
		return result
	case ClaimBatch:
		return q.claimBatch(c, sess)
	case AckAndClaim:
		return m.ackAndClaim(c, q, sess)
	case AckMessage, RequeueMessage, DropMessage:
		if err := m.settle(q, sess, c.Kind, c.Attempt, c.RejectedAt); err != nil {
			return outcome{Code: errorsToCode[err]}
		}
		return outcome{}
	case SettleBatch:
		for i, attempt := range c.Attempts {
			if err := m.settle(q, sess, c.Settlement, attempt, c.RejectedAt); err != nil {
				return outcome{Settled: uint64(i), Code: errorsToCode[err]}
			}
		}
		return outcome{Settled: uint64(len(c.Attempts))}
	default:
		return outcome{Code: errorsToCode[ErrInvalidCommand]}
	}
}

func (m *Machine) settle(q *queueState, sess *sessionState, kind QueueCommandKind, attempt AttemptID, rejectedAt int64) error {
	old, ok := sess.Flights[attempt]
	if !ok {
		return ErrUnknownAttempt
	}
	deadLetter := kind == DropMessage && q.Spec.DeadLetter != nil
	if deadLetter {
		if rejectedAt <= 0 {
			return ErrInvalidCommand
		}
		if m.state.LastDeadLetter == math.MaxUint64 {
			return ErrIDsExhausted
		}
	}
	delete(sess.Flights, attempt)
	if len(sess.Flights) == 0 {
		sess.Flights = nil
	}
	q.unacked--
	if kind == RequeueMessage {
		q.requeue(old)
	} else if deadLetter {
		m.stageDeadLetter(q, old, rejectedAt)
	} else {
		m.removeBody(old)
	}
	return nil
}

func (q *queueState) claim(sess *sessionState) outcome {
	credit := sess.Prefetch
	if sess.AutoAssign {
		credit = sess.RegisteredCredit
	}
	switch {
	case uint64(len(sess.Flights)) >= uint64(credit):
		return outcome{Code: errorsToCode[ErrNoCredit]}
	case len(q.Ready) == 0:
		return outcome{Code: errorsToCode[ErrEmpty]}
	case q.LastAttempt == math.MaxUint64:
		return outcome{Code: errorsToCode[ErrIDsExhausted]}
	}
	next := q.Ready[0]
	q.Ready[0] = messageState{}
	q.Ready = q.Ready[1:]
	if len(q.Ready) == 0 {
		q.Ready = nil
	}
	if sess.Flights == nil {
		sess.Flights = make(map[AttemptID]messageState)
	}
	q.LastAttempt++
	q.unacked++
	sess.Flights[q.LastAttempt] = next
	return outcome{Attempt: q.LastAttempt}
}

func (q *queueState) requeue(old messageState) {
	old.Redelivered = true
	q.Ready = append(q.Ready, old)
}
