package clusterqueue

import (
	"bytes"
	"cmp"
	"crypto/sha256"
	"encoding/binary"
	"io"
	"maps"
	"math"
	"slices"
	"sort"
	"unicode/utf8"
	"unsafe"

	"github.com/maxpert/amqp-go/internal/clusterproposal"
)

const (
	_ = uint(256 - unsafe.Sizeof(QueueCommand{}))
	_ = uint(64 - unsafe.Sizeof(messageState{}))
)

const (
	maxQueues         = 4096
	maxSessions       = 8192
	maxCommandBytes   = 32 << 20
	maxMessageBytes   = (24 << 20) - 4096
	maxArgumentsBytes = 4096
	maxExpiryBatch    = 128
)

// maxIndexedMessages and maxIndexedBodyBytes cap a shard by reference, so they do not
// reflect heap use. maxSplicedBytes caps the replicated sum of messageState.Spliced per shard.
const (
	maxIndexedMessages  = 8_000_000
	maxIndexedBodyBytes = 1 << 40
	maxInlineBodyBytes  = 8 << 20
	maxSplicedBytes     = 8 << 20
)

// machineFormat is the one replicated state format. The queue snapshot header carries it and
// restore refuses any other.
const machineFormat uint8 = 9

type Machine struct {
	state                   machineState
	hotPayloads             *HotPayloadCache
	requireImmutableCommand bool
	// decoded is the decode target of applyCommand. The caller serializes apply,
	// so one inline struct replaces a pool round trip per applied command.
	decoded QueueCommand
	// headExpiry, when set, learns this replica's head expiries (head_expiry.go).
	headExpiry HeadExpiryWatcher
}

// NewHotPayloadMachine shares a node-wide delivery handoff budget. The cache
// affects only local body materialization, never replicated queue state.
func NewHotPayloadMachine(cache *HotPayloadCache) Machine {
	return Machine{hotPayloads: cache, requireImmutableCommand: true, state: machineState{stats: new(machineStats)}}
}

// DeadLettering is the number of source's dead letters that no destination
// holds yet: staged, planned or partly completed, but not parked on a lend.
// Replicas derive it from replicated state alone, and no snapshot encodes it.
func (m *Machine) DeadLettering(source string) uint64 { return m.state.deadLetterPending[source] }

// AcceptsImmutableJournalCommands opts into the adapter's audited ownership
// capability. The source itself never owns or exposes a command buffer.
func (m *Machine) AcceptsImmutableJournalCommands() bool { return m.hotPayloads != nil }

type machineState struct {
	LastQueue           QueueID
	Queues              map[string]*queueState
	LastDeadLetter      uint64
	DeadLetters         map[uint64]pendingDeadLetter
	BorrowReleases      []BorrowRelease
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
	headed              uint64
	// holds keeps the spans of cold bodies readable: one hold per held body and per held head.
	// pending queues released holds until the command's flushHolds, and holdErr is a journal
	// failure a shared hold met. All three are local and never encoded.
	holds   clusterproposal.SpanHolds
	pending []clusterproposal.SpanHold
	holdErr error
	// rangeReader is the wrapped range reader cold bodies read through. It is local and never encoded.
	rangeReader *journalRangeReader
	// stats is the machine's local telemetry, never encoded. It sits behind a pointer, so copying
	// a Machine for a snapshot shares the counters, and swapState carries it to a restored state.
	// Apply sets it when nil (stats.go).
	stats          *machineStats
	packingSavings uint64
	messages       uint64
	sessions       uint64
	// gateways counts the sessions of each gateway process. It is derived
	// from the sessions (rebuilt on restore, never encoded), so GatewayDown
	// of a gateway with no session here is one lookup.
	gateways map[Gateway]uint32

	// DedupTick counts applied ExpireSessions commands. DedupHorizon
	// is the largest gateway attempt time (ms) of a publish whose dedupe record
	// is gone or was never kept. Enqueuers carries the records in the snapshot
	// header only (sorted by ID); the live state keeps them in enqueuers.
	DedupTick    uint64
	DedupHorizon int64
	Enqueuers    []EnqueuerRecord
	CopyKeys     []CopyKey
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
	LastAssignedSession SessionID
	LastActiveUnixNS    int64
	Ready               []messageState
	readyBytes          uint64
	expirations         map[MessageID]int64
	Sessions            map[SessionID]*sessionState
	unacked             uint64
	consumers           uint64
	hadConsumer         bool
	exclusiveConsumer   bool
	exclusiveOwner      string
	pushEligible        []SessionID
	// readyBuf is the array Ready lies in from index readyFront on, so a
	// requeue near the head can use the free slots popReadyHead leaves in
	// front of it. It is only a hint: readyGap checks it still holds.
	readyBuf   []messageState
	readyFront int
	// tail holds the ready messages after Ready once the head is deep (see tail.go).
	tail readyTail
	// headExpiresAtMS is the head expiry last told to the machine's watcher.
	// It is local and never encoded.
	headExpiresAtMS int64
}

type sessionState struct {
	Owner string
	// Gateway is the process that opened the session (zero: none named; only
	// the lease ends it).
	Gateway          Gateway
	Prefetch         uint32
	Consumer         bool
	AutoAssign       bool
	Exclusive        bool
	AssignedThrough  AttemptID
	RegisteredCredit uint32
	Deadline         int64
	Sequence         uint64
	LastKey          commandKey
	Last             outcome
	// Ring holds the outcomes before Last, in the slot
	// Seq%ringSlots (see ring.go).
	Ring    []ringEntry
	Flights map[AttemptID]messageState
}

type messageState struct {
	ID                 MessageID
	Body               []byte
	Redelivered        bool
	DeadLetterCopyUsed bool
	DeadLetterReserve  uint16
	Spliced            uint32
	LogicalSize        int
	cold               *journalBody
	// inline marks Body as a local cache of a cold body. It is never encoded.
	inline bool
	// Borrowed marks Body as a borrowed envelope: the body stays at the
	// custodian shard and the message holds only its replicated identity.
	Borrowed bool
	// Head is the length of the dictionary header the message's envelope starts with, or 0. The
	// journal stores those bytes once per batch entry, and never together with a splice.
	Head uint16
}

type commandKey struct {
	Kind    QueueCommandKind
	Attempt AttemptID
	Hash    [sha256.Size]byte
}

type outcome struct {
	Message    MessageID
	Attempt    AttemptID
	Code       string
	Ready      uint64
	Settled    uint64
	ClaimCode  string
	BatchFirst AttemptID
	BatchCount uint32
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

func (s *machineState) messageCap() uint64 { return maxIndexedMessages }

func (s *machineState) bodyCap() uint64 { return maxIndexedBodyBytes }

func (m *Machine) applyCommand(data []byte, wantReply bool, source io.ReaderAt) QueueResponse {
	stats := m.ensureStats()
	if source != nil {
		if _, ok := hasJournalSpan(source); !ok {
			return QueueResponse{storageErr: errIndexedSourceNeedsSpan}
		}
	}
	c, err := m.decodeCommand(data)
	if err != nil {
		return failure(ErrInvalidCommand)
	}
	stats.noteApplied(c.Kind, len(data))
	// The validated command body is the suffix of data.
	origin := journalBodyOrigin{source: source, offset: int64(len(data) - len(c.Body)), hotPayloads: m.hotPayloads, state: &m.state}
	if m.hotPayloads != nil {
		origin.hotCommand = immutableHotCommand(data, source)
		if m.requireImmutableCommand && origin.hotCommand == nil {
			// A source the Raft adapter does not certify (no journal, or a
			// backing it cannot vouch for) takes the checked cold path,
			// without creating a clone.
			origin.hotPayloads = nil
		}
	}
	reply := m.apply(c, wantReply, origin)
	if m.headExpiry != nil {
		m.noteHeads(c.Kind, c.Queue)
	}
	if err := m.state.flushHolds(); err != nil && reply.storageErr == nil {
		reply.storageErr = err
	}
	reply.stats = stats
	return reply
}

func encodeQueueReply(r QueueResponse) ([]byte, error) {
	if r.assignmentPageEncode != nil {
		page, err := r.assignmentPageEncode()
		if err != nil {
			return nil, err
		}
		if len(page) <= MaxSettlementAssignmentPageBytes {
			frame, err := replyFrame(&r, len(page))
			if err != nil {
				return nil, err
			}
			return append(frame, page...), nil
		}
		r.AssignmentAfter = nil
	}
	if r.DeliveryBatch {
		return encodeClaimBatchResponse(r)
	}
	delivery := r.Result.Delivery
	frame, err := replyFrame(&r, delivery.bodySize())
	if err != nil {
		return failureFrame(ErrCapacity)
	}
	// Only a claim carries a delivery. Every other reply appends an empty body.
	var st *readStats
	if delivery.MessageID != 0 {
		st = r.stats.deliveryReads()
	}
	return delivery.appendBody(frame, st)
}

func validQueueName(name string) bool {
	return name != "" && len(name) <= 1024 && utf8.ValidString(name)
}

func (m *Machine) apply(c QueueCommand, wantReply bool, origin journalBodyOrigin) QueueResponse {
	switch c.Kind {
	case UpdateDeadLetter:
		return m.updateDeadLetter(*c.DeadLetter)
	case UpdateDeadLetterBatch:
		return m.applyDeadLetterUpdates(*c.DeadLetterUpdates)
	case ClearBorrowReleases:
		// It names no queue, so it must be decided before the queue name check.
		return m.clearBorrowReleases(c.Body)
	case FencePublishes:
		return m.fencePublishes(c.PublisherTag())
	case DiscardTransientMessages:
		return m.discardTransientMessages()
	case ExpireSessions:
		if c.Deadline <= 0 {
			return failure(ErrInvalidCommand)
		}
		m.state.sweepEnqueuers()
		m.state.sweepCopyKeys()
		return QueueResponse{Count: m.expire(c.Deadline)}
	case GatewayDown:
		// It ends sessions like an expiry, but is no dedupe tick: extra
		// node-down commands must not shorten dedupe retention.
		gateway, _ := parseGatewayBody(c.Body)
		return QueueResponse{Count: m.gatewayDown(gateway, c.NowUnixNS)}
	case ListQueues:
		if !wantReply {
			return QueueResponse{}
		}
		return m.list()
	case MoveDeadLetterRefs, PublishBorrowedDeadLetters, PublishDeadLetter, PublishDeadLetterBatch,
		DeclareQueue, DescribeQueue, DeleteQueue, PurgeQueue, OpenQueueSession, RenewQueueSession,
		ReleaseQueueSession, PublishMessage, ClaimMessage, AckMessage, RequeueMessage, DropMessage, SettleBatch,
		PublishBatch, ClaimBatch, AckAndClaim, StopConsuming, ReturnMessage, ExpireMessages:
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
		if q.lockedFor(c.Owner) {
			return failure(ErrResourceLocked)
		}
		if c.NowUnixNS > 0 {
			m.expireHeadReady(q, c.NowUnixNS)
		}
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
	case ExpireMessages:
		m.expireHeadReady(q, c.NowUnixNS)
		return QueueResponse{}
	case DeleteQueue:
		return m.delete(c, q)
	case PurgeQueue:
		if q.lockedFor(c.Owner) {
			return failure(ErrResourceLocked)
		}
		return QueueResponse{Count: m.purge(q)}
	case OpenQueueSession:
		return m.open(c, q)
	case ReleaseQueueSession, RenewQueueSession:
		return m.updateLease(c, q)
	case StopConsuming:
		// The last consumer's cancel deletes an auto-delete queue
		// (rabbit_amqqueue:basic_cancel/5), whatever its channel still holds.
		reply := m.operate(c, q, wantReply, origin)
		if q.Spec.AutoDelete && q.hadConsumer && q.consumers == 0 {
			m.removeQueue(c.Queue, q)
		}
		return reply
	case PublishBatch:
		return m.withDepth(q, m.publishBatch(q, c.Body, origin, c.packedFlags() != 0, c.isHeaderDict(), c.PublisherTag(), c.NowUnixNS, c.batchExpiresAtUnixMS()))
	case PublishDeadLetter:
		return q.withConsumers(m.publishDeadLetter(&c, q, origin, statelessPastLimit(q, c.stateless())))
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
			nowUnixNS := c.NowUnixNS
			if nowUnixNS == 0 && c.CommandDedup != nil && c.Publisher.T > 0 {
				nowUnixNS = clampMillisToNanos(c.Publisher.T)
			}
			if c.CommandDedup != nil && !c.Publisher.IsZero() {
				return m.withDepth(q, m.publishTagged(q, c.Publisher, c.Body, int(c.logicalSize), origin, nowUnixNS, c.expiresAtUnixMS()))
			}
			return m.withDepth(q, m.publishAt(q, c.Body, origin, int(c.logicalSize), deadLetterPublishCredit{}, nowUnixNS, c.expiresAtUnixMS()))
		}
	}
	return m.operate(c, q, wantReply, origin)
}

func (q *queueState) lockedFor(owner string) bool {
	return q.Spec.Exclusive && q.exclusiveOwner != "" && owner != "" && owner != q.exclusiveOwner
}

func (m *Machine) declare(c QueueCommand, q *queueState) QueueResponse {
	spec := c.QueueSpec
	if len(spec.Arguments) > maxArgumentsBytes {
		return failure(ErrCapacity)
	}
	if !spec.valid() {
		return failure(ErrInvalidCommand)
	}
	if spec.Policy != nil && spec.Policy.IsZero() {
		spec.Policy = nil
	}
	// An incarnation makes the declare a redeclare of exactly that queue: the
	// gateway checked its equivalence, and creating a queue in its place would
	// skip the checks a new queue gets.
	switch {
	case c.Incarnation == 0:
	case q == nil:
		return failure(ErrQueueNotFound)
	case q.ID != c.Incarnation:
		return failure(ErrQueueIncarnation)
	}
	if q != nil {
		if q.lockedFor(c.Owner) {
			return failure(ErrResourceLocked)
		}
		if !sameQueueSpec(q.Spec, spec) {
			reply := failure(ErrQueueMismatch)
			reply.Queue = q.info(c.Queue)
			return reply
		}
		q.touch(c.NowUnixNS)
		return QueueResponse{Queue: q.info(c.Queue)}
	}
	if len(m.state.Queues) >= maxQueues {
		return failure(ErrCapacity)
	}
	if m.state.LastQueue == math.MaxUint64 {
		return failure(ErrIDsExhausted)
	}
	m.state.LastQueue++
	var exclusiveOwner string
	if spec.Exclusive {
		exclusiveOwner = c.Owner
	}
	q = &queueState{
		name: c.Queue, ID: m.state.LastQueue, Spec: spec,
		LastActiveUnixNS: c.NowUnixNS, exclusiveOwner: exclusiveOwner,
	}
	if m.state.Queues == nil {
		m.state.Queues = make(map[string]*queueState)
	}
	m.state.Queues[c.Queue] = q
	return QueueResponse{Queue: q.info(c.Queue)}
}

func sameQueuePolicySpec(a, b *QueuePolicySpec) bool {
	if a == nil || a.IsZero() {
		return b == nil || b.IsZero()
	}
	if b == nil {
		return false
	}
	return *a == *b
}

func sameQueueSpec(a, b QueueSpec) bool {
	return a.Durable == b.Durable && a.AutoDelete == b.AutoDelete && a.Exclusive == b.Exclusive &&
		bytes.Equal(a.Arguments, b.Arguments) && sameDeadLetterPolicy(a.DeadLetter, b.DeadLetter) &&
		sameQueuePolicySpec(a.Policy, b.Policy)
}

func (q *queueState) info(name string) QueueInfo {
	next := SessionID(0)
	if q.LastSession != math.MaxUint64 {
		next = q.LastSession + 1
	}
	return QueueInfo{
		Name: name, Incarnation: q.ID, NextSession: next, QueueSpec: q.Spec,
		Ready: uint64(q.readyLen()), Consumers: q.consumers, Unacknowledged: q.unacked,
	}
}

func (m *Machine) delete(c QueueCommand, q *queueState) QueueResponse {
	if q.lockedFor(c.Owner) {
		return failure(ErrResourceLocked)
	}
	if c.IfUnused && q.consumers != 0 {
		return failure(ErrQueueInUse)
	}
	// AMQP queue.delete's if-empty guard observes ready messages. In-flight
	// deliveries are removed with the queue when the guard succeeds.
	if c.IfEmpty && len(q.Ready) != 0 {
		return failure(ErrQueueNotEmpty)
	}
	return QueueResponse{Count: m.removeQueue(c.Queue, q)}
}

func (m *Machine) removeQueue(name string, q *queueState) uint64 {
	count := m.purge(q) + q.unacked
	// removeBody appends to the borrow outbox, so replicas must visit flights
	// in the same order.
	for _, id := range slices.Sorted(maps.Keys(q.Sessions)) {
		sess := q.Sessions[id]
		for _, attempt := range slices.Sorted(maps.Keys(sess.Flights)) {
			m.removeBody(sess.Flights[attempt])
		}
	}
	m.dropDeadLetters(name)
	m.state.sessions -= uint64(len(q.Sessions))
	for _, sess := range q.Sessions {
		m.state.forgetGateway(sess.Gateway)
	}
	delete(m.state.Queues, name)
	m.forgetHead(name, q)
	return count
}

func (m *Machine) purge(q *queueState) uint64 {
	count := uint64(q.readyLen())
	drop := func(message messageState) error {
		q.deleteExpiration(message.ID)
		m.removeBody(message)
		return nil
	}
	for _, message := range q.Ready {
		_ = drop(message)
	}
	_ = q.tail.each(drop)
	q.tail = readyTail{}
	q.Ready = nil
	q.readyBuf, q.readyFront = nil, 0
	q.readyBytes = 0
	return count
}

func (m *Machine) open(c QueueCommand, q *queueState) QueueResponse {
	if c.Deadline <= 0 || c.Owner == "" || len(c.Owner) > 128 || (c.Consumer && c.Prefetch == 0) || (c.Exclusive && !c.Consumer) {
		return failure(ErrInvalidCommand)
	}
	if q.lockedFor(c.Owner) {
		return failure(ErrResourceLocked)
	}
	if c.Session == 0 {
		return failure(ErrSessionOrder)
	}
	gateway, _ := parseGatewayBody(c.Body)
	if c.Session <= q.LastSession {
		prior := q.Sessions[c.Session]
		if prior == nil {
			return failure(ErrSessionClosed)
		}
		if prior.Owner != c.Owner || prior.Gateway != gateway || prior.Prefetch != c.Prefetch || prior.Consumer != c.Consumer ||
			prior.AutoAssign != c.AutoAssign || prior.Exclusive != c.Exclusive {
			return failure(ErrSessionConflict)
		}
		q.touch(c.NowUnixNS)
		return QueueResponse{Queue: q.info(c.Queue)}
	}
	if c.Session-q.LastSession != 1 {
		return failure(ErrSessionOrder)
	}
	if c.Consumer && (q.exclusiveConsumer || (c.Exclusive && q.consumers > 0)) {
		return failure(ErrResourceLocked)
	}
	if m.state.sessions >= maxSessions {
		return failure(ErrCapacity)
	}
	q.touch(c.NowUnixNS)
	if q.Sessions == nil {
		q.Sessions = make(map[SessionID]*sessionState)
	}
	session := &sessionState{
		Owner: c.Owner, Gateway: gateway, Deadline: c.Deadline, Prefetch: c.Prefetch, Consumer: c.Consumer,
		AutoAssign: c.AutoAssign, Exclusive: c.Exclusive,
	}
	q.Sessions[c.Session] = session
	q.LastSession = c.Session
	m.state.sessions++
	m.state.noteGateway(gateway)
	if c.Consumer {
		q.consumers++
		q.hadConsumer = true
		if c.Exclusive {
			q.exclusiveConsumer = true
		}
	}
	if session.AutoAssign {
		session.RegisteredCredit = c.Prefetch
		q.addEligibleConsumer(c.Session)
		if c.NowUnixNS > 0 {
			m.expireHeadReady(q, c.NowUnixNS)
		}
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
		m.release(q, c.Session, sess, c.Attempt)
		if q.Spec.AutoDelete && q.hadConsumer && q.consumers == 0 {
			m.removeQueue(c.Queue, q)
			return QueueResponse{}
		}
		if c.NowUnixNS > 0 {
			q.touch(c.NowUnixNS)
			m.expireHeadReady(q, c.NowUnixNS)
		}
		q.assignReady()
		return QueueResponse{}
	}
	if c.Deadline <= 0 {
		return failure(ErrInvalidCommand)
	}
	sess.Deadline = max(sess.Deadline, c.Deadline)
	return QueueResponse{}
}

// stopConsuming ends a consumer the way RabbitMQ's basic.cancel does
// (rabbit_queue_consumers:remove/3 drops only the consumer; the channel keeps
// its unacked messages and settles them later). The stop keeps the flights
// its body names, the deliveries its channel holds. Every other flight was
// claimed or assigned but never reached the channel, so it goes back to the
// queue. What is left is a plain settlement session, released when its
// channel closes. When the body names a target, another plain session of
// this queue with its owner, the kept flights move there instead, and this
// session is left empty for its gateway to release: a channel that consumes
// and cancels in a loop holds one settlement session per queue, not one per
// cancel. The target's prefetch grows to cover what it holds. It is a
// sequenced session command, so it applies after every command the session
// sent before it.
func (m *Machine) stopConsuming(c QueueCommand, q *queueState, sess *sessionState) outcome {
	target, owner, kept, ok := parseStopConsumingBody(c.Body)
	if !ok || !sess.Consumer {
		return outcome{Code: errorsToCode[ErrInvalidCommand]}
	}
	var into *sessionState
	if target != 0 {
		var err error
		// A target is a session of the same channel, so of the same gateway:
		// a fold never moves flights out of reach of that gateway's GatewayDown.
		if into, err = q.session(target, owner); err != nil || target == c.Session || into.Consumer || into.AutoAssign ||
			into.Gateway != sess.Gateway {
			return outcome{Code: errorsToCode[ErrInvalidCommand]}
		}
	}
	if sess.AutoAssign {
		q.removeEligibleConsumer(c.Session)
	}
	var returned []AttemptID
	for attempt := range sess.Flights {
		if !stopKeeps(kept, attempt) {
			returned = append(returned, attempt)
		}
	}
	slices.Sort(returned)
	for _, attempt := range returned {
		// Never handed to the channel, so not redelivered.
		q.insertReady(sess.Flights[attempt])
		delete(sess.Flights, attempt)
	}
	q.unacked -= uint64(len(returned))
	if into != nil && len(sess.Flights) != 0 {
		if into.Flights == nil {
			into.Flights = make(map[AttemptID]messageState, len(sess.Flights))
		}
		maps.Copy(into.Flights, sess.Flights)
		into.Prefetch = max(into.Prefetch, uint32(len(into.Flights)))
	}
	if into != nil || len(sess.Flights) == 0 {
		sess.Flights = nil
	}
	q.consumers--
	if sess.Exclusive {
		q.exclusiveConsumer = false
	}
	sess.Consumer, sess.Exclusive, sess.AutoAssign = false, false, false
	sess.RegisteredCredit, sess.AssignedThrough = 0, 0
	if c.NowUnixNS > 0 {
		q.touch(c.NowUnixNS)
		m.expireHeadReady(q, c.NowUnixNS)
	}
	q.assignReady()
	return outcome{}
}

// releaseFlagsAll is the delivered cursor of a release whose gateway is gone
// (a lease expiry, a standalone restart): every flight may have reached its
// client, so every one comes back redelivered.
const releaseFlagsAll = AttemptID(math.MaxUint64)

// release ends a session and puts its flights back in place. delivered is
// the newest attempt its gateway handed to the client (the release's Attempt,
// 0 for none): a gateway hands a session's flights in attempt order, so a
// flight past it never reached the client and returns without the
// redelivered flag, as stopConsuming returns the flights its channel never
// received. RabbitMQ marks only delivered messages redelivered
// (rabbit_amqqueue requeue of a channel's unacked map).
func (m *Machine) release(q *queueState, id SessionID, sess *sessionState, delivered AttemptID) {
	if sess.AutoAssign {
		q.removeEligibleConsumer(id)
	}
	attempts := make([]AttemptID, 0, len(sess.Flights))
	for attempt := range sess.Flights {
		attempts = append(attempts, attempt)
	}
	slices.Sort(attempts)
	for _, attempt := range attempts {
		if attempt > delivered {
			q.insertReady(sess.Flights[attempt])
		} else {
			q.requeue(sess.Flights[attempt])
		}
	}
	q.unacked -= uint64(len(sess.Flights))
	if sess.Consumer {
		q.consumers--
		if sess.Exclusive {
			q.exclusiveConsumer = false
		}
	}
	delete(q.Sessions, id)
	if len(q.Sessions) == 0 {
		q.Sessions = nil
	}
	m.state.sessions--
	m.state.forgetGateway(sess.Gateway)
}

func (s *machineState) noteGateway(g Gateway) {
	if g == (Gateway{}) {
		return
	}
	if s.gateways == nil {
		s.gateways = make(map[Gateway]uint32)
	}
	s.gateways[g]++
}

func (s *machineState) forgetGateway(g Gateway) {
	if g == (Gateway{}) {
		return
	}
	if s.gateways[g]--; s.gateways[g] == 0 {
		delete(s.gateways, g)
	}
}

// Gateways appends the gateway processes that hold a session here, sorted,
// for the group leader's sweep (it proposes GatewayDown for the dead ones).
func (m *Machine) Gateways(dst []Gateway) []Gateway {
	start := len(dst)
	for g := range m.state.gateways {
		dst = append(dst, g)
	}
	slices.SortFunc(dst[start:], func(a, b Gateway) int {
		return cmp.Or(cmp.Compare(a.Node, b.Node), cmp.Compare(a.Boot, b.Boot))
	})
	return dst
}

func (m *Machine) queueNames() []string {
	names := make([]string, 0, len(m.state.Queues))
	for name := range m.state.Queues {
		names = append(names, name)
	}
	slices.Sort(names)
	return names
}

// ListQueuesReply is the encoded reply of ListQueues, read from the machine
// without applying a command. The caller serializes it with apply.
func (m *Machine) ListQueuesReply() ([]byte, error) {
	return encodeQueueReply(m.list())
}

// AppendQueueNames appends the machine's queue names in no particular order.
// The caller serializes it with apply.
func (m *Machine) AppendQueueNames(names []string) []string {
	for name := range m.state.Queues {
		names = append(names, name)
	}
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
	return m.endSessions(cutoff, func(sess *sessionState) bool { return sess.Deadline <= cutoff })
}

// gatewayDown ends every session of one gateway process, the lease expiring
// early for exactly them: flights back in order, all flagged, as RabbitMQ
// classic requeues a dead channel's unacked messages (handle_ch_down).
func (m *Machine) gatewayDown(g Gateway, now int64) uint64 {
	if m.state.gateways[g] == 0 {
		return 0
	}
	return m.endSessions(now, func(sess *sessionState) bool { return sess.Gateway == g })
}

// endSessions releases the sessions ended, at most maxExpiryBatch, queue by
// queue in name order and by ID within a queue, with every flight flagged,
// then runs each queue's expiry tail at cutoff.
func (m *Machine) endSessions(cutoff int64, ended func(*sessionState) bool) uint64 {
	var count uint64
	for _, name := range m.queueNames() {
		q := m.state.Queues[name]
		if len(q.Sessions) != 0 && count < maxExpiryBatch {
			ids := make([]SessionID, 0)
			for id, sess := range q.Sessions {
				if ended(sess) {
					ids = append(ids, id)
				}
			}
			slices.Sort(ids)
			for _, id := range ids {
				m.release(q, id, q.Sessions[id], releaseFlagsAll)
				q.touch(cutoff)
				count++
				if count == maxExpiryBatch {
					break
				}
			}
		}
		if q.Spec.AutoDelete && q.hadConsumer && q.consumers == 0 {
			m.removeQueue(name, q)
			continue
		}
		m.expireHeadReady(q, cutoff)
		if expMS := q.Spec.queueExpiresMS(); expMS > 0 && len(q.Sessions) == 0 {
			if q.LastActiveUnixNS == 0 {
				q.LastActiveUnixNS = cutoff
			} else if cutoff > q.LastActiveUnixNS && (cutoff-q.LastActiveUnixNS)/1_000_000 >= expMS {
				m.removeQueue(name, q)
				continue
			}
		}
		q.assignReady()
	}
	return count
}

func (q *queueState) setExpiration(id MessageID, expiresAtMS int64) {
	if expiresAtMS <= 0 {
		return
	}
	if q.expirations == nil {
		q.expirations = make(map[MessageID]int64)
	}
	q.expirations[id] = expiresAtMS
}

func (q *queueState) expiration(id MessageID) int64 {
	return q.expirations[id]
}

func (q *queueState) deleteExpiration(id MessageID) {
	if q.expirations == nil {
		return
	}
	delete(q.expirations, id)
	if len(q.expirations) == 0 {
		q.expirations = nil
	}
}

func (q *queueState) touch(nowUnixNS int64) {
	if nowUnixNS > q.LastActiveUnixNS {
		q.LastActiveUnixNS = nowUnixNS
	}
}

// readyHas reports whether a ready message has ID id.
func (q *queueState) readyHas(id MessageID) bool {
	i := sort.Search(len(q.Ready), func(i int) bool { return q.Ready[i].ID >= id })
	return i < len(q.Ready) && q.Ready[i].ID == id || q.tail.has(id)
}

// readyLen is the queue's ready depth: the head and the tail.
func (q *queueState) readyLen() int { return len(q.Ready) + q.tail.n }

// pushReady appends message, which is newer than every ready message.
func (q *queueState) pushReady(message messageState) {
	q.readyBytes += uint64(message.logicalBodySize())
	if q.tail.n != 0 {
		q.tail.pushGeneral(message)
		return
	}
	q.appendHead(message)
}

// appendHead appends message to Ready without counting its bytes.
func (q *queueState) appendHead(message messageState) {
	grown := len(q.Ready) == cap(q.Ready)
	q.Ready = append(q.Ready, message)
	if grown {
		// The old array is garbage now; the hint must not keep it alive.
		q.readyBuf, q.readyFront = nil, 0
	}
}

func (q *queueState) popReadyHead() messageState {
	head := q.Ready[0]
	q.Ready[0] = messageState{}
	q.Ready = q.Ready[1:]
	q.readyFront++
	if len(q.Ready) == 0 {
		// readyBuf, when set, is the emptied head's array or garbage: a capture clones Ready.
		buf := q.readyBuf
		q.Ready, q.readyBuf, q.readyFront = nil, nil, 0
		if q.tail.n != 0 {
			// An array grown for a deep head (a requeue's gap) is not kept for chunk-sized refills.
			if cap(buf) < q.tail.pending() || cap(buf) > 2*tailChunkRecords {
				buf = make([]messageState, 0, tailChunkRecords)
			} else {
				// Cleared, so no stale message keeps a refill slab alive.
				buf = buf[:cap(buf)]
				clear(buf)
				buf = buf[:0]
			}
			q.Ready = q.refillHead(buf)
			// The refilled head keeps its array as the hint, so the next refill reuses it.
			q.readyBuf = q.Ready[:cap(q.Ready)]
		}
	}
	q.readyBytes -= uint64(head.logicalBodySize())
	return head
}

// refillHead appends the tail's first chunk to dst and returns it. A packed record's expiry base
// goes into the expirations map, which holds every head message's expiry.
func (q *queueState) refillHead(dst []messageState) []messageState {
	c := q.tail.chunks[0]
	for i := range c.n {
		if base := c.base(i); base != 0 {
			if id := c.id(i); q.expirations[id] == 0 {
				q.setExpiration(id, base)
			}
		}
	}
	return q.tail.refill(dst)
}

// readyGap is how many free slots lie in front of Ready in readyBuf, or 0
// when the hint no longer describes Ready's array.
func (q *queueState) readyGap() int {
	f := q.readyFront
	if f <= 0 || f >= len(q.readyBuf) || len(q.Ready) == 0 || &q.readyBuf[f] != &q.Ready[0] {
		return 0
	}
	return f
}

// insertReady puts message at its place in Ready, which is in message ID
// (publish) order. Near the head
// it moves the shorter head side into the free slots in front of Ready, and
// when there are none it moves Ready into a new array with room in front, so
// requeues to the head cost amortized O(1) however deep the queue is.
//
// I1 holds for any head and tail split: where the tail starts below message,
// as on a replica that restored a snapshot (restore splits by count, the log
// by history), whole tail chunks move into the head until message is older
// than the tail. The bytes stay counted; only their place changes.
func (q *queueState) insertReady(message messageState) {
	for q.tail.n != 0 && message.ID > q.tail.firstID() {
		q.Ready = q.refillHead(q.Ready)
		// The append may have moved Ready; the hint must not keep an old array alive.
		q.readyBuf, q.readyFront = nil, 0
	}
	n := len(q.Ready)
	i := sort.Search(n, func(i int) bool { return q.Ready[i].ID > message.ID })
	q.readyBytes += uint64(message.logicalBodySize())
	if i == n {
		q.appendHead(message)
		return
	}
	if i > n/2 {
		grown := n == cap(q.Ready)
		q.Ready = slices.Insert(q.Ready, i, message)
		if grown {
			q.readyBuf, q.readyFront = nil, 0
		}
		return
	}
	f := q.readyGap()
	if f == 0 {
		f = n/2 + 8
		buf := make([]messageState, f+n+n/4+8)
		copy(buf[f:], q.Ready)
		q.readyBuf, q.Ready = buf, buf[f:f+n]
	}
	buf := q.readyBuf
	copy(buf[f-1:f-1+i], buf[f:f+i])
	buf[f-1+i] = message
	q.Ready, q.readyFront = buf[f-1:f+n], f-1
}

// atRejectLimit reports a reject-publish queue at its limit, which refuses a
// publish unless the publish is admitted past the limit (statelessPastLimit).
func (q *queueState) atRejectLimit(pastLimit bool) bool {
	return !pastLimit && q.Spec.isRejectPublish() && q.exceedsRejectLimit()
}

func (q *queueState) exceedsRejectLimit() bool {
	if q.Spec.hasMaxLength() && int64(q.readyLen()) >= q.Spec.maxLength() {
		return true
	}
	if q.Spec.hasMaxLengthBytes() && int64(q.readyBytes) >= q.Spec.maxLengthBytes() {
		return true
	}
	return false
}

func effectiveExpiresAtMS(q *queueState, nowUnixNS, msgExpiresAtMS int64) int64 {
	var expiresAt int64
	if msgExpiresAtMS > 0 {
		expiresAt = msgExpiresAtMS
	}
	if q.Spec.hasMessageTTL() {
		ttlMS := q.Spec.messageTTLMS()
		var qExp int64
		if nowUnixNS > 0 {
			nowMS := nowUnixNS / 1_000_000
			if ttlMS > math.MaxInt64-nowMS {
				qExp = math.MaxInt64
			} else {
				qExp = nowMS + ttlMS
			}
			if qExp == 0 {
				qExp = 1
			}
		} else if ttlMS == 0 && q.Spec.Policy != nil && q.Spec.Policy.HasMessageTTL {
			qExp = 1
		}
		if qExp > 0 && (expiresAt == 0 || qExp < expiresAt) {
			expiresAt = qExp
		}
	}
	return expiresAt
}

func (m *Machine) expireHeadReady(q *queueState, nowUnixNS int64) {
	if nowUnixNS <= 0 || len(q.expirations) == 0 {
		return
	}
	nowMS := nowUnixNS / 1_000_000
	for len(q.Ready) > 0 {
		head := q.Ready[0]
		exp := q.expiration(head.ID)
		if exp == 0 || nowMS < exp {
			return
		}
		head = q.popReadyHead()
		q.deleteExpiration(head.ID)
		if q.Spec.DeadLetter != nil && m.state.LastDeadLetter != math.MaxUint64 {
			m.stageDeadLetterWithReason(q, head, nowUnixNS, "expired")
		} else {
			m.removeBody(head)
		}
	}
}

func (m *Machine) evictHeadMaxLen(q *queueState, nowUnixNS int64) {
	if q.Spec.isRejectPublish() || (!q.Spec.hasMaxLength() && !q.Spec.hasMaxLengthBytes()) {
		return
	}
	for len(q.Ready) > 0 {
		overCount := q.Spec.hasMaxLength() && int64(q.readyLen()) > q.Spec.maxLength()
		overBytes := q.Spec.hasMaxLengthBytes() && int64(q.readyBytes) > q.Spec.maxLengthBytes() && q.readyLen() > 1
		if !overCount && !overBytes {
			return
		}
		head := q.popReadyHead()
		q.deleteExpiration(head.ID)
		if q.Spec.DeadLetter != nil && m.state.LastDeadLetter != math.MaxUint64 {
			rejectedAt := nowUnixNS
			if rejectedAt <= 0 {
				rejectedAt = 1
			}
			m.stageDeadLetterWithReason(q, head, rejectedAt, "maxlen")
		} else {
			m.removeBody(head)
		}
	}
}

func (m *Machine) publish(q *queueState, body []byte, origin journalBodyOrigin, logical int) QueueResponse {
	return m.publishWithCredit(q, body, origin, logical, deadLetterPublishCredit{})
}

func (m *Machine) publishWithCredit(q *queueState, body []byte, origin journalBodyOrigin, logical int, credit deadLetterPublishCredit) QueueResponse {
	return m.publishAt(q, body, origin, logical, credit, 0, 0)
}

func (m *Machine) publishAt(q *queueState, body []byte, origin journalBodyOrigin, logical int, credit deadLetterPublishCredit, nowUnixNS, msgExpiresAtMS int64) QueueResponse {
	return m.publishBuild(q, body, origin, nil, 0, max(logical, len(body)), logical, len(body), credit, nowUnixNS, msgExpiresAtMS)
}

func (m *Machine) publishBuild(q *queueState, body []byte, origin journalBodyOrigin, dict *batchDict, entry, envelopeSize, logical, stored int, credit deadLetterPublishCredit, nowUnixNS, msgExpiresAtMS int64) QueueResponse {
	if nowUnixNS > 0 {
		q.touch(nowUnixNS)
		m.expireHeadReady(q, nowUnixNS)
	}
	if q.atRejectLimit(credit.pastRejectLimit) {
		if q.Spec.overflow() == "reject-publish-dlx" && q.Spec.DeadLetter != nil {
			if resp, failed := m.rejectPublishDeadLetter(q, body, origin, dict, entry, envelopeSize, logical, stored, credit, nowUnixNS); failed {
				return resp
			}
		}
		return failure(ErrMaxLength)
	}
	admission, err := m.publishAdmission(q, envelopeSize, credit)
	if err != nil {
		return failure(err)
	}
	if (q.tail.n != 0 || len(q.Ready) >= tailRouteDepth) && origin.compactable(body) {
		return m.publishTail(q, body, origin, dict, entry, admission, logical, stored, nowUnixNS, effectiveExpiresAtMS(q, nowUnixNS, msgExpiresAtMS))
	}
	message, err := origin.build(q.LastMessage+1, body, dict, entry)
	if err != nil {
		return QueueResponse{storageErr: err}
	}
	m.appendReadyWithExpiry(q, message, admission, logical, stored, nowUnixNS, effectiveExpiresAtMS(q, nowUnixNS, msgExpiresAtMS))
	return QueueResponse{Result: Result{MessageID: q.LastMessage}}
}

func (m *Machine) rejectPublishDeadLetter(q *queueState, body []byte, origin journalBodyOrigin, dict *batchDict, entry, envelopeSize, logical, stored int, credit deadLetterPublishCredit, nowUnixNS int64) (QueueResponse, bool) {
	if m.state.LastDeadLetter == math.MaxUint64 {
		return failure(ErrIDsExhausted), true
	}
	admission, err := m.publishAdmission(q, envelopeSize, credit)
	if err != nil {
		return failure(err), true
	}
	message, err := origin.build(q.LastMessage+1, body, dict, entry)
	if err != nil {
		return QueueResponse{storageErr: err}, true
	}
	q.LastMessage++
	m.accountMessage(&message, admission, logical, stored)
	rejectedAt := nowUnixNS
	if rejectedAt <= 0 {
		rejectedAt = 1
	}
	m.stageDeadLetterWithReason(q, message, rejectedAt, "maxlen")
	return QueueResponse{}, false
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
	m.appendReadyWithExpiry(q, message, a, logical, stored, 0, 0)
}

func (m *Machine) appendReadyWithExpiry(q *queueState, message messageState, a publishAdmission, logical, stored int, nowUnixNS, expiresAtMS int64) {
	q.LastMessage++
	m.accountMessage(&message, a, logical, stored)
	if expiresAtMS > 0 {
		q.setExpiration(message.ID, expiresAtMS)
	}
	q.pushReady(message)
	m.evictHeadMaxLen(q, nowUnixNS)
	q.assignReady()
}

// publishTail publishes a compactable record straight into the tail as a packed record: it builds
// no message and caches no copy, and counts exactly what appendReadyWithExpiry counts for it.
func (m *Machine) publishTail(q *queueState, body []byte, origin journalBodyOrigin, dict *batchDict, entry int, a publishAdmission, logical, stored int, nowUnixNS, expiresAtMS int64) QueueResponse {
	var header []byte
	if dict != nil {
		header = dict.header(entry)
	}
	var cold journalBody
	if err := origin.coldBody(&cold, body, header, dict, entry); err != nil {
		return QueueResponse{storageErr: err}
	}
	q.LastMessage++
	packed := m.accountStored(a, logical, stored, true, false, len(header) != 0, 0)
	q.readyBytes += uint64(max(packed, cold.size))
	if base := q.tail.pushCold(q.LastMessage, &cold, a.reserve, packed, expiresAtMS, true); base != expiresAtMS {
		q.setExpiration(q.LastMessage, expiresAtMS)
	}
	m.evictHeadMaxLen(q, nowUnixNS)
	q.assignReady()
	return QueueResponse{Result: Result{MessageID: q.LastMessage}}
}

func (m *Machine) accountMessage(message *messageState, a publishAdmission, logical, stored int) {
	message.DeadLetterReserve = a.reserve
	if packed := m.accountStored(a, logical, stored, message.cold != nil, message.inline, message.Head != 0, message.Spliced); packed != 0 {
		message.LogicalSize = packed
	}
}

// accountStored counts one new message and returns its LogicalSize.
func (m *Machine) accountStored(a publishAdmission, logical, stored int, cold, inline, headed bool, spliced uint32) int {
	if logical <= stored {
		logical = 0
	} else {
		m.state.packingSavings += uint64(logical - stored)
	}
	if cold && !inline {
		m.state.coldBytes += uint64(stored)
	}
	if !cold {
		m.state.unrefBytes += uint64(stored)
	}
	if headed {
		m.state.headed++
	}
	m.state.splicedBytes += uint64(spliced)
	m.state.bodies += a.size
	m.state.deadLetterCopyBytes += a.copyBytes
	m.state.deadLetterCopySlots += a.copySlots
	m.state.messages++
	return logical
}

func (m *Machine) removeBody(message messageState) {
	size := uint64(message.logicalBodySize())
	m.state.bodies -= size + uint64(message.DeadLetterReserve)
	m.releaseDeadLetterCopyCredit(message)
	m.state.packingSavings -= size - uint64(message.bodySize())
	m.state.splicedBytes -= uint64(message.Spliced)
	if message.cold == nil {
		m.state.unrefBytes -= uint64(message.bodySize())
	}
	if message.Head != 0 {
		m.state.headed--
	}
	if message.cold != nil {
		if message.inline {
			m.state.inlineBytes -= uint64(message.bodySize())
		} else {
			m.state.coldBytes -= uint64(message.bodySize())
		}
		m.state.releaseJournalSource(message)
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
	if sess.AutoAssign && isPullCommand(c.Kind) {
		return failure(ErrInvalidCommand)
	}
	switch {
	case c.Sequence == 0:
		return failure(ErrInvalidSequence)
	case c.Sequence < sess.Sequence:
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
			reply := m.publishAt(q, c.Body, origin, 0, deadLetterPublishCredit{}, c.NowUnixNS, c.expiresAtUnixMS())
			if reply.storageErr != nil {
				return reply
			}
			result = outcome{Message: reply.Result.MessageID, Code: reply.Code}
		} else {
			result = m.applyOperation(c, q, sess)
		}
		sess.remember()
		sess.Sequence = c.Sequence
		sess.LastKey = key
		sess.Last = result
		switch c.Kind {
		case AckMessage, RequeueMessage, DropMessage, ReturnMessage, SettleBatch:
			if sess.AutoAssign {
				if len(sess.Flights) < int(sess.RegisteredCredit) {
					q.addEligibleConsumer(c.Session)
				} else {
					q.removeEligibleConsumer(c.Session)
				}
			}
			if c.NowUnixNS > 0 {
				m.expireHeadReady(q, c.NowUnixNS)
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
	case AckMessage, RequeueMessage, DropMessage, ReturnMessage:
		key.Attempt = c.Attempt
	case StopConsuming:
		key.Hash = sha256.Sum256(c.Body)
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
	case StopConsuming:
		return m.stopConsuming(c, q, sess)
	case ClaimMessage:
		if c.NowUnixNS > 0 {
			q.touch(c.NowUnixNS)
			m.expireHeadReady(q, c.NowUnixNS)
		}
		result := q.claim(sess)
		result.Ready = uint64(q.readyLen())
		return result
	case ClaimBatch:
		if c.NowUnixNS > 0 {
			q.touch(c.NowUnixNS)
			m.expireHeadReady(q, c.NowUnixNS)
		}
		return m.claimBatch(c, q, sess)
	case AckAndClaim:
		if c.NowUnixNS > 0 {
			q.touch(c.NowUnixNS)
		}
		return m.ackAndClaim(c, q, sess)
	case AckMessage, RequeueMessage, DropMessage, ReturnMessage:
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
	} else if kind == ReturnMessage {
		q.insertReady(old)
	} else if deadLetter {
		q.deleteExpiration(old.ID)
		m.stageDeadLetterWithReason(q, old, rejectedAt, "")
	} else {
		q.deleteExpiration(old.ID)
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
	next := q.popReadyHead()
	if sess.Flights == nil {
		sess.Flights = make(map[AttemptID]messageState)
	}
	q.LastAttempt++
	q.unacked++
	sess.Flights[q.LastAttempt] = next
	return outcome{Attempt: q.LastAttempt}
}

// requeue puts a message back where it was, before every ready message
// published after it, as a RabbitMQ classic queue does
// (rabbit_variable_queue.erl requeue/2: "inserting sequence ids to maintain
// ordering").
func (q *queueState) requeue(old messageState) {
	old.Redelivered = true
	q.insertReady(old)
}

// failureFrame is the reply frame for err, with no body.
func failureFrame(err error) ([]byte, error) {
	r := failure(err)
	return replyFrame(&r, 0)
}
