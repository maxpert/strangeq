// Package clusterqueue implements the deterministic queue state in one shard.
package clusterqueue

import (
	"encoding/binary"
	"errors"
	"fmt"
	"sort"

	"github.com/maxpert/amqp-go/internal/clusterpayload"
	"github.com/maxpert/amqp-go/protocol"
)

const (
	DeclareQueue QueueCommandKind = iota + 1
	DescribeQueue
	DeleteQueue
	PurgeQueue
	OpenQueueSession
	RenewQueueSession
	// ReleaseQueueSession ends a session. Its Attempt is the gateway's
	// delivered cursor, the newest attempt handed to the client (0: none):
	// flights past it return unflagged, the rest redelivered.
	ReleaseQueueSession
	ExpireSessions
	PublishMessage
	ClaimMessage
	AckMessage
	RequeueMessage
	DropMessage
	ListQueues
	SettleBatch
	PublishBatch
	ClaimBatch
	// AckAndClaim acknowledges an ordered prefix, then claims only after all
	// requested ACKs succeed. Both outcomes share one session sequence.
	AckAndClaim
	_ // 19: retiredSetAssignmentCredit
	UpdateDeadLetter
	PublishDeadLetter
	PublishDeadLetterBatch
	UpdateDeadLetterBatch
	_ // 24: retired
	// MoveDeadLetterRefs moves pending dead letters into a durable queue by
	// sharing their journal records under a new envelope header.
	MoveDeadLetterRefs
	// PublishBorrowedDeadLetters stores borrowed envelopes that name a body
	// held by a dead letter's custodian shard.
	PublishBorrowedDeadLetters
	// ClearBorrowReleases drops borrow releases that the custodian applied.
	ClearBorrowReleases
	// FencePublishes reports which tagged publish sequences were stored and
	// makes sure the rest never are.
	FencePublishes
	// DiscardTransientMessages is committed before a standalone broker reopens.
	DiscardTransientMessages
	// StopConsuming is basic.cancel of a manual-ack consumer: the session
	// stops consuming but keeps the deliveries its channel holds, which still
	// settle. The channel releases the session when it closes.
	StopConsuming
	// ReturnMessage puts back a claimed message the client never received,
	// such as one whose body could not be read: it goes back to its place
	// without the redelivered flag a requeue sets.
	ReturnMessage
	// GatewayDown releases every session one gateway process opened, as their
	// lease expiry would, once the group's leader has proof the process is
	// gone. It names no queue; its body is the gateway (GatewayBody).
	GatewayDown
	// ExpireMessages drops or dead-letters one queue's expired head messages
	// at NowUnixNS, the leader's clock when the queue's head expiry timer
	// fired. It is rabbit_fifo's {timeout, expire_msgs}: only the head is
	// examined, and it is no session sweep, so it is no dedupe tick either.
	ExpireMessages
)

// retiredSetAssignmentCredit was kind 19, which changed a live consumer's
// credit. basic.qos applies to new consumers only, so nothing proposes it, and
// a log or peer that carries one is refused.
const retiredSetAssignmentCredit QueueCommandKind = 19

const MaxSettlementBatch = 64

func (p QueuePolicySpec) IsZero() bool {
	return p == QueuePolicySpec{}
}

// PublisherTag is the command's tag, or the zero tag when it has none.
func (s QueueSpec) IsZero() bool {
	return !s.Durable && !s.AutoDelete && !s.Exclusive && len(s.Arguments) == 0 && s.DeadLetter == nil &&
		(s.Policy == nil || s.Policy.IsZero())
}

func (s QueueSpec) hasMessageTTL() bool {
	return s.Policy != nil && (s.Policy.HasMessageTTL || s.Policy.MessageTTLMS > 0)
}
func (s QueueSpec) messageTTLMS() int64 {
	if s.Policy == nil {
		return 0
	}
	return s.Policy.MessageTTLMS
}
func (s QueueSpec) queueExpiresMS() int64 {
	if s.Policy == nil {
		return 0
	}
	return s.Policy.QueueExpiresMS
}
func (s QueueSpec) hasMaxLength() bool {
	return s.Policy != nil && (s.Policy.HasMaxLength || s.Policy.MaxLength > 0)
}
func (s QueueSpec) maxLength() int64 {
	if s.Policy == nil {
		return 0
	}
	return s.Policy.MaxLength
}
func (s QueueSpec) hasMaxLengthBytes() bool {
	return s.Policy != nil && (s.Policy.HasMaxLengthBytes || s.Policy.MaxLengthBytes > 0)
}
func (s QueueSpec) maxLengthBytes() int64 {
	if s.Policy == nil {
		return 0
	}
	return s.Policy.MaxLengthBytes
}
func (s QueueSpec) overflow() string {
	if s.Policy == nil {
		return ""
	}
	return s.Policy.Overflow
}
func (s QueueSpec) isRejectPublish() bool {
	o := s.overflow()
	return o == "reject-publish" || o == "reject-publish-dlx"
}
func (s QueueSpec) deadLetterStrategy() string {
	if s.Policy == nil {
		return ""
	}
	return s.Policy.DeadLetterStrategy
}

// strategyAtLeastOnce is the x-dead-letter-strategy value that holds dead
// letters until a target takes them.
const strategyAtLeastOnce = "at-least-once"

// deadLetterAtLeastOnce reports the effective strategy of rabbit_quorum_queue.erl
// dlh/5: at-least-once needs a dead-letter exchange and reject-publish. Without
// reject-publish RabbitMQ falls back to at-most-once, and only a quorum queue
// takes the argument at all.
func (s QueueSpec) deadLetterAtLeastOnce() bool {
	return s.DeadLetter != nil && s.deadLetterStrategy() == strategyAtLeastOnce && s.overflow() == "reject-publish"
}

// isQuorum reports a quorum queue: its declared arguments name the type.
func (s QueueSpec) isQuorum() bool {
	if len(s.Arguments) == 0 {
		return false
	}
	args, err := protocol.DecodeFieldTable(s.Arguments)
	if err != nil {
		return false
	}
	queueType, _ := args["x-queue-type"].(string)
	return queueType == "quorum"
}

func (s QueueSpec) valid() bool {
	if p := s.Policy; p != nil {
		if p.MessageTTLMS < 0 || p.QueueExpiresMS < 0 || p.MaxLength < 0 || p.MaxLengthBytes < 0 {
			return false
		}
		switch p.Overflow {
		case "", "drop-head", "reject-publish", "reject-publish-dlx":
		default:
			return false
		}
		switch p.DeadLetterStrategy {
		case "", "at-most-once", strategyAtLeastOnce:
		default:
			return false
		}
	}
	if s.DeadLetter != nil {
		if !s.DeadLetter.valid() {
			return false
		}
		if s.deadLetterStrategy() == strategyAtLeastOnce && !s.Durable {
			return false
		}
	}
	return true
}

func (p *PublishTTL) IsZero() bool {
	return p == nil || (p.ExpiresAtUnixMS == 0 && len(p.BatchExpiresAtUnixMS) == 0)
}

func (c QueueCommand) expiresAtUnixMS() int64 {
	if c.PublishTTL == nil {
		return 0
	}
	return c.PublishTTL.ExpiresAtUnixMS
}

func (c QueueCommand) batchExpiresAtUnixMS() []int64 {
	if c.PublishTTL == nil {
		return nil
	}
	return c.PublishTTL.BatchExpiresAtUnixMS
}

// IsZero is the test of the wire fields only, which is what omitzero needs.
func (d Delivery) IsZero() bool {
	return d.MessageID == 0 && d.Attempt == 0 && !d.Redelivered && !d.Packed
}

func (r Result) IsZero() bool { return r.MessageID == 0 && r.Delivery.IsZero() }

func (q QueueInfo) IsZero() bool {
	return q.Name == "" && q.Incarnation == 0 && q.Ready == 0 && q.Unacknowledged == 0 && q.Consumers == 0 &&
		q.NextSession == 0 && q.QueueSpec.IsZero() && q.DeadLettering == 0
}

func (d *CommandDedup) PublisherTag() PublishTag {
	if d == nil {
		return PublishTag{}
	}
	return d.Publisher
}

func (d *CommandDedup) copySource() uint64 {
	if d == nil {
		return 0
	}
	return d.CopySource
}

var (
	ErrInvalidCommand   = errors.New("invalid queue command")
	ErrInvalidQueueName = errors.New("invalid queue name")
	ErrQueueNotFound    = errors.New("queue not found")
	ErrQueueIncarnation = errors.New("queue incarnation changed")
	ErrQueueMismatch    = errors.New("queue declaration mismatch")
	ErrQueueInUse       = errors.New("queue in use")
	ErrQueueNotEmpty    = errors.New("queue not empty")
	ErrCapacity         = errors.New("queue shard capacity reached")
	ErrSessionOrder     = errors.New("session ID out of order")
	ErrSessionConflict  = errors.New("session ID reused by a different owner or with different settings")
	ErrSessionClosed    = errors.New("session closed")
	ErrUnknownSession   = errors.New("unknown session")
	ErrSessionOwner     = errors.New("wrong session owner")
	ErrInvalidSequence  = errors.New("sequence must start at one")
	ErrStaleSequence    = errors.New("sequence older than most recent command")
	ErrSequenceGap      = errors.New("sequence skips next command")
	ErrSequenceConflict = errors.New("sequence reused with different command")
	ErrPublishOrder     = errors.New("publish predecessor not stored")
	ErrIDsExhausted     = errors.New("queue ID space exhausted")
	ErrNoCredit         = errors.New("no delivery credit")
	ErrEmpty            = errors.New("queue empty")
	ErrUnknownAttempt   = errors.New("attempt is not outstanding for this session")
	ErrMaxLength        = errors.New("queue max length exceeded")
	ErrResourceLocked   = errors.New("resource locked")
)

var errorCodes = map[string]error{
	"invalid-command": ErrInvalidCommand, "invalid-queue-name": ErrInvalidQueueName,
	"not-found": ErrQueueNotFound, "incarnation": ErrQueueIncarnation,
	"declaration": ErrQueueMismatch, "in-use": ErrQueueInUse, "not-empty": ErrQueueNotEmpty,
	"capacity": ErrCapacity, "session-order": ErrSessionOrder, "session-conflict": ErrSessionConflict,
	"session-closed": ErrSessionClosed, "session-unknown": ErrUnknownSession, "session-owner": ErrSessionOwner,
	"invalid-sequence": ErrInvalidSequence, "sequence-stale": ErrStaleSequence,
	"sequence-gap": ErrSequenceGap, "sequence-conflict": ErrSequenceConflict, "ids-exhausted": ErrIDsExhausted,
	"no-credit": ErrNoCredit, "empty": ErrEmpty, "unknown-attempt": ErrUnknownAttempt, "publish-order": ErrPublishOrder,
	"max-length": ErrMaxLength, "resource-locked": ErrResourceLocked,
}

var errorsToCode = func() map[error]string {
	codes := make(map[error]string, len(errorCodes))
	for key, value := range errorCodes {
		codes[value] = key
	}
	return codes
}()

func failure(err error) QueueResponse { return QueueResponse{Code: errorsToCode[err]} }

func (r QueueResponse) Err() error {
	if r.Code == "" {
		return nil
	}
	if err := errorCodes[r.Code]; err != nil {
		return err
	}
	return fmt.Errorf("unknown cluster queue response %q", r.Code)
}

// ClaimErr reports the refill outcome independently of the ACK outcome. A
// successful AckAndClaim can settle messages even when refill finds no work.
func (r QueueResponse) ClaimErr() error {
	return (QueueResponse{Code: r.ClaimCode}).Err()
}

func EncodeCommand(c QueueCommand) ([]byte, error) {
	return encodeCommand(c, nil)
}

func encodeCommand(c QueueCommand, prefix []byte) ([]byte, error) {
	return encodeCommandReserved(c, prefix, nil)
}

func (c QueueCommand) packedFlags() byte {
	return c.wireFlags & (flagPacked | flagSmallPacked)
}

func (c QueueCommand) isHeaderDict() bool {
	return c.wireFlags&flagHeaderDict != 0
}

// stateless reports a dead-letter delivery sent at-most-once (MarkStateless).
func (c *QueueCommand) stateless() bool {
	return c.wireFlags&flagStateless != 0
}

// isDeadLetterDelivery reports the kinds that deliver dead letters to a
// destination queue: copies and moves, by-reference moves and lends.
func isDeadLetterDelivery(kind QueueCommandKind) bool {
	switch kind {
	case PublishDeadLetter, PublishDeadLetterBatch, MoveDeadLetterRefs, PublishBorrowedDeadLetters:
		return true
	}
	return false
}

// MarkStateless flags an encoded dead-letter delivery as RabbitMQ's
// at-most-once one: a stateless publish (rabbit_dead_letter.erl publish/5).
// A classic destination at its reject-publish limit drops such a record
// (rabbit_amqqueue_process.erl send_reject_publish/2 for confirm = false), and
// a quorum one enqueues it past the limit, untracked (rabbit_fifo.erl
// maybe_enqueue/8). Without the flag a full destination refuses the record and
// the at-least-once source keeps it.
func MarkStateless(frame []byte) error {
	if !isCommandFrame(frame) || !isDeadLetterDelivery(QueueCommandKind(frame[1])) {
		return ErrInvalidCommand
	}
	frame[2] |= flagStateless
	return nil
}

func encodeCommandReserved(c QueueCommand, prefix []byte, owned *ownedFrame) ([]byte, error) {
	if len(prefix) > maxMessageBytes-len(c.Body) || !validCommandPayload(c) {
		return nil, ErrInvalidCommand
	}
	flags := c.wireFlags & (flagPacked | flagSmallPacked | flagHeaderDict)
	if c.AutoAssign {
		flags |= flagAutoAssign
	}
	frame, err := commandFrame(&c, flags, len(prefix)+len(c.Body), owned)
	if err != nil {
		return nil, err
	}
	frame = append(frame, prefix...)
	return append(frame, c.Body...), nil
}

// commandFrame marshals c's metadata on the stack and allocates the whole frame once, with len
// up to the end of the metadata. The caller appends exactly bodySize bytes.
func commandFrame(c *QueueCommand, flags byte, bodySize int, owned *ownedFrame) ([]byte, error) {
	if c.CommandDedup != nil && *c.CommandDedup == (CommandDedup{}) {
		c.CommandDedup = nil
	}
	if c.PublishTTL.IsZero() {
		c.PublishTTL = nil
	}
	var scratch [metaScratchBytes]byte
	meta, err := c.MarshalMsg(scratch[:0])
	if err != nil {
		return nil, err
	}
	return appendFrame(frameTag, byte(c.Kind), flags, meta, bodySize, owned)
}

// decodeCommand is DecodeCommand into the machine's own target.
func (m *Machine) decodeCommand(data []byte) (c QueueCommand, err error) {
	if len(data) > maxCommandBytes {
		return c, ErrInvalidCommand
	}
	m.decoded = QueueCommand{}
	if err = decodeCommandInto(data, &m.decoded); err == nil {
		c = m.decoded
	}
	m.decoded = QueueCommand{}
	return c, err
}

// DecodeCommand unpacks a queue operation, borrowing the body from data.
func DecodeCommand(data []byte) (c QueueCommand, err error) {
	if len(data) > maxCommandBytes {
		return c, ErrInvalidCommand
	}
	if err = decodeCommandInto(data, &c); err != nil {
		return QueueCommand{}, err
	}
	return c, nil
}

// decodeCommandInto fills c, which it zeroes first: msgp leaves absent fields alone.
func decodeCommandInto(data []byte, c *QueueCommand) error {
	*c = QueueCommand{}
	kind, flags, meta, body, err := parseFrame(data, frameTag)
	if err != nil || !validCommandFlags(QueueCommandKind(kind), flags) {
		return ErrInvalidCommand
	}
	rest, err := c.UnmarshalMsg(meta)
	if err != nil || len(rest) != 0 {
		return ErrInvalidCommand
	}
	c.Kind, c.Body = QueueCommandKind(kind), body
	c.AutoAssign = flags&flagAutoAssign != 0
	c.wireFlags = flags & (flagPacked | flagSmallPacked | flagHeaderDict | flagStateless)
	if c.packedFlags() != 0 {
		switch c.Kind {
		case PublishMessage, PublishDeadLetter:
			if !c.allowsPackedEnvelope(c.Body) {
				return ErrInvalidCommand
			}
			logical, err := clusterpayload.ValidateEnvelope(c.Body)
			if err != nil || c.Session != 0 || logical <= len(c.Body) || logical > maxMessageBytes {
				return ErrInvalidCommand
			}
			c.logicalSize = uint32(logical)
		case PublishBatch, PublishDeadLetterBatch:
			// Batch validation checks the decoded size of each record.
		default:
			return ErrInvalidCommand
		}
	}
	if c.CommandDedup != nil && *c.CommandDedup == (CommandDedup{}) {
		c.CommandDedup = nil
	}
	if c.PublishTTL.IsZero() {
		c.PublishTTL = nil
	}
	if !validCommandPayload(*c) {
		return ErrInvalidCommand
	}
	return nil
}

// validCommandFlags is the flag rule of a command frame: a packed bit only on a publish kind and
// never both, the auto-assign bit only on OpenQueueSession, the header-dictionary bit only on
// PublishBatch and never with a packed bit, and the stateless bit only on a dead-letter delivery.
func validCommandFlags(kind QueueCommandKind, flags byte) bool {
	if flags&flagStateless != 0 && !isDeadLetterDelivery(kind) {
		return false
	}
	if flags&flagPacked != 0 && flags&flagSmallPacked != 0 {
		return false
	}
	if flags&flagHeaderDict != 0 && (kind != PublishBatch || flags&(flagPacked|flagSmallPacked) != 0) {
		return false
	}
	if flags&(flagPacked|flagSmallPacked) != 0 {
		switch kind {
		case PublishMessage, PublishBatch, PublishDeadLetter, PublishDeadLetterBatch:
		default:
			return false
		}
	}
	return flags&flagAutoAssign == 0 || kind == OpenQueueSession
}

// The sniffers read the kind and flag bytes of a frame without decoding it. The replicated state
// machine still decodes and validates the whole command.
func isCommandFrame(data []byte) bool {
	return len(data) >= framePrefix && data[0] == frameTag
}

// IsPackedPublish is true for both packed encodings; IsSmallPackedPublish only for the small one.
func IsPackedPublish(data []byte) bool {
	return isCommandFrame(data) && data[2]&(flagPacked|flagSmallPacked) != 0
}

func IsSmallPackedPublish(data []byte) bool {
	return isCommandFrame(data) && data[2]&flagSmallPacked != 0
}

func (c QueueCommand) allowsPackedEnvelope(body []byte) bool {
	return len(body) != 0 && (body[0] != clusterpayload.SmallPackedEnvelope || c.packedFlags() == flagSmallPacked)
}

// IsSettlementCommand recognizes the normal bodyless encoding for scheduling.
// The replicated state machine still decodes and validates the whole command.
func IsSettlementCommand(data []byte) bool {
	return isCommandFrame(data) && (data[1] == byte(AckMessage) || data[1] == byte(SettleBatch)) &&
		binary.BigEndian.Uint32(data[7:11]) == 0
}

func InvalidCommandReply() []byte {
	frame, _ := encodeQueueReply(failure(ErrInvalidCommand))
	return frame
}

func validCommandPayload(c QueueCommand) bool {
	if !validPublisherFields(&c) {
		return false
	}
	if len(c.Owner) > 128 {
		return false
	}
	if c.Exclusive && (c.Kind != OpenQueueSession || !c.Consumer) {
		return false
	}
	if c.Kind == MoveDeadLetterRefs {
		return validDeadLetterRefMoves(c)
	}
	if c.Kind == PublishBorrowedDeadLetters {
		return validBorrowedDeadLetters(c)
	}
	if c.Kind == ClearBorrowReleases {
		return validClearBorrowReleases(c)
	}
	if c.Kind == FencePublishes {
		return validFencePublishes(c)
	}
	if c.Kind == DiscardTransientMessages {
		return len(c.Body) == 0 && c.Queue == ""
	}
	if c.Kind == StopConsuming {
		return validStopConsuming(c)
	}
	if c.Kind == retiredSetAssignmentCredit {
		return false
	}
	if c.Kind == GatewayDown {
		_, ok := parseGatewayBody(c.Body)
		return ok && c.NowUnixNS > 0 && c.Queue == "" && c.Incarnation == 0 && c.Session == 0 && c.Owner == "" &&
			c.Sequence == 0 && c.Prefetch == 0 && c.Settlement == 0 && !c.Consumer && !c.IfEmpty && !c.IfUnused &&
			c.Attempt == 0 && len(c.Attempts) == 0 && c.ClaimLimit == 0 && c.ClaimBytes == 0 && c.Deadline == 0 &&
			c.QueueSpec.IsZero() && c.AssignmentAfter == nil && c.RejectedAt == 0 && c.DeadLetter == nil &&
			c.DeadLetterUpdates == nil && c.DeadLetterMove == 0 && c.PublishTTL == nil && c.CommandDedup == nil &&
			!c.AutoAssign && !c.Exclusive
	}
	if c.Kind == ExpireMessages {
		return validQueueName(c.Queue) && c.Incarnation != 0 && c.NowUnixNS > 0 && len(c.Body) == 0 &&
			c.Session == 0 && c.Owner == "" && c.Sequence == 0 && c.Prefetch == 0 && c.Settlement == 0 &&
			!c.Consumer && !c.IfEmpty && !c.IfUnused && c.Attempt == 0 && len(c.Attempts) == 0 &&
			c.ClaimLimit == 0 && c.ClaimBytes == 0 && c.Deadline == 0 && c.QueueSpec.IsZero() &&
			c.AssignmentAfter == nil && c.RejectedAt == 0 && c.DeadLetter == nil && c.DeadLetterUpdates == nil &&
			c.DeadLetterMove == 0 && c.PublishTTL == nil && c.CommandDedup == nil && !c.AutoAssign && !c.Exclusive
	}
	if c.Kind == OpenQueueSession && len(c.Body) != 0 {
		if _, ok := parseGatewayBody(c.Body); !ok {
			return false
		}
		c.Body = nil
	}
	if c.Kind == ReturnMessage {
		return validQueueName(c.Queue) && c.Incarnation != 0 && c.Session != 0 && c.Owner != "" && c.Sequence != 0 &&
			c.Attempt != 0 && c.NowUnixNS >= 0 && len(c.Body) == 0 && len(c.Attempts) == 0 && c.Settlement == 0 &&
			c.Prefetch == 0 && !c.Consumer && c.Deadline == 0 && !c.IfEmpty && !c.IfUnused && c.QueueSpec.IsZero() &&
			c.RejectedAt == 0 && c.ClaimLimit == 0 && c.ClaimBytes == 0 && c.AssignmentAfter == nil &&
			c.DeadLetter == nil && c.DeadLetterUpdates == nil && c.DeadLetterMove == 0
	}
	if c.Kind < DeclareQueue || c.Kind > UpdateDeadLetterBatch {
		return false
	}
	if c.Kind == UpdateDeadLetterBatch {
		return c.DeadLetterMove == 0 && validDeadLetterUpdateBatch(c)
	}
	if c.DeadLetterUpdates != nil {
		return false
	}
	if c.Kind == PublishDeadLetter {
		return validQueueName(c.Queue) && len(c.Body) <= maxMessageBytes && onlyDeadLetterMetadata(c) &&
			(c.copySource() == 0 || c.DeadLetterMove != 0)
	}
	if c.DeadLetterMove != 0 {
		return false
	}
	if c.Kind == PublishDeadLetterBatch {
		return validQueueName(c.Queue) && onlyDeadLetterMetadata(c) && validateDeadLetterPublishRecords(c.Body, c) == nil
	}
	if c.Kind == UpdateDeadLetter {
		return len(c.Body) == 0 && validDeadLetterUpdate(c.DeadLetter) &&
			c.DeadLetter.Authorize == "" && c.DeadLetter.Lend == "" && c.DeadLetter.Release == ""
	}
	if c.NowUnixNS < 0 || c.expiresAtUnixMS() < 0 {
		return false
	}
	if c.expiresAtUnixMS() != 0 && c.Kind != PublishMessage {
		return false
	}
	if len(c.batchExpiresAtUnixMS()) != 0 && c.Kind != PublishBatch {
		return false
	}
	if c.DeadLetter != nil || !c.QueueSpec.IsZero() && c.Kind != DeclareQueue ||
		c.RejectedAt < 0 || c.RejectedAt != 0 && c.Kind != DropMessage && (c.Kind != SettleBatch || c.Settlement != DropMessage) {
		return false
	}
	if c.AutoAssign && (c.Kind != OpenQueueSession || !c.Consumer || c.Prefetch == 0 ||
		c.Prefetch > MaxConsumerCredit) {
		return false
	}
	if c.AssignmentAfter != nil && (c.Kind != AckMessage &&
		(c.Kind != SettleBatch || c.Settlement != AckMessage) || len(c.Body) != 0) {
		return false
	}
	if c.Kind == AckAndClaim {
		return validAckAndClaimCommand(c)
	}
	if c.Kind == ClaimBatch {
		return validClaimBatchCommand(c)
	}
	if c.ClaimLimit != 0 || c.ClaimBytes != 0 {
		return false
	}
	if c.Kind == PublishBatch {
		return validPublishBatchCommand(c)
	}
	if c.Kind != SettleBatch {
		return c.Settlement == 0 && len(c.Attempts) == 0 && (c.Kind == PublishMessage || len(c.Body) == 0)
	}
	if !validQueueName(c.Queue) || c.Incarnation == 0 || c.Session == 0 || c.Sequence == 0 || len(c.Owner) == 0 || len(c.Owner) > 128 ||
		c.Attempt != 0 || len(c.Body) != 0 || len(c.Attempts) < 2 || len(c.Attempts) > MaxSettlementBatch ||
		c.Prefetch != 0 || c.Consumer || c.Deadline != 0 || c.IfEmpty || c.IfUnused || !c.QueueSpec.IsZero() {
		return false
	}
	switch c.Settlement {
	case AckMessage, DropMessage, RequeueMessage, ReturnMessage:
	default:
		return false
	}
	for _, attempt := range c.Attempts {
		if attempt == 0 {
			return false
		}
	}
	return true
}

// validStopConsuming checks a stop: a sequenced command of one session whose
// body says what its channel keeps and where, and nothing else.
func validStopConsuming(c QueueCommand) bool {
	if !validQueueName(c.Queue) || c.Incarnation == 0 || c.Session == 0 || c.Owner == "" ||
		c.Sequence == 0 || c.Attempt != 0 || c.Settlement != 0 || c.Prefetch != 0 || c.Consumer ||
		c.Deadline != 0 || c.IfEmpty || c.IfUnused || !c.QueueSpec.IsZero() || len(c.Attempts) != 0 ||
		c.NowUnixNS < 0 || c.RejectedAt != 0 || c.ClaimLimit != 0 || c.ClaimBytes != 0 ||
		c.AssignmentAfter != nil || c.DeadLetter != nil || c.DeadLetterUpdates != nil || c.DeadLetterMove != 0 {
		return false
	}
	target, _, _, ok := parseStopConsumingBody(c.Body)
	return ok && target != c.Session
}

// A StopConsuming body names the session the stop folds its kept flights
// into (8 bytes, big endian; 0 for none: the stopping session keeps them),
// that session's owner (a length byte, then the bytes; empty exactly when
// there is no target), then the kept attempts, 8 bytes each, strictly
// ascending, at most MaxConsumerCredit of them. The kept list rides in the
// body because a consumer's whole credit is more than Attempts decodes.
const stopHeaderBytes = 9

// StopConsumingBody encodes a stop's body.
func StopConsumingBody(target SessionID, targetOwner string, kept []AttemptID) []byte {
	body := make([]byte, 0, stopHeaderBytes+len(targetOwner)+8*len(kept))
	body = binary.BigEndian.AppendUint64(body, uint64(target))
	body = append(append(body, byte(len(targetOwner))), targetOwner...)
	for _, attempt := range kept {
		body = binary.BigEndian.AppendUint64(body, uint64(attempt))
	}
	return body
}

// parseStopConsumingBody splits a stop's body; kept is its attempts section.
func parseStopConsumingBody(body []byte) (target SessionID, owner string, kept []byte, ok bool) {
	if len(body) < stopHeaderBytes {
		return 0, "", nil, false
	}
	target = SessionID(binary.BigEndian.Uint64(body))
	n, rest := int(body[8]), body[stopHeaderBytes:]
	if n > 128 || len(rest) < n {
		return 0, "", nil, false
	}
	owner, kept = string(rest[:n]), rest[n:]
	if (target == 0) != (owner == "") || len(kept)%8 != 0 || len(kept)/8 > MaxConsumerCredit {
		return 0, "", nil, false
	}
	var previous uint64
	for i := 0; i < len(kept); i += 8 {
		attempt := binary.BigEndian.Uint64(kept[i:])
		if attempt <= previous {
			return 0, "", nil, false
		}
		previous = attempt
	}
	return target, owner, kept, true
}

// stopKeeps reports whether a parsed stop body's kept section names attempt.
func stopKeeps(kept []byte, attempt AttemptID) bool {
	n := len(kept) / 8
	i := sort.Search(n, func(i int) bool { return AttemptID(binary.BigEndian.Uint64(kept[8*i:])) >= attempt })
	return i < n && AttemptID(binary.BigEndian.Uint64(kept[8*i:])) == attempt
}

// Gateway names one gateway process: its node and the boot ID the process
// drew when it started. The zero Gateway is no gateway.
type Gateway struct{ Node, Boot uint64 }

const gatewayBodyBytes = 16

// GatewayBody encodes a gateway as the body of an OpenQueueSession or a
// GatewayDown: node, then boot, 8 bytes each, big endian.
func GatewayBody(g Gateway) []byte {
	return binary.BigEndian.AppendUint64(binary.BigEndian.AppendUint64(make([]byte, 0, gatewayBodyBytes), g.Node), g.Boot)
}

// parseGatewayBody refuses any body but a gateway with both parts set.
func parseGatewayBody(body []byte) (Gateway, bool) {
	if len(body) != gatewayBodyBytes {
		return Gateway{}, false
	}
	g := Gateway{Node: binary.BigEndian.Uint64(body), Boot: binary.BigEndian.Uint64(body[8:])}
	return g, g.Node != 0 && g.Boot != 0
}

// DecodeResponse returns a zero response if decoding or validation fails.
func DecodeResponse(data []byte) (QueueResponse, error) {
	var r QueueResponse
	body, err := decodeReply(data, &r)
	if err != nil {
		return QueueResponse{}, err
	}
	if r.AssignmentAfter != nil {
		if r.AckClaim || r.DeliveryBatch || r.Settled != 0 || r.ClaimCode != "" || r.Code != "" ||
			r.Result.Delivery.Attempt != 0 || len(body) == 0 || len(body) > MaxSettlementAssignmentPageBytes {
			return QueueResponse{}, ErrInvalidCommand
		}
		r.AssignmentPage = body
		return r, nil
	}
	if r.AckClaim {
		return decodeAckAndClaimResponse(r, body)
	}
	if r.Settled != 0 || r.ClaimCode != "" {
		return QueueResponse{}, ErrInvalidCommand
	}
	if r.DeliveryBatch {
		return decodeClaimBatchResponse(r, body)
	}
	if len(body) > 0 && r.Result.Delivery.Attempt == 0 {
		return QueueResponse{}, ErrInvalidCommand
	}
	r.Result.Delivery.Body = body
	if r.Result.Delivery.Packed {
		size, valid := r.Result.Delivery.logicalWireSize()
		if !valid || size > maxMessageBytes {
			return QueueResponse{}, ErrInvalidCommand
		}
	}
	return r, nil
}
