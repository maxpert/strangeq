//go:generate go run github.com/tinylib/msgp@v1.6.5 -file wire.go -o wire_gen.go -io=false -tests=false -unexported

package clusterqueue

// Every type here is encoded by msgp as a keyed map, one field per line (msgp drops the tag,
// omitempty and limit= of a field declared together with another). Fields that are not on the
// wire carry msg:"-". Repeated fields that are too large for limit= use the bounded types in
// wire_bounded.go.

type QueueID uint64
type SessionID uint64
type MessageID uint64
type AttemptID uint64
type QueueCommandKind uint8

type QueuePolicySpec struct {
	MessageTTLMS       int64  `msg:"t,omitempty"`
	HasMessageTTL      bool   `msg:"T,omitempty"`
	QueueExpiresMS     int64  `msg:"e,omitempty"`
	MaxLength          int64  `msg:"m,omitempty"`
	HasMaxLength       bool   `msg:"M,omitempty"`
	MaxLengthBytes     int64  `msg:"b,omitempty"`
	HasMaxLengthBytes  bool   `msg:"B,omitempty"`
	Overflow           string `msg:"o,omitempty"`
	DeadLetterStrategy string `msg:"s,omitempty"`
}

type QueueSpec struct {
	Durable    bool              `msg:"d,omitempty"`
	AutoDelete bool              `msg:"a,omitempty"`
	Exclusive  bool              `msg:"x,omitempty"`
	Arguments  []byte            `msg:"g,omitempty"`
	DeadLetter *DeadLetterPolicy `msg:"l,omitempty"`
	Policy     *QueuePolicySpec  `msg:"p,omitempty"`
}

// PublishTTL holds per-message expiration metadata on a publish command. It is
// allocated only when a message carries an explicit expiration, keeping normal
// QueueCommand structs within the 256-byte size class.
type PublishTTL struct {
	ExpiresAtUnixMS      int64   `msg:"e,omitempty"`
	BatchExpiresAtUnixMS []int64 `msg:"B,omitempty,limit=64"`
}

// Sequence orders the commands in a session. A caller resolves an uncertain
// outcome before advancing its sequence. The latest outcome is repeatable.
// A publish without a session is a single command with an ambiguous outcome
// if its reply is lost. It can fence a named binding with Incarnation or use
// zero to select the current queue with Queue at commit time.
type QueueCommand struct {
	// Kind is byte 1 of the frame. AutoAssign and wireFlags are not in the metadata either.
	// They sit in the padding after Kind, along with Exclusive and Body at the end, so the
	// struct stays in the 256-byte size class that the pointer to CommandDedup would otherwise
	// push it out of. wireFlags holds the frame's packed and header-dictionary flag bits.
	Kind        QueueCommandKind `msg:"-"`
	AutoAssign  bool             `msg:"-"`
	wireFlags   byte             `msg:"-"`
	Exclusive   bool             `msg:"X,omitempty"`
	logicalSize uint32           `msg:"-"`

	Queue       string           `msg:"q,omitempty"`
	Incarnation QueueID          `msg:"i,omitempty"`
	Session     SessionID        `msg:"s,omitempty"`
	Owner       string           `msg:"o,omitempty"`
	Sequence    uint64           `msg:"n,omitempty"`
	Prefetch    uint32           `msg:"p,omitempty"`
	Settlement  QueueCommandKind `msg:"t,omitempty"`
	Consumer    bool             `msg:"c,omitempty"`
	IfEmpty     bool             `msg:"e,omitempty"`
	IfUnused    bool             `msg:"u,omitempty"`
	Attempt     AttemptID        `msg:"a,omitempty"`
	Attempts    []AttemptID      `msg:"A,omitempty,limit=64"`
	ClaimLimit  uint32           `msg:"l,omitempty"`
	ClaimBytes  uint32           `msg:"b,omitempty"`
	// Deadline is absolute Unix nanoseconds. The leader supplies expiry cutoffs.
	Deadline int64 `msg:"d,omitempty"`
	// NowUnixNS is the gateway/leader wall-clock timestamp (Unix nanoseconds)
	// carried deterministically on commands that enforce TTL or queue expiry.
	NowUnixNS int64     `msg:"W,omitempty"`
	QueueSpec QueueSpec `msg:"Q,omitzero"`

	// AssignmentAfter requests an optional page of newly assigned flights.
	AssignmentAfter   *AttemptID          `msg:"f,omitempty"`
	RejectedAt        int64               `msg:"r,omitempty"`
	DeadLetter        *DeadLetterUpdate   `msg:"D,omitempty"`
	DeadLetterUpdates *[]DeadLetterUpdate `msg:"U,omitempty,limit=64"`
	DeadLetterMove    uint64              `msg:"m,omitempty"`
	PublishTTL        *PublishTTL         `msg:"P,omitempty"`
	// CommandDedup is nil unless the command is tagged. It stays after every
	// older member so untagged commands encode as they always did. Read its
	// fields only through the nil-safe PublisherTag and copySource methods.
	*CommandDedup `msg:"x,omitempty"`
	Body          []byte `msg:"-"`
}

// CommandDedup holds the members only a tagged publish, fence or cross-shard
// dead-letter copy carries. Embedded by pointer, it is allocated only when
// one is present.
type CommandDedup struct {
	// Publisher tags a sessionless publish or fence with its enqueuer.
	Publisher PublishTag `msg:"p,omitzero"`
	// CopySource marks a cross-shard dead-letter copy. The move slot then holds
	// the source dead-letter ID.
	CopySource uint64 `msg:"c,omitempty"`
}

// EnqueuerID is a random 128-bit channel identity. The zero value means untracked.
type EnqueuerID [2]uint64

// PublishTag names the sequences of one publish attempt. A publish covers
// Seq..Seq+records-1. T is the gateway's attempt time in Unix milliseconds and
// is only compared with DedupHorizon. N is set on a fence. P is the
// last sequence of the same enqueuer's previous unresolved publish to the same
// queue, or 0: the publish is refused while that sequence is not stored.
type PublishTag struct {
	ID  EnqueuerID `msg:"i"`
	Seq uint64     `msg:"s"`
	T   int64      `msg:"t"`
	P   uint64     `msg:"p,omitempty"`
	N   uint8      `msg:"n,omitempty"`
}

type QueueInfo struct {
	Name           string    `msg:"n,omitempty"`
	Incarnation    QueueID   `msg:"i,omitempty"`
	Ready          uint64    `msg:"r,omitempty"`
	Unacknowledged uint64    `msg:"u,omitempty"`
	Consumers      uint64    `msg:"c,omitempty"`
	NextSession    SessionID `msg:"s,omitempty"`
	QueueSpec      QueueSpec `msg:"q,omitzero"`
	// DeadLettering counts the queue's dead letters that no destination holds
	// yet. Only publish replies, assignment pages and DescribeQueue fill it,
	// as a reply-only figure the gateway paces publishers by.
	DeadLettering uint64 `msg:"d,omitempty"`
}

type Delivery struct {
	MessageID   MessageID    `msg:"m,omitempty"`
	Attempt     AttemptID    `msg:"a,omitempty"`
	Body        []byte       `msg:"-"`
	Redelivered bool         `msg:"r,omitempty"`
	Packed      bool         `msg:"p,omitempty"`
	cold        *journalBody `msg:"-"`
	BodyLease   BodyLease    `msg:"-"`
}

type Result struct {
	MessageID MessageID `msg:"m,omitempty"`
	Delivery  Delivery  `msg:"d,omitzero"`
}

type QueueResponse struct {
	storageErr        error  `msg:"-"`
	DeadLetterApplied uint64 `msg:"D,omitempty"`
	// DeadLetterDropped marks the applied dead-letter records that a full
	// classic destination dropped instead of storing: stateless deliveries
	// (MarkStateless). Each is also in DeadLetterApplied and Count.
	DeadLetterDropped uint64        `msg:"F,omitempty"`
	Queue             QueueInfo     `msg:"q,omitzero"`
	Result            Result        `msg:"r,omitzero"`
	Count             uint64        `msg:"n,omitempty"`
	Queues            QueueInfoList `msg:"Q,omitzero"`
	Code              string        `msg:"e,omitempty"`
	DeliveryBatch     bool          `msg:"b,omitempty"`
	Deliveries        []Delivery    `msg:"-"`
	// AckClaim distinguishes a combined result, including partial settlement
	// and empty refill. Count still counts deliveries; Settled counts ACKs.
	AckClaim  bool   `msg:"k,omitempty"`
	Settled   uint64 `msg:"s,omitempty"`
	ClaimCode string `msg:"c,omitempty"`
	// A settlement can include a read-only page of already assigned flights.
	AssignmentAfter      *AttemptID             `msg:"f,omitempty"`
	AssignmentPage       []byte                 `msg:"-"`
	assignmentPageEncode func() ([]byte, error) `msg:"-"`
	assignmentPageBytes  int                    `msg:"-"`
	// stats is the applying machine's counters, for the encoder that runs later.
	stats *machineStats `msg:"-"`

	// Stored answers FencePublishes: bit i is set when sequence Seq+i was stored.
	Stored uint64 `msg:"t,omitempty"`
}

// DeadLetterPolicy enables reliable dead-lettering for non-requeued settlements.
type DeadLetterPolicy struct {
	Exchange      string `msg:"e,omitempty"`
	RoutingKey    string `msg:"k,omitempty"`
	HasRoutingKey bool   `msg:"h,omitempty"`
}

type DeadLetterUpdate struct {
	ID        uint64     `msg:"i,omitempty"`
	Plan      QueueNames `msg:"p,omitzero"`
	Completed string     `msg:"c,omitempty"`
	Authorize string     `msg:"a,omitempty"`
	Lend      string     `msg:"l,omitempty"`
	Release   string     `msg:"r,omitempty"`
}

type DeadLetterTransfer struct {
	ID        uint64           `msg:"i,omitempty"`
	Source    string           `msg:"s,omitempty"`
	Policy    DeadLetterPolicy `msg:"y,omitzero"`
	Rejected  int64            `msg:"r,omitempty"`
	Remaining QueueNames       `msg:"R,omitzero"`
	Lent      QueueNames       `msg:"L,omitzero"`
	Reason    string           `msg:"n,omitempty"`
}

type AssignmentRequest struct {
	Queue       string    `msg:"q,omitempty"`
	Incarnation QueueID   `msg:"i,omitempty"`
	Session     SessionID `msg:"s,omitempty"`
	Owner       string    `msg:"o,omitempty"`
	After       AttemptID `msg:"a,omitempty"`
	Limit       uint32    `msg:"l,omitempty"`
	Bytes       uint32    `msg:"b,omitempty"`
}

type assignmentPageHeader struct {
	Through AttemptID `msg:"t,omitempty"`
	Count   uint32    `msg:"n,omitempty"`
	Code    string    `msg:"e,omitempty"`
	// Ready is the queue depth after assignment, so a push consumer's gateway
	// learns drain from pages the way a claim reply tells it.
	Ready uint64 `msg:"r,omitempty"`
	// DeadLettering is the queue's dead letters still owed a destination copy.
	// A peer that omits it reads as 0.
	DeadLettering uint64 `msg:"d,omitempty"`
}

type DeadLetterPage struct {
	Through uint64                `msg:"t,omitempty"`
	Entries []DeadLetterPageEntry `msg:"E,omitempty,limit=32"`
}

type DeadLetterPageEntry struct {
	DeadLetterTransfer `msg:",flatten"`
	// AtLeastOnce is the source queue's effective strategy when the page was
	// captured. An at-most-once dead letter is delivered stateless.
	AtLeastOnce bool   `msg:"a,omitempty"`
	Packed      bool   `msg:"p,omitempty"`
	Size        int    `msg:"z,omitempty"`
	Body        []byte `msg:"-"`
}

// BorrowedBodyItem names one lent body: the dead letter at the custodian and
// the destination queue that borrowed it.
type BorrowedBodyItem struct {
	DeadLetter uint64 `msg:"d,omitempty"`
	Queue      string `msg:"q,omitempty"`
}

type borrowedBodyRequest struct {
	Items []BorrowedBodyItem `msg:"i,omitempty,limit=32"`
}

type borrowedBodyRecord struct {
	Found bool `msg:"f,omitempty"`
	Size  int  `msg:"z,omitempty"`
}

type borrowedBodyReply struct {
	Records []borrowedBodyRecord `msg:"r,omitempty,limit=32"`
}

// BorrowRelease is one outbox entry: the borrowed message of Queue that names
// the custodian's dead letter is gone, and the custodian may release the body.
// Bytes is the envelope size that the entry keeps charged against the shard's
// heap cap until the entry is cleared. A cleared slot has Custodian zero.
type BorrowRelease struct {
	Custodian  uint64 `msg:"c,omitempty"`
	DeadLetter uint64 `msg:"d,omitempty"`
	Queue      string `msg:"q,omitempty"`
	Bytes      uint32 `msg:"b,omitempty"`
}

type borrowReleasePage struct {
	Releases []BorrowRelease `msg:"r,omitempty,limit=64"`
}
