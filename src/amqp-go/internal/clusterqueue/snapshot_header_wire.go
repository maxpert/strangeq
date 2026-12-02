//go:generate go run github.com/tinylib/msgp@v1.6.5 -file snapshot_header_wire.go -o snapshot_header_wire_gen.go -io=false -tests=false -unexported

package clusterqueue

// The ref snapshot header on the wire. Every map of the machine state is a list sorted by its key,
// so one state has one encoding, and restore refuses a list that isn't strictly increasing. No
// message is in the header: bodies travel in the pages, and the header carries only their counts.
// The wire* structs repeat the fields of an in-memory type one for one, so a plain conversion
// maps between them. Repeated fields use the bounded types of snapshot_header_bounded.go, or a
// limit= small enough for their elements.

type snapshotHeaderWire struct {
	Format         uint8             `msg:"f"`
	LastQueue      QueueID           `msg:"l,omitempty"`
	Queues         queueHeaderList   `msg:"q,omitzero"`
	LastDeadLetter uint64            `msg:"d,omitempty"`
	DeadLetters    deadLetterList    `msg:"D,omitzero"`
	BorrowReleases borrowReleaseList `msg:"b,omitzero"`
	DedupTick      uint64            `msg:"t,omitempty"`
	DedupHorizon   int64             `msg:"h,omitempty"`
	Enqueuers      enqueuerList      `msg:"e,omitzero"`
	CopyKeys       copyKeyList       `msg:"c,omitzero"`
	Expirations    bool              `msg:"x,omitempty"`
}

// queueHeader is a queue's counters and its sessions. Ready is the count of its ready messages
// and Flights the count of each session's deliveries; the records follow in the pages.
type queueHeader struct {
	Name                string            `msg:"n"`
	ID                  QueueID           `msg:"i"`
	Spec                QueueSpec         `msg:"s,omitzero"`
	LastSession         SessionID         `msg:"l,omitempty"`
	LastMessage         MessageID         `msg:"m,omitempty"`
	LastAttempt         AttemptID         `msg:"a,omitempty"`
	LastAssignedSession SessionID         `msg:"g,omitempty"`
	Ready               uint64            `msg:"r,omitempty"`
	LastActiveUnixNS    int64             `msg:"L,omitempty"`
	HadConsumer         bool              `msg:"H,omitempty"`
	ExclusiveOwner      string            `msg:"O,omitempty"`
	Sessions            sessionHeaderList `msg:"x,omitzero"`
	Flights             flightCountList   `msg:"f,omitzero"`
}

type sessionHeader struct {
	ID               SessionID       `msg:"i"`
	Owner            string          `msg:"o"`
	Prefetch         uint32          `msg:"p,omitempty"`
	Consumer         bool            `msg:"c,omitempty"`
	AutoAssign       bool            `msg:"a,omitempty"`
	Exclusive        bool            `msg:"e,omitempty"`
	AssignedThrough  AttemptID       `msg:"t,omitempty"`
	RegisteredCredit uint32          `msg:"g,omitempty"`
	Deadline         int64           `msg:"d,omitempty"`
	Sequence         uint64          `msg:"n,omitempty"`
	LastKey          wireKey         `msg:"k,omitzero"`
	Last             wireOutcome     `msg:"l,omitzero"`
	Ring             []wireRingEntry `msg:"r,omitempty,limit=7"`
	Node             uint64          `msg:"N,omitempty"`
	Boot             uint64          `msg:"B,omitempty"`
}

type flightCount struct {
	Session SessionID `msg:"s"`
	Count   uint64    `msg:"n"`
}

// wireKey is commandKey.
type wireKey struct {
	Kind    QueueCommandKind `msg:"k,omitempty"`
	Attempt AttemptID        `msg:"a,omitempty"`
	Hash    [32]byte         `msg:"h"`
}

// wireOutcome is outcome.
type wireOutcome struct {
	Message    MessageID `msg:"m,omitempty"`
	Attempt    AttemptID `msg:"a,omitempty"`
	Code       string    `msg:"c,omitempty"`
	Ready      uint64    `msg:"r,omitempty"`
	Settled    uint64    `msg:"s,omitempty"`
	ClaimCode  string    `msg:"l,omitempty"`
	BatchFirst AttemptID `msg:"f,omitempty"`
	BatchCount uint32    `msg:"n,omitempty"`
}

type wireRingEntry struct {
	Seq  uint64      `msg:"s,omitempty"`
	Key  wireKey     `msg:"k,omitzero"`
	Last wireOutcome `msg:"l,omitzero"`
}

// wireEnqueuer is EnqueuerRecord.
type wireEnqueuer struct {
	ID      EnqueuerID         `msg:"i"`
	Floor   uint64             `msg:"f,omitempty"`
	High    uint64             `msg:"h,omitempty"`
	Seen    [dedupWords]uint64 `msg:"s"`
	Stored  [dedupWords]uint64 `msg:"t"`
	LastT   int64              `msg:"l,omitempty"`
	Touched uint64             `msg:"o,omitempty"`
	Horizon int64              `msg:"z,omitempty"`
}

// wireCopyKey is CopyKey.
type wireCopyKey struct {
	Source     uint64  `msg:"s,omitempty"`
	DeadLetter uint64  `msg:"d,omitempty"`
	Queue      QueueID `msg:"q,omitempty"`
	Touched    uint64  `msg:"t,omitempty"`
}
