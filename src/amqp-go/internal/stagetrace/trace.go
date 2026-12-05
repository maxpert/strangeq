// Package stagetrace follows sampled messages through the broker and records
// how long each one spends between consecutive stages: socket to confirm on the
// publish side, MsgApp to MsgAppResp on a replica, claim to credit on the
// consume side.
//
// A sampled message gets one Trace. The code that owns the message at a stage
// marks it with a monotonic clock read; nothing else is allocated, and an
// unsampled message costs one atomic load per hook. The trace rides on what
// already carries the message (the pending publish, the batch, the proposal's
// context, the group's index, the journal request's completion, the
// delivery), and the last owner to release it adds its gaps to the
// process-wide histograms (Snapshot, Reset).
package stagetrace

import (
	"context"
	"math"
	"math/rand/v2"
	"sync/atomic"
	"time"
)

// DefaultSampleEvery is the rate a broker traces at unless configured: one
// message in 64.
const DefaultSampleEvery = 64

// replicaRatio is how much more often a replica samples its MsgApps than a
// publisher samples its messages: one MsgApp carries a batch.
const replicaRatio = 8

var (
	epoch = time.Now()
	every atomic.Uint32
)

// SetSampleEvery traces one message in n; n <= 0 turns tracing off.
func SetSampleEvery(n int) {
	every.Store(uint32(min(max(int64(n), 0), math.MaxUint32)))
}

// SampleEvery is the current rate; 0 means off.
func SampleEvery() int { return int(every.Load()) }

// now is the monotonic nanoseconds since the process started, never 0: a zero
// stamp means "not reached".
func now() int64 { return int64(time.Since(epoch)) + 1 }

// Clock is now while tracing is on and 0 while it is off, so a hook that
// stamps every frame or every journal batch costs one atomic load when off.
func Clock() int64 {
	if every.Load() == 0 {
		return 0
	}
	return now()
}

// Sample decides at random whether to trace the next message.
func Sample() bool {
	n := every.Load()
	return n != 0 && (n == 1 || rand.Uint32N(n) == 0) //nolint:gosec // G404: trace sampling, not a secret
}

// sampleReplica decides whether a replica traces the MsgApp it is stepping.
func sampleReplica() bool {
	n := every.Load()
	if n == 0 {
		return false
	}
	n = max(n/replicaRatio, 1)
	return n == 1 || rand.Uint32N(n) == 0 //nolint:gosec // G404: trace sampling, not a secret
}

// SampledID decides by id, so stages that only see the id agree on it without
// carrying anything.
func SampledID(id uint64) bool {
	n := every.Load()
	return n != 0 && mix(id)%uint64(n) == 0
}

// mix is splitmix64's finalizer: sequential ids sample evenly.
func mix(x uint64) uint64 {
	x ^= x >> 33
	x *= 0xff51afd7ed558ccd
	x ^= x >> 33
	x *= 0xc4ceb9fe1a85ec53
	x ^= x >> 33
	return x
}

// Kind is the path a trace follows.
type Kind uint8

const (
	Publish Kind = iota // a publish, socket to confirm, on the node that leads its queue
	Replica             // a MsgApp on a follower, Step to MsgAppResp
	Consume             // a delivery, claim to returned credit
	numKinds
)

// Stage is a point a trace is stamped at.
type Stage uint8

const (
	Read           Stage = iota // publish method frame (MQTT: PUBLISH packet) read off the socket
	Body                        // last body frame read off the socket
	Batched                     // routed and added to a publish batch
	Closed                      // the batch closed
	Proposed                    // the batch encoded and handed to the cluster
	Arrived                     // replica: the MsgApp reached Step
	Accepted                    // in RawNode
	Taken                       // in a Ready the group took; a leader's MsgApps leave here
	Submitted                   // in an append job handed to the group's submitter
	Queued                      // its journal record encoded and queued for the writer
	Picked                      // the journal writer took its batch
	Framed                      // the writer encoded the batch's frame
	Written                     // the frame's pwrite returned
	Synced                      // the batch's sync returned (Written when it needed none)
	Published                   // the group took the finished write; a replica's MsgAppResp leaves
	Committed                   // the commit index covers it
	Applied                     // the queue machine applied it
	Replied                     // the proposer woke with the reply
	Settled                     // the frame processor (MQTT: session queue) settled the batch
	Confirmed                   // the basic.ack (MQTT: PUBACK) covering it was written
	Offered                     // consume: claimed and handed to the delivery path
	Delivered                   // its basic.deliver write started
	AckRead                     // the client's basic.ack read off the socket
	AckQueued                   // the ack queued for the consumer's session
	AckApplied                  // the settle command's reply reached the session
	CreditReturned              // the session released the delivery's credit
	numStages
)

var stageNames = [numStages]string{
	Read: "read", Body: "body", Batched: "batched", Closed: "closed", Proposed: "proposed", Arrived: "arrived",
	Accepted: "accepted", Taken: "taken", Submitted: "submitted", Queued: "queued", Picked: "picked",
	Framed: "framed", Written: "written", Synced: "synced", Published: "published", Committed: "committed",
	Applied: "applied", Replied: "replied", Settled: "settled", Confirmed: "confirmed", Offered: "offered",
	Delivered: "delivered", AckRead: "ack_read", AckQueued: "ack_queued", AckApplied: "ack_applied",
	CreditReturned: "credit_returned",
}

func (s Stage) String() string { return stageNames[s] }

// Value is a size or depth recorded with a trace.
type Value uint8

const (
	FrameQueueDepth Value = iota // frames queued for the processor when the message joined its batch
	BatchMessages                // messages in the batch when it closed
	BatchBytes                   // wire bytes of the batch when it closed
	WriteRequests                // journal requests in the writer's batch
	WriteBytes                   // bytes of the writer's frame
	numValues
)

var valueNames = [numValues]string{
	FrameQueueDepth: "frame_queue_depth@batched", BatchMessages: "batch_messages@closed",
	BatchBytes: "batch_bytes@closed", WriteRequests: "write_requests@picked", WriteBytes: "write_bytes@picked",
}

const maxPeers = 4

type peer struct {
	id          uint64
	sent, acked int64
}

// Trace is one sampled message's stamps. Stamps are atomic because the owners
// of consecutive stages are different goroutines, and a delivery is stamped
// by the writer that sends it while the session holds the trace. Each stage
// has a single writer. peers is written under the leader group's lock only.
type Trace struct {
	kind   Kind
	at     [numStages]atomic.Int64
	vals   [numValues]atomic.Int64
	isSet  atomic.Uint32 // bit per Value
	peers  [maxPeers]peer
	tag    uint64 // confirm tag, owned by the confirm waiters
	next   *Trace
	refs   atomic.Int32
	broken atomic.Bool // abandoned by an owner; counted, never recorded
}

// New starts a trace that its creator holds once.
func New(kind Kind) *Trace {
	t := &Trace{kind: kind}
	t.refs.Store(1)
	return t
}

// NewPublish starts a publish trace read off the socket at read; nil when
// read is 0 (the frame was read with tracing off).
func NewPublish(read int64) *Trace {
	if read == 0 {
		return nil
	}
	t := New(Publish)
	t.at[Read].Store(read)
	return t
}

// Kind is the path the trace follows.
func (t *Trace) Kind() Kind { return t.kind }

// Mark stamps s now unless it is already stamped. Nil-safe.
func (t *Trace) Mark(s Stage) {
	if t != nil && t.at[s].Load() == 0 {
		t.at[s].Store(now())
	}
}

// MarkAt stamps s at a clock read taken elsewhere. A zero read stamps nothing.
func (t *Trace) MarkAt(s Stage, at int64) {
	if t != nil && at != 0 && t.at[s].Load() == 0 {
		t.at[s].Store(at)
	}
}

// Has reports whether s is stamped.
func (t *Trace) Has(s Stage) bool { return t.at[s].Load() != 0 }

// At is the stamp of s, 0 when not reached.
func (t *Trace) At(s Stage) int64 { return t.at[s].Load() }

// Set records a value.
func (t *Trace) Set(v Value, n int64) {
	if t != nil {
		t.vals[v].Store(n)
		t.isSet.Or(1 << v)
	}
}

func (t *Trace) slot(id uint64) *peer {
	for i := range t.peers {
		p := &t.peers[i]
		if p.id == id {
			return p
		}
		if p.id == 0 {
			p.id = id
			return p
		}
	}
	return nil
}

// Sent stamps the MsgApp carrying the entry handed to peer's lane.
func (t *Trace) Sent(peer uint64) {
	if p := t.slot(peer); p != nil && p.sent == 0 {
		p.sent = now()
	}
}

// Acked stamps peer's MsgAppResp covering the entry.
func (t *Trace) Acked(peer uint64) {
	if p := t.slot(peer); p != nil && p.acked == 0 {
		p.acked = now()
	}
}

// AllAcked reports that every peer sent the entry acknowledged it.
func (t *Trace) AllAcked() bool {
	for _, p := range t.peers {
		if p.sent != 0 && p.acked == 0 {
			return false
		}
	}
	return true
}

// Next is the trace after t in a list (one journal write's traces).
func (t *Trace) Next() *Trace { return t.next }

// Push puts t at the head of list and returns the new head. A trace is in at
// most one list.
func (t *Trace) Push(list *Trace) *Trace {
	t.next = list
	return t
}

// Hold adds an owner.
func (t *Trace) Hold() { t.refs.Add(1) }

// Release drops an owner; the last one records the trace. A release past the
// last owner is counted, not recorded again. Nil-safe.
func (t *Trace) Release() {
	if t == nil {
		return
	}
	switch refs := t.refs.Add(-1); {
	case refs == 0:
		record(t)
	case refs < 0:
		current.Load()[t.kind].over.Add(1)
	}
}

// Abandon releases an owner that will not finish its stages: the trace is
// counted as incomplete instead of recorded. Nil-safe.
func (t *Trace) Abandon() {
	if t != nil {
		t.broken.Store(true)
		t.Release()
	}
}

type contextKey struct{}

// WithTrace carries t on ctx across a call that has no room for it.
func WithTrace(ctx context.Context, t *Trace) context.Context {
	if t == nil {
		return ctx
	}
	return context.WithValue(ctx, contextKey{}, t)
}

// FromContext is the trace WithTrace put on ctx, or nil.
func FromContext(ctx context.Context) *Trace {
	if every.Load() == 0 {
		return nil
	}
	t, _ := ctx.Value(contextKey{}).(*Trace)
	return t
}

// NewReplica starts a replica trace for a MsgApp reaching Step, if sampled.
func NewReplica() *Trace {
	if !sampleReplica() {
		return nil
	}
	t := New(Replica)
	t.Mark(Arrived)
	return t
}
