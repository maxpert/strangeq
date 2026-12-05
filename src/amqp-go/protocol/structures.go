package protocol

import (
	"bufio"
	"crypto/rand"
	"fmt"
	"io"
	"net"
	"sort"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/maxpert/amqp-go/internal/stagetrace"
)

// DefaultReadBufferSize is the default size of the per-connection buffered
// reader that coalesces frame reads. A single publish is three frames
// (method + content-header + body); without buffering every frame costs ~2 raw
// read syscalls straight off net.Conn, so a 3-frame publish burns ~6. A 64 KiB
// buffer lets io.ReadFull pull many frames' worth of bytes per syscall.
const DefaultReadBufferSize = 64 * 1024

var idFallbackCounter atomic.Uint64

func fallbackID(prefix string) string {
	n := idFallbackCounter.Add(1)
	return fmt.Sprintf("%s.%d.%d", prefix, time.Now().UnixNano(), n)
}

// DepthGate is the minimal queue-capacity view the reader consults to apply
// queue-depth reader backpressure without importing the
// broker package (which would create an import cycle). It is implemented by
// *broker.QueueState. The frame processor records the gate on the connection
// after a producer-only publish reaches the high-water mark; the reader loads
// AtHighWaterMark to decide whether to keep the socket paused (pacing the
// producer to the consumer's drain rate so the durable queue stays small and
// ring-resident, which is what keeps consume throughput high).
//
// A parked reader never polls the gate: Wake names what ends the park.
type DepthGate interface {
	AtHighWaterMark() bool
	// Wake subscribes to the gate's release. The channel fires once
	// AtHighWaterMark may have turned false since Wake was called, at once
	// when it already has. A positive recheck is how long until the passage
	// of time alone may change the answer; the caller asks again then.
	Wake() (wake <-chan struct{}, recheck time.Duration)
}

// Connection represents an AMQP connection
type Connection struct {
	ID   string
	Conn net.Conn
	// Reader is the buffered read side of Conn. All frame reads for the
	// connection must go through Reader (never Conn directly) from the handshake
	// onward; reading the raw Conn after buffering starts would discard bytes
	// already pulled into the buffer. SetReadDeadline stays on the raw Conn:
	// bufio.Reader delegates the underlying deadline transparently.
	Reader   io.Reader
	Channels sync.Map // map[uint16]*Channel - concurrent-safe map
	Vhost    string   // Virtual host for this connection
	Username string   // Authenticated username
	// AuthMechanism is the SASL mechanism that actually authenticated this
	// connection (for example "PLAIN"). It is set only when a mechanism
	// validated the connection: it stays empty when authentication is disabled
	// (no SASL verification happens, so reporting the offered mechanism would
	// imply a validation that never occurred), when the handshake has not
	// reached start-ok yet, and on every refused attempt. Written under
	// Server.Mutex next to Username because the connection is published into
	// Server.Connections before the handshake completes and the management read
	// path reads it under Server.Mutex.RLock.
	AuthMechanism string
	User          interface{} // Authenticated *interfaces.User (interface{} to avoid import cycle; set once during handshake, immutable thereafter)
	// ClientProperties holds the properties/capabilities the client advertised
	// in connection.start-ok, captured during the handshake and immutable
	// thereafter. nil until start-ok is parsed. gates
	// connection.blocked/unblocked emission on the client's advertised
	// connection.blocked capability (see ClientSupportsBlocked).
	// Unsynchronized: the connection is in Server.Connections before
	// start-ok, so a reader on another goroutine needs a happens-before edge
	// from the handshake (HasPublished, a registered consumer) before reading.
	ClientProperties map[string]interface{}
	PendingMessages  map[uint16]*PendingMessage // Track messages being published on each channel.
	// Single writer: accessed only by the processFrames goroutine. No mutex needed.
	FrameQueue chan *Frame // Buffer frames between reader and processor goroutines
	// FrameQueueBytes is the frameCost (payload bytes plus a fixed per-frame
	// charge) of the frames currently buffered in FrameQueue
	// (reader adds on hand-off, processor subtracts after processing). Lock-free
	// byte bound for per-connection memory; see server/frame_budget.go.
	FrameQueueBytes atomic.Int64
	// FrameBudgetWake (cap 1) is poked by the processor when FrameQueueBytes
	// drops to half the connection's budget or below, unparking a reader
	// blocked on it.
	FrameBudgetWake chan struct{}
	// LeaseFIFO pairs each enqueued content-header frame with the publish
	// lease the reader reserved for it: the reader Pushes one
	// entry per header frame it hands to FrameQueue (zero token for a
	// malformed or over-MaxMessageSize header, which the processor rejects
	// without a lease) and the processor Pops on dequeue. Connection teardown
	// Drains and aborts the remainder.
	LeaseFIFO TokenQueue
	// HeaderLease holds the token paired with the header frame the processor
	// is currently handling. Processor-owned: written before processFrame and
	// aborted+cleared after it (and on every discard arm), so no lock.
	HeaderLease PublishLeaseToken
	AckQueue    chan *Frame   // Buffer ACK/NACK/Reject frames for the ack worker goroutine
	Done        chan struct{} // Closed during connection teardown to unblock goroutines waiting on AckQueue
	ConfirmWake chan struct{} // Capacity-1 poke channel for the publisher-confirm flusher goroutine
	// ConfirmActive is set once any channel on this connection enters confirm
	// mode (one-way; stays set for the connection's lifetime). The confirm
	// flusher arms a bounded safety re-check only on connections that use
	// publisher confirms, so a durable completion whose ConfirmWake poke is
	// missed/coalesced at teardown can never strand an advanced confirm
	// watermark; connections that never use confirms block indefinitely (no
	// periodic wakeups, zero cost).
	ConfirmActive  atomic.Bool
	WriteMutex     sync.Mutex  // Protects socket writes (heartbeat sender + frame processor both write)
	Closed         atomic.Bool // Atomic flag for connection closure
	ConsumersDirty atomic.Bool // Set when consumers are added/removed; delivery loop re-scans only when true

	// DepthBackpressure is the lock-free fast-path gate for queue-depth reader
	// backpressure. Set true when a producer-only
	// connection publishes to a queue at/over its high-water mark; readFrames
	// loads it once per iteration and, when set, stops reading the socket (TCP
	// backpressure) until the consumer drains the queue below HWM. This paces the
	// producer to the consumer's drain rate, keeping the durable queue small and
	// ring-resident so consume stays fast. The authoritative depth is re-checked
	// through depthGate; this flag keeps the reader's hot loop branch-free when no
	// backpressure is active. resource-alarm backpressure is separate (server
	// global alarmState + AlarmNotified below).
	DepthBackpressure atomic.Bool

	// depthGate holds the QueueState (as a DepthGate) this connection is currently
	// depth-backpressured on, or nil. Written only on high-water-mark transitions
	// by the frame processor (off the hot path) and cleared by the reader once the
	// queue drains; guarded by depthGateMu. The reader reads it only when
	// DepthBackpressure is set. See SetDepthGate / DepthGateValue.
	depthGateMu sync.Mutex
	depthGate   DepthGate

	// AlarmNotified tracks whether the resource alarm has told this (opted-in) client it is
	// blocked: true after connection.blocked was sent, false after
	// connection.unblocked. It makes edge emission exactly-once per connection
	// and resolves the race between the monitor's broadcast and a connection
	// that joins mid-alarm. Only meaningful for clients that advertised the
	// connection.blocked capability.
	AlarmNotified atomic.Bool

	// HasPublished is set the first time this connection completes a basic.publish
	// and never cleared. The resource alarm blocks only publishing connections (RabbitMQ
	// parity): a consumer-only connection (HasPublished false) is never
	// reader-paused, so its acks/consumes/control frames keep flowing and a
	// memory alarm can clear as queues drain. Read on the reader-pause path only
	// while an alarm is active (short-circuited behind alarmState), so it adds no
	// hot-path cost when no alarm is set.
	HasPublished atomic.Bool

	// AlarmWake is a capacity-1 poke channel that unparks this connection's
	// reader when a resource alarm clears. The monitor pokes it
	// (non-blocking) after storing alarmState=0; the parked reader re-checks the
	// authoritative alarmState after receiving the poke, so a coalesced or
	// racing poke cannot wedge it (lost-wakeup-free).
	AlarmWake chan struct{}

	// Negotiated connection parameters (set during handshake)
	MaxFrameSize uint32        // Maximum frame size negotiated with client (0 = unlimited)
	MaxChannels  uint16        // Maximum channels negotiated with client (0 = unlimited)
	HeartbeatSec atomic.Uint32 // Negotiated heartbeat interval in seconds (0 = disabled)
	ChannelCount atomic.Int32  // Current number of open channels on this connection

	// Connection metadata for stats/reporting
	ConnectedAt  time.Time    // When the connection was established
	LastActivity atomic.Int64 // UnixNano of last activity (updated on frame read/write)

	// pendingConfirmNacks holds confirm tags whose durability barrier failed (WAL
	// write/fsync error) and must be settled as basic.nack(requeue=false) by the
	// per-connection confirm flusher. Populated from the WAL
	// batch-writer goroutine on the rare, catastrophic error path and drained by
	// the flusher on its own goroutine (socket I/O is safe there). The mutex is
	// touched only on the error path, never on the success hot path, so it adds
	// zero cost to normal confirmed publishing (and cannot stall the WAL writer).
	pendingNackMu sync.Mutex
	pendingNacks  []PendingConfirmNack
}

// PendingConfirmNack is a confirm tag on a channel that must be settled as a
// basic.nack because its durability barrier failed.
type PendingConfirmNack struct {
	Ch  *Channel
	Tag uint64
}

// Per-connection queue and read-buffer sizes. The first FullBufferConnections
// connections get the full sizes; later ones get the compact sizes, so a broker
// with hundreds of mostly idle connections does not reserve ~175 KiB of channel
// and read buffer for each (with 200 connections at 5k msgs/s this held 32 MiB).
const (
	FullBufferConnections  = 32
	DefaultFrameQueueSlots = 10000
	DefaultAckQueueSlots   = 4096
	CompactFrameQueueSlots = 1024
	CompactAckQueueSlots   = 512
	CompactReadBufferSize  = 16 * 1024
)

// NewConnection creates a new AMQP connection with the default read-buffer size.
func NewConnection(conn net.Conn) *Connection {
	return NewConnectionWithReadBuffer(conn, DefaultReadBufferSize)
}

// NewConnectionWithReadBuffer creates a new AMQP connection whose frame reads are
// coalesced through a bufio.Reader of bufSize bytes. A non-positive
// bufSize falls back to DefaultReadBufferSize. The buffered reader wraps conn;
// callers must route every frame read through c.Reader, and keep SetReadDeadline
// on c.Conn.
func NewConnectionWithReadBuffer(conn net.Conn, bufSize int) *Connection {
	return NewConnectionScaled(conn, bufSize, 0)
}

// NewConnectionScaled is NewConnectionWithReadBuffer for a connection that
// arrives while live others are open. From FullBufferConnections live
// connections on, the frame queue, ack queue and read buffer use the compact
// sizes (a configured bufSize below the compact read buffer is kept).
func NewConnectionScaled(conn net.Conn, bufSize, live int) *Connection {
	if bufSize <= 0 {
		bufSize = DefaultReadBufferSize
	}
	frameSlots, ackSlots := DefaultFrameQueueSlots, DefaultAckQueueSlots
	if live >= FullBufferConnections {
		frameSlots, ackSlots = CompactFrameQueueSlots, CompactAckQueueSlots
		bufSize = min(bufSize, CompactReadBufferSize)
	}
	c := &Connection{
		ID:   generateID(),
		Conn: conn,
		// conn may be nil in unit tests that never read frames; bufio tolerates a
		// nil underlying reader until the first Read.
		Reader: bufio.NewReaderSize(conn, bufSize),
		// Channels: sync.Map needs no initialization
		PendingMessages: make(map[uint16]*PendingMessage),
		FrameQueue:      make(chan *Frame, frameSlots), // reader/processor separation
		FrameBudgetWake: make(chan struct{}, 1),        // Unparks a budget-blocked reader
		AckQueue:        make(chan *Frame, ackSlots),   // off-processor ACK handling
		ConfirmWake:     make(chan struct{}, 1),        // Pokes coalesce; see WakeConfirmFlusher
		AlarmWake:       make(chan struct{}, 1),        // Pokes coalesce; unparks the reader on alarm clear
		Done:            make(chan struct{}),
		ConnectedAt:     time.Now(),
	}
	c.TouchActivity()
	return c
}

// ClientSupportsBlocked reports whether the client advertised the
// connection.blocked capability in its connection.start-ok client-properties.
// Per the RabbitMQ resource-alarm extension, blocked/unblocked frames are
// emitted only to clients that opt in via capabilities."connection.blocked" =
// true. Safe on a nil ClientProperties map and tolerant of malformed
// property types: anything other than an explicit true reads as unsupported.
func (c *Connection) ClientSupportsBlocked() bool {
	return c.clientCapability("connection.blocked")
}

// ClientSupportsConsumerCancelNotify reports whether the client advertised
// the consumer_cancel_notify capability. RabbitMQ sends a server basic.cancel
// only to such a client (rabbit_channel.erl cancel_consumer/3,
// client_supports_consumer_cancel_notify/1).
func (c *Connection) ClientSupportsConsumerCancelNotify() bool {
	return c.clientCapability("consumer_cancel_notify")
}

// clientCapability reports whether capabilities.<name> is an explicit true.
func (c *Connection) clientCapability(name string) bool {
	caps, ok := c.ClientProperties["capabilities"].(map[string]interface{})
	if !ok {
		return false
	}
	v, ok := caps[name].(bool)
	return ok && v
}

// SetDepthGate records (g != nil) or clears (g == nil) the queue-depth
// backpressure gate for this connection and flips the lock-free
// DepthBackpressure flag the reader polls. Called from the frame processor only
// on high-water-mark transitions (off the publish hot path) and from the reader
// to clear once the queue drains. Callers must pass a literal nil to clear (a
// typed-nil DepthGate would read as non-nil). Safe for concurrent use.
func (c *Connection) SetDepthGate(g DepthGate) {
	c.depthGateMu.Lock()
	c.depthGate = g
	c.depthGateMu.Unlock()
	c.DepthBackpressure.Store(g != nil)
}

// DepthGateValue returns the connection's current queue-depth backpressure gate,
// or nil. Read by the reader only when DepthBackpressure is set.
func (c *Connection) DepthGateValue() DepthGate {
	c.depthGateMu.Lock()
	defer c.depthGateMu.Unlock()
	return c.depthGate
}

// HasActiveConsumer reports whether any channel on this connection currently has
// a registered consumer. Queue-depth reader backpressure is gated to
// producer-only connections (this returns false): a connection with a consumer
// must keep reading the socket to deliver its own basic.ack frames, which drain
// the very queue the reader would be waiting on, so pausing its reader could
// deadlock. Ranges channels under each channel's read lock; called only when a
// publish reaches the high-water mark, never on the publish hot path.
func (c *Connection) HasActiveConsumer() bool {
	found := false
	c.Channels.Range(func(_, v interface{}) bool {
		ch := v.(*Channel)
		ch.Mutex.RLock()
		n := len(ch.Consumers)
		ch.Mutex.RUnlock()
		if n > 0 {
			found = true
			return false // stop iterating
		}
		return true
	})
	return found
}

// TouchActivity updates the last-activity timestamp to now.
func (c *Connection) TouchActivity() {
	c.LastActivity.Store(time.Now().UnixNano())
}

// GetLastActivity returns the last-activity timestamp.
func (c *Connection) GetLastActivity() time.Time {
	return time.Unix(0, c.LastActivity.Load())
}

// WakeConfirmFlusher pokes the connection's publisher-confirm flusher goroutine.
// Non-blocking and lock-free: pokes coalesce in the capacity-1 channel,
// which is exactly the batching mechanism: while the flusher is busy writing
// one basic.ack, any number of newly durable publishes fold into the single
// pending poke, and the next flush covers them all with one multiple=true ack.
// Safe on a zero-value Connection (nil chan): the send can never proceed, so
// the default branch is taken.
func (c *Connection) WakeConfirmFlusher() {
	select {
	case c.ConfirmWake <- struct{}{}:
	default:
	}
}

// AddPendingConfirmNack records a confirm tag whose durability barrier failed so
// the confirm flusher can settle it as a basic.nack. Appends in
// enqueue order (WAL batches complete in order); called from the WAL batch-
// writer goroutine on the error path only. O(1) amortized; the lock is never
// held across I/O. Safe on a zero-value Connection.
func (c *Connection) AddPendingConfirmNack(ch *Channel, tag uint64) {
	c.pendingNackMu.Lock()
	c.pendingNacks = append(c.pendingNacks, PendingConfirmNack{Ch: ch, Tag: tag})
	c.pendingNackMu.Unlock()
}

// DrainPendingConfirmNacks removes and returns all pending confirm nacks in
// enqueue (ascending-tag, per channel) order. Called by the confirm flusher.
func (c *Connection) DrainPendingConfirmNacks() []PendingConfirmNack {
	c.pendingNackMu.Lock()
	if len(c.pendingNacks) == 0 {
		c.pendingNackMu.Unlock()
		return nil
	}
	drained := c.pendingNacks
	c.pendingNacks = nil
	c.pendingNackMu.Unlock()
	return drained
}

// PublisherIdentity is a channel's cluster enqueuer: a random 128-bit ID and
// the last sequence handed out. The zero ID means not yet seeded.
type PublisherIdentity struct {
	ID  [2]uint64
	Seq uint64
}

// Channel represents an AMQP channel
type Channel struct {
	ID         uint16
	Connection *Connection
	Closed     bool
	Mutex      sync.RWMutex
	// Consumers maps client-visible consumer tag -> Consumer, scoped to this
	// channel, which is exactly the scope AMQP 0-9-1 gives the tag, so this
	// map is the authority on tag uniqueness: a duplicate key here is the
	// 530 not-allowed case, while the same key on another channel is legal.
	// Guarded by Mutex.
	Consumers    map[string]*Consumer
	DeliveryTag  uint64        // Used for delivery tags in acknowledgements
	CurrentQueue string        // Last declared queue name (for empty-name resolution per AMQP spec)
	FlowActive   atomic.Bool   // channel.flow state: true = content frames may be sent
	FlowWake     chan struct{} // signaled to wake parked forwarders when flow resumes/closes
	ConfirmMode  atomic.Bool   // confirm.select state: true = server sends basic.ack for each publish
	// PrefetchCount is the channel-level basic.qos prefetch (0 = unlimited). It
	// is written by basic.qos and read by the management surface. It is
	// an atomic so both paths are race-free without taking Channel.Mutex, which
	// is forbidden on a management request. It is not read on the publish/deliver
	// hot path.
	PrefetchCount atomic.Uint32
	// Transactional is a management-observable mirror of "this channel is in tx
	// mode". Its only writers are handleTxSelect (set), the failed-commit path
	// (clear), teardownChannel (clear) and cleanupConnection (clear). The
	// transaction manager remains the AMQP authority; this exists so
	// Server.ChannelViews is lock-free.
	Transactional   atomic.Bool
	ConfirmSequence atomic.Uint64 // channel-scoped delivery tag sequence for publisher confirms
	// ConfirmTraces holds sampled publishes until the basic.ack covering them
	// is written.
	ConfirmTraces stagetrace.Confirms

	// ClusterPublisher is this channel's enqueuer identity in cluster mode. Only
	// the connection's frame processor touches it.
	ClusterPublisher PublisherIdentity

	// Publisher-confirm batching state. The per-publish hot path touches
	// only confirmDurable (a lock-free CAS-max watermark). confirmFlushMu is a
	// batch-granularity lock: it is taken once per flushed basic.ack (never per
	// message) and serializes ack emission so the client always observes a
	// strictly increasing confirm-tag stream. confirmAcked is mutated only under
	// confirmFlushMu but is an atomic so HasUnflushedConfirms can peek lock-free.
	confirmDurable atomic.Uint64 // highest contiguous tag past the durability barrier
	confirmAcked   atomic.Uint64 // highest tag already acked to the client
	confirmFlushMu sync.Mutex    // serializes confirm flushes and channel-close suppression
	confirmClosed  bool          // set on channel close; suppresses further confirm acks

	// Async-barrier contiguous confirm fold. AdvanceConfirmDurable
	// is a CAS-max that acks cumulatively (multiple=true), so an async durability
	// barrier that completes tags out of order (fanout copies, cross-batch fsync)
	// must never advance the watermark past a lower tag that is not yet durable.
	// The fold buffers out-of-order durable tags in confirmAhead and advances
	// confirmContig only across a fully-durable prefix; MarkConfirmTagDurable
	// returns that prefix to feed AdvanceConfirmDurable a provably-contiguous
	// value. A tag settled as a nack (fsync/write error) is folded via
	// ResolveConfirmContigNack so the watermark advances past the hole without
	// re-confirming it. confirmOrderMu is a dedicated lock held only for these
	// O(1)+amortized state updates and never across I/O, so it is safe to drive
	// from the WAL batch-writer goroutine (async durable) and the frame processor
	// (sync no-route / transient / nack settlements) concurrently.
	confirmOrderMu sync.Mutex
	confirmContig  uint64              // highest tag with all tags <= it resolved (durable or nacked)
	confirmAhead   map[uint64]struct{} // out-of-order durable tags > confirmContig+1

	// Per-channel wire delivery-tag remapping.
	//
	// A single channel may consume from multiple queues (and/or interleave
	// basic.get) whose broker-internal message IDs are drawn from one global,
	// per-message counter. Emitting those raw msgIDs as the wire delivery tag
	// makes the channel's tag stream non-monotonic (AMQP 0.9.1 requires a
	// per-channel strictly increasing sequence) and breaks cumulative acks
	// (basic.ack/nack with multiple=true), whose "all tags <= N" semantics span
	// every consumer on the channel: a client's single cumulative ack must be
	// able to settle earlier deliveries that came from a different queue.
	//
	// wireTagSeq mints the monotonic per-channel wire tags (1,2,3,...). The
	// table maps each still-unacked wire tag back to the underlying broker
	// (msgID, consumer) so ack/nack/reject can be translated to the msgID-keyed
	// broker ledger. No-ack deliveries are implicitly settled at send time and
	// are never acked by the client, so they consume a wire tag (to keep the
	// stream monotonic) but are deliberately not tracked here, keeping the
	// no-ack fast path allocation-free and map-free.
	wireTagSeq   atomic.Uint64
	wireTagMu    sync.Mutex
	wireTagTable map[uint64]WireDeliveryRef
}

// WireDeliveryRef records the broker-internal identity behind an outstanding
// wire delivery tag so acknowledgements addressed by wire tag can be routed to
// the correct msgID-keyed broker settle path.
type WireDeliveryRef struct {
	MsgID uint64
	// ConsumerID is the broker-internal consumer identity (Consumer.ID) that
	// owns the delivery, not the client-visible tag: acks are routed by it into
	// the broker's consumer-keyed ledger, and the tag is only channel-scoped so
	// it cannot serve as that key. "" for a basic.get delivery, which has no
	// consumer.
	ConsumerID string
	IsGet      bool
}

// NewChannel creates a new AMQP channel
func NewChannel(id uint16, conn *Connection) *Channel {
	ch := &Channel{
		ID:           id,
		Connection:   conn,
		Consumers:    make(map[string]*Consumer),
		DeliveryTag:  0, // Will be incremented for each delivery
		FlowWake:     make(chan struct{}, 1),
		wireTagTable: make(map[uint64]WireDeliveryRef),
	}
	ch.FlowActive.Store(true) // Flow is active by default per AMQP spec
	return ch
}

// AdvanceConfirmDurable records that every publisher-confirm tag <= tag on this
// channel has crossed the durability barrier and is safe to ack.
// Lock-free CAS-max: safe from any goroutine and never regresses the watermark.
//
// Contiguity contract: because a later flush acks the watermark with
// multiple=true (confirming all tags <= watermark), callers must deliver
// barrier crossings for a channel in non-decreasing tag order. Today this holds
// trivially: publishes on a channel are processed serially by the connection's
// frame-processor goroutine and the synchronous barrier completes each tag
// before the next publish starts. A future asynchronous barrier (e.g. WAL
// group-commit completion callbacks) must preserve per-channel completion order
// or fold out-of-order completions into a contiguous watermark before calling
// this.
func (c *Channel) AdvanceConfirmDurable(tag uint64) {
	for {
		cur := c.confirmDurable.Load()
		if tag <= cur || c.confirmDurable.CompareAndSwap(cur, tag) {
			return
		}
	}
}

// MarkConfirmTagDurable folds one durable-settled confirm tag into the
// per-channel contiguous watermark and returns the new contiguous value to feed
// AdvanceConfirmDurable. If tag extends the contiguous frontier it advances
// confirmContig and pulls in any higher tags already buffered in confirmAhead;
// a tag that arrives out of order (a fanout copy or a later batch completing
// before an earlier one) is buffered until the gap below it fills. A tag <=
// confirmContig is a duplicate and ignored. See the confirmOrderMu field doc.
func (c *Channel) MarkConfirmTagDurable(tag uint64) uint64 {
	c.confirmOrderMu.Lock()
	defer c.confirmOrderMu.Unlock()
	if tag == c.confirmContig+1 {
		c.confirmContig = tag
		for {
			next := c.confirmContig + 1
			if _, ok := c.confirmAhead[next]; !ok {
				break
			}
			delete(c.confirmAhead, next)
			c.confirmContig = next
		}
	} else if tag > c.confirmContig+1 {
		if c.confirmAhead == nil {
			c.confirmAhead = make(map[uint64]struct{})
		}
		c.confirmAhead[tag] = struct{}{}
	}
	return c.confirmContig
}

// ResolveConfirmContigNack folds a nack-settled confirm tag (WAL write/fsync
// error) into the contiguous watermark so it advances past the hole without the
// tag ever being acked, and returns the new contiguous value. The nack itself
// is emitted separately (SettleConfirmNack), which also advances confirmAcked
// past the tag; feeding the returned watermark to AdvanceConfirmDurable after
// that nack therefore never re-confirms the nacked tag. By construction (WAL
// batches fsync in order) a nack always sits at the contiguous frontier: all
// lower tags for the channel are already resolved, so advancing across it can
// never skip an unresolved durable tag. Any higher durable tags buffered out of
// order while the nack was pending are pulled in.
func (c *Channel) ResolveConfirmContigNack(tag uint64) uint64 {
	c.confirmOrderMu.Lock()
	defer c.confirmOrderMu.Unlock()
	if tag == c.confirmContig+1 {
		c.confirmContig = tag
		for {
			next := c.confirmContig + 1
			if _, ok := c.confirmAhead[next]; !ok {
				break
			}
			delete(c.confirmAhead, next)
			c.confirmContig = next
		}
	}
	return c.confirmContig
}

// HasUnflushedConfirms reports whether this channel has durable publisher
// confirms not yet acked to the client. Lock-free; used by the confirm flusher
// to skip idle channels without taking the flush lock.
func (c *Channel) HasUnflushedConfirms() bool {
	return c.confirmDurable.Load() > c.confirmAcked.Load()
}

// ConfirmContig returns the current contiguous-resolved confirm frontier: the
// highest tag with every tag <= it durable (or already nack-resolved). The
// confirm flusher uses it to gate a deferred nack: a nacked tag N is emitted
// only once ConfirmContig() >= N-1, so all of N's durable predecessors are
// acked before N is nacked (mixed transient/durable channel ordering).
func (c *Channel) ConfirmContig() uint64 {
	c.confirmOrderMu.Lock()
	defer c.confirmOrderMu.Unlock()
	return c.confirmContig
}

// FlushConfirms sends at most one basic.ack covering every durable-but-unacked
// publisher-confirm tag on this channel. send is invoked with
// (tag, multiple), with multiple=true iff the ack covers more than one tag, while
// the flush lock is held, so concurrent flushers (inline flush on the frame
// processor and the per-connection flusher goroutine) emit acks in strictly
// increasing tag order and never double-ack. A no-op if the channel's confirm
// state is closed or nothing is pending. Returns send's error without marking
// the tags acked, so a failed write is retryable (in practice a write error
// tears the connection down).
func (c *Channel) FlushConfirms(send func(tag uint64, multiple bool) error) error {
	c.confirmFlushMu.Lock()
	defer c.confirmFlushMu.Unlock()
	return c.flushConfirmsLocked(send)
}

// FlushAndCloseConfirms performs a final confirm flush and marks the channel
// closed for confirms, all under one critical section. After it returns,
// no goroutine can emit another confirm ack for this channel. This is required on
// channel.close so a straggling flusher pass cannot write a basic.ack after the
// channel.close-ok. The final flush error is returned but the closed mark is
// applied regardless.
func (c *Channel) FlushAndCloseConfirms(send func(tag uint64, multiple bool) error) error {
	c.confirmFlushMu.Lock()
	defer c.confirmFlushMu.Unlock()
	err := c.flushConfirmsLocked(send)
	c.confirmClosed = true
	return err
}

func (c *Channel) flushConfirmsLocked(send func(tag uint64, multiple bool) error) error {
	if c.confirmClosed {
		return nil
	}
	durable := c.confirmDurable.Load()
	acked := c.confirmAcked.Load()
	if durable <= acked {
		return nil
	}
	if err := send(durable, durable > acked+1); err != nil {
		return err
	}
	c.confirmAcked.Store(durable)
	return nil
}

// SettleConfirmNack settles a rejected publish (x-overflow=reject-publish)
// on a publisher-confirm channel without the contiguous ack watermark ever
// re-confirming the nacked tag (frozen shared interface).
//
// The problem: confirms are a single lock-free CAS-max watermark flushed as
// one basic.ack(multiple=true) covering every tag <= the watermark. That
// representation cannot express "tag N nacked, tag N+1 acked": advancing the
// watermark past N would emit an ack that also covers N, so the client would see
// both a nack and a covering ack for N (a silent confirm-protocol violation).
// Merely "not advancing the watermark" is also insufficient: the next durable
// tag (N+1) would flush an ack whose cumulative range still starts at N and
// re-confirms it.
//
// The rule, all under confirmFlushMu so no concurrent flusher can interleave:
//
//  1. Flush every durable-but-unacked confirm strictly below N as one
//     cumulative sendAck (multiple=true when it covers >1 tag). In the broker
//     the frame processor advances confirmDurable serially and never makes the
//     rejected tag N durable (its publish failed), so confirmDurable <= N-1
//     here; the flush is capped at N-1 defensively regardless.
//  2. Emit sendNack(N): basic.nack(N, multiple=false, requeue=false). Never
//     cumulative: it must settle only N.
//  3. Advance both confirmAcked and confirmDurable to N so the hole at N is
//     settled. A later flush then computes its cumulative range from acked=N,
//     i.e. starting at N+1, so it can never re-confirm N.
//
// Result (asserted by conformance/unit tests): the client observes exactly one
// nack for N and no ack that re-confirms N. A no-op if confirm state is closed.
func (c *Channel) SettleConfirmNack(n uint64, sendAck func(tag uint64, multiple bool) error, sendNack func(tag uint64) error) error {
	c.confirmFlushMu.Lock()
	defer c.confirmFlushMu.Unlock()
	if c.confirmClosed {
		return nil
	}

	// 1. Flush durable confirms strictly below N as one cumulative ack.
	acked := c.confirmAcked.Load()
	durable := c.confirmDurable.Load()
	flushTo := durable
	if flushTo >= n {
		flushTo = n - 1 // never ack N or beyond
	}
	if flushTo > acked {
		if err := sendAck(flushTo, flushTo > acked+1); err != nil {
			return err
		}
		c.confirmAcked.Store(flushTo)
	}

	// 2. Nack N: settles only N (never cumulative).
	if err := sendNack(n); err != nil {
		return err
	}

	// 3. Advance both watermarks past N so the hole is settled and a later
	//    multiple=true ack starts at N+1 and never re-confirms N.
	if c.confirmAcked.Load() < n {
		c.confirmAcked.Store(n)
	}
	for {
		cur := c.confirmDurable.Load()
		if cur >= n || c.confirmDurable.CompareAndSwap(cur, n) {
			break
		}
	}
	return nil
}

// NextWireTag mints the next strictly-increasing per-channel wire delivery tag
// (1-based). Cheap and lock-free; safe to call from the delivery loop and the
// basic.get handler concurrently.
func (c *Channel) NextWireTag() uint64 {
	return c.wireTagSeq.Add(1)
}

// TrackDelivery records the broker identity behind a wire tag so a later
// acknowledgement addressed by that wire tag can be translated back to the
// msgID-keyed broker ledger. Only manual-ack deliveries are tracked.
func (c *Channel) TrackDelivery(wireTag, msgID uint64, consumerID string, isGet bool) {
	c.wireTagMu.Lock()
	c.wireTagTable[wireTag] = WireDeliveryRef{MsgID: msgID, ConsumerID: consumerID, IsGet: isGet}
	c.wireTagMu.Unlock()
}

// ResolveWireTag returns the broker identity behind a wire tag without removing
// it (used by transactional buffering, where settlement is deferred to commit).
func (c *Channel) ResolveWireTag(wireTag uint64) (WireDeliveryRef, bool) {
	c.wireTagMu.Lock()
	ref, ok := c.wireTagTable[wireTag]
	c.wireTagMu.Unlock()
	return ref, ok
}

// OutstandingWireTags counts the deliveries on the channel that still await
// a settlement from the client.
func (c *Channel) OutstandingWireTags() int {
	c.wireTagMu.Lock()
	n := len(c.wireTagTable)
	c.wireTagMu.Unlock()
	return n
}

// TakeWireTag atomically resolves and removes the entry for a single wire tag.
// A miss means the tag was already settled (duplicate ack, or a no-ack / stale
// tag) and the caller must treat it as a no-op.
func (c *Channel) TakeWireTag(wireTag uint64) (WireDeliveryRef, bool) {
	c.wireTagMu.Lock()
	ref, ok := c.wireTagTable[wireTag]
	if ok {
		delete(c.wireTagTable, wireTag)
	}
	c.wireTagMu.Unlock()
	return ref, ok
}

// TakeWireTagsUpTo removes and returns every still-outstanding wire tag <= upto
// on the channel: the cumulative-ack (multiple=true) working set. It spans all
// consumers on the channel, which is exactly why cumulative acks settle
// deliveries that originated from different queues. Bounded by the channel's
// outstanding-unacked window (sum of per-consumer prefetch), so O(window).
func (c *Channel) TakeWireTagsUpTo(upto uint64) []WireDeliveryRef {
	c.wireTagMu.Lock()
	var refs []WireDeliveryRef
	for w, ref := range c.wireTagTable {
		if w <= upto {
			refs = append(refs, ref)
			delete(c.wireTagTable, w)
		}
	}
	c.wireTagMu.Unlock()
	return refs
}

// TakeWireTagEntriesUpTo is TakeWireTagsUpTo that also returns each entry's
// wire tag (needed to restore entries on tx.rollback). Result is
// sorted by wire tag ascending, with refs aligned to wireTags. Bounded by the
// channel's outstanding window. WireDeliveryRef has no extra field: its size is
// pinned by consumer_layout_test.go and it is the per-unacked map value.
func (c *Channel) TakeWireTagEntriesUpTo(upto uint64) (wireTags []uint64, refs []WireDeliveryRef) {
	c.wireTagMu.Lock()
	type entry struct {
		w   uint64
		ref WireDeliveryRef
	}
	var taken []entry
	for w, ref := range c.wireTagTable {
		if w <= upto {
			taken = append(taken, entry{w, ref})
			delete(c.wireTagTable, w)
		}
	}
	c.wireTagMu.Unlock()
	sort.Slice(taken, func(i, j int) bool { return taken[i].w < taken[j].w })
	for _, e := range taken {
		wireTags = append(wireTags, e.w)
		refs = append(refs, e.ref)
	}
	return wireTags, refs
}

// Exchange represents an AMQP exchange
type Exchange struct {
	Name       string
	Kind       string // direct, fanout, topic, headers
	Durable    bool
	AutoDelete bool
	Internal   bool
	Arguments  map[string]interface{}
	Mutex      sync.RWMutex
	// There is no Bindings field. The unified Raft exchange state stores
	// bindings separately from the exchange definition.
}

// Copy returns a copy of the Exchange without the mutex.
// This is safe to use when you need to pass Exchange by value.
func (e *Exchange) Copy() Exchange {
	// Copy arguments
	argsCopy := make(map[string]interface{}, len(e.Arguments))
	for k, v := range e.Arguments {
		argsCopy[k] = v
	}

	return Exchange{
		Name:       e.Name,
		Kind:       e.Kind,
		Durable:    e.Durable,
		AutoDelete: e.AutoDelete,
		Internal:   e.Internal,
		Arguments:  argsCopy,
		// Mutex is intentionally not copied
	}
}

// Queue represents an AMQP queue using actor model (no locks)
type Queue struct {
	Name         string
	Durable      bool
	AutoDelete   bool
	Exclusive    bool
	Arguments    map[string]interface{}
	Channel      *Channel      // Reference back to parent channel (runtime state, not persisted)
	MessageCount atomic.Uint64 // In-memory message count (runtime state, not persisted)
	OwnerConnID  string        // Connection ID that owns this queue (exclusive queues only)

	// Ordinal is this queue's composite-delivery-tag ordinal (see
	// broker/tag_packing.go and broker.QueueState.SetOrdinal). It is
	// CBOR-marshalled with the rest of this struct so a durable queue's
	// ordinal survives restart. Ordinals allocate from 1; 0 unambiguously
	// means "unassigned" (a queue declared before ordinals existed, or a
	// queue whose ordinal has not been resolved yet).
	Ordinal uint64
}

// NewQueue creates a new queue
func NewQueue(name string, durable, autoDelete, exclusive bool, arguments map[string]interface{}) *Queue {
	q := &Queue{
		Name:       name,
		Durable:    durable,
		AutoDelete: autoDelete,
		Exclusive:  exclusive,
		Arguments:  arguments,
	}
	return q
}

// Message represents an AMQP message
type Message struct {
	Body            []byte
	Headers         map[string]interface{}
	Exchange        string
	RoutingKey      string
	DeliveryTag     uint64
	ContentType     string
	ContentEncoding string
	CorrelationID   string
	ReplyTo         string
	Expiration      string
	MessageID       string
	Timestamp       uint64
	Type            string
	UserID          string
	AppID           string
	ClusterID       string
	// BodyRef is the durable-record body-union seam (see the v4 WAL/segment
	// record format). It is an opaque body-reference locator: when set (non-nil),
	// the durable record encodes the body as a reference (bodyKind 0x01) carrying
	// these bytes instead of an inline copy, so a shared-body store can plug
	// in with no on-disk format change. Nothing populates it today (the body is
	// always inline, bodyKind 0x00) and it stays nil; only a shared-body store would
	// produce/consume it. The WAL and segment layers treat its contents as opaque.
	BodyRef []byte
	// releaseBody belongs only to a freshly decoded local egress message.
	// Its one-word optional callback stays within Message's 288-byte class;
	// stored/published messages always leave it nil and are safe to copy.
	releaseBody func()
	// expirationMS is Expiration as the publish handler parsed it, valid when
	// expirationParsed is set (SetExpirationMillis, ExpirationMillis).
	expirationMS int64
	// The one-byte fields are packed together, last. Interleaved with the
	// pointer-aligned fields above, each of them would pad out to a full word
	// and the struct would fall into Go's 320 B size class; packed they share
	// one word and the struct fits the 288 B class. The size class is paid once
	// per message resident in the hot cache (see message_layout_test.go).
	Redelivered  bool
	Mandatory    bool
	DeliveryMode uint8 // 1 = non-persistent, 2 = persistent
	Priority     uint8

	expirationParsed bool
}

// Delivery represents a message delivery to a consumer
type Delivery struct {
	Message     *Message
	DeliveryTag uint64 // broker-internal msgID (not the wire delivery tag; see Channel wire-tag remapping)
	Redelivered bool
	Exchange    string
	RoutingKey  string
	// ConsumerID is the broker-internal consumer identity (Consumer.ID), not
	// the client-visible tag. It routes the delivery through the connection's
	// fan-in loop to the owning channel, and it is what the wire-tag table
	// records so a later ack resolves to the right consumer. The tag that goes
	// on the wire is read from the routing table entry (consumerInfo.tag), so
	// this struct carries exactly one identity and no extra bytes.
	ConsumerID string
	NoAck      bool // consumer is no-ack: settled at send time, never acked by the client
}

// PendingMessage represents a message in the process of being published
// (method frame received, waiting for header and body frames)
type PendingMessage struct {
	Method   *BasicPublishMethod
	Header   *ContentHeader
	Body     []byte
	BodySize uint64
	Received uint64 // How much of the body has been received so far
	Channel  *Channel
	// LeaseToken is the publish-inflight reservation covering the
	// declared body bytes. Ownership: paired with the header frame at read
	// time, transferred to this PendingMessage by the header processor, and
	// taken (copied out and zeroed) at processCompleteMessage entry or aborted
	// at teardown. PutPendingMessage asserts it is invalid (zeroed): the lease
	// must already be aborted or transferred by then.
	LeaseToken PublishLeaseToken
	// PooledBody is set when Body is a donated pooled frame payload (see
	// Frame.PooledPayload): the message is its only holder.
	PooledBody bool
	// Trace is the sampled publish's stage trace, from its method frame until
	// it joins a batch.
	Trace *stagetrace.Trace
}

// Consumer represents a message consumer
type Consumer struct {
	// Tag is the client-visible consumer tag: the value the client sent in
	// basic.consume (or the one the server generated for an empty tag), echoed
	// in basic.consume-ok, stamped on every basic.deliver, and the only name
	// basic.cancel may address. AMQP 0-9-1 scopes it per channel, so it is not
	// unique broker-wide: two channels may legitimately present the same Tag.
	// Never use it as a broker map key; use ID.
	Tag           string
	Channel       *Channel
	Queue         string
	NoAck         bool
	Exclusive     bool
	Args          map[string]interface{}
	Messages      chan *Delivery
	Cancel        chan struct{}
	PrefetchCount uint16 // Maximum number of unacknowledged messages

	// ID is the broker-internal consumer identity: an opaque string minted at
	// registration that is unique for the lifetime of the process. It is the
	// key for every broker-side map (activeConsumers, the delivery index, the
	// per-connection delivery-loop routing table, the storage ack cursors) and
	// it never appears on the wire. It exists because Tag is only
	// channel-scoped: keying those maps by Tag let a second registration with
	// the same tag silently overwrite the first, which is how one client's
	// acks landed on another client's queue.
	//
	// Placed last deliberately: every preceding field keeps the byte offset it
	// had before this field existed (see TestConsumerLayout_HotFieldOffsets).
	ID string
}

// generateID generates a random ID string
func generateID() string {
	b := make([]byte, 16)
	_, err := rand.Read(b)
	if err != nil {
		return fallbackID("conn")
	}

	return fmt.Sprintf("%x", b)
}

// GenerateQueueName generates a unique server-assigned queue name.
// Per AMQP 0.9.1 spec, when queue.declare is called with an empty name,
// the server must create a unique generated name. RabbitMQ uses the
// "amq.gen." prefix convention; we follow the same convention for
// client compatibility.
func GenerateQueueName() string {
	b := make([]byte, 16)
	_, err := rand.Read(b)
	if err != nil {
		return fallbackID("amq.gen")
	}
	return "amq.gen." + fmt.Sprintf("%x", b)
}

// GenerateConsumerTag generates a server-assigned, client-visible consumer tag.
//
// AMQP 0-9-1 basic.consume, field consumer-tag: "If this field is empty the
// server will generate a unique tag." RabbitMQ uses the "amq.ctag-" prefix;
// we follow it for client compatibility. The tag goes on the wire in
// basic.consume-ok and on every basic.deliver, so it must be a legal shortstr
// (it is: 9 + 32 ASCII characters).
//
// Uniqueness is 128 bits of crypto/rand, but this function does not know what
// tags a channel already holds; the caller must still check for a collision
// with a client-supplied tag on that channel and re-draw. See
// (*Server).claimConsumerTag in the server package, which does the draw, the
// collision check and the insert inside one channel-mutex critical section.
func GenerateConsumerTag() string {
	b := make([]byte, 16)
	_, err := rand.Read(b)
	if err != nil {
		return fallbackID("amq.ctag")
	}
	return "amq.ctag-" + fmt.Sprintf("%x", b)
}

// consumerIDSeq backs NewConsumerID. A counter, not a random draw: the value
// must be unique by construction, and a monotonic counter proves that without
// relying on entropy quality or on any property of the consumer tag.
var consumerIDSeq atomic.Uint64

// NewConsumerID mints an opaque broker-internal consumer identity (see
// Consumer.ID). Unique for the lifetime of the process by construction, and
// deliberately independent of the client-visible tag, the channel number and
// the connection ID: nothing may parse it, and no client-controlled bytes are
// embedded in it, so no client-supplied tag can ever forge or collide with one.
//
// Never written to the wire and never persisted with meaning across a restart.
func NewConsumerID() string {
	return "cid-" + strconv.FormatUint(consumerIDSeq.Add(1), 36)
}
