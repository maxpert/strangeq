package server

import (
	"context"
	"sync"
	"sync/atomic"
	"time"

	"github.com/maxpert/amqp-go/protocol"
)

// handshakeSlot is one unit of the pre-auth pending-handshake budget.
// Release is idempotent: the slot is returned exactly once, either when
// connection.open-ok has been sent or when handleConnection exits, whichever
// comes first.
type handshakeSlot struct {
	s    *Server
	once sync.Once
}

func (h *handshakeSlot) release() {
	if h == nil {
		return
	}
	h.once.Do(func() { h.s.pendingHandshakes.Add(-1) })
}

// connRuntime holds all server-side per-connection state that cannot live on
// protocol.Connection (which may only be extended in the FrameQueue region).
// One connRuntime exists per accepted
// connection from handleConnection until finishConnection.
type connRuntime struct {
	conn *protocol.Connection
	slot *handshakeSlot

	wg                 sync.WaitGroup // every per-connection goroutine
	deliveryForwarders sync.WaitGroup // joined before draining the delivery fan-in
	torndown           chan struct{}  // closed by finishConnection after cleanupConnection returns

	handshakeDone         atomic.Bool // connection.open-ok sent
	connClosing           atomic.Bool // server sent connection.close, awaiting close-ok
	closeHandshakeStarted atomic.Bool // either side started the connection close handshake
	closeTimer            atomic.Pointer[time.Timer]
	// closeRequested is closed once either side asks to close the connection
	// (the reader saw a client connection.close, or the server sent one). A
	// publish waiting for shard room selects on it: the processor is the only
	// goroutine that answers the close, so it must not wait the close out.
	closeRequested     chan struct{}
	closeRequestedOnce sync.Once
	// closeGrace bounds the busy retries that run through the connection's
	// close request (see capacityWaiter.sleepThroughClose).
	closeGrace closeGrace
	// channelAborts holds, per channel id, the channel's close request: a
	// channel the reader closes when it sees that channel's channel.close, so a
	// burst waiting for shard room on it stops and the close queued behind it
	// can be answered. Only the reader closes or resets an entry, so a close
	// seen before the waiter exists is still seen by it.
	channelAborts sync.Map // uint16 → *channelClose
	// closeCauseRecorded is the once-guard for amqp_connections_closed_by_cause:
	// the first close site to win records the cause; every later site (and a
	// second cause) is silent.
	closeCauseRecorded atomic.Bool

	closingChannels sync.Map     // uint16 → struct{}: server sent channel.close, awaiting close-ok/close
	closingCount    atomic.Int32 // fast-path gate: 0 ⇒ no channel is closing
	// releasedChannelResources makes the first phase of a server-initiated
	// channel close idempotent while the channel identity remains registered
	// for management visibility until close-ok.
	releasedChannelResources sync.Map // uint16 → struct{}
	// An ack worker cannot touch processor-owned PendingMessages. Keep the
	// exact channel instance so a delayed request cannot close a reused ID.
	pendingChannelResourceReleases sync.Map // *protocol.Channel → struct{}
	channelResourceReleaseWake     chan struct{}

	liveGoroutines atomic.Int32 // test observability

	// The delivery fence (fenceDeliveries): fenceFanIn is the running delivery
	// loop's fan-in (nil when none runs) and fenceWaiters the cancel paths
	// and close paths waiting for the loop to pass a deliveryFenceMark.
	// drainWaiters are the basic.cancels waiting for the loop to pass their
	// own mark, sent through the consumer's forwarder (drainConsumerDeliveries).
	// The loop touches them only at its start and exit, in its miss branch and
	// in its idle drain; a delivery never does.
	fenceMu      sync.Mutex
	fenceFanIn   chan<- *protocol.Delivery
	fenceWaiters []chan struct{}
	drainWaiters map[*protocol.Delivery]chan struct{}

	// leaseCtx bounds a reader's blocking publish-lease Reserve:
	// leaseCancel is called by writeLocked's error path, by connection
	// teardown step 3, and by finishConnection, so a dead connection never
	// leaves its reader parked in the limiter.
	leaseCtx    context.Context
	leaseCancel context.CancelFunc

	// rs is the reader goroutine's state (pending hand-off buffer + owed
	// leased-body progress). pending/pendingBytes are reader-owned; owed is
	// ALSO cleared by the processor on a server-initiated channel close
	// (owedMu).
	rs readerState

	// procSeq counts frames the processor has finished (readers use it for
	// the lease-wait stall guard: a wait with queued content but no
	// processor progress for writeTimeout is a wedge).
	procSeq atomic.Int64

	// leasesRevoked is set at teardown step 3: after it, the processor
	// discards header/body frames (releasing their budget + lease) instead
	// of admitting unleased content.
	leasesRevoked atomic.Bool
	// leasesDrainOnce guards the once-only connection-lease drain in
	// cleanupConnection (separate from leasesRevoked: the REVOCATION tells
	// the processor to discard; the DRAIN releases whatever is left).
	leasesDrainOnce sync.Once
}

func (rt *connRuntime) releaseHandshakeSlot() {
	if rt.slot != nil {
		rt.slot.release()
	}
}

func (rt *connRuntime) isChannelClosing(id uint16) bool {
	if rt.closingCount.Load() == 0 {
		return false
	}
	_, ok := rt.closingChannels.Load(id)
	return ok
}

func (rt *connRuntime) markChannelClosing(id uint16) (first bool) {
	if _, loaded := rt.closingChannels.LoadOrStore(id, struct{}{}); loaded {
		return false
	}
	rt.closingCount.Add(1)
	// A channel that starts closing never completes an in-flight leased body:
	// its frames are discarded by the closing gate, so the owed entry must go
	// (else the owed deadline would kill the whole connection).
	rt.rs.clearOwed(id)
	return true
}

func (rt *connRuntime) clearChannelClosing(id uint16) {
	if _, ok := rt.closingChannels.LoadAndDelete(id); ok {
		rt.closingCount.Add(-1)
	}
}

func (rt *connRuntime) markChannelResourcesReleased(id uint16) (first bool) {
	_, loaded := rt.releasedChannelResources.LoadOrStore(id, struct{}{})
	return !loaded
}

func (rt *connRuntime) clearChannelResourcesReleased(id uint16) {
	rt.releasedChannelResources.Delete(id)
}

func (rt *connRuntime) requestChannelResourceRelease(channel *protocol.Channel) {
	rt.pendingChannelResourceReleases.Store(channel, struct{}{})
	select {
	case rt.channelResourceReleaseWake <- struct{}{}:
	default:
	}
}

func (rt *connRuntime) requestClose() { rt.closeRequestedOnce.Do(func() { close(rt.closeRequested) }) }

// channelClose is one channel's close request: requested closes when the
// reader sees the channel's channel.close, and grace bounds the busy retries
// that run through it.
type channelClose struct {
	requested chan struct{}
	grace     closeGrace
}

func (rt *connRuntime) channelAbort(id uint16) *channelClose {
	if c, ok := rt.channelAborts.Load(id); ok {
		return c.(*channelClose)
	}
	c, _ := rt.channelAborts.LoadOrStore(id, &channelClose{requested: make(chan struct{})})
	return c.(*channelClose)
}

// abortChannel ends any wait for room on channel id. Reader goroutine only.
func (rt *connRuntime) abortChannel(id uint16) {
	c := rt.channelAbort(id).requested
	select {
	case <-c:
	default:
		close(c)
	}
}

// resetChannelAbort forgets an earlier close of channel id once the client
// opens it again. Reader goroutine only.
func (rt *connRuntime) resetChannelAbort(id uint16) { rt.channelAborts.Delete(id) }

// channelAbortSignal returns the channel that closes when conn's channel id is
// asked to close, or nil (never ready) for a connection without a runtime.
func (s *Server) channelAbortSignal(conn *protocol.Connection, id uint16) <-chan struct{} {
	if rt, ok := s.runtimes.Load(conn); ok {
		return rt.(*connRuntime).channelAbort(id).requested
	}
	return nil
}

// closeSignal returns the channel that closes when conn is asked to close, or
// nil (never ready) for a connection without a runtime.
func (s *Server) closeSignal(conn *protocol.Connection) <-chan struct{} {
	if rt, ok := s.runtimes.Load(conn); ok {
		return rt.(*connRuntime).closeRequested
	}
	return nil
}

// newConnRuntime creates and registers the runtime for c (handleConnection path).
func (s *Server) newConnRuntime(c *protocol.Connection, slot *handshakeSlot) *connRuntime {
	rt := &connRuntime{
		conn: c, slot: slot, torndown: make(chan struct{}), closeRequested: make(chan struct{}),
		channelResourceReleaseWake: make(chan struct{}, 1),
	}
	rt.leaseCtx, rt.leaseCancel = context.WithCancel(context.Background())
	s.runtimes.Store(c, rt)
	return rt
}

// runtimeFor returns the runtime for c, creating it lazily so existing unit
// tests that build a bare protocol.NewConnection(pipe) and call handlers
// directly keep working. Hot-path code fetches rt once at goroutine start and
// passes it down; only error paths call runtimeFor.
func (s *Server) runtimeFor(c *protocol.Connection) *connRuntime {
	if rt, ok := s.runtimes.Load(c); ok {
		return rt.(*connRuntime)
	}
	rt, _ := s.runtimes.LoadOrStore(c, newBareConnRuntime(c))
	return rt.(*connRuntime)
}

func newBareConnRuntime(c *protocol.Connection) *connRuntime {
	rt := &connRuntime{
		conn: c, torndown: make(chan struct{}), closeRequested: make(chan struct{}),
		channelResourceReleaseWake: make(chan struct{}, 1),
	}
	rt.leaseCtx, rt.leaseCancel = context.WithCancel(context.Background())
	return rt
}
