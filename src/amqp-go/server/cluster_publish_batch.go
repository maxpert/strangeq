package server

import (
	"context"
	"errors"
	"fmt"
	"math/bits"
	"sync/atomic"
	"time"

	"github.com/maxpert/amqp-go/broker"
	"github.com/maxpert/amqp-go/interfaces"
	"github.com/maxpert/amqp-go/internal/cluster"
	"github.com/maxpert/amqp-go/internal/clusterqueue"
	"github.com/maxpert/amqp-go/internal/stagetrace"
	"github.com/maxpert/amqp-go/protocol"
)

type clusterPublishItem struct {
	message *protocol.Message
	header  []byte
	lease   protocol.PublishLeaseToken
	channel *protocol.Channel
	tag     uint64
	started time.Time
	// pooledBody: message.Body is a pooled frame payload the burst alone holds.
	pooledBody bool
	// trace is the item's stage trace while it waits for its batch to close.
	trace *stagetrace.Trace
}

// batchTrace is the stage trace a batch carries from closing to its confirm:
// the first sampled item's. The other sampled items of the batch are dropped
// unrecorded, since every later stage is the batch's.
type batchTrace struct {
	t       *stagetrace.Trace
	index   int
	tag     uint64
	channel *protocol.Channel
}

// The connection's frame processor owns the burst through synchronous apply
// and any wire outcome. A staged item retains its original publish lease.
type clusterPublishBurst struct {
	server      *Server
	broker      *ClusterBroker
	conn        *protocol.Connection
	channelID   uint16
	wireBytes   int
	items       []clusterPublishItem
	allowGather bool
	gatherTimer *time.Timer
	gatherReady <-chan time.Time
	gatherUntil time.Time
	parkGate    *clusterParkGate
	// publisher is the channel's enqueuer, set by flushFrom. resolve is the
	// budget the whole burst shares for resolving uncertain publishes.
	publisher *protocol.PublisherIdentity
	resolve   resolveState
	// window holds the batches this connection has issued and not yet settled.
	// The connection's own burst owns it. A batch in the window is a detached
	// burst whose flight says where it went.
	window *clusterPublishWindow
	flight clusterFlight
	// reserved* is the share of the queue's depth this burst holds in the
	// depth tracker while it is in flight.
	reservedQueue    string
	reservedMessages int
	reservedBytes    int
	// pre is a route the issuing step already read, for the synchronous path
	// to use instead of reading it again.
	pre *burstRoute
	// traced is the stage trace of the batch in flight.
	traced batchTrace
}

const clusterPublishGatherDelay = 350 * time.Microsecond

// clusterPublishHoldMax bounds how long a burst waits behind batches in flight.
// A completion normally releases it first.
const clusterPublishHoldMax = 5 * time.Millisecond

func (p *clusterPublishBurst) gatherSignal() <-chan time.Time {
	if p == nil {
		return nil
	}
	return p.gatherReady
}

// waitAtIdle lets a second wave of small, compatible frames arrive without
// splitting the confirm window into two durable submissions. A burst can
// wait only once. Existing record, byte and protocol barriers still apply.
func (p *clusterPublishBurst) waitAtIdle() bool {
	delay := clusterPublishGatherDelay
	if p.heldBehindWindow() {
		delay = p.broker.publishHoldMax
	} else if !p.allowGather || len(p.items) < 16 || len(p.items) == clusterqueue.MaxPublishBatchMessages ||
		p.wireBytes > 128<<10 {
		return false
	}
	if !p.gatherUntil.IsZero() {
		return p.gatherReady != nil && time.Now().Before(p.gatherUntil)
	}
	p.gatherUntil = time.Now().Add(delay)
	if p.gatherTimer == nil {
		p.gatherTimer = time.NewTimer(time.Until(p.gatherUntil))
	} else {
		p.gatherTimer.Reset(time.Until(p.gatherUntil))
	}
	p.gatherReady = p.gatherTimer.C
	return true
}

// clusterPublishHoldBytes is how many wire bytes a connection's window holds
// before a partial burst waits behind it. Under it a burst goes out at once, so
// a publisher slower than one commit per message is pipelined: each message
// rides the leader's next journal frame instead of waiting for the reply of the
// batch ahead of it, which made the path stop-and-wait at about 1.5 commit
// times per message. 64 KiB is one large message, or a commit's worth of small
// ones at a few thousand a second.
const clusterPublishHoldBytes = 64 << 10

// heldBehindWindow reports that a partial burst should wait for the batches
// already in flight instead of going out at once: a small batch costs a journal
// record of its own, and the synchronous path never sent one while it waited
// for a reply. The burst goes out on the next completion, when it is full, or
// after clusterPublishHoldMax. The hold is far longer than the gather delay on
// purpose: a producer slower than 350 us per message (a 64 KiB, 10-producer workload sends one
// per 370 us per connection) would send one-message batches under that delay,
// where the synchronous path batched everything that arrived during the sync.
// A burst is held only while the window carries clusterPublishHoldBytes.
func (p *clusterPublishBurst) heldBehindWindow() bool {
	n := len(p.items)
	return n > 0 && p.window.inFlightBytes() >= clusterPublishHoldBytes && n < clusterqueue.MaxPublishBatchMessages &&
		p.wireBytes+p.wireBytes/n <= clusterqueue.MaxPublishBatchBytes
}

func (p *clusterPublishBurst) continues(frame *protocol.Frame) bool {
	if len(p.items) == 0 {
		return true
	}
	if frame.Channel != p.channelID {
		return false
	}
	switch frame.Type {
	case protocol.FrameHeader, protocol.FrameBody:
		return true
	case protocol.FrameMethod:
		class, method, ok := methodIDs(frame)
		return ok && class == 60 && method == protocol.BasicPublish
	default:
		return false
	}
}

func (p *clusterPublishBurst) prepare(channelID uint16, message *protocol.Message) ([]byte, error) {
	var header []byte
	var recordBytes int
	remaining := clusterqueue.MaxPublishBatchBytes - 4 - len(message.Body)
	if message.Expiration == "" && remaining > 0 {
		envelope, err := encodeClusterMessageHeader(message)
		if err == nil && len(envelope) <= remaining {
			header = envelope
			recordBytes = 4 + len(header) + len(message.Body)
		}
	}
	if len(p.items) > 0 {
		first := p.items[0].message
		if header == nil || p.channelID != channelID || first.Exchange != message.Exchange || first.RoutingKey != message.RoutingKey ||
			len(p.items) == clusterqueue.MaxPublishBatchMessages || p.wireBytes+recordBytes > clusterqueue.MaxPublishBatchBytes {
			if header == nil {
				return nil, p.flush()
			}
			if err := p.issue(); err != nil {
				return nil, err
			}
		}
	}
	if header == nil {
		// A message that cannot join a batch is published on its own, behind
		// every batch already issued.
		return nil, p.window.drain(p.conn)
	}
	return header, nil
}

func (p *clusterPublishBurst) add(channelID uint16, item clusterPublishItem) {
	p.channelID = channelID
	p.wireBytes += 4 + len(item.header) + len(item.message.Body)
	p.items = append(p.items, item)
}

func (p *clusterPublishBurst) resetGather() {
	if p.gatherReady != nil {
		p.gatherTimer.Stop()
		p.gatherReady = nil
	}
	p.gatherUntil = time.Time{}
}

// releaseDepth gives back what the burst reserved in the depth tracker.
func (p *clusterPublishBurst) releaseDepth() {
	if p.reservedMessages > 0 {
		p.broker.depth.unreserve(p.reservedQueue, p.reservedMessages, p.reservedBytes)
		p.reservedMessages, p.reservedBytes = 0, 0
	}
}

// discard ends every staged item. It is each item's last-read point: the
// burst encoded, routed and answered it (retries and fanout re-encode from the
// body before this), so a pooled body is retired.
func (p *clusterPublishBurst) discard() {
	p.releaseDepth()
	p.resetGather()
	p.pre = nil
	p.dropTrace()
	for _, item := range p.items {
		item.lease.ServerFinish()
		if item.pooledBody {
			protocol.ReleaseBody(item.message.Body)
			item.message.Body = nil
		}
	}
	clear(p.items)
	p.items = p.items[:0]
	p.wireBytes = 0
}

func (s *Server) flushClusterPublishes(rt *connRuntime, p *clusterPublishBurst) bool {
	if p == nil || len(p.items) == 0 {
		return false
	}
	channelID := p.channelID
	if err := p.issue(); err != nil {
		return s.handleFrameError(rt, frameCtx{channel: channelID, classID: 60, methodID: protocol.BasicPublish}, err, true)
	}
	return false
}

func (p *clusterPublishBurst) finish(index int, outcome error) error {
	item := p.items[index]
	return p.server.finishPublish(p.conn, p.channelID, item.message, item.channel, item.tag, item.started, false, outcome)
}

// A shared routing or submission failure affects every uncompleted item in
// the burst. Recoverable failures must settle all their confirm tags before a
// later publish can advance the contiguous frontier. Never resubmit these items.
func (p *clusterPublishBurst) finishRemaining(start int, outcome error) error {
	for i := start; i < len(p.items); i++ {
		if err := p.finish(i, outcome); err != nil {
			return err
		}
	}
	return nil
}

// connWaiter bounds a connection's wait for shard room. Cluster acks queue
// behind the connection's frame processor, so a connection that consumes
// cannot wait without waiting on itself; it gets an expired deadline and its
// publishes are nacked at once.
func (s *Server) connWaiter(conn *protocol.Connection) *capacityWaiter {
	var closing <-chan struct{}
	var grace *closeGrace
	if rt, ok := s.runtimes.Load(conn); ok {
		closing, grace = rt.(*connRuntime).closeRequested, &rt.(*connRuntime).closeGrace
	}
	if conn.HasActiveConsumer() {
		return &capacityWaiter{deadline: time.Now(), closed: conn.Done, closing: closing, resolveBudget: clusterRPCDeadline}
	}
	w := newCapacityWaiter(conn.Done)
	w.abort, w.abortGrace = closing, grace
	w.closed, w.closing = conn.Done, closing
	return w
}

func (p *clusterPublishBurst) waiter() *capacityWaiter {
	w := p.server.connWaiter(p.conn)
	if rt, ok := p.server.runtimes.Load(p.conn); ok {
		c := rt.(*connRuntime).channelAbort(p.channelID)
		w.channelAbort, w.channelAbortGrace = c.requested, &c.grace
	}
	w.resolve = &p.resolve
	if w.done != nil {
		w.beforeWait = p.armReaderGate
	}
	return w
}

// armReaderGate holds the reader while this burst waits for room, so the
// socket backs up instead of filling the pending buffer and the global lease
// budget. The release wakes the parked reader, which clears the gate at once.
func (p *clusterPublishBurst) armReaderGate() {
	if p.parkGate != nil {
		return
	}
	if p.conn.DepthBackpressure.Load() {
		// The previous park released but the reader has not cleared its gate
		// yet; park that gate again instead of leaving the reader ungated.
		if gate, ok := p.conn.DepthGateValue().(*clusterParkGate); ok {
			gate.parked.Store(true)
			p.parkGate = gate
		}
		return
	}
	gate := &clusterParkGate{released: make(chan struct{}, 1)}
	gate.parked.Store(true)
	p.parkGate = gate
	p.conn.SetDepthGate(gate)
	p.server.depthGatedNow.Add(1)
}

func (p *clusterPublishBurst) releaseReaderGate() {
	if p.parkGate != nil {
		p.parkGate.release()
		p.parkGate = nil
	}
}

// clusterParkGate is held by the burst that armed it, which alone releases it,
// so the reader parked on it waits for the release instead of polling.
type clusterParkGate struct {
	parked atomic.Bool
	// released holds one wake for the parked reader. A wake left over from an
	// earlier release only makes the reader recheck parked.
	released chan struct{}
}

func (g *clusterParkGate) AtHighWaterMark() bool { return g.parked.Load() }

// Wake is the release's one-slot channel. A release after the reader checked
// parked leaves its wake in the slot. Only the release opens the gate.
func (g *clusterParkGate) Wake() (<-chan struct{}, time.Duration) { return g.released, 0 }

func (g *clusterParkGate) release() {
	g.parked.Store(false)
	select {
	case g.released <- struct{}{}:
	default:
	}
}

func (p *clusterPublishBurst) flushSingles(start int) error {
	for i := start; i < len(p.items); i++ {
		item := p.items[i]
		wait := p.waiter()
		p.closeTrace(i, i+1)
		wait.trace = p.traced.t
		gated, outcome := p.broker.publishMessageDepth(
			item.message.Exchange, item.message.RoutingKey, item.message, item.header, wait, p.publisher)
		wait.trace.Mark(stagetrace.Replied)
		if gated != "" {
			p.server.armClusterDepthGate(p.conn, p.broker, gated)
		}
		if errors.Is(outcome, errCapacityWaitAborted) {
			return nil
		}
		if outcome == nil {
			p.settleTrace(i, 1)
		} else {
			p.dropTrace()
		}
		if err := p.finish(i, outcome); err != nil {
			return err
		}
	}
	return nil
}

// finishCommitted confirms items[start:start+count]. A reply that carries the
// queue's depth (queue non-empty) may gate a synchronous publisher's reader.
// An ordered publisher reserves its next burst against that depth instead.
func (p *clusterPublishBurst) finishCommitted(start, count int, queue string, depth clusterqueue.QueueInfo) error {
	if queue != "" && p.broker.depth.observePublish(queue, depth, p.wireBytes*count/len(p.items), count) {
		if p.reservedMessages == 0 {
			p.server.armClusterDepthGate(p.conn, p.broker, queue)
		}
	}
	p.settleTrace(start, count)
	var channel *protocol.Channel
	var frontier uint64
	for _, item := range p.items[start : start+count] {
		if err := p.server.finishPublish(p.conn, p.channelID, item.message, item.channel, item.tag, item.started, true, nil); err != nil {
			return err
		}
		if item.tag != 0 {
			channel = item.channel
			frontier = channel.MarkConfirmTagDurable(item.tag)
		}
	}
	if channel == nil {
		return nil
	}
	channel.AdvanceConfirmDurable(frontier)
	if len(p.conn.FrameQueue) == 0 {
		return p.server.flushChannelConfirms(p.conn, channel)
	}
	p.conn.WakeConfirmFlusher()
	return nil
}

// closeTrace takes the batch's trace from items[start:end] as the batch
// closes. A batch resubmitted after a refusal keeps the trace it closed with.
func (p *clusterPublishBurst) closeTrace(start, end int) {
	if p.traced.t != nil {
		return
	}
	for i := start; i < end; i++ {
		t := p.items[i].trace
		if t == nil {
			continue
		}
		p.items[i].trace = nil
		if p.traced.t != nil {
			continue
		}
		t.Mark(stagetrace.Closed)
		t.Set(stagetrace.BatchMessages, int64(end-start))
		t.Set(stagetrace.BatchBytes, int64(p.wireBytes*(end-start)/len(p.items)))
		p.traced = batchTrace{t: t, index: i, tag: p.items[i].tag, channel: p.items[i].channel}
	}
}

// settleTrace hands the batch's trace to its channel's confirm waiters once
// items[start:start+count], which hold it, committed. A publish without a
// confirm ends here.
func (p *clusterPublishBurst) settleTrace(start, count int) {
	tr := p.traced
	if tr.t == nil || tr.index < start || tr.index >= start+count {
		return
	}
	p.traced = batchTrace{}
	tr.t.Mark(stagetrace.Settled)
	if tr.tag == 0 {
		tr.t.Release()
		return
	}
	tr.channel.ConfirmTraces.Wait(tr.t, tr.tag)
}

// dropTrace lets go of the trace of a batch that will not settle.
func (p *clusterPublishBurst) dropTrace() {
	p.traced.t.Abandon()
	p.traced = batchTrace{}
}

func (p *clusterPublishBurst) finishUnroutable(start int) error {
	for i := start; i < len(p.items); i++ {
		item := p.items[i]
		var outcome error
		if item.message.Mandatory {
			outcome = broker.ErrNoRoute
		}
		if err := p.finish(i, outcome); err != nil {
			return err
		}
	}
	return nil
}

// flush publishes the burst and settles it, and every batch issued before it,
// before it returns.
func (p *clusterPublishBurst) flush() error {
	if p == nil {
		return nil
	}
	if err := p.window.drain(p.conn); err != nil {
		return err
	}
	if len(p.items) == 0 {
		return nil
	}
	defer p.discard()
	defer p.releaseReaderGate()
	if p.conn.Closed.Load() {
		return nil
	}
	return p.flushFrom(0)
}

type publishRetry uint8

const (
	retryNone publishRetry = iota
	retryCapacity
	retryBusy
	// retryResolved resubmits the suffix at once, under fresh sequences, after
	// its uncertain attempt was resolved or refused before the log.
	retryResolved
)

// flushFrom publishes items[start:]. A full shard or a proposal rejected before
// the log holds the uncommitted suffix and submits it again. A committed record
// is never sent twice.
func (p *clusterPublishBurst) flushFrom(start int) error {
	p.publisher = clusterPublisherFor(p.conn, p.channelID)
	p.resolve = resolveState{}
	return p.publishFrom(start, p.waiter(), busyBackoff{})
}

func (p *clusterPublishBurst) publishFrom(start int, wait *capacityWaiter, busy busyBackoff) error {
	for start < len(p.items) {
		if len(p.items)-start == 1 {
			return p.flushSingles(start)
		}
		committed, retry, err := p.submitRemaining(start, wait)
		if err != nil {
			return err
		}
		start += committed
		if retry == retryBusy {
			if err := busy.wait(wait); err != nil {
				return p.waitFailed(start, err)
			}
		}
		if retry == retryNone {
			return nil
		}
	}
	return nil
}

// waitFailed settles the uncommitted suffix after its wait ended. A closed
// connection has nobody left to confirm to.
func (p *clusterPublishBurst) waitFailed(start int, err error) error {
	if errors.Is(err, errCapacityWaitAborted) {
		return nil
	}
	return p.finishRemaining(start, err)
}

// routeKind says where a burst goes.
type routeKind uint8

const (
	routeOne     routeKind = iota // a single queue
	routeNone                     // no queue: unroutable
	routeFanout                   // several queues
	routeSingles                  // headers exchange, routed per message
	routeFailed                   // the route could not be read
)

type burstRoute struct {
	kind    routeKind
	target  clusterTarget
	targets []clusterTarget
	err     error
}

// routeBurst reads where items[start:] go, from the first item.
func (p *clusterPublishBurst) routeBurst(start int) burstRoute {
	if r := p.pre; r != nil && start == 0 {
		p.pre = nil
		return *r
	}
	first := p.items[start].message
	if first.Exchange == "" {
		if first.RoutingKey == "" {
			return burstRoute{kind: routeNone}
		}
		return burstRoute{kind: routeOne, target: clusterTarget{Queue: first.RoutingKey}}
	}
	routeCtx := p.broker.rpc.context()
	reply, err := p.broker.describeForPublish(routeCtx, first.Exchange)
	if err != nil {
		return burstRoute{kind: routeFailed, err: err}
	}
	if reply.Exchange.Internal {
		return burstRoute{kind: routeFailed, err: broker.ExchangeInternalError(first.Exchange)}
	}
	if reply.Exchange.Type == "headers" {
		return burstRoute{kind: routeSingles}
	}
	var targets []clusterTarget
	if len(reply.Exchange.ExchangeBindings) == 0 && alternateExchangeName(reply.Exchange.Arguments) == "" {
		targets, err = routeClusterExchange(reply.Exchange, first.RoutingKey, first.Headers)
		if err != nil {
			return burstRoute{kind: routeFailed, err: err}
		}
	} else {
		var perMessage bool
		targets, perMessage, err = p.routeClusterBurstExchange(routeCtx, reply.Exchange, first.RoutingKey, first.Headers)
		if err != nil {
			return burstRoute{kind: routeFailed, err: err}
		}
		if perMessage {
			return burstRoute{kind: routeSingles}
		}
	}
	switch len(targets) {
	case 0:
		return burstRoute{kind: routeNone}
	case 1:
		return burstRoute{kind: routeOne, target: targets[0]}
	}
	return burstRoute{kind: routeFanout, targets: targets}
}

// routeClusterBurstExchange resolves exchange-to-exchange bindings and
// alternate-exchange fallback from an already-described entry exchange,
// matching ClusterBroker.route. It reports perMessage=true if routing reaches a
// headers exchange so the burst falls back to per-message routing.
func (p *clusterPublishBurst) routeClusterBurstExchange(
	ctx context.Context,
	entry clusterExchange,
	key string,
	headers map[string]interface{},
) ([]clusterTarget, bool, error) {
	visited := make(map[string]struct{})
	seen := make(map[clusterTarget]struct{})
	targets := make([]clusterTarget, 0)
	perMessage, err := p.collectBurstTargets(ctx, entry, key, headers, visited, seen, &targets)
	if err != nil || perMessage {
		return nil, perMessage, err
	}
	cur := entry
	for len(targets) == 0 {
		ae := alternateExchangeName(cur.Arguments)
		if ae == "" {
			break
		}
		if _, already := visited[ae]; already {
			break
		}
		aeReply, err := p.broker.describeForPublish(ctx, ae)
		if errors.Is(err, interfaces.ErrExchangeNotFound) {
			break
		}
		if err != nil {
			return nil, false, err
		}
		if aeReply.Exchange.Type == "headers" {
			return nil, true, nil
		}
		perMessage, err := p.collectBurstTargets(ctx, aeReply.Exchange, key, headers, visited, seen, &targets)
		if err != nil || perMessage {
			return nil, perMessage, err
		}
		cur = aeReply.Exchange
	}
	return targets, false, nil
}

func (p *clusterPublishBurst) collectBurstTargets(
	ctx context.Context,
	ex clusterExchange,
	key string,
	headers map[string]interface{},
	visited map[string]struct{},
	seen map[clusterTarget]struct{},
	targets *[]clusterTarget,
) (bool, error) {
	if _, ok := visited[ex.Name]; ok {
		return false, nil
	}
	visited[ex.Name] = struct{}{}

	for _, binding := range ex.Bindings {
		match, err := matchClusterBinding(ex.Type, binding.Key, binding.Arguments, key, headers)
		if err != nil {
			return false, err
		}
		if _, ok := seen[binding.Target]; match && !ok {
			seen[binding.Target] = struct{}{}
			*targets = append(*targets, binding.Target)
		}
	}

	var staleEx []clusterTarget
	for _, eb := range ex.ExchangeBindings {
		match, err := matchClusterBinding(ex.Type, eb.Key, eb.Arguments, key, headers)
		if err != nil {
			return false, err
		}
		if !match {
			continue
		}
		if _, ok := visited[eb.Destination]; ok {
			continue
		}
		// As in ClusterBroker.collectClusterTargets: missing here is always a fenced answer.
		destReply, err := p.broker.describeForPublish(ctx, eb.Destination)
		if errors.Is(err, interfaces.ErrExchangeNotFound) {
			staleEx = append(staleEx, clusterTarget{Queue: eb.Destination, Incarnation: 1})
			continue
		}
		if err != nil {
			return false, err
		}
		if destReply.Exchange.Type == "headers" {
			return true, nil
		}
		perMessage, err := p.collectBurstTargets(ctx, destReply.Exchange, key, headers, visited, seen, targets)
		if err != nil || perMessage {
			return perMessage, err
		}
	}
	if len(staleEx) > 0 {
		_, _ = p.broker.exchange(ctx, ex.Name, clusterExchangeCommand{Kind: exchangePruneEx, Prune: staleEx})
	}
	return false, nil
}

// submitRemaining makes one attempt for items[start:]. It reports how many
// items committed and whether the rest should be submitted again.
func (p *clusterPublishBurst) submitRemaining(start int, wait *capacityWaiter) (int, publishRetry, error) {
	first := p.items[start].message
	route := p.routeBurst(start)
	switch route.kind {
	case routeFailed:
		return 0, retryNone, p.finishRemaining(start, route.err)
	case routeSingles:
		return 0, retryNone, p.flushSingles(start)
	case routeNone:
		return 0, retryNone, p.finishUnroutable(start)
	case routeFanout:
		return 0, retryNone, p.submitFanout(start, route.targets)
	}
	target := route.target
	p.closeTrace(start, len(p.items))

	var records [clusterqueue.MaxPublishBatchMessages]clusterqueue.PublishRecord
	pending := p.items[start:]
	for i, item := range pending {
		records[i] = p.broker.publishRecord(item.header, item.message.Body)
	}
	res := p.submitTarget(target, records[:len(pending)], wait)
	if res.published > 0 {
		if err := p.finishCommitted(start, res.published, res.queue, res.depth); err != nil {
			return res.published, retryNone, err
		}
	}
	switch {
	case res.abort:
		return res.published, retryNone, nil
	case res.fail != nil:
		return res.published, retryNone, p.finishRemaining(start+res.published, targetFailure(route.target.Queue, res.fail))
	case res.stale:
		p.pruneStale(first.Exchange, target)
		return res.published, retryNone, p.finishUnroutable(start + res.published)
	}
	return res.published, res.retry, nil
}

// targetResult is one attempt on one target. The first published items of the
// attempt are stored. What happens to the rest depends on the other fields: fail
// is their outcome, stale means the target no longer exists and the rest is
// dropped, abort means the connection is closing and nobody is left to confirm
// to, and retry asks for another attempt at the rest. queue and depth carry
// the reply's depth when the reply is one the depth gate may use.
type targetResult struct {
	published int
	queue     string
	depth     clusterqueue.QueueInfo
	retry     publishRetry
	fail      error
	stale     bool
	abort     bool
}

// errPublishTargetFailed marks a publish a target queue failed to store for a
// reason finishPublish has no outcome of its own for (a length limit, an
// unavailable or unresolved shard, a closing connection have theirs).
// RabbitMQ answers a queue's rejection of a publish with basic.nack to a
// confirm-mode publisher and keeps the channel open (rabbit_channel.erl
// handle_queue_actions/2: {rejected, ...} goes to record_rejects, then
// send_nacks); the queues that stored the message keep it.
var errPublishTargetFailed = errors.New("target queue failed to store the message")

// targetFailure is err, queue's failure to store a publish, as the publish's
// outcome.
func targetFailure(queue string, err error) error {
	if err == nil || errors.Is(err, errPublishTargetFailed) || errors.Is(err, broker.ErrMaxLengthExceeded) ||
		errors.Is(err, cluster.ErrUnavailable) || errors.Is(err, cluster.ErrUncertain) || errors.Is(err, errCapacityWaitAborted) {
		return err
	}
	return fmt.Errorf("%w: queue '%s': %w", errPublishTargetFailed, queue, err)
}

func abortOr(err error) targetResult {
	if errors.Is(err, errCapacityWaitAborted) {
		return targetResult{abort: true}
	}
	return targetResult{fail: err}
}

// submitTarget makes one attempt to publish records, the burst's next items, to a
// single target as one batch under its own tag. It settles nothing: the caller
// confirms or nacks according to the result.
func (p *clusterPublishBurst) submitTarget(target clusterTarget, records []clusterqueue.PublishRecord, wait *capacityWaiter) targetResult {
	key := p.broker.capacityKey(target.Queue)
	probe, err := p.broker.capacity.admit(wait, key)
	if err != nil {
		return abortOr(err)
	}
	n := len(records)
	started := time.Now()
	tag := nextPublishTag(p.publisher, n)
	wire, err := p.broker.submitPublishBatch(stagetrace.WithTrace(p.broker.rpc.context(), p.traced.t), target, records, tag)
	p.traced.t.Mark(stagetrace.Replied)
	return p.targetOutcome(target, key, probe, tag, n, started, wire, err, wait)
}

// targetOutcome reads the answer to a batch of n records submitted under tag:
// wire and err are what the submission returned. started is when it began.
func (p *clusterPublishBurst) targetOutcome(target clusterTarget, key string, probe bool, tag clusterqueue.PublishTag, n int,
	started time.Time, wire []byte, err error, wait *capacityWaiter) targetResult {
	wait.reachedShard(err)
	if err != nil {
		if isBusy(err) {
			p.broker.capacity.refused(key, probe, true)
			return targetResult{retry: retryBusy}
		}
		p.broker.capacity.released(key, probe)
		switch {
		case tag.Tracked() && errors.Is(err, cluster.ErrUncertain):
			return p.resolveUncertain(wait, target, tag, n)
		case tag.Tracked() && errors.Is(err, cluster.ErrUnavailable):
			if werr := wait.waitUnavailable(started); werr != nil {
				if errors.Is(werr, errResolveBudgetSpent) {
					return targetResult{fail: err}
				}
				return abortOr(werr)
			}
			p.broker.publishHeldRetries.Add(1)
			return targetResult{retry: retryResolved}
		}
		return targetResult{fail: err}
	}
	result, err := clusterqueue.DecodeResponse(wire)
	if err != nil {
		p.broker.capacity.released(key, probe)
		return targetResult{fail: err}
	}
	outcome := result.Err()
	switch {
	case outcome == nil && result.Count == uint64(n):
	case (errors.Is(outcome, clusterqueue.ErrCapacity) || errors.Is(outcome, clusterqueue.ErrIDsExhausted) || errors.Is(outcome, clusterqueue.ErrMaxLength)) && result.Count < uint64(n):
	case outcome != nil && result.Count == 0:
	default:
		p.broker.capacity.released(key, probe)
		return targetResult{fail: fmt.Errorf("invalid cluster publish batch outcome (count %d)", result.Count)}
	}
	res := targetResult{published: int(result.Count), queue: target.Queue, depth: result.Queue}
	switch {
	case errors.Is(outcome, clusterqueue.ErrCapacity):
		p.broker.capacity.refused(key, probe, false)
	case errors.Is(outcome, clusterqueue.ErrPublishOrder):
		p.broker.capacity.released(key, probe)
	default:
		p.broker.capacity.accepted(key)
	}
	switch {
	case outcome == nil:
	case errors.Is(outcome, clusterqueue.ErrQueueNotFound), errors.Is(outcome, clusterqueue.ErrQueueIncarnation):
		res.stale = true
	case errors.Is(outcome, clusterqueue.ErrCapacity):
		res.retry = retryCapacity
	case errors.Is(outcome, clusterqueue.ErrPublishOrder):
		// The batch's predecessor was not stored, so it marked nothing. The
		// predecessor is settled first, so the batch goes again behind it.
		res.retry = retryResolved
	case errors.Is(outcome, clusterqueue.ErrMaxLength):
		res.fail = broker.ErrMaxLengthExceeded
	default:
		res.fail = outcome
	}
	return res
}

// pruneStale removes a binding whose queue incarnation is gone. It names the
// exact incarnation, so a concurrent redeclaration is safe.
func (p *clusterPublishBurst) pruneStale(exchange string, target clusterTarget) {
	if exchange == "" {
		return
	}
	ctx, cancel := clusterContext()
	defer cancel()
	_, _ = p.broker.exchange(ctx, exchange, clusterExchangeCommand{Kind: exchangePrune, Prune: []clusterTarget{target}})
}

// resolveUncertain settles an attempt of n items whose outcome is unknown. Its
// fence reports which were stored, and a stored prefix counts as published. The
// machine stores a prefix of a batch, so any other answer is a broken contract:
// the prefix stands and the rest is unresolved. An unstored suffix is submitted
// again under fresh sequences.
func (p *clusterPublishBurst) resolveUncertain(wait *capacityWaiter, target clusterTarget, tag clusterqueue.PublishTag, n int) targetResult {
	mask, err := p.broker.resolvePublishes(wait, target, tag, n)
	if err != nil {
		return abortOr(err)
	}
	stored := min(bits.TrailingZeros64(^mask), n)
	switch {
	case stored == n:
		return targetResult{published: stored}
	case mask>>stored != 0:
		return targetResult{published: stored, fail: p.broker.unresolved()}
	}
	return targetResult{published: stored, retry: retryResolved}
}
