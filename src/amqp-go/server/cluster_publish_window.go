package server

import (
	"context"
	"sync/atomic"
	"time"

	"github.com/maxpert/amqp-go/internal/clusterqueue"
	"github.com/maxpert/amqp-go/internal/stagetrace"
	"github.com/maxpert/amqp-go/protocol"
)

// The publish window lets one connection keep several batches in flight. A
// batch is issued through SubmitOrdered, which returns once the leader has
// accepted it, so batches reach the log in issue order. The connection's frame
// processor settles them in issue order too, as each one's reply arrives, so
// confirms keep their usual contiguous frontier.
//
// Order across a refusal comes from the batch's predecessor tag (PublishTag.P):
// a batch names the last sequence of the same channel's previous unsettled
// batch to the same queue, and the machine refuses it whole while that
// sequence is not stored. A refused batch marks nothing, so it is sent again
// behind its predecessor, which settles first.
//
// Everything that is not the plain case goes through the synchronous path: a
// full shard, a refusal before the log, a fanout. That path first settles the
// whole window, so it never overtakes an issued batch. A single message is the
// plain case: a slow publisher's messages are pipelined, as a RabbitMQ quorum
// queue pipelines each publish to its leader, instead of waiting one commit
// each.

const (
	// clusterWindowBatches is the most batches one connection keeps in flight.
	clusterWindowBatches = 16
	// clusterWindowBytes is the most wire bytes they hold together.
	clusterWindowBytes = 16 << 20
	// clusterWindowSequences bounds the channel's sequences from the oldest
	// unsettled batch to the newest, so a fence of the oldest still lands in the
	// machine's dedup window of 1024. Sequences the synchronous path takes
	// while it repairs a batch count too, since they come from the same counter.
	clusterWindowSequences = 1024
)

// clusterOrderedSubmitter proposes in call order. SubmitOrdered returns after
// the leader accepted the entry, so a later call is ordered behind it. An error
// means nothing was proposed. A wait error is cluster.ErrUncertain unless the
// leader reported a refusal before the log.
type clusterOrderedSubmitter interface {
	SubmitOrdered(ctx context.Context, queue string, data []byte) (wait func(context.Context) ([]byte, error), err error)
}

// publishWindowLimit is how many batches a connection may keep in flight: 1
// unless the cluster can submit in order and doesn't commit locally.
func (b *ClusterBroker) publishWindowLimit() int {
	if b == nil {
		return 1
	}
	if _, ok := b.cluster.(clusterOrderedSubmitter); !ok {
		return 1
	}
	if b.commitsLocally() {
		return 1
	}
	return clusterWindowBatches
}

// commitsLocally reports a lone process-durability node, whose commits wait
// for no sync and no peer. A window there has nothing to overlap and only adds
// a goroutine, a wakeup and smaller batches per command.
func (b *ClusterBroker) commitsLocally() bool { return b.ownedPublisher() != nil }

// clusterFlight is where an issued batch went and, once done is closed, what
// came back.
type clusterFlight struct {
	target  clusterTarget
	key     string
	tag     clusterqueue.PublishTag
	started time.Time
	data    []byte
	err     error
	done    chan struct{}
}

// clusterPublishWindow is a connection's issued batches, oldest first. Only the
// connection's frame processor touches it, apart from the goroutines that wait
// for replies and close their flight's done.
type clusterPublishWindow struct {
	entries []*clusterPublishBurst
	bytes   int
	wake    chan struct{}
	ctx     context.Context
	cancel  context.CancelFunc
	spare   []*clusterPublishBurst
}

func newClusterPublishWindow() *clusterPublishWindow {
	ctx, cancel := context.WithCancel(context.Background())
	return &clusterPublishWindow{wake: make(chan struct{}, 1), ctx: ctx, cancel: cancel}
}

// completed signals that a batch may be ready to settle.
func (p *clusterPublishBurst) completed() <-chan struct{} {
	if p == nil || p.window == nil {
		return nil
	}
	return p.window.wake
}

// closeWindow drops the window when the connection's frame processor ends.
func (p *clusterPublishBurst) closeWindow() {
	if p != nil {
		p.window.abandon()
	}
}

func (w *clusterPublishWindow) pending() int {
	if w == nil {
		return 0
	}
	return len(w.entries)
}

// inFlightBytes is the wire bytes of the issued, unsettled batches.
func (w *clusterPublishWindow) inFlightBytes() int {
	if w == nil {
		return 0
	}
	return w.bytes
}

// predecessor is the last sequence of the newest unsettled batch of this
// channel to the queue, or 0.
func (w *clusterPublishWindow) predecessor(pub *protocol.PublisherIdentity, queue string) uint64 {
	for i := len(w.entries) - 1; i >= 0; i-- {
		e := w.entries[i]
		if e.publisher == pub && e.flight.target.Queue == queue {
			return e.flight.tag.Seq + uint64(len(e.items)) - 1
		}
	}
	return 0
}

// full reports that a batch of n messages and wire bytes does not fit.
func (w *clusterPublishWindow) full(pub *protocol.PublisherIdentity, wire, n int) bool {
	if len(w.entries) >= clusterWindowBatches || w.bytes+wire > clusterWindowBytes {
		return true
	}
	for _, e := range w.entries {
		if e.publisher == pub {
			return atomic.LoadUint64(&pub.Seq)-e.flight.tag.Seq+1+uint64(n) > clusterWindowSequences
		}
	}
	return false
}

// clusterPublishRoom reports how many bytes this node's publish windows may
// keep in flight together.
type clusterPublishRoom interface {
	PublishWindowRoom() int64
}

func (b *ClusterBroker) addWindowBytes(n int) {
	if b != nil {
		b.windowBytes.Add(int64(n))
	}
}

// windowOverRoom reports that wire more bytes in flight would pass the room the
// node's journal has for publish windows. Every connection's window counts, so
// a connection over it keeps fewer batches in flight, down to one.
func (b *ClusterBroker) windowOverRoom(wire int) bool {
	if b == nil {
		return false
	}
	r, ok := b.cluster.(clusterPublishRoom)
	return ok && b.windowBytes.Load()+int64(wire) > r.PublishWindowRoom()
}

// room waits, settling batches as they finish, until the burst fits the window
// and the node's journal room. It reports false when the connection closed
// first.
func (w *clusterPublishWindow) room(p *clusterPublishBurst) (bool, error) {
	for len(w.entries) > 0 && (w.full(p.publisher, p.wireBytes, len(p.items)) || p.broker.windowOverRoom(p.wireBytes)) {
		if !w.awaitHead(p.conn) {
			return false, nil
		}
		if err := w.settleHead(); err != nil {
			return false, err
		}
	}
	return true, nil
}

// reserveDepth waits, settling batches as they finish, until the burst fits
// the window and the queue's depth, and then holds the burst's share of that
// depth until its batch settles. A consuming connection bypasses the
// depth wait so its own acknowledgments can release credit. A pure publisher
// waits for the current burst's room even when its window is empty.
//
// A close of the connection or the channel, which the reader saw behind the
// burst, ends the wait by taking the room: the burst was read before the
// close, and RabbitMQ routes every publish a channel read before it handles
// channel.close (rabbit_channel), as rabbit_reader hands the channel every
// frame it read before connection.close. The depth mark is a pacing gate, so
// the queue may pass it by everything the closing connection read before the
// close: its frame budget plus the reader's pending frames. Only a connection
// that is gone drops a burst.
func (w *clusterPublishWindow) reserveDepth(p *clusterPublishBurst, queue string) (bool, error) {
	var timer *time.Timer
	defer func() {
		if timer != nil {
			timer.Stop()
		}
		p.releaseReaderGate()
	}()
	var closing, channelAbort <-chan struct{}
	for {
		if timer != nil {
			select {
			case <-p.conn.Done:
				return false, nil
			default:
			}
		}
		if ok, err := w.room(p); !ok || err != nil {
			return false, err
		}
		force := p.conn.HasActiveConsumer() || signalled(closing) || signalled(channelAbort)
		reserved, changed, retry := p.broker.depth.reserveOrWait(queue, len(p.items), p.wireBytes, force, p.broker.describe)
		if reserved {
			p.reservedQueue, p.reservedMessages, p.reservedBytes = queue, len(p.items), p.wireBytes
			return true, nil
		}
		// A complete burst is ready. Pause further socket reads only while
		// its reservation is blocked; the reader's teardown probe remains.
		if timer == nil {
			p.armReaderGate()
			closing = p.server.closeSignal(p.conn)
			channelAbort = p.server.channelAbortSignal(p.conn, p.channelID)
			timer = time.NewTimer(retry)
		} else {
			timer.Reset(retry)
		}
		if err := w.settleReady(); err != nil {
			return false, err
		}
		select {
		case <-changed:
		case <-w.wake:
		case <-timer.C:
		case <-p.conn.Done:
			return false, nil
		case <-closing:
		case <-channelAbort:
		}
	}
}

// signalled reports whether c is closed. A nil c never is.
func signalled(c <-chan struct{}) bool {
	select {
	case <-c:
		return true
	default:
		return false
	}
}

func (w *clusterPublishWindow) awaitHead(conn *protocol.Connection) bool {
	select {
	case <-w.entries[0].flight.done:
		return true
	case <-conn.Done:
		w.abandon()
		return false
	}
}

// settleReady settles the finished batches at the head of the window.
func (w *clusterPublishWindow) settleReady() error {
	for len(w.entries) > 0 {
		select {
		case <-w.entries[0].flight.done:
		default:
			return nil
		}
		if err := w.settleHead(); err != nil {
			return err
		}
	}
	return nil
}

// drain settles every batch, waiting for each reply. A closing connection ends
// it, since nobody is left to confirm to.
func (w *clusterPublishWindow) drain(conn *protocol.Connection) error {
	if w == nil {
		return nil
	}
	for len(w.entries) > 0 {
		if !w.awaitHead(conn) {
			return nil
		}
		if err := w.settleHead(); err != nil {
			return err
		}
	}
	return nil
}

func (w *clusterPublishWindow) settleHead() error {
	b := w.entries[0]
	copy(w.entries, w.entries[1:])
	w.entries[len(w.entries)-1] = nil
	w.entries = w.entries[:len(w.entries)-1]
	w.bytes -= b.wireBytes
	b.broker.addWindowBytes(-b.wireBytes)
	err := b.complete()
	w.recycle(b)
	return err
}

// abandon drops the window for a connection that is gone. Waiting goroutines
// end with their context; their batches are not reused.
func (w *clusterPublishWindow) abandon() {
	if w == nil {
		return
	}
	w.cancel()
	for _, b := range w.entries {
		b.broker.addWindowBytes(-b.wireBytes)
		b.discard()
	}
	clear(w.entries)
	w.entries = w.entries[:0]
	w.bytes = 0
}

func (w *clusterPublishWindow) take() *clusterPublishBurst {
	if n := len(w.spare); n > 0 {
		b := w.spare[n-1]
		w.spare = w.spare[:n-1]
		return b
	}
	return &clusterPublishBurst{}
}

func (w *clusterPublishWindow) recycle(b *clusterPublishBurst) {
	items := b.items[:0]
	*b = clusterPublishBurst{items: items}
	if len(w.spare) < clusterWindowBatches {
		w.spare = append(w.spare, b)
	}
}

// run waits for one batch's reply and hands it to the frame processor. trace
// is the batch's stage trace, read before run starts: an abandoned window
// discards b under run.
func (w *clusterPublishWindow) run(
	b *clusterPublishBurst, trace *stagetrace.Trace, wait func(context.Context) ([]byte, error),
	ctx context.Context, cancel context.CancelFunc,
) {
	data, err := wait(ctx)
	cancel()
	trace.Mark(stagetrace.Replied)
	b.flight.data, b.flight.err = data, err
	close(b.flight.done)
	select {
	case w.wake <- struct{}{}:
	default:
	}
}

// issue sends the burst without waiting for its reply, if it can go through the
// window. Anything else is published and settled before issue returns.
func (p *clusterPublishBurst) issue() error {
	if p == nil || len(p.items) == 0 {
		return nil
	}
	if p.broker.publishWindowLimit() <= 1 {
		return p.flush()
	}
	if p.conn.Closed.Load() {
		p.discard()
		return nil
	}
	w := p.window
	if w == nil {
		w = newClusterPublishWindow()
		p.window = w
	}
	p.publisher = clusterPublisherFor(p.conn, p.channelID)
	if p.publisher == nil || p.broker.capacity.hinted.Load() != 0 {
		return p.flush()
	}
	route := p.routeBurst(0)
	if route.kind != routeOne {
		p.pre = &route
		return p.flush()
	}
	ok, err := w.reserveDepth(p, route.target.Queue)
	if err != nil {
		return err
	}
	if !ok {
		p.discard()
		return nil
	}
	return p.submitWindowed(w, route.target)
}

// submitWindowed issues the burst as one batch to target. A refusal at issue
// settles the window, the batch last, so the synchronous path answers it.
func (p *clusterPublishBurst) submitWindowed(w *clusterPublishWindow, target clusterTarget) error {
	n := len(p.items)
	p.closeTrace(0, n)
	var records [clusterqueue.MaxPublishBatchMessages]clusterqueue.PublishRecord
	for i, item := range p.items {
		records[i] = p.broker.publishRecord(item.header, item.message.Body)
	}
	tag := nextPublishTag(p.publisher, n)
	tag.P = w.predecessor(p.publisher, target.Queue)
	data, err := clusterqueue.EncodeTaggedPublishBatchRecords(target.Queue, target.Incarnation, records[:n], tag)
	if err != nil {
		defer p.discard()
		return p.finishRemaining(0, err)
	}
	flight := clusterFlight{target: target, key: p.broker.capacityKey(target.Queue), tag: tag, started: time.Now(), done: make(chan struct{})}
	ctx, cancel := context.WithTimeout(stagetrace.WithTrace(w.ctx, p.traced.t), clusterRPCDeadline)
	p.traced.t.Mark(stagetrace.Proposed)
	wait, err := p.broker.cluster.(clusterOrderedSubmitter).SubmitOrdered(ctx, target.Queue, data)
	b := p.detach(w)
	b.flight = flight
	w.entries = append(w.entries, b)
	w.bytes += b.wireBytes
	p.broker.addWindowBytes(b.wireBytes)
	if err != nil {
		cancel()
		b.flight.err = err
		close(b.flight.done)
		return w.drain(p.conn)
	}
	go w.run(b, b.traced.t, wait, ctx, cancel)
	return nil
}

// detach moves the burst's items into a batch of the window, leaving the burst
// empty for the next frames.
func (p *clusterPublishBurst) detach(w *clusterPublishWindow) *clusterPublishBurst {
	b := w.take()
	b.server, b.broker, b.conn = p.server, p.broker, p.conn
	b.channelID, b.wireBytes, b.publisher = p.channelID, p.wireBytes, p.publisher
	b.items, p.items = p.items, b.items[:0]
	b.traced, p.traced = p.traced, batchTrace{}
	b.reservedQueue, b.reservedMessages, b.reservedBytes = p.reservedQueue, p.reservedMessages, p.reservedBytes
	p.reservedMessages, p.reservedBytes = 0, 0
	p.resetGather()
	p.wireBytes = 0
	return b
}

// complete settles an issued batch from its reply. Whatever the reply does not
// settle goes through the synchronous path, as a refused or unresolved burst
// does.
func (b *clusterPublishBurst) complete() error {
	defer b.discard()
	defer b.releaseReaderGate()
	if b.conn.Closed.Load() {
		return nil
	}
	f := &b.flight
	b.resolve = resolveState{}
	wait := b.waiter()
	res := b.targetOutcome(f.target, f.key, false, f.tag, len(b.items), f.started, f.data, f.err, wait)
	if res.published > 0 {
		if err := b.finishCommitted(0, res.published, res.queue, res.depth); err != nil {
			return err
		}
	}
	b.releaseDepth()
	switch {
	case res.abort:
		return nil
	case res.fail != nil:
		return b.finishRemaining(res.published, res.fail)
	case res.stale:
		b.pruneStale(b.items[0].message.Exchange, f.target)
		return b.finishUnroutable(res.published)
	case res.retry == retryNone:
		return nil
	}
	var busy busyBackoff
	if res.retry == retryBusy {
		if err := busy.wait(wait); err != nil {
			return b.waitFailed(res.published, err)
		}
	}
	return b.publishFrom(res.published, wait, busy)
}

// settleClusterPublishes settles the batches whose replies have arrived, then
// issues the burst held behind them, if frames are not still queued behind it.
// It reports whether the connection is done.
func (s *Server) settleClusterPublishes(rt *connRuntime, p *clusterPublishBurst) bool {
	if p == nil {
		return false
	}
	if err := p.window.settleReady(); err != nil {
		return s.handleFrameError(rt, frameCtx{classID: 60, methodID: protocol.BasicPublish}, err, true)
	}
	return len(p.conn.FrameQueue) == 0 && s.flushClusterPublishes(rt, p)
}

// drainClusterPublishes settles every issued batch. It reports whether the
// connection is done.
func (s *Server) drainClusterPublishes(rt *connRuntime, p *clusterPublishBurst) bool {
	if p == nil {
		return false
	}
	if err := p.window.drain(p.conn); err != nil {
		return s.handleFrameError(rt, frameCtx{classID: 60, methodID: protocol.BasicPublish}, err, true)
	}
	return false
}

// publishTraffic is a frame that may be processed while batches are in flight:
// it neither reads what publishes wrote nor changes what they depend on.
func publishTraffic(frame *protocol.Frame) bool {
	switch frame.Type {
	case protocol.FrameHeartbeat, protocol.FrameHeader, protocol.FrameBody:
		return true
	case protocol.FrameMethod:
		class, method, ok := methodIDs(frame)
		return ok && class == 60 && method == protocol.BasicPublish
	}
	return false
}
