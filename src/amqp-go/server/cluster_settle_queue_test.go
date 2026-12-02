package server

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/maxpert/amqp-go/internal/clusterqueue"
	"github.com/maxpert/amqp-go/protocol"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap"
)

func TestSettleQueueNilReceiverIsSynchronousSession(t *testing.T) {
	var q *settleQueue
	require.Nil(t, q.push(clusterqueue.AckMessage, []clusterqueue.AttemptID{1}))
	var dst [4]clusterqueue.AttemptID
	_, n := q.takeRun(dst[:])
	require.Zero(t, n)
	require.False(t, q.pending())
	require.Zero(t, q.size())
	require.True(t, q.park(func() {}), "nothing is ever queued, so a wait may start")
	q.unpark()
	require.Zero(t, q.discard())
}

func TestSettleQueueTakeRunSplitsByKindAndLimit(t *testing.T) {
	q := &settleQueue{}
	q.push(clusterqueue.AckMessage, []clusterqueue.AttemptID{1, 2, 3})
	q.push(clusterqueue.DropMessage, []clusterqueue.AttemptID{4, 5})
	q.push(clusterqueue.AckMessage, []clusterqueue.AttemptID{6})
	require.Equal(t, 6, q.size())

	var dst [2]clusterqueue.AttemptID
	kind, n := q.takeRun(dst[:])
	require.Equal(t, clusterqueue.AckMessage, kind)
	require.Equal(t, 2, n, "a run is capped by the destination")
	require.Equal(t, []clusterqueue.AttemptID{1, 2}, dst[:n])
	kind, n = q.takeRun(dst[:])
	require.Equal(t, clusterqueue.AckMessage, kind)
	require.Equal(t, []clusterqueue.AttemptID{3}, dst[:n], "a run stops at the next kind")
	kind, n = q.takeRun(dst[:])
	require.Equal(t, clusterqueue.DropMessage, kind)
	require.Equal(t, []clusterqueue.AttemptID{4, 5}, dst[:n])
	kind, n = q.takeRun(dst[:])
	require.Equal(t, clusterqueue.AckMessage, kind)
	require.Equal(t, []clusterqueue.AttemptID{6}, dst[:n])
	_, n = q.takeRun(dst[:])
	require.Zero(t, n)
	require.False(t, q.pending())
	_, n = q.takeRun(nil)
	require.Zero(t, n)

	q.push(clusterqueue.AckMessage, []clusterqueue.AttemptID{7})
	_, n = q.takeRun(nil)
	require.Zero(t, n, "an empty destination takes nothing")
	require.True(t, q.pending())
}

func TestSettleQueueParkWakesOncePerPush(t *testing.T) {
	q := &settleQueue{}
	woken := 0
	require.True(t, q.park(func() { woken++ }))
	wake := q.push(clusterqueue.AckMessage, []clusterqueue.AttemptID{1})
	require.NotNil(t, wake)
	wake()
	require.Equal(t, 1, woken)
	require.Nil(t, q.push(clusterqueue.AckMessage, []clusterqueue.AttemptID{2}), "the wake is one-shot")

	require.False(t, q.park(func() { woken++ }), "queued settlements keep a wait from starting")
	require.Equal(t, 2, q.discard())
	require.True(t, q.park(func() { woken++ }))
	q.unpark()
	require.Nil(t, q.push(clusterqueue.AckMessage, []clusterqueue.AttemptID{3}), "unpark forgets the wake")
	require.Equal(t, 1, woken)
}

func TestSettleQueueConcurrentPushAndTake(t *testing.T) {
	q := &settleQueue{}
	const producers, each = 4, 500
	var wg sync.WaitGroup
	for p := range producers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := range each {
				q.push(clusterqueue.AckMessage, []clusterqueue.AttemptID{clusterqueue.AttemptID(p*each + i + 1)})
			}
		}()
	}
	seen := make(map[clusterqueue.AttemptID]bool)
	var dst [8]clusterqueue.AttemptID
	for len(seen) < producers*each {
		_, n := q.takeRun(dst[:])
		for _, a := range dst[:n] {
			require.False(t, seen[a], "attempt %d taken twice", a)
			seen[a] = true
		}
		if n == 0 {
			time.Sleep(time.Microsecond)
		}
	}
	wg.Wait()
	require.False(t, q.pending())
}

// settleRuntime is a runtime over the real queue machine that records every
// session command and can hold, delay or rewrite them.
type settleRuntime struct {
	state   localClusterMachine
	applies bool
	latency time.Duration
	// gate runs before a command is applied and may block.
	gate func(clusterqueue.QueueCommand)
	// edit rewrites a command before it is applied.
	edit func(*clusterqueue.QueueCommand)

	mu       sync.Mutex
	commands []clusterqueue.QueueCommand
}

func (r *settleRuntime) AppliesAckAndClaim() bool { return r.applies }

func (r *settleRuntime) Submit(ctx context.Context, queue string, request []byte) ([]byte, error) {
	command, err := clusterqueue.DecodeCommand(request)
	if err != nil {
		return r.state.Submit(ctx, queue, request)
	}
	switch command.Kind {
	case clusterqueue.ClaimMessage, clusterqueue.ClaimBatch, clusterqueue.AckMessage, clusterqueue.DropMessage,
		clusterqueue.RequeueMessage, clusterqueue.SettleBatch, clusterqueue.AckAndClaim, clusterqueue.ReleaseQueueSession,
		clusterqueue.StopConsuming:
		if r.gate != nil {
			r.gate(command)
		}
		if r.edit != nil {
			r.edit(&command)
			if request, err = clusterqueue.EncodeCommand(command); err != nil {
				return nil, err
			}
		}
		r.mu.Lock()
		r.commands = append(r.commands, command)
		r.mu.Unlock()
		if r.latency > 0 {
			time.Sleep(r.latency)
		}
	}
	return r.state.Submit(ctx, queue, request)
}

func (r *settleRuntime) log() []clusterqueue.QueueCommand {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]clusterqueue.QueueCommand(nil), r.commands...)
}

func (r *settleRuntime) kinds() []clusterqueue.QueueCommandKind {
	var kinds []clusterqueue.QueueCommandKind
	for _, c := range r.log() {
		kinds = append(kinds, c.Kind)
	}
	return kinds
}

func (r *settleRuntime) count(kinds ...clusterqueue.QueueCommandKind) int {
	n := 0
	for _, c := range r.log() {
		for _, k := range kinds {
			if c.Kind == k {
				n++
			}
		}
	}
	return n
}

// noCapabilities hides AppliesAckAndClaim, like a runtime from before it.
func (r *settleRuntime) noCapabilities() ClusterSubmitter { return clusterSubmitFunc(r.Submit) }

// settleWaiter adds the readiness wait: it reports each entry and blocks until
// its context ends.
type settleWaiter struct {
	*settleRuntime
	entered chan context.Context
}

func newSettleWaiter(r *settleRuntime) *settleWaiter {
	return &settleWaiter{settleRuntime: r, entered: make(chan context.Context, 64)}
}

func (w *settleWaiter) WaitQueueReady(ctx context.Context, _ string, _ clusterqueue.QueueID) error {
	select {
	case w.entered <- ctx:
	default:
	}
	<-ctx.Done()
	return ctx.Err()
}

// frameHarness drives one channel through the real frame processor over a pipe.
type frameHarness struct {
	t         *testing.T
	b         *ClusterBroker
	srv       *Server
	conn      *protocol.Connection
	ch        *protocol.Channel
	out       chan *protocol.Frame
	processed chan struct{}
	delivered chan struct{}
	tags      []uint64 // wire tags of the manual harness's deliveries, in order
	entry     *clusterConsumer
	started   bool
	// manualPrefetch is the prefetch registerManualConsumer registers with
	// (100 when zero).
	manualPrefetch uint16
}

func newFrameHarness(t *testing.T, submitter ClusterSubmitter, prefetch uint16) *frameHarness {
	t.Helper()
	b := NewClusterBroker(submitter)
	srv := &Server{Broker: b, Log: zap.NewNop(), Config: testConfig()}
	b.cancelConsumers = srv.notifyConsumersCancelled
	conn, out := newPipeConnWithFrames(t)
	// As amqp091-go and the other RabbitMQ clients advertise.
	conn.ClientProperties = map[string]interface{}{"capabilities": map[string]interface{}{"consumer_cancel_notify": true}}
	ch := protocol.NewChannel(1, conn)
	ch.PrefetchCount.Store(uint32(prefetch))
	conn.Channels.Store(ch.ID, ch)
	srv.Mutex.Lock()
	srv.Connections = map[string]*protocol.Connection{conn.ID: conn}
	srv.Mutex.Unlock()
	h := &frameHarness{t: t, b: b, srv: srv, conn: conn, ch: ch, out: out,
		processed: make(chan struct{}), delivered: make(chan struct{})}
	return h
}

func (h *frameHarness) declare(queue string, args map[string]interface{}) {
	h.t.Helper()
	_, err := h.b.DeclareQueue(queue, true, false, false, args)
	require.NoError(h.t, err)
}

func (h *frameHarness) publish(queue string, bodies ...string) {
	h.t.Helper()
	for _, body := range bodies {
		require.NoError(h.t, h.b.PublishMessage("", queue, &protocol.Message{Body: []byte(body)}))
	}
}

// start runs the frame processor and the delivery loop. Cleanup stops them and
// releases whatever consumers remain.
func (h *frameHarness) start() {
	h.t.Helper()
	rt := h.srv.runtimeFor(h.conn)
	go h.srv.processFrames(rt, h.processed)
	go func() {
		h.srv.consumerDeliveryLoop(rt)
		rt.wg.Wait()
		close(h.delivered)
	}()
	h.started = true
	h.t.Cleanup(func() {
		close(h.conn.Done)
		for _, done := range []chan struct{}{h.processed, h.delivered} {
			select {
			case <-done:
			case <-time.After(5 * time.Second):
				h.t.Error("frame or delivery loop did not exit")
			}
		}
		for id := range h.b.GetConsumers() {
			require.NoError(h.t, h.b.UnregisterConsumer(id))
		}
		if timer := rt.closeTimer.Load(); timer != nil {
			timer.Stop()
		}
	})
}

func (h *frameHarness) push(frame *protocol.Frame) {
	h.conn.FrameQueueBytes.Add(frameCost(frame))
	h.conn.FrameQueue <- frame
}

func (h *frameHarness) consume(queue, tag string) {
	h.t.Helper()
	payload, err := (&protocol.BasicConsumeMethod{Queue: queue, ConsumerTag: tag}).Serialize()
	require.NoError(h.t, err)
	h.push(protocol.EncodeMethodFrameForChannel(h.ch.ID, 60, protocol.BasicConsume, payload))
	class, method, _ := nextMethodFrame(h.t, h.out)
	require.EqualValues(h.t, 60, class)
	require.EqualValues(h.t, 21, method)
}

// delivery reads one basic.deliver with its content frames.
func (h *frameHarness) delivery() (tag uint64, body string, redelivered bool) {
	h.t.Helper()
	frame := nextFrame(h.t, h.out)
	class, method, ok := methodIDs(frame)
	require.True(h.t, ok)
	require.EqualValues(h.t, 60, class)
	require.EqualValues(h.t, 60, method, "basic.deliver")
	deliver := &protocol.BasicDeliverMethod{}
	require.NoError(h.t, deliver.Deserialize(frame.Payload[4:]))
	require.EqualValues(h.t, protocol.FrameHeader, nextFrame(h.t, h.out).Type)
	payload := nextFrame(h.t, h.out)
	require.EqualValues(h.t, protocol.FrameBody, payload.Type)
	return deliver.DeliveryTag, string(payload.Payload), deliver.Redelivered
}

func (h *frameHarness) deliveries(n int) []uint64 {
	h.t.Helper()
	tags := make([]uint64, n)
	for i := range tags {
		tags[i], _, _ = h.delivery()
	}
	return tags
}

func (h *frameHarness) qos(count uint16) {
	h.t.Helper()
	payload, err := (&protocol.BasicQosMethod{PrefetchCount: count}).Serialize()
	require.NoError(h.t, err)
	h.push(protocol.EncodeMethodFrameForChannel(h.ch.ID, 60, protocol.BasicQos, payload))
}

func (h *frameHarness) expectQosOK(within time.Duration) {
	h.t.Helper()
	select {
	case frame := <-h.out:
		class, method, ok := methodIDs(frame)
		require.True(h.t, ok)
		require.EqualValues(h.t, 60, class)
		require.EqualValues(h.t, 11, method)
	case <-time.After(within):
		h.t.Fatalf("no basic.qos-ok within %v", within)
	}
}

func (h *frameHarness) attempt(wireTag uint64) clusterqueue.AttemptID {
	h.t.Helper()
	ref, ok := h.ch.ResolveWireTag(wireTag)
	require.True(h.t, ok)
	h.b.mu.Lock()
	defer h.b.mu.Unlock()
	return h.b.deliveries[ref.MsgID].Attempt
}

func (h *frameHarness) counts(queue string) (ready, unacked uint64) {
	h.t.Helper()
	info, err := h.b.describe(context.Background(), queue)
	require.NoError(h.t, err)
	return info.Ready, info.Unacknowledged
}

// startManualConsumer registers a consumer without a dispatcher and delivers n
// messages to it by hand, so queued settlements stay queued until something
// drains them. Wire tags 1..n map to the messages in order.
func (h *frameHarness) startManualConsumer(queue string, n int) {
	h.t.Helper()
	h.registerManualConsumer(queue, n)
	h.start()
}

// registerManualConsumer is startManualConsumer without the frame processor.
func (h *frameHarness) registerManualConsumer(queue string, n int) {
	h.t.Helper()
	prefetch := h.manualPrefetch
	if prefetch == 0 {
		prefetch = 100
	}
	consumer := &protocol.Consumer{ID: "manual", Tag: "manual", Channel: h.ch, Queue: queue, PrefetchCount: prefetch,
		Messages: make(chan *protocol.Delivery, 100), Cancel: make(chan struct{}, 1)}
	require.NoError(h.t, h.b.registerConsumer(queue, consumer.ID, consumer))
	h.ch.Mutex.Lock()
	h.ch.Consumers[consumer.Tag] = consumer
	h.ch.Mutex.Unlock()
	h.b.mu.Lock()
	h.entry = h.b.consumers[consumer.ID]
	// No dispatcher runs, so the session's life stands in for its context.
	h.entry.live = h.entry.session.ctx
	h.b.mu.Unlock()
	result, err := h.entry.nextManualClaims(context.Background())
	require.NoError(h.t, err)
	require.Len(h.t, result.Deliveries, n)
	for _, d := range result.Deliveries {
		tag := h.b.retain(h.entry.session, d.Attempt, consumer.ID)
		wire := h.ch.NextWireTag()
		h.ch.TrackDelivery(wire, tag, consumer.ID, false)
		h.tags = append(h.tags, wire)
	}
}

func (h *frameHarness) expectConnectionClose(code uint16, classID, methodID uint16) {
	h.t.Helper()
	class, method, payload := nextMethodFrame(h.t, h.out)
	require.EqualValues(h.t, 10, class)
	require.EqualValues(h.t, protocol.ConnectionClose, method)
	closeMethod := &protocol.ConnectionCloseMethod{}
	require.NoError(h.t, closeMethod.Deserialize(payload))
	require.EqualValues(h.t, code, closeMethod.ReplyCode)
	require.EqualValues(h.t, classID, closeMethod.ClassID)
	require.EqualValues(h.t, methodID, closeMethod.MethodID)
}

func (h *frameHarness) expectChannelClose(code uint16, text string, classID, methodID uint16) {
	h.t.Helper()
	class, method, payload := nextMethodFrame(h.t, h.out)
	require.EqualValues(h.t, 20, class)
	require.EqualValues(h.t, protocol.ChannelClose, method)
	closeMethod := &protocol.ConnectionCloseMethod{}
	require.NoError(h.t, closeMethod.Deserialize(payload))
	require.EqualValues(h.t, code, closeMethod.ReplyCode)
	require.Contains(h.t, closeMethod.ReplyText, text)
	require.EqualValues(h.t, classID, closeMethod.ClassID)
	require.EqualValues(h.t, methodID, closeMethod.MethodID)
}
