package server

import (
	"fmt"
	"runtime"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/maxpert/amqp-go/protocol"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"
)

// No basic.deliver follows the cancel reply for its consumer tag. AMQP 0-9-1
// basic.cancel: after cancel-ok the server sends no more messages for that
// consumer. RabbitMQ 4.4 rabbit_channel.erl cancel_consumer/4 has the queue
// send cancel-ok "on our behalf" so it cannot overtake an earlier delivery.
//
// The delivery loop is shared by every delivery mode, so each test runs on the
// pull (ack-and-claim), frame, window and push runtimes.

var cancelOrderModes = []string{"pull", "frame", "window", "push"}

func cancelOrderSubmitter(t *testing.T, mode string) ClusterSubmitter {
	switch mode {
	case "push":
		return newPushRuntime(t, true)
	case "window":
		return newWindowRuntime()
	}
	settle := &settleRuntime{applies: true}
	if mode == "frame" {
		return struct {
			ClusterSubmitter
			clusterAckClaimCommand
			clusterAckClaimSupport
		}{clusterSubmitFunc(settle.Submit), settle, frameAckClaim{}}
	}
	return struct {
		ClusterSubmitter
		clusterAckClaimCommand
	}{clusterSubmitFunc(settle.Submit), settle}
}

// pauseCore parks the goroutine that logs msg with a paused consumer_tag,
// once per tag, until that tag's gate is released. sendBatchedDeliveries logs
// "Writing batched deliveries atomically" after it stamped a batch and before
// it takes the write lock, so this holds the delivery loop inside that window.
type pauseCore struct {
	msg   string
	gates map[string]*pauseGate
}

type pauseGate struct {
	reached, release chan struct{}
	once             sync.Once
	released         sync.Once
}

func newPauseCore(tags ...string) *pauseCore {
	c := &pauseCore{msg: "Writing batched deliveries atomically", gates: map[string]*pauseGate{}}
	for _, tag := range tags {
		c.gates[tag] = &pauseGate{reached: make(chan struct{}), release: make(chan struct{})}
	}
	return c
}

func (g *pauseGate) open() { g.released.Do(func() { close(g.release) }) }

func (g *pauseGate) await(t *testing.T, what string) {
	t.Helper()
	select {
	case <-g.reached:
	case <-time.After(10 * time.Second):
		t.Fatalf("the delivery loop never stamped %s", what)
	}
}

func (c *pauseCore) Enabled(zapcore.Level) bool        { return true }
func (c *pauseCore) With([]zapcore.Field) zapcore.Core { return c }
func (c *pauseCore) Sync() error                       { return nil }
func (c *pauseCore) Check(e zapcore.Entry, ce *zapcore.CheckedEntry) *zapcore.CheckedEntry {
	if e.Message == c.msg {
		return ce.AddCore(e, c)
	}
	return ce
}
func (c *pauseCore) Write(_ zapcore.Entry, fields []zapcore.Field) error {
	for _, f := range fields {
		if g := c.gates[f.String]; f.Key == "consumer_tag" && g != nil {
			g.once.Do(func() {
				close(g.reached)
				<-g.release
			})
		}
	}
	return nil
}

// goroutineIn reports whether some goroutine's stack holds a function whose
// name ends in suffix.
func goroutineIn(suffix string) bool {
	buf := make([]byte, 1<<20)
	return strings.Contains(string(buf[:runtime.Stack(buf, true)]), suffix+"(")
}

func frameMethod(t *testing.T, f *protocol.Frame) string {
	t.Helper()
	class, method, ok := methodIDs(f)
	require.True(t, ok, "a method frame")
	return fmt.Sprintf("%d.%d", class, method)
}

// A batch the delivery loop stamped before the cancel must reach the wire
// before the cancel reply. The loop is held between stamping and writing, then
// the consumer is cancelled by the client (basic.cancel) or by the server
// (queue deleted, basic.cancel to the client). The cancel path must wait for
// the batch: nothing may be written while the loop is held.
func TestCancelReplyFollowsTheInFlightDelivery(t *testing.T) {
	for _, mode := range cancelOrderModes {
		t.Run(mode+"/client_cancel", func(t *testing.T) {
			replyFollowsHeldDelivery(t, mode, "60.31", func(h *frameHarness) {
				payload, err := (&protocol.BasicCancelMethod{ConsumerTag: "c1"}).Serialize()
				require.NoError(t, err)
				h.push(protocol.EncodeMethodFrameForChannel(h.ch.ID, 60, protocol.BasicCancel, payload))
			})
		})
		t.Run(mode+"/queue_delete", func(t *testing.T) {
			replyFollowsHeldDelivery(t, mode, "60.30", func(h *frameHarness) {
				go func() { _, _ = h.b.DeleteQueue("q", false, false) }()
			})
		})
	}
}

// The same holds for close: channel.close-ok and connection.close-ok follow
// every delivery the loop took for the closed consumers (rabbit_channel.erl
// sends close_ok after the channel's earlier frames; rabbit_reader.erl
// maybe_close/1 sends connection.close_ok once no channel is left).
func TestCloseReplyFollowsTheInFlightDelivery(t *testing.T) {
	for _, mode := range cancelOrderModes {
		t.Run(mode+"/channel_close", func(t *testing.T) {
			replyFollowsHeldDelivery(t, mode, "20.41", func(h *frameHarness) {
				payload, err := (&protocol.ChannelCloseMethod{ReplyCode: 200, ReplyText: "bye"}).Serialize()
				require.NoError(t, err)
				h.push(protocol.EncodeMethodFrameForChannel(h.ch.ID, 20, protocol.ChannelClose, payload))
			})
		})
		t.Run(mode+"/connection_close", func(t *testing.T) {
			replyFollowsHeldDelivery(t, mode, "10.51", func(h *frameHarness) {
				payload, err := (&protocol.ConnectionCloseMethod{ReplyCode: 200, ReplyText: "bye"}).Serialize()
				require.NoError(t, err)
				h.push(protocol.EncodeMethodFrame(10, 50, payload))
			})
		})
	}
}

// replyFollowsHeldDelivery holds the delivery loop in c1's first batch, runs
// trigger, and requires the trigger's path to wait at the delivery fence with
// nothing written, then the delivery, then reply.
func replyFollowsHeldDelivery(t *testing.T, mode, reply string, trigger func(*frameHarness)) {
	core := newPauseCore("c1")
	gate := core.gates["c1"]
	// Credit to spare, so the consumer keeps claiming and sees the queue
	// deletion while its first delivery is held.
	h := newFrameHarness(t, cancelOrderSubmitter(t, mode), 10)
	h.srv.Log = zap.New(core)
	h.declare("q", nil)
	h.start()
	defer gate.open()
	h.consume("q", "c1")
	h.publish("q", "m0")
	gate.await(t, "c1's batch")
	trigger(h)
	awaitFenceWithNothingWritten(t, h, nil)
	gate.open()
	require.Equal(t, "60.60", frameMethod(t, nextFrame(t, h.out)), "the in-flight basic.deliver comes first")
	nextFrame(t, h.out) // content header
	nextFrame(t, h.out) // body
	require.Equal(t, reply, frameMethod(t, nextFrame(t, h.out)), "then the reply")
}

// awaitFenceWithNothingWritten waits until a goroutine parks in the delivery
// fence, or in a cancel's drain of its consumer's deliveries, failing on any
// frame written meanwhile except the methods allowed.
func awaitFenceWithNothingWritten(t *testing.T, h *frameHarness, allowed []string) {
	t.Helper()
	deadline := time.After(10 * time.Second)
	for !goroutineIn("(*Server).fenceDeliveries") && !goroutineIn("(*Server).drainConsumerDeliveries") {
		select {
		case f := <-h.out:
			if m := frameMethod(t, f); !slices.Contains(allowed, m) {
				t.Fatalf("%s written while c1's stamped delivery was still in flight; it would follow the reply", m)
			}
		case <-deadline:
			t.Fatal("the reply path never reached the delivery fence")
		case <-time.After(time.Millisecond):
		}
	}
}

// After a server-initiated channel.close the peer answers close-ok and may
// reopen the channel number at once. A delivery the loop took for the closed
// channel's consumers must reach the wire before the processor reads on, or it
// would arrive on the reopened channel. RabbitMQ may write it after its own
// channel.close (rabbit_channel.erl handle_deliver0 writes in any state).
func TestServerChannelCloseFencesBeforeTheChannelIsReopened(t *testing.T) {
	for _, mode := range cancelOrderModes {
		t.Run(mode, func(t *testing.T) {
			core := newPauseCore("c1")
			gate := core.gates["c1"]
			h := newFrameHarness(t, cancelOrderSubmitter(t, mode), 10)
			h.srv.Log = zap.New(core)
			h.declare("q", nil)
			h.start()
			defer gate.open()
			h.consume("q", "c1")
			h.publish("q", "m0")
			gate.await(t, "c1's batch")

			// A passive declare of a missing queue: 404, a channel error.
			payload, err := (&protocol.QueueDeclareMethod{Queue: "missing", Passive: true}).Serialize()
			require.NoError(t, err)
			h.push(protocol.EncodeMethodFrameForChannel(h.ch.ID, 50, protocol.QueueDeclare, payload))
			h.push(protocol.EncodeMethodFrameForChannel(h.ch.ID, 20, protocol.ChannelCloseOK, nil))
			open, err := (&protocol.ChannelOpenMethod{}).Serialize()
			require.NoError(t, err)
			h.push(protocol.EncodeMethodFrameForChannel(h.ch.ID, 20, protocol.ChannelOpen, open))
			awaitFenceWithNothingWritten(t, h, []string{"20.40"})

			gate.open()
			var order []string
			for !slices.Contains(order, "20.11") {
				if f := nextFrame(t, h.out); f.Type == protocol.FrameMethod {
					order = append(order, frameMethod(t, f))
				}
			}
			require.Equal(t, "60.60", order[len(order)-2], "the delivery precedes the reopen (%v)", order)
		})
	}
}

// fanInLen is the number of deliveries waiting in the running delivery loop's
// fan-in.
func fanInLen(h *frameHarness) int {
	rt := h.srv.runtimeFor(h.conn)
	rt.fenceMu.Lock()
	defer rt.fenceMu.Unlock()
	return len(rt.fenceFanIn)
}

func waitFor(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(time.Millisecond)
	}
}

// The cancel's mark (a basic.cancel sends its drain mark first, then the fence
// mark) can be drained as an "extra" behind another consumer's delivery, with a
// delivery for the cancelled consumer behind it in the same drain (its
// forwarder handed it over after the mark). The loop still routes that consumer
// until its next rediscovery, so it writes the delivery; the cancel must stay
// parked, in the drain or the fence, until after that write, so the delivery
// precedes cancel-ok.
func TestCancelOKWaitsForEveryExtraDrainedWithTheCancelMark(t *testing.T) {
	for _, mode := range cancelOrderModes {
		t.Run(mode, func(t *testing.T) {
			core := newPauseCore("c2", "c1")
			defer core.gates["c2"].open()
			defer core.gates["c1"].open()
			h := newFrameHarness(t, cancelOrderSubmitter(t, mode), 10)
			h.srv.Log = zap.New(core)
			h.declare("q1", nil)
			h.declare("q2", nil)
			h.start()
			h.consume("q1", "c1")
			h.consume("q2", "c2")
			h.ch.Mutex.RLock()
			c1 := h.ch.Consumers["c1"]
			h.ch.Mutex.RUnlock()

			// Hold the loop in c2's first batch, then queue behind it: c2's
			// second delivery, the drain mark of c1's cancel, and a delivery
			// for c1.
			h.publish("q2", "a")
			core.gates["c2"].await(t, "c2's batch")
			h.publish("q2", "b")
			waitFor(t, "c2's second delivery in the fan-in", func() bool { return fanInLen(h) == 1 })
			payload, err := (&protocol.BasicCancelMethod{ConsumerTag: "c1"}).Serialize()
			require.NoError(t, err)
			h.push(protocol.EncodeMethodFrameForChannel(h.ch.ID, 60, protocol.BasicCancel, payload))
			waitFor(t, "the drain mark in the fan-in", func() bool { return fanInLen(h) == 2 })
			go func() {
				c1.Messages <- &protocol.Delivery{Message: &protocol.Message{Body: []byte("late")},
					DeliveryTag: 1 << 40, ConsumerID: c1.ID}
			}()
			waitFor(t, "c1's delivery in the fan-in", func() bool { return fanInLen(h) == 3 })
			// The interleaving under test: the loop passed its ConsumersDirty
			// check before the cancel set it, so the next drain still routes c1.
			h.conn.ConsumersDirty.Store(false)
			core.gates["c2"].open()

			// The loop writes "a" and "b", then holds in c1's write behind the
			// drain mark. The cancel must still be parked in the drain or fence.
			var order []string
			core.gates["c1"].await(t, "c1's delivery")
			h.conn.ConsumersDirty.Store(true)
			for !goroutineIn("(*Server).drainConsumerDeliveries") && !goroutineIn("(*Server).fenceDeliveries") {
				select {
				case f := <-h.out:
					if f.Type != protocol.FrameMethod {
						continue
					}
					if m := frameMethod(t, f); m == "60.31" {
						t.Fatalf("cancel-ok written while c1's delivery drained with the cancel's mark was in flight (after %v)", order)
					} else {
						order = append(order, m)
					}
				case <-time.After(10 * time.Second):
					t.Fatal("cancel-ok neither written nor waiting in the drain or fence")
				}
			}
			core.gates["c1"].open()
			for len(order) < 4 {
				f := nextFrame(t, h.out)
				if f.Type == protocol.FrameMethod {
					order = append(order, frameMethod(t, f))
				}
			}
			require.Equal(t, []string{"60.60", "60.60", "60.60", "60.31"}, order,
				"c2's two deliveries and c1's delivery all precede cancel-ok")
		})
	}
}

// A fence mark read as the loop's next delivery (not an extra) is passed at
// once: the cancel of one of two consumers is answered.
func TestCancelOKWhileAnotherConsumerStays(t *testing.T) {
	for _, mode := range cancelOrderModes {
		t.Run(mode, func(t *testing.T) {
			spy := &wireSpy{}
			h := newFrameHarness(t, cancelOrderSubmitter(t, mode), 1)
			h.srv.MetricsCollector = spy
			h.declare("q", nil)
			h.start()
			h.consume("q", "c1")
			h.consume("q", "c2")
			payload, err := (&protocol.BasicCancelMethod{ConsumerTag: "c1"}).Serialize()
			require.NoError(t, err)
			h.push(protocol.EncodeMethodFrameForChannel(h.ch.ID, 60, protocol.BasicCancel, payload))
			require.Equal(t, "60.31", frameMethod(t, nextFrame(t, h.out)), "cancel-ok")
			require.Zero(t, spy.droppedCount(DeliveryDropConsumerRemoved), "the fence mark is not a delivery")
			h.publish("q", "m")
			_, body, _ := h.delivery()
			require.Equal(t, "m", body, "c2 still receives")
		})
	}
}

// A cancel or close path sets ConsumersDirty before its fence mark can reach
// the loop. Otherwise the loop could pass the mark, skip rediscovery and write
// a delivery the cancelled consumer's forwarder handed over after the mark,
// after the reply. No delivery loop runs here: the fan-in is the test's, so
// nothing else sets or clears the flag.
func TestFenceMarkFollowsConsumersDirty(t *testing.T) {
	triggers := map[string]func(*frameHarness){
		"client_cancel": func(h *frameHarness) {
			payload, err := (&protocol.BasicCancelMethod{ConsumerTag: "c1"}).Serialize()
			require.NoError(t, err)
			h.push(protocol.EncodeMethodFrameForChannel(h.ch.ID, 60, protocol.BasicCancel, payload))
		},
		"queue_delete": func(h *frameHarness) {
			go func() { _, _ = h.b.DeleteQueue("q", false, false) }()
		},
		"channel_close": func(h *frameHarness) {
			payload, err := (&protocol.ChannelCloseMethod{ReplyCode: 200}).Serialize()
			require.NoError(t, err)
			h.push(protocol.EncodeMethodFrameForChannel(h.ch.ID, 20, protocol.ChannelClose, payload))
		},
	}
	for name, trigger := range triggers {
		t.Run(name, func(t *testing.T) {
			h := newFrameHarness(t, cancelOrderSubmitter(t, "pull"), 10)
			h.declare("q", nil)
			rt := h.srv.runtimeFor(h.conn)
			fanIn := make(chan *protocol.Delivery, 1)
			rt.fenceMu.Lock()
			rt.fenceFanIn = fanIn
			rt.fenceMu.Unlock()
			go h.srv.processFrames(rt, h.processed)
			t.Cleanup(func() {
				close(h.conn.Done)
				select {
				case <-h.processed:
				case <-time.After(5 * time.Second):
					t.Error("the frame processor did not exit")
				}
				for id := range h.b.GetConsumers() {
					require.NoError(t, h.b.UnregisterConsumer(id))
				}
			})
			h.consume("q", "c1")
			h.ch.Mutex.RLock()
			c1 := h.ch.Consumers["c1"]
			h.ch.Mutex.RUnlock()
			h.conn.ConsumersDirty.Store(false)
			trigger(h)
			if name == "client_cancel" {
				// A basic.cancel first drains its consumer through the
				// consumer's own forwarder, which no loop runs here: pass its
				// drain mark by hand, then clear the flag that drain set.
				select {
				case d := <-c1.Messages:
					require.True(t, isDeliveryMark(d) && d != deliveryFenceMark, "the cancel's drain mark")
					h.conn.ConsumersDirty.Store(false)
					rt.passDrainMark(d)
				case <-time.After(10 * time.Second):
					t.Fatal("no drain mark sent")
				}
			}
			select {
			case d := <-fanIn:
				require.Same(t, deliveryFenceMark, d)
				require.True(t, h.conn.ConsumersDirty.Load(), "ConsumersDirty is set before the fence mark is sent")
			case <-time.After(10 * time.Second):
				t.Fatal("no fence mark sent")
			}
			rt.passDeliveryFence()
		})
	}
}

// A loop that returns without reading a fence mark still releases its waiter:
// once the loop has returned, nothing it took can reach the wire.
func TestDeliveryLoopExitPassesTheFence(t *testing.T) {
	for _, mode := range cancelOrderModes {
		t.Run(mode, func(t *testing.T) {
			core := newPauseCore("c1")
			gate := core.gates["c1"]
			h := newFrameHarness(t, cancelOrderSubmitter(t, mode), 10)
			h.srv.Log = zap.New(core)
			h.declare("q", nil)
			h.start()
			defer gate.open()
			h.consume("q", "c1")
			h.publish("q", "m0")
			gate.await(t, "c1's batch")
			payload, err := (&protocol.BasicCancelMethod{ConsumerTag: "c1"}).Serialize()
			require.NoError(t, err)
			h.push(protocol.EncodeMethodFrameForChannel(h.ch.ID, 60, protocol.BasicCancel, payload))
			awaitFenceWithNothingWritten(t, h, nil)
			// The loop writes the held batch, then returns at the top of its
			// loop with the fence mark still unread in its fan-in.
			h.conn.Closed.Store(true)
			gate.open()
			waitFor(t, "the cancel path to leave the fence", func() bool {
				return !goroutineIn("(*Server).fenceDeliveries")
			})
		})
	}
}

// A client that did not advertise consumer_cancel_notify is not sent a server
// basic.cancel when its queue is deleted; its consumer still ends
// (rabbit_channel.erl cancel_consumer/3).
func TestServerCancelNeedsConsumerCancelNotify(t *testing.T) {
	h := newFrameHarness(t, cancelOrderSubmitter(t, "pull"), 10)
	h.conn.ClientProperties = nil
	h.declare("q", nil)
	h.start()
	h.consume("q", "c1")
	_, err := h.b.DeleteQueue("q", false, false)
	require.NoError(t, err)
	waitFor(t, "the consumer to end", func() bool {
		h.ch.Mutex.RLock()
		defer h.ch.Mutex.RUnlock()
		return len(h.ch.Consumers) == 0 && !goroutineIn("(*Server).notifyConsumersCancelled")
	})
	payload, err := (&protocol.BasicCancelMethod{ConsumerTag: "c1"}).Serialize()
	require.NoError(t, err)
	h.push(protocol.EncodeMethodFrameForChannel(h.ch.ID, 60, protocol.BasicCancel, payload))
	require.Equal(t, "60.31", frameMethod(t, nextFrame(t, h.out)), "no basic.cancel precedes the cancel-ok of the now unknown tag")
}
