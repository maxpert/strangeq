package server

import (
	"context"
	"encoding/binary"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/maxpert/amqp-go/config"
	"github.com/maxpert/amqp-go/internal/clusterqueue"
	"github.com/maxpert/amqp-go/protocol"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap"
)

// fleetFake is a windowFake that also knows what each queue has in flight, and
// that can model a journal sync: a synchronous publish takes syncDelay, and a
// ticker commits every accepted entry together once per syncDelay.
type fleetFake struct {
	*windowFake
	syncDelay time.Duration

	fmu          sync.Mutex
	pendingBytes map[string]int
	peakBytes    map[string]int
	syncBatches  atomic.Int64
	stop         chan struct{}
	kick         chan struct{}
}

func (f *fleetFake) SubmitOrdered(ctx context.Context, queue string, data []byte) (func(context.Context) ([]byte, error), error) {
	wait, err := f.windowFake.SubmitOrdered(ctx, queue, data)
	if err != nil {
		return nil, err
	}
	if f.kick != nil {
		select {
		case f.kick <- struct{}{}:
		default:
		}
	}
	f.fmu.Lock()
	f.pendingBytes[queue] += len(data)
	f.peakBytes[queue] = max(f.peakBytes[queue], f.pendingBytes[queue])
	f.fmu.Unlock()
	return func(ctx context.Context) ([]byte, error) {
		reply, err := wait(ctx)
		f.fmu.Lock()
		f.pendingBytes[queue] -= len(data)
		f.fmu.Unlock()
		return reply, err
	}, nil
}

func (f *fleetFake) Submit(ctx context.Context, key string, data []byte) ([]byte, error) {
	if command, err := clusterqueue.DecodeCommand(data); err == nil && (command.Kind == clusterqueue.PublishBatch || command.Kind == clusterqueue.PublishMessage) {
		f.syncBatches.Add(1)
		time.Sleep(f.syncDelay)
	}
	return f.windowFake.Submit(ctx, key, data)
}

// peak is the most bytes the queue had accepted and not yet committed.
func (f *fleetFake) peak(queue string) int {
	f.fmu.Lock()
	defer f.fmu.Unlock()
	return f.peakBytes[queue]
}

// groupCommits models a journal writer: it takes every entry accepted so far,
// syncs for syncDelay, and commits them together. Entries accepted during a sync
// wait for the next one.
func (f *fleetFake) groupCommits(t *testing.T) {
	f.holdCommits()
	f.stop = make(chan struct{})
	f.kick = make(chan struct{}, 1)
	finished := make(chan struct{})
	go func() {
		defer close(finished)
		for {
			select {
			case <-f.stop:
				return
			case <-f.kick:
			}
			for {
				f.wmu.Lock()
				n := len(f.pending)
				f.wmu.Unlock()
				if n == 0 {
					break
				}
				time.Sleep(f.syncDelay)
				f.wmu.Lock()
				f.commitLocked(n)
				f.wmu.Unlock()
			}
		}
	}()
	t.Cleanup(func() {
		close(f.stop)
		<-finished
	})
}

type fleetConn struct {
	conn   *protocol.Connection
	ch     *protocol.Channel
	queue  string
	done   chan struct{}
	sent   int
	acked  atomic.Uint64
	closed bool
}

// fleet is several connections, one queue each, on one gateway whose frame
// processors run for real over a shard. Without windowed the cluster can't submit
// in order, so each connection keeps one batch in flight.
type fleet struct {
	t     *testing.T
	ff    *fleetFake
	b     *ClusterBroker
	srv   *Server
	conns []*fleetConn
}

// newFleet opens n publisher connections. With consumers every queue has one
// consumer session, so publish replies carry a nonzero consumer count.
func newFleet(t *testing.T, n int, windowed, consumers bool) *fleet {
	t.Helper()
	fake := &uncertainSubmitter{}
	ff := &fleetFake{
		windowFake:   &windowFake{uncertainSubmitter: fake},
		syncDelay:    2 * time.Millisecond,
		pendingBytes: map[string]int{},
		peakBytes:    map[string]int{},
	}
	var submitter ClusterSubmitter = ff
	if !windowed {
		submitter = struct{ ClusterSubmitter }{ff}
	}
	b := NewClusterBroker(submitter)
	f := &fleet{t: t, ff: ff, b: b, srv: &Server{Broker: b, Log: zap.NewNop(), Config: config.DefaultConfig()}}
	for i := range n {
		queue := "fleet-q" + string(rune('a'+i))
		declared, err := b.DeclareQueue(queue, true, false, false, nil)
		require.NoError(t, err)
		if consumers {
			open, err := clusterqueue.EncodeCommand(clusterqueue.QueueCommand{
				Kind: clusterqueue.OpenQueueSession, Queue: queue, Incarnation: clusterqueue.QueueID(declared.Ordinal),
				Session: 1, Owner: "consumer", Prefetch: 1, Consumer: true, Deadline: 1 << 40,
			})
			require.NoError(t, err)
			reply, err := fake.Submit(context.Background(), queue, open)
			require.NoError(t, err)
			response, err := clusterqueue.DecodeResponse(reply)
			require.NoError(t, err)
			require.NoError(t, response.Err())
		}
		conn, output := newPipeConnWithFrames(t)
		ch := protocol.NewChannel(1, conn)
		conn.Channels.Store(ch.ID, ch)
		ch.ConfirmMode.Store(true)
		c := &fleetConn{conn: conn, ch: ch, queue: queue, done: make(chan struct{})}
		f.conns = append(f.conns, c)
		go func() {
			for frame := range output {
				if frame.Type != protocol.FrameMethod || len(frame.Payload) < 4 ||
					binary.BigEndian.Uint16(frame.Payload[2:4]) != protocol.BasicAck {
					continue
				}
				ack := &protocol.BasicAckMethod{}
				if ack.Deserialize(frame.Payload[4:]) == nil {
					for old := c.acked.Load(); ack.DeliveryTag > old && !c.acked.CompareAndSwap(old, ack.DeliveryTag); old = c.acked.Load() {
					}
				}
			}
		}()
		go f.srv.processFrames(f.srv.runtimeFor(conn), c.done)
	}
	t.Cleanup(func() {
		ff.release()
		for _, c := range f.conns {
			c.close()
		}
		for _, c := range f.conns {
			select {
			case <-c.done:
			case <-time.After(10 * time.Second):
				t.Error("frame processor did not exit")
			}
		}
	})
	return f
}

func (c *fleetConn) close() {
	if !c.closed {
		c.closed = true
		close(c.conn.Done)
		close(c.conn.FrameQueue)
	}
}

func (c *fleetConn) push(frame *protocol.Frame) {
	c.conn.FrameQueueBytes.Add(frameCost(frame))
	c.conn.FrameQueue <- frame
}

// publish sends one persistent message to the connection's queue.
func (c *fleetConn) publish(body []byte) {
	method := &protocol.BasicPublishMethod{RoutingKey: c.queue}
	payload, err := method.Serialize()
	if err != nil {
		panic(err)
	}
	c.push(protocol.EncodeMethodFrameForChannel(c.ch.ID, 60, protocol.BasicPublish, payload))
	header := &protocol.ContentHeader{ClassID: 60, BodySize: uint64(len(body)), DeliveryMode: 2, PropertyFlags: protocol.FlagDeliveryMode}
	payload, err = header.Serialize()
	if err != nil {
		panic(err)
	}
	c.push(&protocol.Frame{Type: protocol.FrameHeader, Channel: c.ch.ID, Size: uint32(len(payload)), Payload: payload})
	c.push(&protocol.Frame{Type: protocol.FrameBody, Channel: c.ch.ID, Size: uint32(len(body)), Payload: body})
	c.sent++
}

// publishAll sends count messages and returns once they are queued for the
// frame processor.
func (c *fleetConn) publishAll(count int, body []byte) {
	for range count {
		c.publish(body)
	}
}

func (f *fleet) requireAcked(timeout time.Duration) {
	f.t.Helper()
	for _, c := range f.conns {
		require.Eventually(f.t, func() bool { return c.acked.Load() >= uint64(c.sent) }, timeout, time.Millisecond,
			"%s: every publish is confirmed", c.queue)
	}
}

// stable waits until no queue's accepted-but-uncommitted bytes grow for a while.
func (f *fleet) stable() {
	f.t.Helper()
	last, still := 0, 0
	require.Eventually(f.t, func() bool {
		total := 0
		for _, c := range f.conns {
			total += f.ff.peak(c.queue)
		}
		if total != last || total == 0 {
			last, still = total, 0
			return false
		}
		still++
		return still >= 40
	}, 20*time.Second, 5*time.Millisecond, "in-flight bytes never settled")
}

// publishPaced sends count messages in clumps, one clump every gap per message
// it holds, as a producer slower than the gateway is: the frames of a clump
// arrive together, and then the gateway is idle until the next.
func (c *fleetConn) publishPaced(count, clump int, body []byte, gap time.Duration) {
	next := time.Now()
	for sent := 0; sent < count; sent += clump {
		for range min(clump, count-sent) {
			c.publish(body)
		}
		next = next.Add(gap * time.Duration(clump))
		for time.Now().Before(next) {
		}
	}
}
