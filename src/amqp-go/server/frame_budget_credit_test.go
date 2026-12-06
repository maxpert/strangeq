package server

import (
	"bytes"
	"context"
	"io"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/maxpert/amqp-go/internal/cluster"
	"github.com/maxpert/amqp-go/internal/clusterqueue"
	"github.com/maxpert/amqp-go/internal/clusterraft"
	"github.com/maxpert/amqp-go/protocol"
	amqp "github.com/rabbitmq/amqp091-go"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// The frame budget is the credit a connection's reader has with its frame
// processor: one publish batch per batch in flight plus one negotiated frame.
// These tests hold it to that size, to RabbitMQ's chunked grants, and to the
// frames a parked reader must still let through.

// creditBudget is the budget at frame_max 131072 (the server default) with one
// batch in flight: a lone process node, or a broker that is not a cluster.
const creditBudget = int64(clusterqueue.MaxPublishBatchBytes) + 131072 + 64

// The budget always holds a full publish batch for every batch the connection
// may keep in flight, plus a frame of the negotiated size, so the batches the
// processor issues next can always form: one batch on a lone process node and
// on a broker that is not a cluster, a window of them on a quorum node.
func TestFrameBudgetHoldsTheWindowsBatchesAndAFrame(t *testing.T) {
	fake := &windowFake{uncertainSubmitter: &uncertainSubmitter{}}
	for _, tc := range []struct {
		name    string
		broker  UnifiedBroker
		batches int64
	}{
		{"not a cluster", nil, 1},
		{"lone process node", NewClusterBroker(localWindowFake{fake}), 1},
		{"quorum node", NewClusterBroker(fake), clusterWindowBatches},
	} {
		srv := &Server{Broker: tc.broker}
		for _, frameMax := range []uint32{4096, 131072, clusterqueue.MaxPublishBatchBytes, 0, 1 << 30} {
			conn := protocol.NewConnection(nil)
			conn.MaxFrameSize = frameMax
			frame := int64(frameMax)
			if frameMax == 0 || frame > clusterqueue.MaxPublishBatchBytes {
				frame = clusterqueue.MaxPublishBatchBytes // a frame larger than a batch cannot share one
			}
			require.Equal(t, tc.batches*clusterqueue.MaxPublishBatchBytes+frame+frameChargeOverhead, srv.frameQueueByteBudget(conn),
				"%s, frame_max %d: the budget must be a publish batch per batch in flight plus one frame", tc.name, frameMax)
		}
	}
}

// A release wakes a parked reader only once at most half the budget is
// queued, then on every release below that: RabbitMQ's credit_flow grants a
// blocked sender its credit back in chunks (credit_flow.erl, 200 of 400), not
// one message at a time.
func TestFrameBudgetWakesTheReaderAtHalf(t *testing.T) {
	srv := &Server{}
	conn := protocol.NewConnection(nil)
	conn.MaxFrameSize = 131072
	const cost = 64<<10 + frameChargeOverhead
	conn.FrameQueueBytes.Store(creditBudget)
	var woke []int
	for k := 1; k <= 17; k++ {
		srv.releaseFrameBudget(conn, cost)
		select {
		case <-conn.FrameBudgetWake:
			woke = append(woke, k)
		default:
		}
	}
	// 1,179,712 - k x 65,600 <= 589,856 from k = 9 on.
	require.Equal(t, []int{9, 10, 11, 12, 13, 14, 15, 16, 17}, woke,
		"releases that woke the reader: none above half the budget, every one at or below it")
}

// applyGate holds every apply of a lone process node until released, which
// stalls the connection's frame processor inside its commit.
type applyGate struct {
	mu   sync.Mutex
	held chan struct{}
}

func (g *applyGate) hold() {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.held = make(chan struct{})
}

func (g *applyGate) release() {
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.held != nil {
		close(g.held)
		g.held = nil
	}
}

func (g *applyGate) wait() {
	g.mu.Lock()
	held := g.held
	g.mu.Unlock()
	if held != nil {
		<-held
	}
}

type gatedClusterMachine struct {
	*ClusterMachine
	gate *applyGate
}

func (m gatedClusterMachine) Apply(data []byte) []byte {
	m.gate.wait()
	return m.ClusterMachine.Apply(data)
}

func (m gatedClusterMachine) ApplyCommitted(data []byte, wantReply bool) ([]byte, error) {
	m.gate.wait()
	return m.ClusterMachine.ApplyCommitted(data, wantReply)
}

func (m gatedClusterMachine) ApplyJournaled(data []byte, wantReply bool, source io.ReaderAt) ([]byte, error) {
	m.gate.wait()
	return m.ClusterMachine.ApplyJournaled(data, wantReply, source)
}

func (m gatedClusterMachine) ApplyJournaledReply(data []byte, wantReply bool, source io.ReaderAt) (reply []byte, deferred func() ([]byte, error), err error) {
	m.gate.wait()
	return m.ClusterMachine.ApplyJournaledReply(data, wantReply, source)
}

// serveGatedProcessNode serves the production single-node shape with every
// apply behind gate and the reader's backpressure probe set to an hour, so a
// parked reader resumes only on a budget wake.
func serveGatedProcessNode(t *testing.T, gate *applyGate) (srv *Server, url string) {
	t.Helper()
	hot := clusterqueue.NewShardedHotPayloadCache(clusterqueue.NodeHotPayloadBytes)
	node, err := cluster.OpenLocal(cluster.Config{
		Directory: t.TempDir(), Shards: 1, ProcessDurability: true,
		NewMachine: func(shard uint64) clusterraft.Machine {
			return gatedClusterMachine{ClusterMachine: NewClusterHotPayloadMachine(hot.ForShard(shard)), gate: gate}
		},
	})
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, node.Close()) })
	cfg := testConfig()
	cfg.Network.Address = "127.0.0.1:0"
	cfg.Network.ReaderBackpressureProbeMS = int64(time.Hour / time.Millisecond)
	cfg.Storage.Path = t.TempDir()
	srv, err = NewServerBuilder().WithConfig(cfg).WithUnifiedBroker(NewClusterBroker(node)).Build()
	require.NoError(t, err)
	started := make(chan error, 1)
	go func() { started <- srv.Start() }()
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		_ = srv.Shutdown(ctx)
		require.NoError(t, <-started)
	})
	require.Eventually(t, srv.IsListening, 5*time.Second, 10*time.Millisecond)
	t.Cleanup(gate.release) // runs first: a failed test must not leave the node stalled
	srv.Mutex.RLock()
	defer srv.Mutex.RUnlock()
	return srv, "amqp://guest:guest@" + srv.Listener.Addr().String() + "/"
}

// requireSent waits for the client goroutine that publishes behind the parked
// reader. The bound only guards a hang: with the probe at an hour, a reader
// that no wake reaches stays parked and the client's writes never finish.
func requireSent(t *testing.T, sent <-chan error) {
	t.Helper()
	select {
	case err := <-sent:
		require.NoError(t, err, "the client's frames behind the parked reader must all complete")
	case <-time.After(30 * time.Second):
		t.Fatal("the reader stayed parked after the commit resumed: no budget wake reached it")
	}
}

// requireReaderParks waits for the event that a reader parked on its frame
// budget. Under the old 32 MiB budget a few MiB never park it. On failure it
// opens the gate first, so the test's deferred closes can finish.
func requireReaderParks(t *testing.T, srv *Server, gate *applyGate) {
	t.Helper()
	if !assert.Eventually(t, func() bool { return srv.ReaderPausedCurrent() == 1 }, 10*time.Second, time.Millisecond,
		"the reader never parked: the frame budget did not bind on a flood behind a stalled commit") {
		gate.release()
		t.FailNow()
	}
}

// A connection that publishes and consumes floods 64 publishes of 64 KiB while
// its commit is stalled, then acks a delivery and closes the publishing
// channel. The reader parks on the budget. Once the commit resumes, the wake
// alone (the probe is an hour) must carry every frame through: exactly 65
// confirms in order, the ack applied (the next delivery arrives and exactly
// N-1 messages are ready), and the channel's close-ok.
func TestFrameBudgetParkedFloodStillAppliesAckAndClose(t *testing.T) {
	const (
		queue = "credit.flood"
		n     = 64
		size  = 64 << 10
	)
	gate := new(applyGate)
	srv, url := serveGatedProcessNode(t, gate)
	connection, err := amqp.Dial(url)
	require.NoError(t, err)
	consumer, err := connection.Channel()
	require.NoError(t, err)
	publisher, err := connection.Channel()
	require.NoError(t, err)
	_, err = publisher.QueueDeclare(queue, true, false, false, false, nil)
	require.NoError(t, err)
	require.NoError(t, publisher.Confirm(false))
	confirms := publisher.NotifyPublish(make(chan amqp.Confirmation, n+1))
	require.NoError(t, consumer.Qos(1, 0, false))
	deliveries, err := consumer.Consume(queue, "", false, false, false, false, nil)
	require.NoError(t, err)

	publish := func(i int) error {
		return publisher.PublishWithContext(context.Background(), "", queue, false, false,
			amqp.Publishing{DeliveryMode: amqp.Persistent, Body: distinctBody(size, i)})
	}
	require.NoError(t, publish(0))
	require.Equal(t, uint64(1), (<-confirms).DeliveryTag)
	first := <-deliveries
	require.True(t, bytes.Equal(distinctBody(size, 0), first.Body))

	gate.hold()
	sent := make(chan error, 1)
	go func() {
		for i := 1; i <= n; i++ {
			if err := publish(i); err != nil {
				sent <- err
				return
			}
		}
		if err := first.Ack(false); err != nil {
			sent <- err
			return
		}
		sent <- publisher.Close()
	}()
	requireReaderParks(t, srv, gate)
	gate.release()

	requireSent(t, sent) // the publishes, the ack and channel.close
	for tag := uint64(2); tag <= n+1; tag++ {
		c, ok := <-confirms
		require.True(t, ok, "confirm %d missing", tag)
		require.True(t, c.Ack)
		require.Equal(t, tag, c.DeliveryTag)
	}
	_, open := <-confirms
	require.False(t, open, "exactly %d confirms, then the channel closed", n+1)

	next := <-deliveries
	require.True(t, bytes.Equal(distinctBody(size, 1), next.Body), "the ack must free the prefetch slot for message 1")
	inspect, err := connection.Channel()
	require.NoError(t, err)
	q, err := inspect.QueueDeclarePassive(queue, true, false, false, false, nil)
	require.NoError(t, err)
	require.Equal(t, n-1, q.Messages, "message 0 acked, message 1 unacked: exactly n-1 ready")
	require.NoError(t, connection.Close())
}

// A 16 MiB message (129 body frames at frame_max 131072) arrives while the
// commit ahead of it is stalled, so the reader parks partway through it on a
// budget of about 1.1 MB. Resumed by wakes alone, it is confirmed once and
// delivered byte for byte.
func TestFrameBudgetCarriesALargeBodyThroughParks(t *testing.T) {
	const queue = "credit.large"
	gate := new(applyGate)
	srv, url := serveGatedProcessNode(t, gate)
	connection, err := amqp.Dial(url)
	require.NoError(t, err)
	defer connection.Close()
	ch, err := connection.Channel()
	require.NoError(t, err)
	_, err = ch.QueueDeclare(queue, true, false, false, false, nil)
	require.NoError(t, err)
	require.NoError(t, ch.Confirm(false))
	confirms := ch.NotifyPublish(make(chan amqp.Confirmation, 2))

	small, large := distinctBody(64<<10, 0), distinctBody(16<<20, 1)
	gate.hold()
	sent := make(chan error, 1)
	go func() {
		for _, body := range [][]byte{small, large} {
			if err := ch.PublishWithContext(context.Background(), "", queue, false, false,
				amqp.Publishing{DeliveryMode: amqp.Persistent, Body: body}); err != nil {
				sent <- err
				return
			}
		}
		sent <- nil
	}()
	requireReaderParks(t, srv, gate)
	gate.release()
	requireSent(t, sent)
	for tag := uint64(1); tag <= 2; tag++ {
		c := <-confirms
		require.True(t, c.Ack)
		require.Equal(t, tag, c.DeliveryTag)
	}
	requireExactQueue(t, ch, queue, [][]byte{small, large})
}

// With the frame processor stalled under a 64 KiB flood, the budget alone
// bounds what the reader holds: 17 frames queued (17 x 65,600 B fit 1,179,712
// B, an 18th does not), then exactly one frame read into pending and the
// reader parked. With the probe at an hour nothing else is read while the park
// lasts under it (59 minutes in a synctest bubble, so the time passes
// deterministically). A probe that fires during the park reads one more frame
// into pending each time; that is the only other path into pending.
func TestFrameBudgetParkHoldsOneFrameInPending(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		srv, conn, clientConn := newMemboundRig(t, 0)
		conn.MaxFrameSize = 131072
		rt := srv.runtimeFor(conn)
		done := make(chan struct{})
		defer stopReader(conn, done)
		go srv.readFrames(rt, done)
		var sent atomic.Int64
		startBodyFrameWriter(t, clientConn, 64<<10, &sent)

		synctest.Wait()
		require.Equal(t, int64(1), srv.ReaderPausedCurrent(), "the reader parks on the budget")
		time.Sleep(59 * time.Minute)
		synctest.Wait()
		require.Equal(t, 17*frameCost(&protocol.Frame{Size: 64 << 10}), conn.FrameQueueBytes.Load(),
			"the budget holds exactly 17 frames of 64 KiB")
		require.Equal(t, int64(64<<10), srv.ReaderPendingPeakBytes(),
			"a parked reader holds exactly one frame in pending: the one the budget refused")
	})
}

// A reader waiting on a publish lease still hands pending frames to the
// processor only while the frame budget allows: the lease-wait hand-off is the
// third admit site and reads the same budget as the other two.
func TestFrameBudgetHoldsDuringALeaseWait(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		srv, conn, clientConn := newMemboundRig(t, 1050) // m1+h1+b1 fit; m2 does not
		srv.publishLimiter()                             // run its once first, so the fixture limiter below stays
		srv.limiter = NewPublishLimiter(2000)            // msg2's lease (1384) waits behind msg1's
		rt := srv.runtimeFor(conn)
		done := make(chan struct{})
		defer stopReader(conn, done)
		go srv.readFrames(rt, done)

		w := func(f *protocol.Frame) { require.NoError(t, protocol.WriteFrame(clientConn, f)) }
		method := func() *protocol.Frame {
			data, _ := (&protocol.BasicPublishMethod{RoutingKey: "q"}).Serialize()
			return protocol.EncodeMethodFrameForChannel(1, 60, 40, data)
		}
		header := func() *protocol.Frame {
			hp, _ := (&protocol.ContentHeader{ClassID: 60, BodySize: 800}).Serialize()
			return &protocol.Frame{Type: protocol.FrameHeader, Channel: 1, Size: uint32(len(hp)), Payload: hp}
		}
		w(method())
		w(header())
		w(&protocol.Frame{Type: protocol.FrameBody, Channel: 1, Size: 800, Payload: make([]byte, 800)})
		w(method())
		w(header())
		synctest.Wait()
		require.Equal(t, 1, leaseWaiters(srv), "msg2's header waits on the lease")
		require.Len(t, conn.FrameQueue, 3, "m2 stays in pending: the budget has no room for it during the lease wait")
		require.LessOrEqual(t, conn.FrameQueueBytes.Load(), int64(1050))

		for range 3 { // the processor takes m1, h1, b1: the last release drops the queue to half or below
			f := <-conn.FrameQueue
			srv.releaseFrameBudget(conn, frameCost(f))
		}
		synctest.Wait()
		require.Len(t, conn.FrameQueue, 1, "with room again, the waiting reader hands m2 off")
		require.Equal(t, 1, leaseWaiters(srv), "and is still waiting on the lease")
		f := <-conn.FrameQueue
		require.Equal(t, byte(protocol.FrameMethod), f.Type)
		srv.releaseFrameBudget(conn, frameCost(f))
		conn.LeaseFIFO.Pop().Abort() // msg1's lease: msg2's grant follows
		synctest.Wait()
		require.Len(t, conn.FrameQueue, 1, "the granted header follows m2")
		conn.LeaseFIFO.Pop().Abort()
	})
}

// A reader on a node that keeps a window of batches in flight (a quorum node,
// or a lone flush or barrier node) parks only once a publish batch per window
// slot plus a frame is queued, and holds one frame in pending while parked.
func TestFrameBudgetParksAWindowNodeAtItsWindow(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		srv, conn, clientConn := newMemboundRig(t, 0)
		srv.Broker = NewClusterBroker(&windowFake{uncertainSubmitter: &uncertainSubmitter{}})
		conn.MaxFrameSize = 131072
		rt := srv.runtimeFor(conn)
		done := make(chan struct{})
		defer stopReader(conn, done)
		go srv.readFrames(rt, done)
		var sent atomic.Int64
		startBodyFrameWriter(t, clientConn, 64<<10, &sent)

		synctest.Wait()
		cost := frameCost(&protocol.Frame{Size: 64 << 10})
		budget := int64(clusterWindowBatches)*clusterqueue.MaxPublishBatchBytes + 131072 + frameChargeOverhead
		require.Equal(t, int64(1), srv.ReaderPausedCurrent(), "the reader parks on the window budget")
		require.Equal(t, budget/cost*cost, conn.FrameQueueBytes.Load(),
			"the reader queues every whole 64 KiB frame the 16-batch budget holds (257), not one batch's 17")
		require.Equal(t, int64(64<<10), srv.ReaderPendingPeakBytes(), "and holds the refused frame in pending")
	})
}
