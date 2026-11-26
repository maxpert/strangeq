package server

import (
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/maxpert/amqp-go/broker"
	"github.com/maxpert/amqp-go/config"
	"github.com/maxpert/amqp-go/internal/cluster"
	"github.com/maxpert/amqp-go/internal/clusterqueue"
	"github.com/maxpert/amqp-go/internal/clusterraft"
	"github.com/maxpert/amqp-go/protocol"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap"
)

// fanoutFake is a one-machine cluster that counts what the publish path asks
// of it and lets a test fail chosen publish submits.
type fanoutFake struct {
	t     *testing.T
	shard func(string) uint64
	// hook may answer a publish submit instead of the machine. call counts the
	// queue's publish submits from 1.
	hook func(queue string, call int, wire []byte) ([]byte, error, bool)

	mu          sync.Mutex
	states      map[uint64]*localClusterMachine
	submits     map[string]int
	routeReads  int
	inflight    map[uint64]int
	maxInflight map[uint64]int
	allInflight int
	maxAll      int
}

func (f *fanoutFake) WorkShard(queue string) uint64 {
	if f.shard == nil {
		return 1
	}
	return f.shard(queue)
}

// stateFor is the machine of the shard that owns key. Each shard keeps its own
// dedup window, as in a cluster. Exchange catalogs live on shard 0.
func (f *fanoutFake) stateFor(key string) *localClusterMachine {
	shard := uint64(0)
	if len(key) == 0 || key[0] != 0 {
		shard = f.WorkShard(key)
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.states == nil {
		f.states = map[uint64]*localClusterMachine{}
	}
	if f.states[shard] == nil {
		state := &localClusterMachine{}
		upgrade, err := clusterqueue.EncodeUpgradeMachine(clusterqueue.MachineVersionPublishDedup)
		require.NoError(f.t, err)
		_, err = state.Submit(context.Background(), "", upgrade)
		require.NoError(f.t, err)
		f.states[shard] = state
	}
	return f.states[shard]
}

func (f *fanoutFake) totalSubmits() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	total := 0
	for _, n := range f.submits {
		total += n
	}
	return total
}

func (f *fanoutFake) Submit(ctx context.Context, key string, wire []byte) ([]byte, error) {
	if len(wire) > 0 && wire[0] == exchangePrefix {
		var request clusterExchangeCommand
		if json.Unmarshal(wire[1:], &request) == nil && request.Kind == exchangeDescribe {
			f.mu.Lock()
			f.routeReads++
			f.mu.Unlock()
		}
		return f.stateFor(key).Submit(ctx, key, wire)
	}
	command, err := clusterqueue.DecodeCommand(wire)
	if err != nil || (command.Kind != clusterqueue.PublishBatch && command.Kind != clusterqueue.PublishMessage) {
		return f.stateFor(key).Submit(ctx, key, wire)
	}
	shard := f.WorkShard(key)
	f.mu.Lock()
	if f.submits == nil {
		f.submits, f.inflight, f.maxInflight = map[string]int{}, map[uint64]int{}, map[uint64]int{}
	}
	f.submits[key]++
	call := f.submits[key]
	f.inflight[shard]++
	f.maxInflight[shard] = max(f.maxInflight[shard], f.inflight[shard])
	f.allInflight++
	f.maxAll = max(f.maxAll, f.allInflight)
	f.mu.Unlock()
	defer func() {
		f.mu.Lock()
		f.inflight[shard]--
		f.allInflight--
		f.mu.Unlock()
	}()
	if f.hook != nil {
		if reply, err, ok := f.hook(key, call, wire); ok {
			return reply, err
		}
	}
	return f.stateFor(key).Submit(ctx, key, wire)
}

// confirmLog records the confirms and returns a connection writes.
type confirmLog struct {
	mu      sync.Mutex
	acked   map[uint64]bool
	nacked  map[uint64]bool
	returns []string
	inBody  bool
}

func newConfirmLog(frames chan *protocol.Frame) *confirmLog {
	l := &confirmLog{acked: map[uint64]bool{}, nacked: map[uint64]bool{}}
	go func() {
		for frame := range frames {
			l.record(frame)
		}
	}()
	return l
}

func (l *confirmLog) settle(tag uint64, multiple, ack bool) {
	first := tag
	if multiple {
		first = 1
	}
	for t := first; t <= tag; t++ {
		if l.acked[t] || l.nacked[t] {
			continue
		}
		if ack {
			l.acked[t] = true
		} else {
			l.nacked[t] = true
		}
	}
}

func (l *confirmLog) record(frame *protocol.Frame) {
	l.mu.Lock()
	defer l.mu.Unlock()
	switch frame.Type {
	case protocol.FrameBody:
		if l.inBody {
			l.returns = append(l.returns, string(frame.Payload))
			l.inBody = false
		}
	case protocol.FrameMethod:
		if len(frame.Payload) < 4 {
			return
		}
		class, method := binary.BigEndian.Uint16(frame.Payload[0:2]), binary.BigEndian.Uint16(frame.Payload[2:4])
		if class != 60 {
			return
		}
		switch method {
		case protocol.BasicAck:
			ack := &protocol.BasicAckMethod{}
			if ack.Deserialize(frame.Payload[4:]) == nil {
				l.settle(ack.DeliveryTag, ack.Multiple, true)
			}
		case protocol.BasicNack:
			nack := &protocol.BasicNackMethod{}
			if nack.Deserialize(frame.Payload[4:]) == nil {
				l.settle(nack.DeliveryTag, nack.Multiple, false)
			}
		case 50:
			l.inBody = true
		}
	}
}

func (l *confirmLog) settled() int {
	l.mu.Lock()
	defer l.mu.Unlock()
	return len(l.acked) + len(l.nacked)
}

type fanoutOutcome struct {
	Acked   []uint64
	Nacked  []uint64
	Returns []string
	Queues  map[string][]string
}

func (l *confirmLog) snapshot() fanoutOutcome {
	l.mu.Lock()
	defer l.mu.Unlock()
	out := fanoutOutcome{Returns: slices.Clone(l.returns)}
	for tag := range l.acked {
		out.Acked = append(out.Acked, tag)
	}
	for tag := range l.nacked {
		out.Nacked = append(out.Nacked, tag)
	}
	slices.Sort(out.Acked)
	slices.Sort(out.Nacked)
	return out
}

type fanoutRig struct {
	t      *testing.T
	fake   *fanoutFake
	b      *ClusterBroker
	srv    *Server
	conn   *protocol.Connection
	ch     *protocol.Channel
	log    *confirmLog
	burst  *clusterPublishBurst
	staged int
}

func newFanoutRig(t *testing.T) *fanoutRig {
	t.Helper()
	fake := &fanoutFake{t: t}
	b := NewClusterBroker(fake)
	srv := &Server{Broker: b, Log: zap.NewNop(), Config: config.DefaultConfig()}
	conn, frames := newPipeConnWithFrames(t)
	ch := protocol.NewChannel(1, conn)
	conn.Channels.Store(ch.ID, ch)
	ch.ConfirmMode.Store(true)
	return &fanoutRig{
		t: t, fake: fake, b: b, srv: srv, conn: conn, ch: ch, log: newConfirmLog(frames),
		burst: &clusterPublishBurst{server: srv, broker: b, conn: conn},
	}
}

func (r *fanoutRig) declareFanout(exchange string, queues ...string) {
	r.t.Helper()
	require.NoError(r.t, r.b.DeclareExchange(exchange, "fanout", true, false, false, nil))
	for _, queue := range queues {
		_, err := r.b.DeclareQueue(queue, true, false, false, nil)
		require.NoError(r.t, err)
		require.NoError(r.t, r.b.BindQueue(queue, exchange, "", nil))
	}
}

func (r *fanoutRig) stage(exchange string, mandatory bool, bodies ...string) {
	r.t.Helper()
	for _, body := range bodies {
		pm := makeDurablePendingMessage(exchange, "", body)
		pm.Method.Mandatory = mandatory
		require.NoError(r.t, r.srv.processCompleteMessageWithBurst(r.conn, r.ch.ID, pm, r.burst))
		r.staged++
	}
}

func (r *fanoutRig) waitConfirms() {
	r.t.Helper()
	require.Eventually(r.t, func() bool { return r.log.settled() == r.staged }, 10*time.Second, time.Millisecond,
		"every publish is confirmed or nacked")
}

// drain returns what each queue holds, oldest first.
func (r *fanoutRig) drain(queues ...string) map[string][]string {
	r.t.Helper()
	out := map[string][]string{}
	for _, queue := range queues {
		for {
			message, _, _, err := r.b.GetMessageForGetOwned(queue, true, "audit")
			require.NoError(r.t, err)
			if message == nil {
				break
			}
			out[queue] = append(out[queue], string(message.Body))
		}
	}
	return out
}

func bodies(prefix string, n int) []string {
	out := make([]string, n)
	for i := range out {
		out[i] = fmt.Sprintf("%s-%04d", prefix, i)
	}
	return out
}

func TestClusterFanoutSubmitsOneBatchPerTargetAndReadsRoutesOncePerBurst(t *testing.T) {
	queues := []string{"fan-a", "fan-b", "fan-c", "fan-d"}
	r := newFanoutRig(t)
	r.declareFanout("fan", queues...)
	r.fake.routeReads = 0
	sent := bodies("m", 256)
	r.stage("fan", false, sent...)
	require.NoError(t, r.burst.flush())
	r.waitConfirms()

	const bursts = 256 / clusterqueue.MaxPublishBatchMessages
	require.LessOrEqual(t, r.fake.totalSubmits(), bursts*len(queues), "one batch per target per burst, not one submit per message")
	require.LessOrEqual(t, r.fake.routeReads, bursts, "one route read per burst")
	out := r.log.snapshot()
	require.Len(t, out.Acked, 256)
	require.Empty(t, out.Nacked)
	require.Empty(t, out.Returns)
	contents := r.drain(queues...)
	for _, queue := range queues {
		require.Equal(t, sent, contents[queue], "%s holds every message once, in order", queue)
	}
}

// scenario prepares the same fanout for both paths.
type fanoutScenario struct {
	name      string
	mandatory bool
	messages  int
	queues    []string
	setup     func(t *testing.T, r *fanoutRig)
	// stale lists queues the scenario deletes, leaving their bindings behind.
	stale []string
}

var capacityReply []byte

// fullShardReply is a real answer of a full shard.
func fullShardReply(t *testing.T) []byte {
	t.Helper()
	if capacityReply != nil {
		return capacityReply
	}
	state := &localClusterMachine{}
	b := NewClusterBroker(state)
	_, err := b.DeclareQueue("full", true, false, false, nil)
	require.NoError(t, err)
	record := b.publishRecord(nil, make([]byte, 64<<10))
	for range 2000 {
		command, err := clusterqueue.EncodeTaggedPublishCommand("full", 0, record, clusterqueue.PublishTag{})
		require.NoError(t, err)
		wire, err := state.Submit(context.Background(), "full", command)
		require.NoError(t, err)
		response, err := clusterqueue.DecodeResponse(wire)
		require.NoError(t, err)
		if response.Err() != nil {
			require.ErrorIs(t, response.Err(), clusterqueue.ErrCapacity)
			capacityReply = wire
			return wire
		}
	}
	t.Fatal("shard never reached capacity")
	return nil
}

func hookOnly(r *fanoutRig, queue string, reply func(call int, wire []byte) ([]byte, error, bool)) {
	r.fake.hook = func(q string, call int, wire []byte) ([]byte, error, bool) {
		if q != queue {
			return nil, nil, false
		}
		return reply(call, wire)
	}
}

func TestClusterFanoutMatchesThePerMessagePath(t *testing.T) {
	four := []string{"d-a", "d-b", "d-c", "d-d"}
	scenarios := []fanoutScenario{
		{name: "plain", messages: 10, queues: four},
		{name: "full burst", messages: clusterqueue.MaxPublishBatchMessages, queues: four},
		{name: "one target at capacity", messages: 10, queues: four, setup: func(t *testing.T, r *fanoutRig) {
			full := fullShardReply(t)
			hookOnly(r, "d-b", func(call int, _ []byte) ([]byte, error, bool) { return full, nil, call <= 3 })
		}},
		{name: "one target loses its reply after applying", messages: 10, queues: four, setup: func(t *testing.T, r *fanoutRig) {
			hookOnly(r, "d-c", func(call int, wire []byte) ([]byte, error, bool) {
				if call != 1 {
					return nil, nil, false
				}
				_, err := r.fake.stateFor("d-c").Submit(context.Background(), "d-c", wire)
				require.NoError(t, err)
				return nil, fmt.Errorf("reply lost: %w", cluster.ErrUncertain), true
			})
		}},
		{name: "one target loses the command before applying", messages: 10, queues: four, setup: func(t *testing.T, r *fanoutRig) {
			hookOnly(r, "d-c", func(call int, _ []byte) ([]byte, error, bool) {
				return nil, fmt.Errorf("lost: %w", cluster.ErrUncertain), call == 1
			})
		}},
		{name: "one target refuses before the log", messages: 10, queues: four, setup: func(t *testing.T, r *fanoutRig) {
			hookOnly(r, "d-a", func(call int, _ []byte) ([]byte, error, bool) {
				return nil, fmt.Errorf("busy: %w", clusterraft.ErrBusy), call <= 2
			})
		}},
		{name: "one target is stale", messages: 10, queues: four, stale: []string{"d-b"}},
		{name: "one target is stale and the publish is mandatory", messages: 10, queues: four, mandatory: true, stale: []string{"d-b"}},
		{name: "every target is stale", messages: 10, queues: four, stale: four},
		{name: "every target is stale and the publish is mandatory", messages: 10, queues: four, mandatory: true, stale: four},
		{name: "last target fails", messages: 10, queues: four, setup: func(t *testing.T, r *fanoutRig) {
			hookOnly(r, "d-d", func(int, []byte) ([]byte, error, bool) {
				return nil, fmt.Errorf("%w: closing", broker.ErrQueueClosed), true
			})
		}},
	}
	for _, sc := range scenarios {
		t.Run(sc.name, func(t *testing.T) {
			run := func(oldPath bool) fanoutOutcome {
				r := newFanoutRig(t)
				r.declareFanout("fan", sc.queues...)
				for _, queue := range sc.stale {
					_, err := r.b.DeleteQueue(queue, false, false)
					require.NoError(t, err)
				}
				if sc.setup != nil {
					sc.setup(t, r)
				}
				r.stage("fan", sc.mandatory, bodies("m", sc.messages)...)
				if oldPath {
					r.burst.publisher = clusterPublisherFor(r.conn, r.ch.ID)
					r.burst.resolve = resolveState{}
					require.NoError(t, r.burst.flushSingles(0))
					r.burst.discard()
				} else {
					require.NoError(t, r.burst.flush())
				}
				r.waitConfirms()
				out := r.log.snapshot()
				live := slices.DeleteFunc(slices.Clone(sc.queues), func(q string) bool { return slices.Contains(sc.stale, q) })
				out.Queues = r.drain(live...)
				if len(sc.stale) > 0 && len(live) > 0 {
					targets, err := r.b.route(context.Background(), "fan", "", nil)
					require.NoError(t, err)
					require.Len(t, targets, len(live), "a stale binding is pruned")
				}
				return out
			}
			want, got := run(true), run(false)
			require.Equal(t, want, got)
			if sc.mandatory && len(sc.stale) == len(sc.queues) {
				require.Len(t, got.Returns, sc.messages, "a mandatory publish no target stored is returned")
			}
			if sc.mandatory && len(sc.stale) < len(sc.queues) {
				require.Empty(t, got.Returns, "a mandatory publish some target stored is not returned")
			}
		})
	}
}

func TestClusterFanoutTargetsRunInParallelAcrossShardsAndInSeriesWithinOne(t *testing.T) {
	queues := []string{"p-a", "p-b", "p-c", "p-d"}
	t.Run("distinct shards overlap", func(t *testing.T) {
		r := newFanoutRig(t)
		r.fake.shard = func(q string) uint64 { return uint64(q[len(q)-1]) }
		r.declareFanout("fan", queues...)
		var arrived sync.WaitGroup
		arrived.Add(len(queues))
		everyone := make(chan struct{})
		go func() { arrived.Wait(); close(everyone) }()
		r.fake.hook = func(_ string, call int, _ []byte) ([]byte, error, bool) {
			if call != 1 {
				return nil, nil, false
			}
			arrived.Done()
			select {
			case <-everyone:
				return nil, nil, false
			case <-time.After(3 * time.Second):
				return nil, errors.New("targets did not submit together"), true
			}
		}
		r.stage("fan", false, bodies("m", 8)...)
		require.NoError(t, r.burst.flush())
		r.waitConfirms()
		require.Len(t, r.log.snapshot().Acked, 8)
		require.Empty(t, r.log.snapshot().Nacked)
	})
	t.Run("one shard never has two in flight", func(t *testing.T) {
		r := newFanoutRig(t)
		r.declareFanout("fan", queues...)
		r.fake.hook = func(string, int, []byte) ([]byte, error, bool) {
			time.Sleep(2 * time.Millisecond)
			return nil, nil, false
		}
		for range 6 {
			r.stage("fan", false, bodies("m", clusterqueue.MaxPublishBatchMessages)...)
			require.NoError(t, r.burst.flush())
		}
		r.waitConfirms()
		require.Equal(t, 1, r.fake.maxInflight[1], "in-flight batches of one channel on one shard would overflow its dedup window")
		out := r.log.snapshot()
		require.Empty(t, out.Nacked, "no batch is refused as a stale sequence")
		require.Len(t, out.Acked, 6*clusterqueue.MaxPublishBatchMessages)
	})
	t.Run("at most 16 targets at once", func(t *testing.T) {
		r := newFanoutRig(t)
		r.fake.shard = func(q string) uint64 { return uint64(len(q))*1000 + uint64(q[len(q)-1]) + uint64(q[len(q)-2])*256 }
		names := make([]string, 20)
		for i := range names {
			names[i] = fmt.Sprintf("w-%02d", i)
		}
		r.declareFanout("fan", names...)
		r.fake.hook = func(string, int, []byte) ([]byte, error, bool) {
			time.Sleep(20 * time.Millisecond)
			return nil, nil, false
		}
		r.stage("fan", false, bodies("m", 4)...)
		require.NoError(t, r.burst.flush())
		r.waitConfirms()
		require.Equal(t, 16, r.fake.maxAll)
		require.Len(t, r.log.snapshot().Acked, 4)
		for queue, got := range r.drain(names...) {
			require.Len(t, got, 4, queue)
		}
	})
}

func TestClusterFanoutArmsTheDepthGateFromAnyTargetReply(t *testing.T) {
	const gated, other = "gate-a", "gate-b"
	r := newFanoutRig(t)
	r.declareFanout("fan", gated, other)
	declared, err := r.b.describe(context.Background(), gated)
	require.NoError(t, err)
	open, err := clusterqueue.EncodeCommand(clusterqueue.QueueCommand{
		Kind: clusterqueue.OpenQueueSession, Queue: gated, Incarnation: declared.Incarnation,
		Session: 1, Owner: "consumer", Prefetch: 1, Consumer: true, Deadline: 1 << 40,
	})
	require.NoError(t, err)
	reply, err := r.fake.stateFor(gated).Submit(context.Background(), gated, open)
	require.NoError(t, err)
	response, err := clusterqueue.DecodeResponse(reply)
	require.NoError(t, err)
	require.NoError(t, response.Err())

	for range clusterDepthHWMMessages/clusterqueue.MaxPublishBatchMessages - 1 {
		r.stage("fan", false, bodies("m", clusterqueue.MaxPublishBatchMessages)...)
		require.NoError(t, r.burst.flush())
	}
	require.False(t, r.conn.DepthBackpressure.Load(), "under the mark the reader is not gated")
	r.stage("fan", false, bodies("m", clusterqueue.MaxPublishBatchMessages)...)
	require.NoError(t, r.burst.flush())
	require.True(t, r.conn.DepthBackpressure.Load(), "the burst that reaches the mark on one target gates the reader")
	require.EqualValues(t, 1, r.srv.DepthGatedCurrent())
}

func TestClusterFanoutNeverGatesWithoutConsumers(t *testing.T) {
	r := newFanoutRig(t)
	r.declareFanout("fan", "idle-a", "idle-b")
	for range 2 * clusterDepthHWMMessages / clusterqueue.MaxPublishBatchMessages {
		r.stage("fan", false, bodies("m", clusterqueue.MaxPublishBatchMessages)...)
		require.NoError(t, r.burst.flush())
	}
	require.False(t, r.conn.DepthBackpressure.Load())
}

func TestClusterFanoutParksTheReaderWhileATargetWaitsForRoomAndEndsWithTheConnection(t *testing.T) {
	r := newFanoutRig(t)
	r.declareFanout("fan", "room-a", "room-b")
	full := fullShardReply(t)
	hookOnly(r, "room-b", func(int, []byte) ([]byte, error, bool) { return full, nil, true })
	r.stage("fan", false, bodies("m", 6)...)
	finished := make(chan error, 1)
	go func() { finished <- r.burst.flush() }()
	require.Eventually(t, func() bool { return r.conn.DepthBackpressure.Load() }, 3*time.Second, time.Millisecond,
		"a target waiting for room holds the reader")
	require.Zero(t, r.log.settled(), "no item is confirmed while a target has not stored it")
	close(r.conn.Done)
	select {
	case err := <-finished:
		require.NoError(t, err)
	case <-time.After(5 * time.Second):
		t.Fatal("closing the connection did not release the waiting burst")
	}
	require.Zero(t, r.log.settled())
	gate, ok := r.conn.DepthGateValue().(*clusterParkGate)
	require.True(t, ok)
	require.False(t, gate.AtHighWaterMark(), "the reader gate is released")
}

func TestClusterFanoutFence(t *testing.T) {
	const total = 10000
	queues := []string{"f-a", "f-b", "f-c", "f-d"}
	r := newFanoutRig(t)
	r.declareFanout("fan", queues...)
	r.fake.routeReads = 0
	for _, body := range bodies("m", total) {
		r.stage("fan", false, body)
	}
	require.NoError(t, r.burst.flush())
	r.waitConfirms()

	bursts := (total + clusterqueue.MaxPublishBatchMessages - 1) / clusterqueue.MaxPublishBatchMessages
	require.LessOrEqual(t, r.fake.totalSubmits(), bursts*len(queues)*5/4, "publish proposals")
	require.LessOrEqual(t, r.fake.routeReads, bursts*5/4, "route reads")
	require.Len(t, r.log.snapshot().Acked, total)
	for _, queue := range queues {
		info, err := r.b.describe(context.Background(), queue)
		require.NoError(t, err)
		require.EqualValues(t, total, info.Ready, queue)
	}
}
