package server

import (
	"context"
	"errors"
	"fmt"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/maxpert/amqp-go/internal/cluster"
	"github.com/maxpert/amqp-go/internal/clusterqueue"
	"github.com/maxpert/amqp-go/protocol"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap"
)

// cmdLog records every queue command a fake sees, with a per-kind ordinal.
type cmdLog struct {
	mu     sync.Mutex
	cmds   []clusterqueue.QueueCommand
	counts map[clusterqueue.QueueCommandKind]int
}

func (l *cmdLog) add(c clusterqueue.QueueCommand) int {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.counts == nil {
		l.counts = map[clusterqueue.QueueCommandKind]int{}
	}
	l.counts[c.Kind]++
	l.cmds = append(l.cmds, c)
	return l.counts[c.Kind]
}

func (l *cmdLog) of(kinds ...clusterqueue.QueueCommandKind) []clusterqueue.QueueCommand {
	l.mu.Lock()
	defer l.mu.Unlock()
	var out []clusterqueue.QueueCommand
	for _, c := range l.cmds {
		for _, kind := range kinds {
			if c.Kind == kind {
				out = append(out, c)
			}
		}
	}
	return out
}

// dedupRig is a confirm or plain publisher channel on a gateway whose shard is
// an uncertainSubmitter running the given machine version.
type dedupRig struct {
	t      *testing.T
	fake   *uncertainSubmitter
	sub    ClusterSubmitter
	b      *ClusterBroker
	srv    *Server
	conn   *protocol.Connection
	output chan *protocol.Frame
	ch     *protocol.Channel
	burst  *clusterPublishBurst
	queue  string
	log    cmdLog
	// plan picks the fault for a command; n counts commands of its kind from 1.
	plan func(c clusterqueue.QueueCommand, n int) faultMode
}

func (r *dedupRig) fault(_ int, data []byte) faultMode {
	c, err := clusterqueue.DecodeCommand(data)
	if err != nil {
		return faultPass
	}
	n := r.log.add(c)
	if r.plan == nil {
		return faultPass
	}
	return r.plan(c, n)
}

const dedupQueue = "dedup-q"

func newDedupRig(t *testing.T, confirm bool) *dedupRig {
	t.Helper()
	fake := &uncertainSubmitter{}
	r := &dedupRig{t: t, fake: fake, queue: dedupQueue}
	fake.fault = r.fault
	r.attach(fake, confirm)
	_, err := r.b.DeclareQueue(r.queue, true, false, false, nil)
	require.NoError(t, err)
	return r
}

func (r *dedupRig) attach(sub ClusterSubmitter, confirm bool) {
	r.sub = sub
	r.b = NewClusterBroker(sub)
	r.srv = &Server{Broker: r.b, Log: zap.NewNop(), Config: testConfig()}
	r.conn, r.output = newPipeConnWithFrames(r.t)
	r.ch = protocol.NewChannel(1, r.conn)
	r.conn.Channels.Store(r.ch.ID, r.ch)
	r.ch.ConfirmMode.Store(confirm)
	r.burst = &clusterPublishBurst{server: r.srv, broker: r.b, conn: r.conn}
}

func (r *dedupRig) add(exchange, key string, bodies ...string) {
	r.t.Helper()
	for _, body := range bodies {
		require.NoError(r.t, r.srv.processCompleteMessageWithBurst(r.conn, r.ch.ID, makeDurablePendingMessage(exchange, key, body), r.burst))
	}
}

func (r *dedupRig) publish(bodies ...string) error {
	r.t.Helper()
	r.add("", r.queue, bodies...)
	return r.burst.flush()
}

// confirms reads confirm frames until want tags are settled.
func (r *dedupRig) confirms(want int) (acked, nacked []uint64) {
	r.t.Helper()
	settled := map[uint64]bool{}
	for len(settled) < want {
		_, method, payload := nextMethodFrame(r.t, r.output)
		switch method {
		case protocol.BasicAck:
			ack := &protocol.BasicAckMethod{}
			require.NoError(r.t, ack.Deserialize(payload))
			lo := ack.DeliveryTag
			if ack.Multiple {
				lo = 1
			}
			for tag := lo; tag <= ack.DeliveryTag; tag++ {
				if _, done := settled[tag]; !done {
					settled[tag] = true
					acked = append(acked, tag)
				}
			}
		case protocol.BasicNack:
			nack := &protocol.BasicNackMethod{}
			require.NoError(r.t, nack.Deserialize(payload))
			require.False(r.t, nack.Multiple)
			settled[nack.DeliveryTag] = false
			nacked = append(nacked, nack.DeliveryTag)
		default:
			r.t.Fatalf("unexpected method %d", method)
		}
	}
	return acked, nacked
}

func (r *dedupRig) requireNoFrames(wait time.Duration) {
	r.t.Helper()
	select {
	case frame := <-r.output:
		r.t.Fatalf("unexpected frame %+v", frame)
	case <-time.After(wait):
	}
}

func (r *dedupRig) describe() uint64 {
	r.t.Helper()
	return describeReady(r.t, r.fake, r.queue)
}

func describeReady(t *testing.T, fake *uncertainSubmitter, queue string) uint64 {
	t.Helper()
	request, err := clusterqueue.EncodeCommand(clusterqueue.QueueCommand{Kind: clusterqueue.DescribeQueue, Queue: queue})
	require.NoError(t, err)
	fake.mu.Lock()
	raw, err := fake.machine.ApplyCommitted(request, true)
	fake.mu.Unlock()
	require.NoError(t, err)
	response, err := clusterqueue.DecodeResponse(raw)
	require.NoError(t, err)
	require.NoError(t, response.Err())
	return response.Queue.Ready
}

// drain consumes the queue and returns every body in order.
func (r *dedupRig) drain() []string {
	r.t.Helper()
	var bodies []string
	r.t.Cleanup(func() { r.b.RequeueGetDeliveries("audit") }) // ends the get session's renewals
	for {
		message, _, _, err := r.b.GetMessageForGetOwned(r.queue, true, "audit")
		require.NoError(r.t, err)
		if message == nil {
			return bodies
		}
		bodies = append(bodies, string(message.Body))
	}
}

// seed stores bodies directly on the shard as the tagged attempt (id, seq) would.
func (r *dedupRig) seed(seq uint64, bodies ...string) {
	r.t.Helper()
	r.seedTagged(r.fake, r.queue, r.ch.ClusterPublisher.ID, seq, bodies...)
}

func (r *dedupRig) seedTagged(fake *uncertainSubmitter, queue string, id [2]uint64, seq uint64, bodies ...string) {
	r.t.Helper()
	info := describeInfo(r.t, fake, queue)
	records := make([]clusterqueue.PublishRecord, len(bodies))
	for i, body := range bodies {
		header, err := encodeClusterMessageHeader(&protocol.Message{Body: []byte(body), DeliveryMode: 2})
		require.NoError(r.t, err)
		records[i] = r.b.publishRecord(header, []byte(body))
	}
	tag := clusterqueue.PublishTag{ID: clusterqueue.EnqueuerID(id), Seq: seq, T: time.Now().UnixMilli()}
	var command []byte
	var err error
	if len(records) == 1 {
		command, err = clusterqueue.EncodeTaggedPublishCommand(queue, info.Incarnation, records[0], tag)
	} else {
		command, err = clusterqueue.EncodeTaggedPublishBatchRecords(queue, info.Incarnation, records, tag)
	}
	require.NoError(r.t, err)
	fake.mu.Lock()
	raw, err := fake.machine.ApplyCommitted(command, true)
	fake.mu.Unlock()
	require.NoError(r.t, err)
	response, err := clusterqueue.DecodeResponse(raw)
	require.NoError(r.t, err)
	require.NoError(r.t, response.Err())
	if len(bodies) > 1 {
		require.EqualValues(r.t, len(bodies), response.Count)
	}
}

func describeInfo(t *testing.T, fake *uncertainSubmitter, queue string) clusterqueue.QueueInfo {
	t.Helper()
	request, err := clusterqueue.EncodeCommand(clusterqueue.QueueCommand{Kind: clusterqueue.DescribeQueue, Queue: queue})
	require.NoError(t, err)
	fake.mu.Lock()
	raw, err := fake.machine.ApplyCommitted(request, true)
	fake.mu.Unlock()
	require.NoError(t, err)
	response, err := clusterqueue.DecodeResponse(raw)
	require.NoError(t, err)
	return response.Queue
}

func onlyKind(kind clusterqueue.QueueCommandKind, n int, mode faultMode) func(clusterqueue.QueueCommand, int) faultMode {
	return func(c clusterqueue.QueueCommand, count int) faultMode {
		if c.Kind == kind && count == n {
			return mode
		}
		return faultPass
	}
}

func TestClusterPublishResolvesLostReplyWithAck(t *testing.T) {
	r := newDedupRig(t, true)
	r.plan = onlyKind(clusterqueue.PublishBatch, 1, faultApplyLoseReply)
	applied := r.fake.totalApplies()
	require.NoError(t, r.publish("a", "b", "c"))
	acked, nacked := r.confirms(3)
	require.Equal(t, []uint64{1, 2, 3}, acked)
	require.Empty(t, nacked)
	require.Equal(t, applied+2, r.fake.totalApplies(), "one batch apply and one fence apply, nothing else")

	batches, fences := r.log.of(clusterqueue.PublishBatch), r.log.of(clusterqueue.FencePublishes)
	require.Len(t, batches, 1, "a stored batch is never sent again")
	require.Len(t, fences, 1)
	require.Equal(t, batches[0].PublisherTag().ID, fences[0].PublisherTag().ID)
	require.Equal(t, batches[0].PublisherTag().Seq, fences[0].PublisherTag().Seq)
	require.Equal(t, batches[0].PublisherTag().T, fences[0].PublisherTag().T, "the fence repeats the attempt's time")
	require.EqualValues(t, 3, fences[0].PublisherTag().N)
	require.Equal(t, []string{"a", "b", "c"}, r.drain())
	require.EqualValues(t, 1, r.b.PublishResolutions())
	require.EqualValues(t, 1, r.b.PublishResolvedStored())
	require.Zero(t, r.b.PublishUnresolved())
}

func TestClusterPublishResolvesLostReplyWithAckSingleRecord(t *testing.T) {
	r := newDedupRig(t, true)
	r.plan = onlyKind(clusterqueue.PublishMessage, 1, faultApplyLoseReply)
	require.NoError(t, r.publish("only"))
	acked, nacked := r.confirms(1)
	require.Equal(t, []uint64{1}, acked)
	require.Empty(t, nacked)
	require.Len(t, r.log.of(clusterqueue.PublishMessage), 1)
	require.Len(t, r.log.of(clusterqueue.FencePublishes), 1)
	require.Equal(t, []string{"only"}, r.drain())
}

func TestClusterPublishResubmitsWhenNotStored(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := newDedupRig(t, true)
		r.plan = onlyKind(clusterqueue.PublishBatch, 1, faultLoseBeforeApply)
		require.NoError(t, r.publish("a", "b", "c"))
		acked, nacked := r.confirms(3)
		require.Equal(t, []uint64{1, 2, 3}, acked)
		require.Empty(t, nacked)

		batches := r.log.of(clusterqueue.PublishBatch)
		require.Len(t, batches, 2, "the unstored batch is submitted again")
		require.Equal(t, batches[0].PublisherTag().ID, batches[1].PublisherTag().ID)
		require.EqualValues(t, batches[0].PublisherTag().Seq+3, batches[1].PublisherTag().Seq, "the resubmission takes fresh sequences")
		require.Len(t, r.log.of(clusterqueue.FencePublishes), 1)

		require.NoError(t, r.fake.replayLate())
		require.Equal(t, []string{"a", "b", "c"}, r.drain(), "the fenced late copy stores nothing")
		require.EqualValues(t, 1, r.b.PublishResolutions())
		require.Zero(t, r.b.PublishResolvedStored())
		r.requireNoFrames(50 * time.Millisecond)
	})
}

func TestClusterPublishResubmitsSingleRecordWhenNotStored(t *testing.T) {
	r := newDedupRig(t, true)
	r.plan = onlyKind(clusterqueue.PublishMessage, 1, faultLoseBeforeApply)
	require.NoError(t, r.publish("only"))
	acked, _ := r.confirms(1)
	require.Equal(t, []uint64{1}, acked)
	singles := r.log.of(clusterqueue.PublishMessage)
	require.Len(t, singles, 2)
	require.EqualValues(t, singles[0].PublisherTag().Seq+1, singles[1].PublisherTag().Seq)
	require.NoError(t, r.fake.replayLate())
	require.Equal(t, []string{"only"}, r.drain())
}

func TestClusterPublishPartialBatchAfterFence(t *testing.T) {
	r := newDedupRig(t, true)
	clusterPublisherOf(r.ch)
	r.seed(1, "a", "b")
	r.plan = onlyKind(clusterqueue.PublishBatch, 1, faultLoseBeforeApply)
	require.NoError(t, r.publish("a", "b", "c"))
	acked, nacked := r.confirms(3)
	require.Equal(t, []uint64{1, 2, 3}, acked)
	require.Empty(t, nacked)

	fences := r.log.of(clusterqueue.FencePublishes)
	require.Len(t, fences, 1)
	singles := r.log.of(clusterqueue.PublishMessage)
	require.Len(t, singles, 1, "the one unstored record is resubmitted alone")
	require.EqualValues(t, 4, singles[0].PublisherTag().Seq, "fresh sequence, not the fenced 3")
	require.NoError(t, r.fake.replayLate())
	require.Equal(t, []string{"a", "b", "c"}, r.drain(), "stored prefix + resubmitted suffix, once each")
}

func TestClusterPublishNonPrefixFenceAnswerAcksPrefixAndNacksRest(t *testing.T) {
	r := newDedupRig(t, true)
	clusterPublisherOf(r.ch)
	r.seed(1, "a")
	r.seed(3, "c")
	r.plan = onlyKind(clusterqueue.PublishBatch, 1, faultLoseBeforeApply)
	require.NoError(t, r.publish("a", "b", "c"))
	acked, nacked := r.confirms(3)
	require.Equal(t, []uint64{1}, acked)
	require.ElementsMatch(t, []uint64{2, 3}, nacked)
	require.EqualValues(t, 1, r.b.PublishUnresolved())
	require.Len(t, r.log.of(clusterqueue.PublishBatch), 1)
}

// shardRouter spreads queues over two uncertainSubmitters and keeps exchanges
// on a catalog machine, like a two-shard cluster.
type shardRouter struct {
	catalog *localClusterMachine
	shards  [2]*uncertainSubmitter
}

const exchangeKeyPrefix = "\x00exchange:"

func (s *shardRouter) shardOf(key string) int {
	if key == "" {
		return 0
	}
	return int(key[len(key)-1]) % 2
}

func (s *shardRouter) Submit(ctx context.Context, key string, data []byte) ([]byte, error) {
	if len(key) >= len(exchangeKeyPrefix) && key[:len(exchangeKeyPrefix)] == exchangeKeyPrefix {
		return s.catalog.Submit(ctx, key, data)
	}
	return s.shards[s.shardOf(key)].Submit(ctx, key, data)
}

func (s *shardRouter) WorkShard(key string) uint64 { return uint64(s.shardOf(key)) }

func TestClusterPublishSingleAndMultiTarget(t *testing.T) {
	for name, mode := range map[string]faultMode{"stored": faultApplyLoseReply, "not stored": faultLoseBeforeApply} {
		t.Run(name, func(t *testing.T) {
			router := &shardRouter{catalog: &localClusterMachine{}}
			var logs [2]cmdLog
			for i := range router.shards {
				fake := &uncertainSubmitter{}
				router.shards[i] = fake
				log := &logs[i]
				shard := i
				fake.fault = func(_ int, data []byte) faultMode {
					c, err := clusterqueue.DecodeCommand(data)
					if err != nil {
						return faultPass
					}
					n := log.add(c)
					if shard == 1 && c.Kind == clusterqueue.PublishMessage && n == 1 {
						return mode
					}
					return faultPass
				}
			}
			r := &dedupRig{t: t, queue: "m0"}
			r.attach(router, true)
			queues := []string{"m0", "m1", "m2"}
			require.NotEqual(t, router.shardOf("m0"), router.shardOf("m1"))
			for _, q := range queues {
				_, err := r.b.DeclareQueue(q, true, false, false, nil)
				require.NoError(t, err)
			}
			require.NoError(t, r.b.DeclareExchange("fan", "fanout", true, false, false, nil))
			for _, q := range queues {
				require.NoError(t, r.b.BindQueue(q, "fan", "", nil))
			}

			r.add("fan", "", "x")
			require.NoError(t, r.burst.flush())
			acked, nacked := r.confirms(1)
			require.Equal(t, []uint64{1}, acked)
			require.Empty(t, nacked)

			require.Len(t, logs[1].of(clusterqueue.FencePublishes), 1, "the uncertain second target is fenced")
			require.Empty(t, logs[0].of(clusterqueue.FencePublishes))
			for _, shard := range router.shards {
				require.NoError(t, shard.replayLate())
			}
			for _, q := range queues {
				require.EqualValues(t, 1, describeReady(t, router.shards[router.shardOf(q)], q), "queue %s stores the message once", q)
			}
			var seqs []uint64
			for _, c := range append(logs[0].of(clusterqueue.PublishMessage), logs[1].of(clusterqueue.PublishMessage)...) {
				seqs = append(seqs, c.PublisherTag().Seq)
			}
			require.ElementsMatch(t, []uint64{1, 2, 3, 4}[:len(seqs)], seqs, "every attempt takes a fresh sequence")
		})
	}
}

// A fence refused with a definite error leaves the outcome unknowable, so the
// publish nacks at once, without asserting that nothing was stored.
func TestClusterPublishUnresolvableFenceNacks(t *testing.T) {
	r := newDedupRig(t, true)
	r.plan = func(c clusterqueue.QueueCommand, n int) faultMode {
		switch {
		case c.Kind == clusterqueue.PublishBatch && n == 1:
			return faultApplyLoseReply
		case c.Kind == clusterqueue.FencePublishes:
			return faultRefuse
		}
		return faultPass
	}
	require.NoError(t, r.publish("a", "b", "c"))
	acked, nacked := r.confirms(3)
	require.Empty(t, acked)
	require.ElementsMatch(t, []uint64{1, 2, 3}, nacked)
	require.EqualValues(t, 1, r.b.PublishUnresolved())
	require.Zero(t, r.b.PublishResolutions())
	require.Len(t, r.log.of(clusterqueue.PublishBatch), 1)
	require.Len(t, r.log.of(clusterqueue.FencePublishes), 1, "a definite refusal is not retried")
	require.EqualValues(t, 3, r.describe(), "the unresolved publish was in fact stored")
}

func TestClusterPublishConsumerConnectionBoundsFence(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := newDedupRig(t, true)
		r.ch.Consumers["c"] = &protocol.Consumer{}
		r.plan = func(c clusterqueue.QueueCommand, n int) faultMode {
			switch {
			case c.Kind == clusterqueue.PublishBatch && n == 1:
				return faultApplyLoseReply
			case c.Kind == clusterqueue.FencePublishes:
				return faultLoseBeforeApply
			}
			return faultPass
		}
		start := time.Now()
		require.NoError(t, r.publish("a", "b"))
		elapsed := time.Since(start)
		acked, nacked := r.confirms(2)
		require.Empty(t, acked)
		require.ElementsMatch(t, []uint64{1, 2}, nacked, "an unresolved publish nacks; it is not a max-length refusal")
		require.GreaterOrEqual(t, elapsed, clusterRPCDeadline-300*time.Millisecond)
		require.Less(t, elapsed, clusterRPCDeadline+2*time.Second, "a consuming connection resolves for 4 s, not until it closes")
		require.GreaterOrEqual(t, len(r.log.of(clusterqueue.FencePublishes)), 4, "at least three backoffs")
		require.EqualValues(t, 1, r.b.PublishUnresolved())
	})
}

func TestClusterPublishChannelCloseAbortsResolution(t *testing.T) {
	for _, consumer := range []bool{false, true} {
		t.Run(fmt.Sprintf("consumer=%v", consumer), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				r := newDedupRig(t, true)
				if consumer {
					r.ch.Consumers["c"] = &protocol.Consumer{}
				}
				r.plan = func(c clusterqueue.QueueCommand, n int) faultMode {
					switch {
					case c.Kind == clusterqueue.PublishBatch && n == 1:
						return faultLoseBeforeApply
					case c.Kind == clusterqueue.FencePublishes:
						return faultBusy
					}
					return faultPass
				}
				rt := r.srv.runtimeFor(r.conn)
				r.add("", r.queue, "a", "b", "c")
				done := make(chan error, 1)
				go func() { done <- r.burst.flush() }()
				require.Eventually(t, func() bool { return len(r.log.of(clusterqueue.FencePublishes)) >= 2 }, 5*time.Second, 5*time.Millisecond)
				rt.abortChannel(r.ch.ID)
				select {
				case err := <-done:
					require.NoError(t, err)
				case <-time.After(2 * time.Second):
					t.Fatal("channel close did not end the resolution")
				}
				r.requireNoFrames(100 * time.Millisecond)
				require.NoError(t, r.fake.replayLate())
				require.EqualValues(t, 3, r.describe(), "the copy that reached the log stores once")
				require.Len(t, r.log.of(clusterqueue.PublishBatch), 1, "nothing is resubmitted after the abort")
			})
		})
	}
}

func TestClusterPublishConsumerConnectionCloseAbortsResolution(t *testing.T) {
	for _, consumer := range []bool{false, true} {
		t.Run(fmt.Sprintf("consumer=%v", consumer), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				r := newDedupRig(t, true)
				if consumer {
					r.ch.Consumers["c"] = &protocol.Consumer{}
				}
				r.plan = func(c clusterqueue.QueueCommand, n int) faultMode {
					switch {
					case c.Kind == clusterqueue.PublishBatch && n == 1:
						return faultApplyLoseReply
					case c.Kind == clusterqueue.FencePublishes:
						return faultBusy
					}
					return faultPass
				}
				rt := r.srv.runtimeFor(r.conn)
				r.add("", r.queue, "a", "b", "c")
				done := make(chan error, 1)
				go func() { done <- r.burst.flush() }()
				require.Eventually(t, func() bool { return len(r.log.of(clusterqueue.FencePublishes)) >= 2 }, 5*time.Second, 5*time.Millisecond)
				rt.requestClose()
				select {
				case err := <-done:
					require.NoError(t, err)
				case <-time.After(2 * time.Second):
					t.Fatal("connection close did not end the resolution")
				}
				r.requireNoFrames(100 * time.Millisecond)
			})
		})
	}
}

func TestClusterPublishNonConfirmPublishResolves(t *testing.T) {
	for name, mode := range map[string]faultMode{"stored": faultApplyLoseReply, "not stored": faultLoseBeforeApply} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				r := newDedupRig(t, false)
				r.plan = onlyKind(clusterqueue.PublishBatch, 1, mode)
				require.NoError(t, r.publish("a", "b", "c"), "no connection error for a resolved publish")
				require.NoError(t, r.fake.replayLate())
				require.Equal(t, []string{"a", "b", "c"}, r.drain())
				require.Len(t, r.log.of(clusterqueue.FencePublishes), 1)
				r.requireNoFrames(20 * time.Millisecond)
			})
		})
	}
}

// A publisher without confirms gets no answer to lose, and RabbitMQ never
// closes the connection over an unconfirmed publish. The outcome is counted
// and the next publish on the channel goes through.
func TestClusterPublishNonConfirmUnresolvedKeepsConnection(t *testing.T) {
	for name, bodies := range map[string][]string{"batch": {"a", "b"}, "single record": {"a"}} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				r := newDedupRig(t, false)
				spy := &wireSpy{}
				r.srv.MetricsCollector = spy
				kind := clusterqueue.PublishBatch
				if len(bodies) == 1 {
					kind = clusterqueue.PublishMessage
				}
				r.plan = func(c clusterqueue.QueueCommand, n int) faultMode {
					switch {
					case c.Kind == kind && n == 1:
						return faultApplyLoseReply
					case c.Kind == clusterqueue.FencePublishes:
						return faultRefuse
					}
					return faultPass
				}
				require.NoError(t, r.publish(bodies...))
				require.EqualValues(t, 1, r.b.PublishUnresolved())
				require.EqualValues(t, len(bodies), spy.pubRefusedUnres.Load(), "one count per refused publish")
				r.plan = nil
				require.NoError(t, r.publish("next"))
				require.Contains(t, r.drain(), "next")
				require.EqualValues(t, len(bodies), spy.pubRefusedUnres.Load())
				r.requireNoFrames(20 * time.Millisecond)
			})
		})
	}
}

func TestClusterPublishBigBodyResolvesWithConsumerBudget(t *testing.T) {
	r := newDedupRig(t, true)
	r.plan = onlyKind(clusterqueue.PublishMessage, 1, faultApplyLoseReply)
	body := make([]byte, clusterqueue.MaxPublishBatchBytes+1)
	require.NoError(t, r.srv.processCompleteMessageWithBurst(r.conn, r.ch.ID, makeDurablePendingMessage("", r.queue, string(body)), r.burst))
	require.Empty(t, r.burst.items, "a body over the batch limit is published at once")
	acked, nacked := r.confirms(1)
	require.Equal(t, []uint64{1}, acked)
	require.Empty(t, nacked)
	require.Len(t, r.log.of(clusterqueue.PublishMessage), 1)
	fences := r.log.of(clusterqueue.FencePublishes)
	require.Len(t, fences, 1)
	require.Equal(t, r.ch.ClusterPublisher.ID, [2]uint64(fences[0].PublisherTag().ID), "the big-body path carries the channel's enqueuer")
	require.EqualValues(t, 1, r.describe())
}

func TestClusterPublishBigBodyResolveIsBoundedLikeAConsumer(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := newDedupRig(t, true)
		r.plan = func(c clusterqueue.QueueCommand, n int) faultMode {
			switch {
			case c.Kind == clusterqueue.PublishMessage && n == 1:
				return faultApplyLoseReply
			case c.Kind == clusterqueue.FencePublishes:
				return faultLoseBeforeApply
			}
			return faultPass
		}
		body := make([]byte, clusterqueue.MaxPublishBatchBytes+1)
		start := time.Now()
		require.NoError(t, r.srv.processCompleteMessageWithBurst(r.conn, r.ch.ID, makeDurablePendingMessage("", r.queue, string(body)), r.burst))
		elapsed := time.Since(start)
		_, nacked := r.confirms(1)
		require.Equal(t, []uint64{1}, nacked)
		require.GreaterOrEqual(t, elapsed, clusterRPCDeadline-300*time.Millisecond)
		require.Less(t, elapsed, clusterRPCDeadline+2*time.Second, "the big-body path holds its frame processor for 4 s, not until it closes")
		require.EqualValues(t, 1, r.b.PublishUnresolved())
	})
}

// Each attempt lost before the log is fenced, found not stored and resubmitted
// under fresh sequences, as RabbitMQ resends a quorum queue enqueue, until one
// lands. The fenced attempts can never land late.
func TestClusterPublishResubmitsUntilAnAttemptLands(t *testing.T) {
	const lost = 5
	r := newDedupRig(t, true)
	r.plan = func(c clusterqueue.QueueCommand, n int) faultMode {
		if c.Kind == clusterqueue.PublishBatch && n <= lost {
			return faultLoseBeforeApply
		}
		return faultPass
	}
	require.NoError(t, r.publish("a", "b"))
	acked, nacked := r.confirms(2)
	require.Equal(t, []uint64{1, 2}, acked)
	require.Empty(t, nacked)
	require.Len(t, r.log.of(clusterqueue.FencePublishes), lost)
	require.Len(t, r.log.of(clusterqueue.PublishBatch), lost+1)
	require.Zero(t, r.b.PublishUnresolved())
	require.EqualValues(t, lost, r.b.PublishResolutions())
	require.NoError(t, r.fake.replayLate())
	require.EqualValues(t, 2, r.describe(), "the fenced attempts never land")
}

func TestClusterPublishBurstSharesOneResolveBudget(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := newDedupRig(t, true)
		r.ch.Consumers["c"] = &protocol.Consumer{}
		start := time.Now()
		r.plan = func(c clusterqueue.QueueCommand, n int) faultMode {
			switch {
			case c.Kind == clusterqueue.PublishBatch:
				return faultLoseBeforeApply
			case c.Kind == clusterqueue.FencePublishes && c.PublisherTag().Seq == 1 && time.Since(start) < 300*time.Millisecond:
				return faultBusy
			case c.Kind == clusterqueue.FencePublishes && c.PublisherTag().Seq != 1:
				return faultBusy
			}
			return faultPass
		}
		require.NoError(t, r.publish("a", "b"))
		r.confirms(2)
		require.Less(t, time.Since(start), clusterRPCDeadline+500*time.Millisecond, "the second fence shares the first one's deadline")
		require.EqualValues(t, 1, r.b.PublishUnresolved())
	})
}

// refusingSubmitter refuses the first n publishes before the log.
type refusingSubmitter struct {
	*uncertainSubmitter
	refuse atomic.Int64
	mu     sync.Mutex
	tags   []clusterqueue.PublishTag
}

func (s *refusingSubmitter) Submit(ctx context.Context, key string, data []byte) ([]byte, error) {
	c, err := clusterqueue.DecodeCommand(data)
	if err == nil && (c.Kind == clusterqueue.PublishMessage || c.Kind == clusterqueue.PublishBatch) {
		s.mu.Lock()
		s.tags = append(s.tags, c.PublisherTag())
		s.mu.Unlock()
		if s.refuse.Add(-1) >= 0 {
			return nil, fmt.Errorf("no leader: %w", cluster.ErrUnavailable)
		}
	}
	return s.uncertainSubmitter.Submit(ctx, key, data)
}

func newRefusingRig(t *testing.T, refusals int64, confirm bool) (*dedupRig, *refusingSubmitter) {
	t.Helper()
	r := newDedupRig(t, confirm)
	sub := &refusingSubmitter{uncertainSubmitter: r.fake}
	sub.refuse.Store(refusals)
	r.attach(sub, confirm)
	return r, sub
}

func TestClusterPublishUnavailableRetriesWithFreshSequences(t *testing.T) {
	t.Run("batch", func(t *testing.T) {
		r, sub := newRefusingRig(t, 2, true)
		require.NoError(t, r.publish("a", "b", "c"))
		acked, nacked := r.confirms(3)
		require.Equal(t, []uint64{1, 2, 3}, acked)
		require.Empty(t, nacked)
		require.Len(t, sub.tags, 3)
		require.EqualValues(t, []uint64{1, 4, 7}, []uint64{sub.tags[0].Seq, sub.tags[1].Seq, sub.tags[2].Seq})
		require.Equal(t, []string{"a", "b", "c"}, r.drain())
		require.Zero(t, r.b.PublishUnresolved())
		require.Empty(t, r.log.of(clusterqueue.FencePublishes), "a refusal before the log needs no fence")
	})
	t.Run("single record", func(t *testing.T) {
		r, sub := newRefusingRig(t, 2, true)
		require.NoError(t, r.publish("only"))
		acked, _ := r.confirms(1)
		require.Equal(t, []uint64{1}, acked)
		require.EqualValues(t, []uint64{1, 2, 3}, []uint64{sub.tags[0].Seq, sub.tags[1].Seq, sub.tags[2].Seq})
		require.Equal(t, []string{"only"}, r.drain())
	})
}

// A connection that also consumes cannot hold its frame processor on a
// leaderless shard: it nacks after one RPC deadline, uncounted as unresolved.
func TestClusterPublishUnavailablePastBudgetNacksUncounted(t *testing.T) {
	for name, bodies := range map[string][]string{"batch": {"a", "b"}, "single record": {"a"}} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				r, _ := newRefusingRig(t, 1<<40, true)
				r.ch.Consumers["c"] = &protocol.Consumer{}
				start := time.Now()
				require.NoError(t, r.publish(bodies...))
				acked, nacked := r.confirms(len(bodies))
				require.Empty(t, acked)
				require.Len(t, nacked, len(bodies))
				require.Less(t, time.Since(start), clusterRPCDeadline+time.Second)
				require.Zero(t, r.b.PublishUnresolved(), "nothing was stored, so the nack is not unresolved")
				require.Empty(t, r.drain())
			})
		})
	}
	t.Run("no confirm", func(t *testing.T) {
		t.Parallel()
		synctest.Test(t, func(t *testing.T) {
			r, _ := newRefusingRig(t, 1<<40, false)
			r.ch.Consumers["c"] = &protocol.Consumer{}
			spy := &wireSpy{}
			r.srv.MetricsCollector = spy
			require.NoError(t, r.publish("a", "b"), "a refused unconfirmed publish keeps the connection")
			require.EqualValues(t, 2, spy.pubRefusedUnres.Load())
			require.Zero(t, r.b.PublishUnresolved())
			r.requireNoFrames(20 * time.Millisecond)
		})
	})
}

// scriptedSubmitter delays a publish attempt, then refuses it before the log or
// lets the queue machine answer, as step decides for attempt n counted from 1.
type scriptedSubmitter struct {
	*uncertainSubmitter
	step     func(n int) (delay time.Duration, refuse bool)
	attempts atomic.Int64
}

func (s *scriptedSubmitter) Submit(ctx context.Context, key string, data []byte) ([]byte, error) {
	if isPublish(data) {
		delay, refuse := s.step(int(s.attempts.Add(1)))
		time.Sleep(delay)
		if refuse {
			return nil, fmt.Errorf("no leader: %w", cluster.ErrUnavailable)
		}
	}
	return s.uncertainSubmitter.Submit(ctx, key, data)
}

// A refusal window opened by an early outage must not outlive the recovery: a
// publish that was refused, then got through, then meets a second outage later
// gets a fresh window.
func TestClusterPublishUnavailableWindowResetsAfterAnAttemptGetsThrough(t *testing.T) {
	for name, bodies := range map[string][]string{"batch": {"a", "b"}, "single record": {"a"}} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			r := newDedupRig(t, true)
			kind := clusterqueue.PublishBatch
			if len(bodies) == 1 {
				kind = clusterqueue.PublishMessage
			}
			// Attempt 1 is refused, attempt 2 reaches the shard but its reply is
			// lost after 3.5 s and its fence finds nothing stored, attempts 3 and
			// 4 are refused after 300 ms each, attempt 5 is stored.
			sub := &scriptedSubmitter{uncertainSubmitter: r.fake, step: func(n int) (time.Duration, bool) {
				switch n {
				case 1:
					return 0, true
				case 2:
					return 3500 * time.Millisecond, false
				case 3, 4:
					return 300 * time.Millisecond, true
				}
				return 0, false
			}}
			r.attach(sub, true)
			r.plan = onlyKind(kind, 1, faultLoseBeforeApply)
			require.NoError(t, r.publish(bodies...))
			acked, nacked := r.confirms(len(bodies))
			require.Len(t, acked, len(bodies), "the second outage got a fresh window")
			require.Empty(t, nacked)
			require.EqualValues(t, 5, sub.attempts.Load())
			require.Equal(t, bodies, r.drain())
			require.Zero(t, r.b.PublishUnresolved())
		})
	}
}

func TestClusterPublishUnavailableWaitEndsOnClose(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r, _ := newRefusingRig(t, 1<<40, true)
		r.ch.Consumers["c"] = &protocol.Consumer{}
		rt := r.srv.runtimeFor(r.conn)
		r.add("", r.queue, "a", "b")
		done := make(chan error, 1)
		go func() { done <- r.burst.flush() }()
		time.Sleep(100 * time.Millisecond)
		rt.requestClose()
		select {
		case err := <-done:
			require.NoError(t, err)
		case <-time.After(2 * time.Second):
			t.Fatal("close did not end the unavailable retry")
		}
		r.requireNoFrames(50 * time.Millisecond)
	})
}

// leaderlessSubmitter refuses publishes before the log until a leader appears
// at until; a zero until never elects one. With route set it answers as the
// routing layer does, which keeps retrying a refused route until a leader
// appears or the caller's context ends. Without it each refusal returns at
// once, as from a node that is not ready.
type leaderlessSubmitter struct {
	*uncertainSubmitter
	until    time.Time
	route    bool
	attempts atomic.Int64
}

func (s *leaderlessSubmitter) Submit(ctx context.Context, key string, data []byte) ([]byte, error) {
	if isPublish(data) {
		s.attempts.Add(1)
		if s.until.IsZero() || time.Now().Before(s.until) {
			if !s.route {
				return nil, fmt.Errorf("not ready: %w", cluster.ErrUnavailable)
			}
			var elected <-chan time.Time
			if !s.until.IsZero() {
				timer := time.NewTimer(time.Until(s.until))
				defer timer.Stop()
				elected = timer.C
			}
			select {
			case <-ctx.Done():
				return nil, cluster.ErrUnavailable
			case <-elected:
			}
		}
	}
	return s.uncertainSubmitter.Submit(ctx, key, data)
}

func newLeaderlessRig(t *testing.T, until time.Time, route bool) (*dedupRig, *leaderlessSubmitter) {
	t.Helper()
	r := newDedupRig(t, true)
	sub := &leaderlessSubmitter{uncertainSubmitter: r.fake, until: until, route: route}
	r.attach(sub, true)
	return r, sub
}

type leaderlessCase struct {
	name   string
	bodies []string
	route  bool
}

var leaderlessCases = []leaderlessCase{
	{"batch routed", []string{"a", "b"}, true},
	{"single record routed", []string{"a"}, true},
	{"batch fast refusals", []string{"a", "b"}, false},
	{"single record fast refusals", []string{"a"}, false},
}

// A shard whose quorum is gone refuses every attempt before the log. A
// connection that also consumes nacks about one RPC deadline after the publish
// started, and truthfully: nothing was stored. (A connection that only
// publishes is held: TestClusterPublishHeldWhileTheShardIsLeaderless.)
func TestClusterPublishLeaderlessShardNacksWithinOneDeadline(t *testing.T) {
	for _, tc := range leaderlessCases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				r, sub := newLeaderlessRig(t, time.Time{}, tc.route)
				r.ch.Consumers["c"] = &protocol.Consumer{}
				start := time.Now()
				require.NoError(t, r.publish(tc.bodies...))
				elapsed := time.Since(start)
				acked, nacked := r.confirms(len(tc.bodies))
				require.Empty(t, acked)
				require.Len(t, nacked, len(tc.bodies))
				require.GreaterOrEqual(t, elapsed, clusterRPCDeadline-300*time.Millisecond, "a leader election still gets its window")
				require.Less(t, elapsed, clusterRPCDeadline+time.Second, "a lasting partition nacks within one RPC deadline")
				if tc.route {
					require.EqualValues(t, 1, sub.attempts.Load(), "an attempt refused for its whole deadline is not retried")
				} else {
					require.Greater(t, sub.attempts.Load(), int64(1), "a fast refusal is retried inside the window")
				}
				require.Zero(t, r.b.PublishUnresolved(), "nothing was stored, so the nack is not unresolved")
				require.Empty(t, r.log.of(clusterqueue.FencePublishes), "a refusal before the log needs no fence")
				require.Empty(t, r.drain())
			})
		})
	}
}

// A leader election shorter than the RPC deadline (at most 1.7 s on a loopback
// cluster) still ends in an ack, stored once.
func TestClusterPublishShortElectionAcks(t *testing.T) {
	const election = 1500 * time.Millisecond
	for _, tc := range leaderlessCases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				r, sub := newLeaderlessRig(t, time.Now().Add(election), tc.route)
				start := time.Now()
				require.NoError(t, r.publish(tc.bodies...))
				elapsed := time.Since(start)
				acked, nacked := r.confirms(len(tc.bodies))
				require.Len(t, acked, len(tc.bodies))
				require.Empty(t, nacked)
				require.GreaterOrEqual(t, elapsed, election-100*time.Millisecond)
				require.Less(t, elapsed, clusterRPCDeadline)
				if !tc.route {
					require.Greater(t, sub.attempts.Load(), int64(1))
				}
				require.Equal(t, tc.bodies, r.drain())
				require.Zero(t, r.b.PublishUnresolved())
				require.Empty(t, r.log.of(clusterqueue.FencePublishes))
			})
		})
	}
}

func TestClusterPublishBurstWithoutQueueIsUnroutable(t *testing.T) {
	r := newDedupRig(t, true)
	r.add("", "", "a", "b")
	require.NoError(t, r.burst.flush())
	acked, nacked := r.confirms(2)
	require.ElementsMatch(t, []uint64{1, 2}, acked, "a non-mandatory unroutable publish is confirmed")
	require.Empty(t, nacked)
	require.Empty(t, r.log.of(clusterqueue.PublishBatch, clusterqueue.PublishMessage))
}

func TestClusterPublisherIdentity(t *testing.T) {
	conn, _ := newPipeConnWithFrames(t)
	first, second := protocol.NewChannel(1, conn), protocol.NewChannel(2, conn)
	require.Nil(t, clusterPublisherOf(nil))
	p1, p2 := clusterPublisherOf(first), clusterPublisherOf(second)
	require.NotEqual(t, [2]uint64{}, p1.ID)
	require.NotEqual(t, [2]uint64{}, p2.ID)
	require.NotEqual(t, p1.ID, p2.ID, "channels are distinct enqueuers")
	require.Same(t, p1, clusterPublisherOf(first))
	require.Equal(t, p1.ID, clusterPublisherOf(first).ID, "the identity is stable while the channel lives")
	reopened := protocol.NewChannel(1, conn)
	require.NotEqual(t, p1.ID, clusterPublisherOf(reopened).ID, "a reopened channel is a new enqueuer")

	before := time.Now().UnixMilli()
	tag := nextPublishTag(p1, 3)
	require.True(t, tag.Tracked())
	require.Equal(t, clusterqueue.EnqueuerID(p1.ID), tag.ID)
	require.EqualValues(t, 1, tag.Seq)
	require.GreaterOrEqual(t, tag.T, before)
	require.LessOrEqual(t, tag.T, time.Now().UnixMilli())
	require.EqualValues(t, 3, p1.Seq)
	require.EqualValues(t, 4, nextPublishTag(p1, 1).Seq)
	require.EqualValues(t, 5, nextPublishTag(p1, 64).Seq)
	require.EqualValues(t, 68, p1.Seq)

	require.Equal(t, clusterqueue.PublishTag{}, nextPublishTag(nil, 1))
	require.Equal(t, clusterqueue.PublishTag{}, nextPublishTag(&protocol.PublisherIdentity{}, 1), "an unseeded identity is untracked")
	conn.Channels.Store(first.ID, first)
	require.Same(t, p1, clusterPublisherFor(conn, first.ID))
	require.Nil(t, clusterPublisherFor(conn, 9))
}

func TestClusterPublishUntrackedCallersSendUntaggedBytes(t *testing.T) {
	fake := &uncertainSubmitter{}
	b := NewClusterBroker(fake)
	_, err := b.DeclareQueue(dedupQueue, true, false, false, nil)
	require.NoError(t, err)
	var sent [][]byte
	fake.fault = func(_ int, data []byte) faultMode {
		if isPublish(data) {
			sent = append(sent, append([]byte(nil), data...))
		}
		return faultPass
	}
	message := &protocol.Message{Body: []byte("untracked"), DeliveryMode: 2}
	before := time.Now().UnixNano()
	require.NoError(t, b.PublishMessage("", dedupQueue, message))
	_, err = b.PublishMessageAdmitted("", dedupQueue, message)
	require.NoError(t, err)
	after := time.Now().UnixNano()
	header, err := encodeClusterMessageHeader(message)
	require.NoError(t, err)
	require.Len(t, sent, 2)
	for _, got := range sent {
		command, err := clusterqueue.DecodeCommand(got)
		require.NoError(t, err)
		require.False(t, command.PublisherTag().Tracked())
		require.GreaterOrEqual(t, command.NowUnixNS, before)
		require.LessOrEqual(t, command.NowUnixNS, after)
		record := b.publishRecord(header, message.Body)
		record.NowUnixNS = command.NowUnixNS
		want, err := clusterqueue.EncodePublishCommand(dedupQueue, 0, record)
		require.NoError(t, err)
		require.Equal(t, want, got)
	}
}

func TestClusterPublishWaiterBudgets(t *testing.T) {
	srv := &Server{Log: zap.NewNop()}
	conn, _ := newPipeConnWithFrames(t)
	ch := protocol.NewChannel(1, conn)
	conn.Channels.Store(ch.ID, ch)
	w := srv.connWaiter(conn)
	_, bounded := w.resolveDeadline()
	require.False(t, bounded, "a connection that only publishes resolves until it closes")
	require.NotNil(t, w.done)
	require.NotNil(t, w.closed)
	ch.Consumers["c"] = &protocol.Consumer{}
	w = srv.connWaiter(conn)
	require.Equal(t, clusterRPCDeadline, w.resolveBudget)
	require.Nil(t, w.done, "capacity waits of a consuming connection stay non-blocking")
	require.NotNil(t, w.closed)
	require.NotNil(t, srv.runtimeFor(conn))
	burst := &clusterPublishBurst{server: srv, conn: conn, channelID: ch.ID}
	w = burst.waiter()
	require.Same(t, &burst.resolve, w.resolve)
	require.Nil(t, w.beforeWait, "a consuming connection never gates its reader")
	require.Equal(t, srv.channelAbortSignal(conn, ch.ID), w.channelAbort, "the channel abort is wired in both branches")
}

// ownedUncertainSubmitter takes the owned-publish route, which encodes tagged
// commands through the owned encoders.
type ownedUncertainSubmitter struct{ *uncertainSubmitter }

func (ownedUncertainSubmitter) SupportsOwnedPublishes() bool { return true }

func TestClusterPublishOwnedRouteCarriesTags(t *testing.T) {
	r := newDedupRig(t, true)
	r.attach(ownedUncertainSubmitter{r.fake}, true)
	require.NotNil(t, r.b.ownedPublisher())
	r.plan = func(c clusterqueue.QueueCommand, n int) faultMode {
		if (c.Kind == clusterqueue.PublishBatch || c.Kind == clusterqueue.PublishMessage) && n == 1 {
			return faultApplyLoseReply
		}
		return faultPass
	}
	require.NoError(t, r.publish("a", "b", "c"))
	require.NoError(t, r.publish("d"))
	acked, nacked := r.confirms(4)
	require.Equal(t, []uint64{1, 2, 3, 4}, acked)
	require.Empty(t, nacked)
	batches, singles := r.log.of(clusterqueue.PublishBatch), r.log.of(clusterqueue.PublishMessage)
	require.Len(t, batches, 1)
	require.Len(t, singles, 1)
	require.True(t, batches[0].PublisherTag().Tracked())
	require.EqualValues(t, 4, singles[0].PublisherTag().Seq)
	require.Equal(t, []string{"a", "b", "c", "d"}, r.drain())
}

func TestClusterPublishResolveStopsOnDefiniteFailure(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		fake := &uncertainSubmitter{}
		var fences int
		b := NewClusterBroker(clusterSubmitFunc(func(ctx context.Context, key string, data []byte) ([]byte, error) {
			if c, err := clusterqueue.DecodeCommand(data); err == nil && c.Kind == clusterqueue.FencePublishes {
				fences++
				return nil, fmt.Errorf("oversize")
			}
			return fake.Submit(ctx, key, data)
		}))
		tag := clusterqueue.PublishTag{ID: clusterqueue.EnqueuerID{1, 2}, Seq: 1, T: time.Now().UnixMilli()}
		start := time.Now()
		_, err := b.resolvePublishes(&capacityWaiter{resolveBudget: 5 * time.Second}, clusterTarget{Queue: "q"}, tag, 1)
		require.ErrorIs(t, err, errPublishUnresolved)
		require.Equal(t, 1, fences, "an error that is neither busy, unavailable nor uncertain is not retried")
		require.Less(t, time.Since(start), time.Second)
		require.EqualValues(t, 1, b.PublishUnresolved())

		w := &capacityWaiter{resolveBudget: 5 * time.Second}
		until, bounded := w.resolveDeadline()
		require.True(t, bounded)
		require.WithinDuration(t, time.Now().Add(5*time.Second), until, time.Second, "a waiter without done uses its budget")
		again, _ := w.resolveDeadline()
		require.Equal(t, until, again, "the deadline is set once")
		_, bounded = (&capacityWaiter{done: make(chan struct{}), resolveBudget: 5 * time.Second}).resolveDeadline()
		require.False(t, bounded, "a publishing connection's waiter resolves until it closes")
	})
}

func TestClusterPublishUnavailableWaitEndsOnCloseSingleRecord(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r, _ := newRefusingRig(t, 1<<40, true)
		r.ch.Consumers["c"] = &protocol.Consumer{}
		rt := r.srv.runtimeFor(r.conn)
		r.add("", r.queue, "a")
		done := make(chan error, 1)
		go func() { done <- r.burst.flush() }()
		time.Sleep(100 * time.Millisecond)
		rt.requestClose()
		select {
		case err := <-done:
			require.NoError(t, err)
		case <-time.After(2 * time.Second):
			t.Fatal("close did not end the unavailable retry")
		}
		r.requireNoFrames(50 * time.Millisecond)
	})
}

func TestClusterPublishResolvedAckSurfacesWireFailure(t *testing.T) {
	r := newDedupRig(t, true)
	client, server := net.Pipe()
	t.Cleanup(func() { _ = client.Close(); _ = server.Close() })
	wireError := errors.New("injected ack write failure")
	r.conn = protocol.NewConnection(&errorConn{Conn: server, writeErr: wireError})
	r.ch = protocol.NewChannel(1, r.conn)
	r.conn.Channels.Store(r.ch.ID, r.ch)
	r.ch.ConfirmMode.Store(true)
	r.burst = &clusterPublishBurst{server: r.srv, broker: r.b, conn: r.conn}
	r.plan = onlyKind(clusterqueue.PublishBatch, 1, faultApplyLoseReply)
	require.ErrorIs(t, r.publish("a", "b", "c"), wireError, "a resolved publish still reports a gateway wire failure")
}

// RabbitMQ never nacks a quorum queue publish over an unknown outcome: the
// confirm is held and the enqueue resent until the queue answers
// (rabbit_fifo_client.erl, only reject_publish rejects). A publisher whose
// connection does not consume is held the same way: its fence is retried for
// as long as the connection lives, however long the shard takes to answer.
func TestClusterPublishHeldUntilTheFenceAnswers(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const hold = 1500 * time.Millisecond
		r := newDedupRig(t, true)
		var held atomic.Bool
		held.Store(true)
		r.plan = func(c clusterqueue.QueueCommand, n int) faultMode {
			switch {
			case c.Kind == clusterqueue.PublishBatch && n == 1:
				return faultApplyLoseReply
			case c.Kind == clusterqueue.FencePublishes && held.Load():
				return faultLoseBeforeApply
			}
			return faultPass
		}
		r.add("", r.queue, "a", "b", "c")
		done := make(chan error, 1)
		go func() { done <- r.burst.flush() }()
		r.requireNoFrames(hold)
		held.Store(false)
		acked, nacked := r.confirms(3)
		require.Equal(t, []uint64{1, 2, 3}, acked)
		require.Empty(t, nacked)
		require.NoError(t, <-done)
		require.Zero(t, r.b.PublishUnresolved())
		require.GreaterOrEqual(t, len(r.log.of(clusterqueue.FencePublishes)), 3, "the fence was retried through the hold")
		require.Len(t, r.log.of(clusterqueue.PublishBatch), 1, "the stored attempt is never resubmitted")
		require.EqualValues(t, 3, r.describe())
	})
}

// A shard without a leader holds a publisher on a connection that does not
// consume past any RPC deadline; the publish is resubmitted under fresh
// sequences once a leader answers, and stored once.
func TestClusterPublishHeldWhileTheShardIsLeaderless(t *testing.T) {
	for name, bodies := range map[string][]string{"batch": {"a", "b"}, "single record": {"a"}} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				r, sub := newRefusingRig(t, 1<<40, true)
				r.add("", r.queue, bodies...)
				done := make(chan error, 1)
				go func() { done <- r.burst.flush() }()
				r.requireNoFrames(clusterRPCDeadline + time.Second)
				sub.refuse.Store(0)
				acked, nacked := r.confirms(len(bodies))
				require.Len(t, acked, len(bodies))
				require.Empty(t, nacked)
				require.NoError(t, <-done)
				require.Equal(t, bodies, r.drain())
				require.Zero(t, r.b.PublishUnresolved())
				require.Empty(t, r.log.of(clusterqueue.FencePublishes), "a refusal before the log needs no fence")
			})
		})
	}
}
