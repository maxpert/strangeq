package cluster

import (
	"context"
	"encoding/binary"
	"testing"
	"time"

	"github.com/maxpert/amqp-go/internal/clusterqueue"
	"github.com/maxpert/amqp-go/internal/clusterraft"
	"github.com/stretchr/testify/require"
)

func openLocalQueueNode(t *testing.T) *Node {
	t.Helper()
	cfg := localTestConfig(t)
	cfg.ProcessDurability = true
	cfg.NewMachine = func(uint64) clusterraft.Machine { return queueMachine{&clusterqueue.Machine{}} }
	n, err := OpenLocal(cfg)
	require.NoError(t, err)
	t.Cleanup(func() { _ = n.Close() })
	require.Eventually(t, func() bool { g := n.group(1); return g != nil && g.Leader() == n.cfg.Peer.ID },
		5*time.Second, 10*time.Millisecond)
	return n
}

// The broker routes every message under a deadline of its own (clusterRPCDeadline, 4 s), shorter than
// requestTimeout. retryRoute's bound then changes nothing, and it makes no context for it: a routed
// command costs what its one attempt costs.
func TestRetryRouteUnderAShorterCallerDeadlineAllocatesNothingOverItsAttempt(t *testing.T) {
	n := openLocalQueueNode(t)
	const queue = "route.allocs"
	data, err := clusterqueue.EncodeCommand(clusterqueue.QueueCommand{Kind: clusterqueue.DeclareQueue, Queue: queue})
	require.NoError(t, err)
	id := groupFor(queue, n.cfg.Shards)
	_, err = n.submit(t.Context(), id, data)
	require.NoError(t, err)

	// Each measurement gets a deadline of its own: one shared across both would
	// have to outlast 2,000 commands, which a loaded -race run does not do.
	// Made before the run, it ends within every bound retryRoute computes during it.
	measure := func(route func(context.Context, uint64, []byte) ([]byte, error)) float64 {
		ctx, cancel := context.WithTimeout(t.Context(), requestTimeout)
		defer cancel()
		return testing.AllocsPerRun(1000, func() {
			_, err := route(ctx, id, data)
			require.NoError(t, err)
		})
	}
	attempt := measure(n.trySubmit)
	routed := measure(n.submit)
	require.Equal(t, attempt, routed, "allocations of a routed command over its one attempt (%v)", attempt)
}

// A consumer waits for its queue between messages. On a shard this node leads, the wait costs what
// the leader's own bounded wait costs, that of a peer's wait request, and no route contexts.
func TestLocalReadinessWaitAllocatesOnlyTheLeadersWait(t *testing.T) {
	n := openLocalQueueNode(t)
	const queue = "wait.allocs"
	declared := submitCommand(t, n, clusterqueue.QueueCommand{Kind: clusterqueue.DeclareQueue, Queue: queue})
	session := &queueSession{t: t, queue: queue, inc: declared.Queue.Incarnation}
	session.publishOne(n, []byte("ready"))
	ctx := t.Context()
	require.NoError(t, n.WaitQueueReady(ctx, queue, declared.Queue.Incarnation), "a queue with a message is ready")

	request := make([]byte, 16, 16+len(queue))
	binary.BigEndian.PutUint64(request, groupFor(queue, n.cfg.Shards))
	binary.BigEndian.PutUint64(request[8:], uint64(declared.Queue.Incarnation))
	request = append(request, queue...)
	peer := testing.AllocsPerRun(1000, func() {
		wire, err := n.WaitCommand(ctx, request)
		require.NoError(t, err)
		require.Equal(t, byte(committed), wire[0])
	})
	nodeBound := testing.AllocsPerRun(1000, func() { context.AfterFunc(n.ctx, func() {})() })
	local := testing.AllocsPerRun(1000, func() {
		require.NoError(t, n.WaitQueueReady(ctx, queue, declared.Queue.Incarnation))
	})
	// Both encode one buffer: the peer's reply, the local wait's request.
	require.Equal(t, peer+nodeBound, local,
		"allocations of a local readiness wait over a peer's wait (%v) and ending it with the node (%v)", peer, nodeBound)
}

// withinBound and withinDeadline bound a context as context.WithTimeout and WithDeadline do. A
// context that already ends within the bound is the bounded context: it is handed back as it is,
// with nothing allocated, and its cancel does nothing.
func TestWithinBoundMakesNoContextUnderAShorterDeadline(t *testing.T) {
	parent, cancel := context.WithTimeout(t.Context(), requestTimeout/2)
	defer cancel()
	ctx, stop := withinBound(parent, requestTimeout)
	require.Equal(t, parent, ctx)
	stop()
	require.NoError(t, parent.Err(), "the cancel of a context handed back does nothing")
	ctx, stop = withinDeadline(parent, time.Now().Add(requestTimeout))
	require.Equal(t, parent, ctx)
	stop()
	require.Zero(t, testing.AllocsPerRun(1000, func() {
		_, stop := withinBound(parent, requestTimeout)
		stop()
		_, stop = withinDeadline(parent, time.Now().Add(requestTimeout))
		stop()
	}))

	start := time.Now()
	bounded, stop := withinBound(parent, requestTimeout/4)
	deadline, ok := bounded.Deadline()
	require.True(t, ok)
	require.WithinRange(t, deadline, start.Add(requestTimeout/4), time.Now().Add(requestTimeout/4), "a shorter bound bounds it")
	stop()
	require.ErrorIs(t, bounded.Err(), context.Canceled, "and its cancel cancels it")
	require.NoError(t, parent.Err())
}
