package server

import (
	"context"
	"testing"
	"time"

	"github.com/maxpert/amqp-go/internal/cluster"
	"github.com/maxpert/amqp-go/internal/clusterqueue"
	"github.com/maxpert/amqp-go/internal/stagetrace"
	"github.com/maxpert/amqp-go/protocol"
	amqp "github.com/rabbitmq/amqp091-go"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// traceEveryMessage samples every message for the test and clears the
// process-wide recorder before and after. Tests that use it cannot run in
// parallel: the recorder is global.
func traceEveryMessage(t *testing.T) {
	stagetrace.SetSampleEvery(1)
	stagetrace.Reset()
	t.Cleanup(func() {
		stagetrace.SetSampleEvery(0)
		stagetrace.Reset()
	})
}

// stageMessages publishes messages to queue one confirm at a time, so every
// publish batch holds exactly one message and carries exactly one trace, then
// consumes them with one single (multiple=false) ack each.
func stageMessages(t *testing.T, url, queue string, messages, size int) {
	t.Helper()
	connection, err := amqp.Dial(url)
	require.NoError(t, err)
	defer connection.Close()
	ch, err := connection.Channel()
	require.NoError(t, err)
	_, err = ch.QueueDeclare(queue, true, false, false, false, nil)
	require.NoError(t, err)
	require.NoError(t, ch.Confirm(false))
	confirms := ch.NotifyPublish(make(chan amqp.Confirmation, 1))
	for i := range messages {
		require.NoError(t, ch.PublishWithContext(context.Background(), "", queue, false, false,
			amqp.Publishing{DeliveryMode: amqp.Persistent, Body: distinctBody(size, i)}))
		select {
		case confirm := <-confirms:
			require.True(t, confirm.Ack)
		case <-time.After(10 * time.Second):
			t.Fatalf("publish %d was not confirmed", i)
		}
	}
	deliveries, err := ch.Consume(queue, "stages", false, false, false, false, nil)
	require.NoError(t, err)
	for i := range messages {
		select {
		case delivery := <-deliveries:
			require.NoError(t, delivery.Ack(false))
		case <-time.After(10 * time.Second):
			t.Fatalf("delivery %d did not arrive", i)
		}
	}
	// The consume traces record when the session takes the acks' replies;
	// the last publish trace when the recorder sees its last owner go.
	require.EventuallyWithT(t, func(c *assert.CollectT) {
		r := stagetrace.Snapshot()
		for _, name := range []string{"publish", "consume"} {
			p := stagePath(t, r, name)
			assert.Equal(c, uint64(messages), p.Traces+p.Incomplete, "%s traces recorded or incomplete", name)
		}
	}, 10*time.Second, 5*time.Millisecond)
}

func stagePath(t *testing.T, r stagetrace.Report, name string) stagetrace.Path {
	t.Helper()
	for i := range r.Paths {
		if r.Paths[i].Path == name {
			return r.Paths[i]
		}
	}
	t.Fatalf("no %s path in the stage report", name)
	return stagetrace.Path{}
}

// requireStages requires p to hold exactly traces complete traces whose every
// gap was observed once per trace, with the stages named in missing never
// reached, those named in early reached before their predecessor by any
// number of traces (the order is a race between two goroutines), and every
// other stage reached by every trace, in chain order.
func requireStages(t assert.TestingT, p *stagetrace.Path, traces uint64, missing, early map[string]bool) bool {
	if h, ok := t.(interface{ Helper() }); ok {
		h.Helper()
	}
	ok := assert.Equal(t, traces, p.Traces, "%s traces", p.Path) &&
		assert.Zero(t, p.Incomplete, "%s incomplete traces", p.Path) &&
		assert.Equal(t, traces, p.EndToEnd.Count, "%s end to end", p.Path)
	for _, g := range p.Gaps {
		var wantMissing uint64
		if missing[g.To] {
			wantMissing = traces
		}
		ok = ok && assert.Equal(t, traces, g.Count, "%s %s->%s observations", p.Path, g.From, g.To) &&
			assert.Equal(t, wantMissing, g.Missing, "%s: traces that never reached %s", p.Path, g.To)
		if !early[g.To] {
			ok = ok && assert.Zero(t, g.Early, "%s: traces that reached %s before %s", p.Path, g.To, g.From)
		}
	}
	return ok
}

// A lone process-durability node stamps every publish stage from the socket
// to the confirm, except the sync it does not do, and every consume stage
// from the claim to the returned credit, in order.
//
// The node's catalog is fully durable, and its first maintenance pass reports
// the groups' placements to it. A publish written in one journal batch with
// such a report is synced with it and stamped so, so the publishes start only
// once the node has no report left to write.
func TestStageTraceLoneNodeStampsEveryStage(t *testing.T) {
	const messages = 32
	node := openProcessClusterNode(t)
	require.Eventually(t, node.PlacementsReported, 10*time.Second, 5*time.Millisecond,
		"the node's maintenance must report its groups' placements")
	traceEveryMessage(t)
	stageMessages(t, serveClusterNode(t, node), "stages.lone", messages, 64<<10)

	r := stagetrace.Snapshot()
	require.Equal(t, 1, r.SampleEvery)
	publish := stagePath(t, r, "publish")
	require.True(t, requireStages(t, &publish, messages, map[string]bool{"synced": true}, nil))
	require.Empty(t, publish.Followers, "a lone node has no follower to ack")
	consume := stagePath(t, r, "consume")
	require.True(t, requireStages(t, &consume, messages, nil, nil))
	replica := stagePath(t, r, "replica")
	require.Zero(t, replica.Traces+replica.Incomplete, "a lone node steps no MsgApp")
}

// On a three-node barrier cluster the leader stamps every publish stage,
// including the sync and both followers' acks; the commit may come before the
// leader's own write is published. Each follower stamps every replica stage
// of the MsgApps it takes.
func TestStageTraceClusterStampsEveryStage(t *testing.T) {
	const (
		queue    = "stages.cluster"
		messages = 16
	)
	nodes, _ := openExchangeReadNodes(t)
	var preferred uint64
	require.Eventually(t, func() bool {
		for _, node := range nodes {
			status, expected, ok := node.LocalQueueShardStatus(queue)
			if node.Ready() != nil || !ok || status.Leader == 0 || status.Leader != expected ||
				len(status.Voters) != len(nodes) {
				return false
			}
			preferred = expected
		}
		return true
	}, 8*time.Second, 25*time.Millisecond, "the preferred leader must be established at all voters")
	url := serveClusterNode(t, nodes[preferred-1])
	traceEveryMessage(t)
	stageMessages(t, url, queue, messages, 4<<10)

	r := stagetrace.Snapshot()
	publish := stagePath(t, r, "publish")
	require.True(t, requireStages(t, &publish, messages, nil, map[string]bool{"committed": true}))
	require.Len(t, publish.Followers, 2)
	for _, f := range publish.Followers {
		require.Equal(t, uint64(messages), f.Count, "%s per publish", f.To)
	}
	consume := stagePath(t, r, "consume")
	require.True(t, requireStages(t, &consume, messages, nil, nil))
	// Every committed publish reached both followers in a MsgApp of its own
	// (the next was not published before its confirm); settles and other
	// writes add more, and the last settles may still be replicating.
	require.EventuallyWithT(t, func(c *assert.CollectT) {
		replica := stagePath(t, stagetrace.Snapshot(), "replica")
		assert.GreaterOrEqual(c, replica.Traces, uint64(2*messages))
		requireStages(c, &replica, replica.Traces, nil, nil)
	}, 5*time.Second, 5*time.Millisecond)
}

// A run of single acks the frame processor gathered stamps every delivery's
// ack_read with the read time of that delivery's own ack frame. The run's
// first ack can be read before a later delivery is even written, so stamping
// the whole run with the first read would put ack_read before delivered.
func TestStageTraceSettlementRunStampsEachAckItsOwnRead(t *testing.T) {
	traceEveryMessage(t)
	h := newFrameHarness(t, &settleRuntime{applies: true}, 10)
	h.declare("q", nil)
	h.publish("q", "m0", "m1", "m2")
	h.startManualConsumer("q", 3)
	attempts := make([]clusterqueue.AttemptID, len(h.tags))
	for i, tag := range h.tags {
		attempts[i] = h.attempt(tag)
		ref, ok := h.ch.ResolveWireTag(tag)
		require.True(t, ok)
		require.True(t, stagetrace.SampledID(ref.MsgID), "every delivery is sampled")
		h.b.stageTraces.Put(ref.MsgID, stagetrace.New(stagetrace.Consume))
	}
	reads := []int64{100, 200, 300}
	require.NoError(t, h.srv.settleClusterSingleFrames(h.conn, h.b, h.ch.ID, protocol.BasicAck, h.tags, reads, false))
	for i, attempt := range attempts {
		trace := h.entry.session.stageTraces.Take(uint64(attempt))
		require.NotNil(t, trace, "ack %d queued its trace", i)
		require.Equal(t, reads[i], trace.At(stagetrace.AckRead), "ack %d carries its own frame's read time", i)
		trace.Abandon()
	}
}

// serveClusterNode serves AMQP for node on a loopback listener.
func serveClusterNode(t testing.TB, node *cluster.Node) string {
	t.Helper()
	cfg := testConfig()
	cfg.Network.Address = "127.0.0.1:0"
	cfg.Storage.Path = t.TempDir()
	srv, err := NewServerBuilder().WithConfig(cfg).WithUnifiedBroker(NewClusterBroker(node)).Build()
	require.NoError(t, err)
	started := make(chan error, 1)
	go func() { started <- srv.Start() }()
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		_ = srv.Shutdown(ctx)
		assert.NoError(t, <-started, "serving ended with an error")
	})
	require.Eventually(t, srv.IsListening, 5*time.Second, 10*time.Millisecond)
	srv.Mutex.RLock()
	defer srv.Mutex.RUnlock()
	return "amqp://guest:guest@" + srv.Listener.Addr().String() + "/"
}
