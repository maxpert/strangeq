//go:build unix

package main

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/maxpert/amqp-go/internal/clusterqueue"
	"github.com/maxpert/amqp-go/server"
	amqp "github.com/rabbitmq/amqp091-go"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// Publish-dedup proofs: a publisher on node 1 writes to a queue whose shard
// leader is node 2, and the link to that leader loses replies or the leader
// goes away. Every uncertain publish must be fenced and resolved, so the queue
// ends with every sequence exactly once.
//
// Node 2 advertises a replyDropProxy, so every command that node 1 and node 3
// send to it passes through the test. Raft traffic passes untouched.
//
// The dropped-replies proof runs both uncertain outcomes on the same publisher. For messages
// pdFaultFrom..pdFaultMid the proxy forwards the command and drops the reply
// (stored, outcome unknown). For pdFaultMid..pdFaultTo it drops the request
// before forwarding (not stored, outcome unknown), which is the only way to
// exercise the fence's "not stored, resubmit" branch.
//
// Limitation: the proxy's windows follow the publisher's message index. The
// gateway lags the client by at most pdOutstanding confirms, so a window edge
// is approximate. The assertions count what the fault did (proxy and gateway
// counters), not where it started.

const (
	pdMessages    = 4000
	pdBodySize    = 1024
	pdOutstanding = 256
	pdFaultFrom   = 500
	pdFaultMid    = 1500
	pdFaultTo     = 2500
	pdKillAt      = pdMessages * 30 / 100
	pdLeaderNode  = 1 // index of node 2
	pdGateway     = 0 // index of node 1
	pdConsumer    = 2 // index of node 3
	pdNodes       = 3
	// clusterWindowDepth mirrors the server's unexported publish window depth.
	clusterWindowDepth = 16
	pdShards           = 32
)

type pdCluster struct {
	nodes []testClusterBroker
	proxy *replyDropProxy
	queue string
}

func newPublishDedupCluster(t *testing.T) *pdCluster {
	t.Helper()
	proxy := newReplyDropProxy(t, "")
	nodes := newTestClusterWith(t, pdNodes, pdNodes, pdShards, testClusterOptions{advertise: map[int]string{pdLeaderNode: proxy.address()}})
	proxy.setTarget(nodes[pdLeaderNode].config.Cluster.PeerListen)
	for i := range nodes {
		_, err := openCluster(nodes[i].config, true)
		require.NoError(t, err)
	}
	for i := range nodes {
		nodes[i].start(t)
	}
	for i := range nodes {
		waitClusterBroker(t, &nodes[i])
	}
	c := &pdCluster{nodes: nodes, proxy: proxy}
	// Queue names hash onto 32 shards, so scan names until one has node 2 as
	// its settled leader, and fail (never skip) if none does.
	require.Eventually(t, func() bool {
		for n := range 200 {
			name := fmt.Sprintf("dedup-%d", n)
			if c.leaderIsNode2(name) {
				c.queue = name
				return true
			}
		}
		return false
	}, 30*time.Second, 200*time.Millisecond, "no queue has node 2 as the settled leader of its shard")
	t.Logf("placement: queue %s, shard leader node 2 (proxy %s)", c.queue, proxy.address())
	return c
}

// leaderIsNode2 reports whether every node sees node 2 as leader of the
// queue's shard, which node 2 is also assigned to lead, with all three voters.
func (c *pdCluster) leaderIsNode2(queue string) bool {
	for i := range c.nodes {
		status, preferred, ok := c.nodes[i].node.LocalQueueShardStatus(queue)
		if !ok || status.Leader != pdLeaderNode+1 || preferred != status.Leader || len(status.Voters) != pdNodes {
			return false
		}
	}
	return true
}

func (c *pdCluster) gateway() *server.ClusterBroker {
	return c.nodes[pdGateway].broker.Broker.(*server.ClusterBroker)
}

// declare creates the queue through node 1 and returns the publisher's
// connection and channel. The connection never consumes, so the gateway gets
// no resolve budget: it resolves until the connection closes.
func (c *pdCluster) declare(t *testing.T, confirm bool) (*amqp.Connection, *amqp.Channel) {
	t.Helper()
	conn := c.nodes[pdGateway].dial(t)
	ch := openClusterChannel(t, conn)
	_, err := ch.QueueDeclare(c.queue, true, false, false, false, nil)
	require.NoError(t, err)
	if confirm {
		require.NoError(t, ch.Confirm(false))
	}
	return conn, ch
}

// dropBeforeTicker drops one command before forwarding it, then re-arms once
// a publish got through after that drop. The publisher is sequential, so a
// dropped burst's resubmission always passes and no burst loses more than one
// attempt, well inside the 3-fence cap. Counting any command instead lets the
// fence and other nodes' commands (the non-confirm proof's depth poll) re-arm the drop just
// before the resubmission, until the cap trips.
type dropBeforeTicker struct {
	stop chan struct{}
	done sync.WaitGroup
	knob *atomic.Int64

	proxy    *replyDropProxy
	gap      int64
	passedAt int64 // publishes passed when the last drop was seen taken
	armed    bool
}

// newDropBefore returns a ticker that re-arms knob once gap publishes passed
// since the last drop, each time step runs.
func newDropBefore(p *replyDropProxy, knob *atomic.Int64, gap int64) *dropBeforeTicker {
	return &dropBeforeTicker{stop: make(chan struct{}), knob: knob, proxy: p, gap: gap}
}

// step disarms once the armed drop was taken, and arms again once gap
// publishes passed after it.
func (d *dropBeforeTicker) step() {
	passed := d.proxy.publishesPassed.Load()
	switch {
	case d.armed && d.knob.Load() == 0:
		d.armed, d.passedAt = false, passed
	case !d.armed && passed >= d.passedAt+d.gap:
		d.knob.Store(1)
		d.armed = true
	}
}

// startDropBeforeAfter steps a new ticker every millisecond. With the publish
// window open, a lost burst is not followed by its own resubmission but by the
// rest of the window already in flight, so gap is the window's depth plus one:
// the resubmission comes before the next drop.
func startDropBeforeAfter(p *replyDropProxy, knob *atomic.Int64, gap int64) *dropBeforeTicker {
	d := newDropBefore(p, knob, gap)
	d.done.Add(1)
	go func() {
		defer d.done.Done()
		tick := time.NewTicker(time.Millisecond)
		defer tick.Stop()
		for {
			select {
			case <-d.stop:
				return
			case <-tick.C:
				d.step()
			}
		}
	}()
	return d
}

// startDropBefore opens the fault for the cluster's publish path: publish-sized
// streamed commands.
func (c *pdCluster) startDropBefore() *dropBeforeTicker {
	return startDropBeforeAfter(c.proxy, &c.proxy.dropBeforeAsync, clusterWindowDepth+1)
}

func (d *dropBeforeTicker) halt(p *replyDropProxy) {
	close(d.stop)
	d.done.Wait()
	d.knob.Store(0)
}

func pdMessage(seq int) amqp.Publishing {
	return amqp.Publishing{
		DeliveryMode: amqp.Persistent,
		Headers:      amqp.Table{"seq": int64(seq)},
		Body:         make([]byte, pdBodySize),
	}
}

// pdPublished is what the confirm publisher observed.
type pdPublished struct {
	acked, nacked int64
}

// publishConfirmed sends pdMessages with at most pdOutstanding unconfirmed.
// before(i) runs just ahead of message i, which is where tests move a fault.
func publishConfirmed(t *testing.T, ch *amqp.Channel, queue string, before func(i int)) *pdPublished {
	t.Helper()
	confirms := ch.NotifyPublish(make(chan amqp.Confirmation, 2*pdOutstanding))
	res := &pdPublished{}
	tokens := make(chan struct{}, pdOutstanding)
	done := make(chan struct{})
	var acked, nacked atomic.Int64
	go func() {
		defer close(done)
		for c := range confirms {
			if c.Ack {
				acked.Add(1)
			} else {
				nacked.Add(1)
			}
			<-tokens
			if acked.Load()+nacked.Load() == pdMessages {
				return
			}
		}
	}()
	ctx, cancel := context.WithTimeout(t.Context(), 150*time.Second)
	defer cancel()
	for i := range pdMessages {
		before(i)
		select {
		case tokens <- struct{}{}:
		case <-done:
			t.Fatalf("confirms ended after %d acks and %d nacks, before message %d", acked.Load(), nacked.Load(), i)
		case <-ctx.Done():
			t.Fatalf("publisher stuck at message %d (%d acks, %d nacks)", i, acked.Load(), nacked.Load())
		}
		require.EqualValues(t, i+1, ch.GetNextPublishSeqNo())
		require.NoError(t, ch.PublishWithContext(ctx, "", queue, false, false, pdMessage(i)), "publish %d", i)
	}
	select {
	case <-done:
	case <-ctx.Done():
		t.Fatalf("only %d acks and %d nacks of %d confirms arrived", acked.Load(), nacked.Load(), pdMessages)
	}
	res.acked, res.nacked = acked.Load(), nacked.Load()
	return res
}

// pdDepth reads the queue's committed depth through a node.
func pdDepth(n *testClusterBroker, queue string) (ready, unacked uint64, err error) {
	request, err := clusterqueue.EncodeCommand(clusterqueue.QueueCommand{Kind: clusterqueue.DescribeQueue, Queue: queue})
	if err != nil {
		return 0, 0, err
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	raw, err := n.node.Submit(ctx, queue, request)
	if err != nil {
		return 0, 0, err
	}
	response, err := clusterqueue.DecodeResponse(raw)
	if err != nil {
		return 0, 0, err
	}
	if err := response.Err(); err != nil {
		return 0, 0, err
	}
	return response.Queue.Ready, response.Queue.Unacknowledged, nil
}

// settlePublisher returns once the gateway holds no attempt of any publish
// sent on ch before the call, so no copy of one can still be stored.
//
// The argument, from the server. A connection's frame processor handles its
// frames in order (server.go, the FrameQueue loop). A frame that is not publish
// traffic, here queue.declare, first flushes the burst still being gathered
// (flushClusterPublishes, which drains the window before it submits) and
// drains the publish window (drainClusterPublishes: "Batches in flight were
// published before this frame, so whatever it does must see them stored and
// confirmed"). Draining settles every issued batch in issue order
// (clusterPublishWindow.drain, settleHead, complete). An uncertain batch is
// fenced there (resolveUncertain), and its unstored suffix is resubmitted
// under fresh sequences through the synchronous path (publishFrom), which
// returns only once the shard answered; a resubmission that is itself
// uncertain is fenced again inside that call. A fence commits in the shard's
// log behind any copy of its attempt that got in, and the machine refuses a
// later copy of a fenced sequence. So once declare-ok arrives nothing of these
// publishes is in flight, and a describe submitted through the shard's log
// after it (committedDepth) reads the final count: equality with what was sent
// is exact, and a duplicate shows as a surplus.
func settlePublisher(t *testing.T, ch *amqp.Channel, queue string) {
	t.Helper()
	_, err := ch.QueueDeclarePassive(queue, true, false, false, false, nil)
	require.NoError(t, err, "passive declare behind the publishes")
}

// committedDepth reads the queue's committed depth through the shard's log. It
// retries only a read that failed, such as one during an election; the first
// answer is the result.
func committedDepth(t *testing.T, n *testClusterBroker, queue string) (ready, unacked uint64) {
	t.Helper()
	require.Eventually(t, func() bool {
		r, u, err := pdDepth(n, queue)
		ready, unacked = r, u
		return err == nil
	}, 30*time.Second, 20*time.Millisecond, "the queue's depth could not be read")
	return ready, unacked
}

// consume reads want deliveries (a queue that holds more than the test sent
// shows up as duplicates) and returns how many times each sequence arrived. With
// ack true it acks them as it goes. With ack false the deliveries stay
// unacknowledged and return to the queue when the returned channel closes; a
// consumer with no prefetch limit gets at most clusterDeliveryCredit (2,000)
// of them, so want must not exceed that.
func consume(t *testing.T, conn *amqp.Connection, queue string, want int, ack bool) (map[int64]int, *amqp.Channel) {
	t.Helper()
	ch := openClusterChannel(t, conn)
	prefetch := pdOutstanding
	if !ack {
		prefetch = 0
	}
	require.NoError(t, ch.Qos(prefetch, 0, false))
	deliveries, err := ch.Consume(queue, "", false, false, false, false, nil)
	require.NoError(t, err)
	counts := make(map[int64]int, want)
	idle := time.NewTimer(20 * time.Second)
	defer idle.Stop()
	for got := 0; got < want; {
		select {
		case d, ok := <-deliveries:
			require.True(t, ok, "consumer closed after %d of %d", got, want)
			seq, isInt := d.Headers["seq"].(int64)
			require.True(t, isInt, "delivery without a seq header: %v", d.Headers)
			counts[seq]++
			got++
			idle.Reset(20 * time.Second)
			if ack && (got%128 == 0 || got == want) {
				require.NoError(t, d.Ack(true))
			}
		case <-idle.C:
			t.Fatalf("no delivery for 20s after %d of %d", got, want)
		}
	}
	return counts, ch
}

func consumeAll(t *testing.T, conn *amqp.Connection, queue string, want int) map[int64]int {
	t.Helper()
	counts, _ := consume(t, conn, queue, want, true)
	return counts
}

// requireDrained closes the consumer's connection and requires the queue to
// hold nothing, read through the shard's log. The consumer took exactly the
// depth read at the settle barrier, so a copy that committed after that read
// is still in the queue here and fails the check. The close returns whatever
// was not acknowledged to the queue, so once nothing is unacknowledged every
// ack has committed and the ready count is final.
func requireDrained(t *testing.T, conn *amqp.Connection, n *testClusterBroker, queue string) {
	t.Helper()
	require.NoError(t, conn.Close())
	var ready, unacked uint64
	require.Eventually(t, func() bool {
		r, u, err := pdDepth(n, queue)
		ready, unacked = r, u
		return err == nil && u == 0
	}, 30*time.Second, 20*time.Millisecond, "the consumer's acks never settled")
	require.Zero(t, ready, "the queue holds a copy committed after the settle barrier")
	require.Zero(t, unacked)
}

// sequenceReport counts, for the messages 0..pdMessages-1, those missing and
// the surplus copies of any sequence.
func sequenceReport(counts map[int64]int) (distinct, missing, duplicates int) {
	for seq := range int64(pdMessages) {
		switch n := counts[seq]; {
		case n == 0:
			missing++
		default:
			distinct++
			duplicates += n - 1
		}
	}
	for seq, n := range counts {
		if seq < 0 || seq >= pdMessages {
			duplicates += n
		}
	}
	return distinct, missing, duplicates
}

func requireEverySequenceOnce(t *testing.T, counts map[int64]int, where string) {
	t.Helper()
	distinct, missing, duplicates := sequenceReport(counts)
	t.Logf("%s: %d distinct sequences, %d missing, %d duplicate deliveries", where, distinct, missing, duplicates)
	assert.Zero(t, duplicates, "%s: duplicate sequences", where)
	assert.Zero(t, missing, "%s: missing sequences", where)
}

// assertResolved checks the gateway counters shared by all three proofs.
func (c *pdCluster) assertResolved(t *testing.T) (resolutions, stored, unresolved uint64) {
	t.Helper()
	g := c.gateway()
	resolutions, stored, unresolved = g.PublishResolutions(), g.PublishResolvedStored(), g.PublishUnresolved()
	t.Logf("gateway: %d resolutions (%d found stored, %d not stored), %d unresolved; proxy: %d commands, %d replies dropped, %d requests dropped",
		resolutions, stored, resolutions-stored, unresolved, c.proxy.commands.Load(), c.proxy.droppedReplies.Load(), c.proxy.droppedRequests.Load())
	t.Logf("streamed: %d commands, %d requests dropped, %d killed after accept, %d reply frames discarded",
		c.proxy.asyncCommands.Load(), c.proxy.asyncDroppedRequests.Load(), c.proxy.asyncDroppedAccepted.Load(), c.proxy.asyncDroppedFrames.Load())
	assert.Zero(t, unresolved, "uncertain publishes nacked without an answer")
	assert.Positive(t, resolutions, "no fence settled anything, so the fault did not bite")
	return resolutions, stored, unresolved
}

// requireStreamed checks that the faults reached the publish window's streamed
// path.
func (c *pdCluster) requireStreamed(t *testing.T, requestDrops bool) {
	t.Helper()
	p := c.proxy
	assert.Positive(t, p.asyncCommands.Load(), "no publish took the streamed path, so the window never opened")
	assert.Positive(t, p.asyncDroppedAccepted.Load()+p.asyncDroppedFrames.Load(), "no streamed reply was dropped")
	if requestDrops {
		assert.Positive(t, p.asyncDroppedRequests.Load(), "no streamed request was dropped before forwarding")
	}
}

func TestPublishDedupDroppedReplies(t *testing.T) {
	began := time.Now()
	c := newPublishDedupCluster(t)
	_, ch := c.declare(t, true)

	var ticker *dropBeforeTicker
	published := publishConfirmed(t, ch, c.queue, func(i int) {
		switch i {
		case pdFaultFrom:
			c.proxy.every.Store(3)
		case pdFaultMid:
			c.proxy.every.Store(0)
			ticker = c.startDropBefore()
		case pdFaultTo:
			ticker.halt(c.proxy)
		}
	})
	t.Logf("published %d: %d acks, %d nacks in %v", pdMessages, published.acked, published.nacked, time.Since(began).Round(time.Millisecond))
	assert.EqualValues(t, pdMessages, published.acked, "acks")
	assert.Zero(t, published.nacked, "nacks")

	resolutions, stored, _ := c.assertResolved(t)
	assert.Positive(t, c.proxy.droppedReplies.Load(), "no reply was dropped")
	assert.Positive(t, c.proxy.droppedRequests.Load(), "no request was dropped before forwarding")
	assert.Positive(t, stored, "no fence found a stored sequence (stored-then-lost)")
	assert.Positive(t, resolutions-stored, "no fence found a lost-before-apply sequence (not stored, resubmit)")
	c.requireStreamed(t, true)

	settlePublisher(t, ch, c.queue)
	ready, unacked := committedDepth(t, &c.nodes[pdConsumer], c.queue)
	t.Logf("depth before consuming: %d ready, %d unacked", ready, unacked)
	assert.EqualValues(t, pdMessages, ready, "depth before consuming")
	assert.Zero(t, unacked)

	consumer := c.nodes[pdConsumer].dial(t)
	counts := consumeAll(t, consumer, c.queue, int(ready))
	requireEverySequenceOnce(t, counts, "consumer on node 3")
	requireDrained(t, consumer, &c.nodes[pdConsumer], c.queue)
	t.Logf("dropped-replies run took %v", time.Since(began).Round(time.Millisecond))
}

// pdStop is testClusterBroker.close without require, so it can run beside the
// publisher in its own goroutine.
func pdStop(f *testClusterBroker) error {
	if f.broker != nil {
		ctx, cancel := context.WithTimeout(context.Background(), 6*time.Second)
		err := f.broker.Shutdown(ctx)
		cancel()
		f.broker = nil
		if err != nil {
			return err
		}
	}
	if f.node != nil {
		err := f.node.Close()
		f.node = nil
		return err
	}
	return nil
}

func TestPublishDedupLeaderShutdown(t *testing.T) {
	began := time.Now()
	c := newPublishDedupCluster(t)
	_, ch := c.declare(t, true)

	stopped := make(chan error, 1)
	var stoppedAt time.Time
	published := publishConfirmed(t, ch, c.queue, func(i int) {
		if i == pdKillAt {
			stoppedAt = time.Now()
			go func() {
				// The next command is applied but its reply is lost, and
				// the leader goes away right after. That makes "uncertain,
				// then leader loss" certain instead of a matter of whether
				// a command happened to be in flight at the shutdown.
				// The publishes are streamed, and a poll must not take the
				// drop that is meant for one.
				c.proxy.dropAsync.Store(1)
				deadline := time.Now().Add(15 * time.Second)
				for c.proxy.droppedReplies.Load() == 0 && time.Now().Before(deadline) {
					time.Sleep(time.Millisecond)
				}
				stopped <- pdStop(&c.nodes[pdLeaderNode])
			}()
		}
	})
	select {
	case err := <-stopped:
		require.NoError(t, err, "shutting node 2 down")
	case <-time.After(30 * time.Second):
		t.Fatal("node 2 did not shut down")
	}
	t.Logf("published %d: %d acks, %d nacks in %v; node 2 shutdown triggered %v into the run", pdMessages, published.acked, published.nacked,
		time.Since(began).Round(time.Millisecond), stoppedAt.Sub(began).Round(time.Millisecond))
	assert.EqualValues(t, pdMessages, published.acked, "acks")
	assert.Zero(t, published.nacked, "nacks")

	c.assertResolved(t)
	c.requireStreamed(t, false)

	var newLeader uint64
	require.Eventually(t, func() bool {
		newLeader = 0
		for _, i := range []int{pdGateway, pdConsumer} {
			status, _, ok := c.nodes[i].node.LocalQueueShardStatus(c.queue)
			if !ok || status.Leader == 0 || status.Leader == pdLeaderNode+1 || (newLeader != 0 && newLeader != status.Leader) {
				return false
			}
			newLeader = status.Leader
		}
		return true
	}, 30*time.Second, 50*time.Millisecond, "a new leader must take the shard")
	t.Logf("new shard leader: node %d", newLeader)

	settlePublisher(t, ch, c.queue)
	ready, unacked := committedDepth(t, &c.nodes[pdConsumer], c.queue)
	t.Logf("depth with node 2 down: %d ready, %d unacked", ready, unacked)
	assert.EqualValues(t, pdMessages, ready, "depth before consuming")
	assert.Zero(t, unacked)
	// Two channels hold the queue between them, 2,000 deliveries each.
	conn := c.nodes[pdConsumer].dial(t)
	first, heldA := consume(t, conn, c.queue, int(ready)/2, false)
	second, heldB := consume(t, conn, c.queue, int(ready)-int(ready)/2, false)
	counts := first
	for seq, n := range second {
		counts[seq] += n
	}
	requireEverySequenceOnce(t, counts, "consumer on node 3, node 2 down")
	require.NoError(t, heldA.Close())
	require.NoError(t, heldB.Close())

	// Closing those channels returns their unacknowledged deliveries to the
	// queue. Node 2 now returns and must hold the same queue. The publisher
	// settled above, so nothing but those returns changes the depth: once no
	// delivery is unacknowledged, ready is final.
	c.nodes[pdLeaderNode].start(t)
	waitClusterBroker(t, &c.nodes[pdLeaderNode])
	var readyAgain, unackedAgain uint64
	require.Eventually(t, func() bool {
		r, u, err := pdDepth(&c.nodes[pdLeaderNode], c.queue)
		readyAgain, unackedAgain = r, u
		return err == nil && u == 0
	}, 30*time.Second, 20*time.Millisecond, "the closed channels' deliveries never returned to the queue")
	t.Logf("depth seen from the restarted node 2: %d ready, %d unacked", readyAgain, unackedAgain)
	assert.EqualValues(t, pdMessages, readyAgain, "depth after node 2 restarted")
	assert.Zero(t, unackedAgain)
	require.Eventually(t, func() bool {
		status, _, ok := c.nodes[pdLeaderNode].node.LocalQueueShardStatus(c.queue)
		return ok && status.Applied > 0
	}, 30*time.Second, 50*time.Millisecond, "restarted node 2 must apply the shard's log")
	consumer := c.nodes[pdLeaderNode].dial(t)
	counts = consumeAll(t, consumer, c.queue, int(readyAgain))
	requireEverySequenceOnce(t, counts, "consumer on restarted node 2")
	requireDrained(t, consumer, &c.nodes[pdLeaderNode], c.queue)
	t.Logf("leader-shutdown run took %v", time.Since(began).Round(time.Millisecond))
}

func TestPublishDedupNonConfirm(t *testing.T) {
	began := time.Now()
	c := newPublishDedupCluster(t)
	conn, ch := c.declare(t, false)
	connClosed := conn.NotifyClose(make(chan *amqp.Error, 1))
	chClosed := ch.NotifyClose(make(chan *amqp.Error, 1))
	closedErr := func() *amqp.Error {
		select {
		case e := <-connClosed:
			return e
		case e := <-chClosed:
			return e
		default:
			return nil
		}
	}

	ctx, cancel := context.WithTimeout(t.Context(), 150*time.Second)
	defer cancel()
	sendThrough := func(from, to int) {
		t.Helper()
		for i := from; i < to; i++ {
			require.NoErrorf(t, ch.PublishWithContext(ctx, "", c.queue, false, false, pdMessage(i)), "publish %d", i)
		}
		settlePublisher(t, ch, c.queue)
		ready, unacked := committedDepth(t, &c.nodes[pdConsumer], c.queue)
		require.EqualValues(t, to, ready, "depth after publishing through %d", to)
		require.Zero(t, unacked)
		require.Nil(t, closedErr(), "publisher closed in the non-confirm publish window")
	}

	// Settle each phase before arming the next fault, so each fault meets its
	// own phase's publishes only.
	sendThrough(0, pdFaultFrom)
	c.proxy.dropAsync.Store(1)
	sendThrough(pdFaultFrom, pdFaultMid)
	c.proxy.dropBeforeAsync.Store(1)
	sendThrough(pdFaultMid, pdFaultTo)
	sendThrough(pdFaultTo, pdMessages)

	t.Logf("%d messages stored without confirms in %v", pdMessages, time.Since(began).Round(time.Millisecond))

	resolutions, stored, _ := c.assertResolved(t)
	assert.Positive(t, c.proxy.droppedReplies.Load(), "no reply was dropped")
	assert.Positive(t, c.proxy.droppedRequests.Load(), "no request was dropped before forwarding")
	assert.Positive(t, stored, "no fence found a stored sequence (stored-then-lost)")
	assert.Positive(t, resolutions-stored, "no fence found a lost-before-apply sequence (not stored, resubmit)")
	c.requireStreamed(t, true)

	ready, unacked := committedDepth(t, &c.nodes[pdConsumer], c.queue)
	t.Logf("depth before consuming: %d ready, %d unacked", ready, unacked)
	assert.EqualValues(t, pdMessages, ready, "depth == sent")
	assert.Zero(t, unacked)
	assert.Nil(t, closedErr(), "the publisher's connection or channel closed (an unresolved unconfirmed publish is silent)")
	assert.False(t, conn.IsClosed(), "the publisher's connection is closed")
	assert.False(t, ch.IsClosed(), "the publisher's channel is closed")
	consumer := c.nodes[pdConsumer].dial(t)
	counts := consumeAll(t, consumer, c.queue, int(ready))
	requireEverySequenceOnce(t, counts, "consumer on node 3")
	requireDrained(t, consumer, &c.nodes[pdConsumer], c.queue)
	t.Logf("non-confirm run took %v", time.Since(began).Round(time.Millisecond))
}
