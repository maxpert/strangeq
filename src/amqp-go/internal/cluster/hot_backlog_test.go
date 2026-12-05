package cluster

import (
	"testing"
	"time"

	"github.com/maxpert/amqp-go/internal/clusterqueue"
	"github.com/stretchr/testify/require"
)

// The C3 amqp 1p1c 64 KiB cell, replayed as exact commands on a 3-node barrier
// cluster: one publisher proposes 8 bodies per entry (the bench applied 7.9
// publishes per publish entry), one consumer holds a window of prefetch
// unacked bodies, and the queue holds ready bodies behind that window. Each
// round publishes one batch, acks the oldest batch in the window and claims
// the next batch, so the queue depth stays exactly ready+prefetch.
//
// A RabbitMQ quorum queue delivers these from its Ra memtable: the entries
// stay in ETS until a segment flush, which is far beyond 200 x 64 KiB. The
// counted cold reads are the per-delivery disk reads the bench reports as
// amqp_cluster_delivery_total{source="cold"}.
func TestBarrierClusterDeliversABacklogFromMemory(t *testing.T) {
	const (
		bodySize = 64 << 10
		batch    = 8
		rounds   = 25
	)
	for _, tc := range []struct {
		name            string
		ready, prefetch int
	}{
		// The E1 row: the window full (100 unacked) and 95-101 ready.
		{"window100_ready96", 96, 100},
		// The b4cc70b5 rows: window median 45-55, nothing ready.
		{"window56_ready0", 0, 56},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c, leader := hotCluster(t)
			n := c.nodes[leader]
			s := openWindowSession(t, n, "backlog", tc.prefetch)
			next := 0
			publish := func() {
				s.publish(n, queueBodies(next, batch, bodySize))
				next += batch
			}
			var window [][]clusterqueue.AttemptID
			claim := func() {
				command := s.command(clusterqueue.ClaimBatch)
				command.ClaimLimit = batch
				command.ClaimBytes = clusterqueue.MaxClaimBatchBytes
				reply := submitCommand(t, n, command)
				require.Len(t, reply.Deliveries, batch)
				attempts := make([]clusterqueue.AttemptID, 0, batch)
				for _, d := range reply.Deliveries {
					attempts = append(attempts, d.Attempt)
				}
				window = append(window, attempts)
			}
			ack := func() {
				command := s.command(clusterqueue.SettleBatch)
				command.Settlement = clusterqueue.AckMessage
				command.Attempts = window[0]
				window = window[1:]
				submitCommand(t, n, command)
			}
			// Fill the window and the ready backlog behind it.
			for next < tc.prefetch+tc.ready {
				publish()
			}
			for range tc.prefetch / batch {
				claim()
			}
			before := c.deliveryStats()
			for range rounds {
				publish()
				ack()
				claim()
			}
			after := c.deliveryStats()
			hot := after.DeliveryHot.Bodies - before.DeliveryHot.Bodies
			cold := after.DeliveryCold.Bodies - before.DeliveryCold.Bodies
			t.Logf("steady state over %d deliveries: hot %d cold %d (cold per delivery %.3f), queue depth %d x %d KiB",
				rounds*batch, hot, cold, float64(cold)/float64(rounds*batch), tc.ready+tc.prefetch, bodySize>>10)
			require.EqualValues(t, rounds*batch, hot+cold)
			require.Zero(t, cold, "a committed backlog of %d x 64 KiB is delivered from memory, not read back from the journal",
				tc.ready+tc.prefetch)
		})
	}
}

// openWindowSession opens a consumer session with the given prefetch.
func openWindowSession(t *testing.T, n *Node, queue string, prefetch int) *queueSession {
	t.Helper()
	declared := submitCommand(t, n, clusterqueue.QueueCommand{Kind: clusterqueue.DeclareQueue, Queue: queue})
	s := &queueSession{t: t, queue: queue, inc: declared.Queue.Incarnation}
	submitCommand(t, n, clusterqueue.QueueCommand{
		Kind: clusterqueue.OpenQueueSession, Queue: queue, Incarnation: s.inc, Session: 1, Owner: "c",
		Prefetch: uint32(prefetch), Consumer: true, Deadline: time.Now().Add(time.Hour).UnixNano(), //nolint:gosec // test prefetch
	})
	return s
}
