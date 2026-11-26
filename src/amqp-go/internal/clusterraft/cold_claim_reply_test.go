package clusterraft

import (
	"bytes"
	"context"
	"path/filepath"
	"testing"
	"time"

	"github.com/maxpert/amqp-go/internal/clusterqueue"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const (
	coldClaimBody = 1 << 10
	coldClaimPage = 32
	// 8 MiB is the machine's per-shard inline body budget; one more MiB of
	// filler leaves it exhausted, so later publishes are only in the journal.
	coldClaimFillerBatches = (9 << 20) / (coldClaimBody * clusterqueue.MaxPublishBatchMessages)
	coldClaimMaxReads      = 2
)

type coldClaimRig struct {
	t     *testing.T
	ctx   context.Context
	node  *journalGroupNode
	group *Group
	next  uint64
}

func coldClaimConfig(node *journalGroupNode) Config {
	return Config{
		ID: 1, GroupID: 41, Dir: filepath.Join(node.dir, "group"), Peers: []uint64{1}, Machine: &clusterqueue.Machine{},
		TickInterval: -1, SnapshotEntries: 1 << 40, SnapshotBytes: 1 << 40,
	}
}

func (r *coldClaimRig) propose(c clusterqueue.QueueCommand) clusterqueue.QueueResponse {
	r.t.Helper()
	data, err := clusterqueue.EncodeCommand(c)
	require.NoError(r.t, err)
	return proposeWire(r.t, r.ctx, r.group, data)
}

func (r *coldClaimRig) declare(name string) clusterqueue.QueueID {
	r.t.Helper()
	return r.propose(clusterqueue.QueueCommand{Kind: clusterqueue.DeclareQueue, Queue: name, QueueSpec: clusterqueue.QueueSpec{Durable: true}}).Queue.Incarnation
}

func (r *coldClaimRig) open(queue string, inc clusterqueue.QueueID, session clusterqueue.SessionID) clusterqueue.QueueCommand {
	r.t.Helper()
	c := clusterqueue.QueueCommand{Queue: queue, Incarnation: inc, Session: session, Owner: "c"}
	o := c
	o.Kind, o.Prefetch, o.Consumer, o.Deadline = clusterqueue.OpenQueueSession, 64, true, time.Now().Add(time.Hour).UnixNano()
	r.propose(o)
	return c
}

// publish adds one batch of n envelopes to queue and returns them.
func (r *coldClaimRig) publish(queue string, inc clusterqueue.QueueID, n int) [][]byte {
	r.t.Helper()
	bodies := make([][]byte, n)
	for i := range bodies {
		r.next++
		bodies[i] = refPressureEnvelopeFor(r.next, coldClaimBody)
	}
	wire, err := clusterqueue.EncodePublishBatch(queue, inc, bodies)
	require.NoError(r.t, err)
	require.NoError(r.t, proposeWire(r.t, r.ctx, r.group, wire).Err())
	return bodies
}

// reads is the journal read counter: every pread borrows a descriptor, and
// every borrow bumps the clock.
func (r *coldClaimRig) reads() uint64 {
	c := &r.node.pinStore().readFiles
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.clock
}

// proposeCounted runs a command and returns the reads it caused.
func (r *coldClaimRig) proposeCounted(c clusterqueue.QueueCommand) (clusterqueue.QueueResponse, uint64) {
	r.t.Helper()
	before := r.reads()
	reply := r.propose(c)
	return reply, r.reads() - before
}

func coldClaimCheck(t *testing.T, want [][]byte, reply clusterqueue.QueueResponse, firstAttempt uint64) {
	t.Helper()
	require.EqualValues(t, len(want), reply.Count, "claim code %q", reply.Code)
	require.Len(t, reply.Deliveries, len(want))
	for i, d := range reply.Deliveries {
		require.True(t, bytes.Equal(want[i], d.Body), "delivery %d body differs", i)
		if firstAttempt != 0 {
			require.EqualValues(t, firstAttempt+uint64(i), d.Attempt, "delivery %d attempt", i)
		}
	}
}

func coldClaimAttempts(reply clusterqueue.QueueResponse) []clusterqueue.AttemptID {
	attempts := make([]clusterqueue.AttemptID, len(reply.Deliveries))
	for i, d := range reply.Deliveries {
		attempts[i] = d.Attempt
	}
	return attempts
}

// Once the inline body budget is spent, the queue head is only in the journal.
// A claim of 32 such bodies must read them with at most coldClaimMaxReads
// preads, off the group lock, not one per delivery.
func TestColdClaimReplyReadsJournalOnceOffLock(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
	defer cancel()
	dir := t.TempDir()
	node, err := openSegmentedGroupNode(dir, true, false, 4<<20, 128*mib, nil, journalSegmentHooks{})
	require.NoError(t, err)
	t.Cleanup(func() { _ = node.close() })
	config := coldClaimConfig(node)
	r := &coldClaimRig{t: t, ctx: ctx, node: node, group: openRefGroup(t, node, config)}

	r.propose(clusterqueue.QueueCommand{Kind: clusterqueue.UpgradeMachine, MachineVersion: clusterqueue.MachineVersionPublishDedup})
	a, b := r.declare("a"), r.declare("b")
	for range coldClaimFillerBatches {
		r.publish("a", a, clusterqueue.MaxPublishBatchMessages)
	}
	first := r.publish("b", b, coldClaimPage)
	second := r.publish("b", b, coldClaimPage)
	third := r.publish("b", b, coldClaimPage)
	sess := r.open("b", b, 1)
	var seq uint64

	claim := sess
	seq++
	claim.Kind, claim.Sequence, claim.ClaimLimit, claim.ClaimBytes = clusterqueue.ClaimBatch, seq, coldClaimPage, clusterqueue.MaxClaimBatchBytes
	claimed, delta := r.proposeCounted(claim)
	coldClaimCheck(t, first, claimed, 1)
	for i, attempt := range coldClaimAttempts(claimed) {
		require.EqualValues(t, i+1, attempt)
	}
	assert.LessOrEqual(t, delta, uint64(coldClaimMaxReads), "ClaimBatch of %d cold bodies took %d journal reads", coldClaimPage, delta)

	refill := sess
	seq++
	refill.Kind, refill.Sequence, refill.ClaimLimit, refill.ClaimBytes = clusterqueue.AckAndClaim, seq, coldClaimPage, clusterqueue.MaxClaimBatchBytes
	refill.Attempts = coldClaimAttempts(claimed)
	refilled, delta := r.proposeCounted(refill)
	require.EqualValues(t, coldClaimPage, refilled.Settled)
	coldClaimCheck(t, second, refilled, 0)
	assert.LessOrEqual(t, delta, uint64(coldClaimMaxReads), "AckAndClaim of %d cold bodies took %d journal reads", coldClaimPage, delta)

	require.NoError(t, r.group.Snapshot(ctx))
	require.NoError(t, r.group.Close())
	require.NoError(t, node.close())

	node, err = openSegmentedGroupNode(dir, false, false, 4<<20, 128*mib, nil, journalSegmentHooks{})
	require.NoError(t, err)
	t.Cleanup(func() { _ = node.close() })
	r.node, r.group = node, openRefGroup(t, node, coldClaimConfig(node))
	restored := r.open("b", b, 2)
	seq = 0
	seq++
	restored.Kind, restored.Sequence, restored.ClaimLimit, restored.ClaimBytes = clusterqueue.ClaimBatch, seq, coldClaimPage, clusterqueue.MaxClaimBatchBytes
	after := r.propose(restored)
	coldClaimCheck(t, third, after, 0)
}
