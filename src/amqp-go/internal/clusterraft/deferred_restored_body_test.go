package clusterraft

import (
	"context"
	"io"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/maxpert/amqp-go/internal/clusterqueue"
	"github.com/stretchr/testify/require"
)

// gatedClaimMachine is the real queue machine with one captured encoder held
// until release is closed.
type gatedClaimMachine struct {
	*clusterqueue.Machine
	armed   atomic.Bool
	held    chan struct{}
	release chan struct{}
}

func (m *gatedClaimMachine) ApplyJournaledReply(data []byte, wantReply bool, source io.ReaderAt) ([]byte, func() ([]byte, error), error) {
	inline, encode, err := m.Machine.ApplyJournaledReply(data, wantReply, source)
	if encode == nil || !wantReply || !m.armed.CompareAndSwap(true, false) {
		return inline, encode, err
	}
	return inline, func() ([]byte, error) {
		close(m.held)
		<-m.release
		return encode()
	}, err
}

type deferredBodyRig struct {
	coldClaimRig
	machine *gatedClaimMachine
	config  Config
	// releaseGate opens the held encoder; it is safe to call more than once.
	releaseGate func()
}

func (r *deferredBodyRig) openGroup(node *journalGroupNode) {
	r.node = node
	machine := &gatedClaimMachine{Machine: &clusterqueue.Machine{}, held: make(chan struct{}), release: make(chan struct{})}
	r.machine = machine
	r.config = coldClaimConfig(node)
	r.config.Machine = r.machine
	r.group = openRefGroup(r.t, node, r.config)
	var once sync.Once
	r.releaseGate = func() { once.Do(func() { close(machine.release) }) }
	r.t.Cleanup(r.releaseGate)
}

// heldClaimThenDelete claims page bodies while the reply encoder is held,
// deletes the queue so its last body reference drops before the proposer
// encodes, then releases the encoder.
func (r *deferredBodyRig) heldClaimThenDelete(queue string, inc clusterqueue.QueueID, sess clusterqueue.QueueCommand, want [][]byte) {
	t := r.t
	claim := sess
	claim.Kind, claim.Sequence, claim.ClaimLimit, claim.ClaimBytes = clusterqueue.ClaimBatch, 1, coldClaimPage, clusterqueue.MaxClaimBatchBytes
	data, err := clusterqueue.EncodeCommand(claim)
	require.NoError(t, err)
	type result struct {
		body []byte
		err  error
	}
	claimed := make(chan result, 1)
	r.machine.armed.Store(true)
	go func() {
		body, err := r.group.Propose(r.ctx, data)
		claimed <- result{body, err}
	}()
	select {
	case <-r.machine.held:
	case got := <-claimed:
		reply, _ := clusterqueue.DecodeResponse(got.body)
		t.Fatalf("the claim returned before its encoder ran: err=%v code=%q count=%d", got.err, reply.Code, reply.Count)
	case <-r.ctx.Done():
		t.Fatal("the claim encoder was never held")
	}

	r.propose(clusterqueue.QueueCommand{Kind: clusterqueue.DeleteQueue, Queue: queue, Incarnation: inc})
	r.releaseGate()

	select {
	case got := <-claimed:
		require.NoError(t, got.err)
		reply, err := clusterqueue.DecodeResponse(got.body)
		require.NoError(t, err)
		coldClaimCheck(t, want, reply, 0)
	case <-r.ctx.Done():
		t.Fatal("the claim never returned")
	}
	select {
	case <-r.group.Done():
		t.Fatal("the group stopped")
	default:
	}
	r.declare("after")
}

func (r *deferredBodyRig) requireReleased() {
	store := r.node.pinStore()
	store.mu.RLock()
	defer store.mu.RUnlock()
	require.Empty(r.t, store.captures, "the capture is released after the encode")
	require.Zero(r.t, store.retainedSourceOwners, "every body lease is released after the encode")
}

// A restored body is read through a retained source. A later command that
// drops its last reference must not close that source while the held capture
// still owns the span.
func TestJournalDeferredReplyRestoredBodySurvivesDeleteBeforeEncode(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
	defer cancel()
	dir := t.TempDir()
	node, err := openSegmentedGroupNode(dir, true, false, 4<<20, 128*mib, nil, journalSegmentHooks{})
	require.NoError(t, err)
	t.Cleanup(func() { _ = node.close() })
	r := &deferredBodyRig{coldClaimRig: coldClaimRig{t: t, ctx: ctx}}
	r.openGroup(node)

	r.propose(clusterqueue.QueueCommand{Kind: clusterqueue.UpgradeMachine, MachineVersion: clusterqueue.MachineVersionPublishDedup})
	b := r.declare("b")
	want := r.publish("b", b, coldClaimPage)
	r.open("b", b, 1)
	require.NoError(t, r.group.Snapshot(ctx))
	require.NoError(t, r.group.Close())
	require.NoError(t, node.close())

	node, err = openSegmentedGroupNode(dir, false, false, 4<<20, 128*mib, nil, journalSegmentHooks{})
	require.NoError(t, err)
	t.Cleanup(func() { _ = node.close() })
	r.openGroup(node)
	r.heldClaimThenDelete("b", b, r.open("b", b, 2), want)
	r.requireReleased()
}

// The same sequence on bodies that were never restored, only spilled out of
// the inline budget.
func TestJournalDeferredReplyLiveColdBodySurvivesDeleteBeforeEncode(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
	defer cancel()
	node, err := openSegmentedGroupNode(t.TempDir(), true, false, 4<<20, 128*mib, nil, journalSegmentHooks{})
	require.NoError(t, err)
	t.Cleanup(func() { _ = node.close() })
	r := &deferredBodyRig{coldClaimRig: coldClaimRig{t: t, ctx: ctx}}
	r.openGroup(node)

	r.propose(clusterqueue.QueueCommand{Kind: clusterqueue.UpgradeMachine, MachineVersion: clusterqueue.MachineVersionPublishDedup})
	a, b := r.declare("a"), r.declare("b")
	for range coldClaimFillerBatches {
		r.publish("a", a, clusterqueue.MaxPublishBatchMessages)
	}
	want := r.publish("b", b, coldClaimPage)
	r.heldClaimThenDelete("b", b, r.open("b", b, 1), want)
	r.propose(clusterqueue.QueueCommand{Kind: clusterqueue.DeleteQueue, Queue: "a", Incarnation: a})
	r.requireReleased()
}
