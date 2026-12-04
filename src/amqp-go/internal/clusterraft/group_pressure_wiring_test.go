package clusterraft

import (
	"bytes"
	"context"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/maxpert/amqp-go/internal/clusterproposal"
	"github.com/maxpert/amqp-go/internal/clusterqueue"
	"github.com/stretchr/testify/require"
	pb "go.etcd.io/raft/v3/raftpb"
)

// classMachine is the queue machine with the journal classifier the server's
// ClusterMachine provides.
type classMachine struct{ *clusterqueue.Machine }

func (classMachine) JournalClass(data []byte) clusterproposal.Class {
	return clusterqueue.JournalClass(data)
}

// openPressureGroup opens a single-voter group over small extents, so sealed
// extents appear (and can be reclaimed) after a few MiB.
func openPressureGroup(t *testing.T, limit int64, machine Machine) (*Group, *journalSegmentQuota) {
	t.Helper()
	dir := t.TempDir()
	node, err := openSegmentedGroupNode(dir, true, false, 4<<20, limit, nil, journalSegmentHooks{})
	require.NoError(t, err)
	t.Cleanup(func() { _ = node.close() })
	config := Config{
		ID: 1, GroupID: 11, Dir: filepath.Join(dir, "group"), Peers: []uint64{1}, Machine: machine,
		TickInterval: -1, SnapshotEntries: 8,
	}
	group := openTestJournalGroup(t, node, config)
	require.NoError(t, group.Campaign(t.Context()))
	return group, group.groupQuota()
}

// Proof 10 through the real Propose path: a stuck message and a small quota.
// Publishes get ErrBusy, acks commit, and once a purge, a checkpoint and a
// reclaim free the journal, publishes resume.
func TestQuotaReserveAdmitsAcksUnderPressure(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 120*time.Second)
	defer cancel()
	group, q := openPressureGroup(t, 256*mib, classMachine{&clusterqueue.Machine{}})
	propose := func(command clusterqueue.QueueCommand) (clusterqueue.QueueResponse, error) {
		data, err := clusterqueue.EncodeCommand(command)
		require.NoError(t, err)
		body, err := group.Propose(ctx, data)
		if err != nil {
			return clusterqueue.QueueResponse{}, err
		}
		return clusterqueue.DecodeResponse(body)
	}
	ok := func(command clusterqueue.QueueCommand) clusterqueue.QueueResponse {
		reply, err := propose(command)
		require.NoError(t, err)
		require.NoError(t, reply.Err())
		return reply
	}
	const queue = "stuck"
	declared := ok(clusterqueue.QueueCommand{Kind: clusterqueue.DeclareQueue, Queue: queue})
	session := clusterqueue.QueueCommand{Queue: queue, Incarnation: declared.Queue.Incarnation, Session: 1, Owner: "c"}
	open := session
	open.Kind, open.Prefetch, open.Consumer, open.Deadline = clusterqueue.OpenQueueSession, 8, true, time.Now().Add(time.Hour).UnixNano()
	ok(open)
	ok(clusterqueue.QueueCommand{Kind: clusterqueue.PublishMessage, Queue: queue, Body: []byte("stuck")})
	claim := session
	claim.Kind, claim.Sequence = clusterqueue.ClaimMessage, 1
	claimed := ok(claim)
	require.Equal(t, []byte("stuck"), claimed.Result.Delivery.Body)

	publish := clusterqueue.QueueCommand{Kind: clusterqueue.PublishMessage, Queue: queue, Body: bytes.Repeat([]byte{0xAB}, 1<<20)}
	for published := 0; !q.underPressure(); published++ {
		require.Less(t, published, 200, "the quota never reached pressure")
		ok(publish)
	}

	_, err := propose(publish)
	require.ErrorIs(t, err, ErrBusy, "publishes back off under pressure")
	batch, err := clusterqueue.EncodePublishBatch(queue, 0, [][]byte{[]byte("a"), []byte("b")})
	require.NoError(t, err)
	_, err = group.Propose(ctx, batch)
	require.ErrorIs(t, err, ErrBusy, "batches too")
	owned, err := clusterqueue.EncodeOwnedPublishCommand(queue, 0, clusterqueue.PublishRecord{Body: []byte("owned")})
	require.NoError(t, err)
	submission, err := owned.Begin()
	require.NoError(t, err)
	_, err = group.ProposeOwned(ctx, submission)
	require.ErrorIs(t, err, ErrBusy, "owned publishes are always publishes")
	submission.Discard()

	ack := session
	ack.Kind, ack.Sequence, ack.Attempt = clusterqueue.AckMessage, 2, claimed.Result.Delivery.Attempt
	ok(ack)
	purge := session
	purge.Kind = clusterqueue.PurgeQueue
	ok(purge)
	_, err = propose(publish)
	require.ErrorIs(t, err, ErrBusy, "the freed bodies still sit in the journal until a checkpoint and reclaim")

	// A checkpoint after the purge makes the sealed extents that held the
	// purged bodies unneeded, but the writer reclaims them only once the open
	// extent rotates. Pad the journal with space-freeing commands (dead letter
	// updates for ids that don't exist, which journal but change nothing)
	// until two extents' worth have been appended. Each proposal is
	// synchronous, so the bound is a byte count, not a time.
	require.NoError(t, group.Snapshot(ctx))
	updates := make([]clusterqueue.DeadLetterUpdate, clusterqueue.MaxDeadLetterUpdateBatch)
	for i := range updates {
		updates[i] = clusterqueue.DeadLetterUpdate{ID: uint64(i + 1), Completed: strings.Repeat("d", 100)}
	}
	pad, err := clusterqueue.EncodeDeadLetterUpdates(updates)
	require.NoError(t, err)
	require.Equal(t, clusterproposal.Free, clusterqueue.JournalClass(pad))
	for appended := 0; q.underPressure(); appended += len(pad) {
		require.Less(t, appended, 2*(4<<20), "the journal never freed space after two extents of padding: used=%d", q.usedBytes())
		_, err := group.Propose(ctx, pad)
		require.NoError(t, err)
	}
	ok(publish)
}

// Maintenance by append volume runs once extentBytes/8 has been appended,
// which never happens while publishes are refused and acks are tiny. A
// drained journal must still free its sealed extents once the quota is under
// pressure, with far less append volume than that.
func TestQuotaPressureReclaimsWithoutAppendVolume(t *testing.T) {
	// Every append under pressure runs the maintenance pass and the seal dry
	// run, so the drain below is bounded by renewals, not by wall time.
	setPressureVars(t, 0, 0, forcedSealExtentLimit)
	ctx, cancel := context.WithTimeout(t.Context(), 180*time.Second)
	defer cancel()
	dir := t.TempDir()
	const extentBytes = 16 << 20
	node, err := openSegmentedGroupNode(dir, true, false, extentBytes, 256<<20, nil, journalSegmentHooks{})
	require.NoError(t, err)
	t.Cleanup(func() { _ = node.close() })
	// Only reclaim may free the journal, so what the drain frees are sealed
	// extents, whole.
	store := node.pinStore()
	store.punchOff.Store(true)
	config := Config{
		ID: 1, GroupID: 11, Dir: filepath.Join(dir, "group"), Peers: []uint64{1},
		Machine: classMachine{&clusterqueue.Machine{}}, TickInterval: -1, SnapshotEntries: 32,
	}
	group := openTestJournalGroup(t, node, config)
	require.NoError(t, group.Campaign(ctx))
	q := group.groupQuota()
	propose := func(command clusterqueue.QueueCommand) (clusterqueue.QueueResponse, error) {
		data, err := clusterqueue.EncodeCommand(command)
		require.NoError(t, err)
		body, err := group.Propose(ctx, data)
		if err != nil {
			return clusterqueue.QueueResponse{}, err
		}
		return clusterqueue.DecodeResponse(body)
	}
	ok := func(command clusterqueue.QueueCommand) clusterqueue.QueueResponse {
		reply, err := propose(command)
		require.NoError(t, err)
		require.NoError(t, reply.Err())
		return reply
	}
	const queue = "stuck"
	declared := ok(clusterqueue.QueueCommand{Kind: clusterqueue.DeclareQueue, Queue: queue})
	session := clusterqueue.QueueCommand{Queue: queue, Incarnation: declared.Queue.Incarnation, Session: 1, Owner: "c"}
	open := session
	open.Kind, open.Prefetch, open.Consumer, open.Deadline = clusterqueue.OpenQueueSession, 8, true, time.Now().Add(time.Hour).UnixNano()
	ok(open)
	ok(clusterqueue.QueueCommand{Kind: clusterqueue.PublishMessage, Queue: queue, Body: []byte("stuck")})
	claim := session
	claim.Kind, claim.Sequence = clusterqueue.ClaimMessage, 1
	ok(claim)

	publish := clusterqueue.QueueCommand{Kind: clusterqueue.PublishMessage, Queue: queue, Body: bytes.Repeat([]byte{0xAB}, 1<<20)}
	for published := 0; !q.underPressure(); published++ {
		require.Less(t, published, 300, "the quota never reached pressure")
		ok(publish)
	}
	_, err = propose(publish)
	require.ErrorIs(t, err, ErrBusy)

	before := manifestExtents(store)
	store.mu.RLock()
	drainFrom := store.end
	store.mu.RUnlock()
	purge := session
	purge.Kind = clusterqueue.PurgeQueue
	ok(purge)
	// A few KiB of renewals, far below extentBytes/8.
	renew := session
	renew.Kind = clusterqueue.RenewQueueSession
	for i := 0; i < 64 && q.underPressure(); i++ {
		renew.Deadline = time.Now().Add(time.Hour + time.Duration(i)*time.Second).UnixNano()
		ok(renew)
	}
	require.False(t, q.underPressure(), "drained journal still under pressure: used=%d", q.usedBytes())
	after := manifestExtents(store)
	require.True(t, slices.ContainsFunc(before[:len(before)-1], func(sealed journalSegmentExtent) bool {
		return !slices.ContainsFunc(after, func(e journalSegmentExtent) bool { return e.id == sealed.id })
	}), "the drain reclaimed no sealed extent: before %v, after %v", before, after)
	store.mu.RLock()
	drained := store.end - drainFrom
	store.mu.RUnlock()
	require.Less(t, drained, int64(extentBytes/8), "the drain appended enough to trigger maintenance by volume")
	ok(publish)
}

func TestStepDropsPeerAppendsAtHardMargin(t *testing.T) {
	group, q := openPressureGroup(t, 256*mib, classMachine{&clusterqueue.Machine{}})
	term := group.Status().Term
	newer := func() *pb.Message {
		return &pb.Message{
			Type: pb.MsgApp.Enum(), From: new(uint64(2)), To: new(uint64(1)), Term: new(term + 5),
			Entries: []*pb.Entry{{Index: new(uint64(100)), Term: new(term + 5), Data: []byte("x")}},
		}
	}
	require.False(t, group.groupQuota().underPressure())
	margin := 256*mib - journalFrameHeadroom(q) - journalCatchupBudget(256*mib) - journalQuotaReserve(256*mib)/2
	require.NoError(t, q.reserve(margin-q.usedBytes()))
	require.False(t, followerAdmits(q, 1, true))
	require.True(t, group.groupQuota().underPressure())
	require.NoError(t, group.Step(t.Context(), newer()), "a refused append is dropped, never an error to the transport")
	require.Equal(t, term, group.Status().Term, "the dropped append never reached Raft")

	q.release(1 << 20)
	require.True(t, followerAdmits(q, 1, true))
	require.NoError(t, group.Step(t.Context(), newer()))
	require.Equal(t, term+5, group.Status().Term, "below the margin the same append is stepped")
}

// A stepped append holds its charge while its Ready is being written and
// gives it back afterwards; released early it would let concurrent appends
// pass the refusal line, and left behind it would shrink the node's room.
func TestStepHoldsThePeerAppendChargeUntilWritten(t *testing.T) {
	var blocking atomic.Bool
	entered, unblock := make(chan struct{}, 1), make(chan struct{})
	hooks := journalSegmentHooks{writeAt: func(f *os.File, b []byte, off int64) (int, error) {
		if blocking.Load() {
			select {
			case entered <- struct{}{}:
			default:
			}
			<-unblock
		}
		return f.WriteAt(b, off)
	}}
	dir := t.TempDir()
	node, err := openSegmentedGroupNode(dir, true, false, 4<<20, 128*mib, nil, hooks)
	require.NoError(t, err)
	t.Cleanup(func() { _ = node.close() })
	group := openTestJournalGroup(t, node, Config{
		ID: 1, GroupID: 11, Dir: filepath.Join(dir, "group"), Peers: []uint64{1},
		Machine: classMachine{&clusterqueue.Machine{}}, TickInterval: -1, SnapshotEntries: 8,
	})
	require.NoError(t, group.Campaign(t.Context()))
	q := group.groupQuota()
	term := group.Status().Term
	message := &pb.Message{
		Type: pb.MsgApp.Enum(), From: new(uint64(2)), To: new(uint64(1)), Term: new(term + 5),
		Entries: []*pb.Entry{{Index: new(uint64(100)), Term: new(term + 5), Data: bytes.Repeat([]byte{1}, 1<<20)}},
	}
	blocking.Store(true)
	stepped := make(chan error, 1)
	go func() { stepped <- group.Step(t.Context(), message) }()
	select {
	case <-entered:
	case <-time.After(5 * time.Second):
		t.Fatal("the append never reached the writer")
	}
	held := q.inboundBytes()
	blocking.Store(false)
	close(unblock)
	require.NoError(t, <-stepped)
	require.Equal(t, peerAppendCharge(message), held, "the charge is held while the append is written")
	require.Eventually(t, func() bool { return q.inboundBytes() == 0 }, 5*time.Second, time.Millisecond,
		"charge still held: inbound=%d", q.inboundBytes())
	require.Equal(t, term+5, group.Status().Term)
}

func TestMaintenanceDueCoversAlarmBandAndGrace(t *testing.T) {
	q := &journalSegmentQuota{limit: 1 << 30, streams: 1}
	set, clear := journalAlarmThresholds(q.limit, q.streams)
	now := time.Now()
	q.used = clear - 1
	require.False(t, q.maintenanceDue(now), "below the clear line, no episode")
	q.used = set
	require.False(t, q.underPressure())
	require.True(t, q.maintenanceDue(now), "inside the alarm band")
	q.used = clear - 1
	require.True(t, q.maintenanceDue(now.Add(pressureEpisodeGrace-time.Millisecond)), "grace after leaving the band")
	require.False(t, q.maintenanceDue(now.Add(pressureEpisodeGrace+time.Millisecond)), "grace expired")
}

// The throttled path every writer batch takes between maintenance runs.
func BenchmarkMaintainSealedNotUnderPressure(b *testing.B) {
	store := &journalSegmentStorage{quota: &journalSegmentQuota{limit: 1 << 30}}
	store.manifest.extentBytes = journalServingExtentBytes
	w := &journalSegmentOutput{store: store, index: &journalAppendIndex{}}
	b.ReportAllocs()
	for b.Loop() {
		if err := w.maintainSealed(false, false); err != nil {
			b.Fatal(err)
		}
	}
}
