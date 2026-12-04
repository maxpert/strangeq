package clusterraft

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"hash/crc32"
	"io"
	"math/rand/v2"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/maxpert/amqp-go/internal/clusterproposal"
	"github.com/stretchr/testify/require"
	"go.etcd.io/raft/v3"
	pb "go.etcd.io/raft/v3/raftpb"
	"google.golang.org/protobuf/proto"
)

const xferGroup = 41

// xferEnv is a leader (node 1) and a follower (node 2) of one group, each on
// its own journal. Nothing is connected: tests move the stream by hand, as the
// cluster layer will.
type xferEnv struct {
	t            *testing.T
	ldir, fdir   string
	lext, fext   int64
	lnode, fnode *journalGroupNode
	leader       *Group
	follower     *Group
	lm, fm       *refTestMachine
	bodyIDs      int
}

func openXferNode(t *testing.T, dir string, create bool, extent int64) *journalGroupNode {
	t.Helper()
	node, err := openSegmentedGroupNode(dir, create, false, extent, journalGroupMaxFileBytes, nil, journalSegmentHooks{})
	require.NoError(t, err)
	return node
}

func xferFollowerConfig(node *journalGroupNode, m Machine) Config {
	return Config{
		ID: 2, GroupID: xferGroup, Dir: filepath.Join(node.dir, "group"), Peers: []uint64{1, 2}, Machine: m,
		TickInterval: -1, SnapshotEntries: 1 << 20, SnapshotBytes: 1 << 30,
	}
}

func newXferEnv(t *testing.T, leaderExtent, followerExtent int64) *xferEnv {
	t.Helper()
	e := &xferEnv{t: t, ldir: t.TempDir(), fdir: t.TempDir(), lext: leaderExtent, fext: followerExtent,
		lm: newRefTestMachine(), fm: newRefTestMachine()}
	e.lnode = openXferNode(t, e.ldir, true, leaderExtent)
	e.fnode = openXferNode(t, e.fdir, true, followerExtent)
	t.Cleanup(func() { _ = e.fnode.close() })
	t.Cleanup(func() { _ = e.lnode.close() })
	config := refGroupConfig(e.lnode, xferGroup, e.lm)
	config.RefSnapshotTransfer = true
	e.leader = openRefGroup(t, e.lnode, config)
	e.follower = openTestJournalGroup(t, e.fnode, xferFollowerConfig(e.fnode, e.fm))
	return e
}

func (e *xferEnv) restartFollower() {
	e.t.Helper()
	require.NoError(e.t, e.follower.Close())
	require.NoError(e.t, e.fnode.close())
	e.fnode = openXferNode(e.t, e.fdir, false, e.fext)
	e.fm = newRefTestMachine()
	e.follower = openTestJournalGroup(e.t, e.fnode, xferFollowerConfig(e.fnode, e.fm))
}

func xferBody(seed uint64, n int) []byte {
	var key [32]byte
	binary.BigEndian.PutUint64(key[:], seed)
	body := make([]byte, n)
	_, _ = rand.NewChaCha8(key).Read(body)
	return body
}

// seedRecords journals bodies as body records on the leader and hands them to
// its machine, as a leader's own state would hold them. It returns the bytes.
func (e *xferEnv) seedRecords(sizes []int) int64 {
	e.t.Helper()
	var total int64
	var pack []byte
	var packed []clusterproposal.BodyRef
	flush := func() {
		if len(packed) == 0 {
			return
		}
		span, err := e.lnode.appendBodyRecord(xferGroup, pack)
		require.NoError(e.t, err)
		e.lm.mu.Lock()
		for _, ref := range packed {
			ref.SpanStart, ref.SpanEnd = span.start, span.end
			e.lm.next++
			e.lm.msgs[e.lm.next] = &refTestMsg{ref: ref}
			e.lm.order = append(e.lm.order, e.lm.next)
		}
		e.lm.mu.Unlock()
		pack, packed = pack[:0], packed[:0]
	}
	for _, size := range sizes {
		e.bodyIDs++
		body := xferBody(uint64(e.bodyIDs), size)
		if len(pack) != 0 && len(pack)+size > transferPackBytes {
			flush()
		}
		packed = append(packed, clusterproposal.BodyRef{Offset: uint32(len(pack)), Size: uint32(size), CRC: crc32.Checksum(body, journalChecksum)})
		pack = append(pack, body...)
		total += int64(size)
	}
	flush()
	return total
}

// snapshotMessage checkpoints the leader and builds the token MsgSnap its
// transport would send to node 2.
func (e *xferEnv) snapshotMessage() *pb.Message {
	e.t.Helper()
	require.NoError(e.t, e.leader.Snapshot(e.t.Context()))
	e.leader.mu.Lock()
	snap, err := e.leader.store.Snapshot()
	term := e.leader.node.BasicStatus().GetTerm()
	e.leader.mu.Unlock()
	require.NoError(e.t, err)
	require.True(e.t, IsSnapshotToken(snap.GetData()))
	meta := proto.CloneOf(snap.GetMetadata())
	meta.ConfState = &pb.ConfState{Voters: []uint64{1, 2}}
	return &pb.Message{
		Type: pb.MsgSnap.Enum(), From: new(uint64(1)), To: new(uint64(2)), Term: new(term),
		Snapshot: &pb.Snapshot{Data: snap.GetData(), Metadata: meta},
	}
}

func (e *xferEnv) open(msg *pb.Message) *SnapshotTransfer {
	e.t.Helper()
	tr, err := e.leader.OpenSnapshotTransfer(msg.GetSnapshot().GetData())
	require.NoError(e.t, err)
	e.t.Cleanup(func() { _ = tr.Close() })
	return tr
}

// send reads one chunk of the stream at offset and offers it to the follower.
func xferSend(tr *SnapshotTransfer, f *Group, from uint64, offset, size int) (uint64, error) {
	total := int(tr.Size())
	buf := make([]byte, min(size, total-offset))
	if n, err := tr.ReadAt(buf, int64(offset)); n != len(buf) {
		return 0, err
	}
	return f.ReceiveSnapshotChunk(from, tr.Index(), tr.Term(), tr.Checksum(), uint64(offset), uint64(total), buf)
}

// pump follows the receiver's next offset until the stream is staged or stop
// reports true for the offset it reached.
func xferPump(t *testing.T, tr *SnapshotTransfer, f *Group, chunk int, stop func(next uint64) bool) uint64 {
	t.Helper()
	var next uint64
	for calls := 0; next < uint64(tr.Size()); calls++ {
		require.Less(t, calls, 1<<20, "the transfer is not making progress")
		if stop != nil && stop(next) {
			return next
		}
		reply, err := xferSend(tr, f, 1, int(next), chunk)
		require.NoError(t, err)
		next = reply
	}
	return next
}

// install prepares and steps the message into the follower, as the cluster
// layer does after the stream is staged.
func (e *xferEnv) install(msg *pb.Message) {
	e.t.Helper()
	prepared, err := e.follower.PrepareSnapshotInstall(msg)
	require.NoError(e.t, err)
	require.True(e.t, isLocalSnapshotDescriptor(prepared.GetSnapshot().GetData()))
	require.NoError(e.t, e.follower.Step(e.t.Context(), prepared))
	require.NoError(e.t, waitTestLocalWrites(e.t.Context(), e.follower))
}

func xferRefs(m *refTestMachine) map[uint64]clusterproposal.BodyRef {
	m.mu.Lock()
	defer m.mu.Unlock()
	refs := make(map[uint64]clusterproposal.BodyRef, len(m.order))
	for _, id := range m.order {
		refs[id] = m.msgs[id].ref
	}
	return refs
}

// requireSameBodies checks that the follower holds every body the leader does,
// in order, byte for byte (or by CRC when full is false).
func (e *xferEnv) requireSameBodies(full bool) {
	e.t.Helper()
	require.Equal(e.t, e.lm.ids(), e.fm.ids())
	lrefs, frefs := xferRefs(e.lm), xferRefs(e.fm)
	for id, want := range lrefs {
		got := frefs[id]
		require.Equal(e.t, want.Size, got.Size)
		require.Equal(e.t, want.CRC, got.CRC)
		if !full {
			continue
		}
		a, b := make([]byte, want.Size), make([]byte, got.Size)
		require.NoError(e.t, readJournalAt(e.lnode.reader, a, want.SpanStart+int64(want.Offset)))
		require.NoError(e.t, readJournalAt(e.fnode.reader, b, got.SpanStart+int64(got.Offset)))
		require.True(e.t, bytes.Equal(a, b), "body %d differs", id)
	}
	e.fm.bodiesReadable(e.t, e.fnode)
}

func xferPinOwners(node *journalGroupNode, prefix string) []string {
	store := node.pinStore()
	store.mu.RLock()
	defer store.mu.RUnlock()
	var owners []string
	for owner := range store.pins {
		if strings.HasPrefix(owner.name, prefix) {
			owners = append(owners, owner.name)
		}
	}
	return owners
}

func xferSizes(count int) []int {
	pattern := []int{300, 70 << 10, 1 << 20, 5 << 20, 1 << 10, 200 << 10}
	sizes := make([]int, count)
	for i := range sizes {
		sizes[i] = pattern[i%len(pattern)] + i
	}
	return sizes
}

func TestSnapshotTransferRoundTrip(t *testing.T) {
	e := newXferEnv(t, journalServingExtentBytes, journalServingExtentBytes)
	for i := range 3 {
		require.NotZero(t, proposeRef(t, e.leader, refTestBody(1000+i, byte('a'+i))))
	}
	e.seedRecords(append(xferSizes(18), 20<<20))
	proposeRef(t, e.leader, refTestAck(2))
	msg := e.snapshotMessage()
	tr := e.open(msg)
	require.Positive(t, tr.Size())

	_, err := e.follower.PrepareSnapshotInstall(msg)
	require.ErrorIs(t, err, ErrSnapshotPending, "nothing is staged yet")
	require.EqualValues(t, tr.Size(), xferPump(t, tr, e.follower, 100_003, nil))
	e.install(msg)
	e.requireSameBodies(true)

	index, _ := snapshotLocked(e.follower)
	require.Equal(t, msg.GetSnapshot().GetMetadata().GetIndex(), index)
	require.Empty(t, xferPinOwners(e.fnode, journalPinTransferPrefix), "the install releases the transfer pins")
	require.Len(t, snapshotBlobsOnDisk(t, e.fnode.dir), 1, "the adopted blob is the only snapshot on disk")
	e.follower.store.xfer.mu.Lock()
	require.Empty(t, e.follower.store.xfer.installs)
	e.follower.store.xfer.mu.Unlock()
	owner := journalPinOwner{group: xferGroup, name: e.fnode.groups[xferGroup].snapshot.name}
	require.Contains(t, pinsSnapshot(e.fnode.pinStore()), owner)

	// The installed state survives a restart of the follower.
	e.restartFollower()
	e.requireSameBodies(true)
}

// The serving-size round trip's body mix, scaled to the extent: the stream
// spans five extents, so the sender reads across sealed extents and the
// receiver's staging rotates its journal mid-stream, as with a GiB of bodies
// in 256 MiB extents.
func TestSnapshotTransferRoundTripAcrossExtents(t *testing.T) {
	const extent = 16 << 20
	e := newXferEnv(t, extent, extent)
	var sizes []int
	pattern := []int{1 << 10, 64 << 10, 1 << 20, 5 << 20, 300, 9 << 20}
	for total := 0; total < 5*extent; {
		size := pattern[len(sizes)%len(pattern)] + len(sizes)
		sizes = append(sizes, size)
		total += size
	}
	require.GreaterOrEqual(t, e.seedRecords(sizes), int64(5*extent))
	msg := e.snapshotMessage()
	tr := e.open(msg)
	require.EqualValues(t, tr.Size(), xferPump(t, tr, e.follower, 4<<20, nil))
	e.install(msg)
	e.requireSameBodies(true)
	require.GreaterOrEqual(t, len(manifestExtents(e.lnode.pinStore())), 5, "the sender read across extents")
	require.GreaterOrEqual(t, len(manifestExtents(e.fnode.pinStore())), 5, "the receiver staged across extents")
}

func TestTransferRestartsAfterReceiverRestart(t *testing.T) {
	e := newXferEnv(t, journalServingExtentBytes, journalServingExtentBytes)
	e.seedRecords(xferSizes(24))
	msg := e.snapshotMessage()
	tr := e.open(msg)
	half := uint64(tr.Size() / 2)
	got := xferPump(t, tr, e.follower, 1<<20, func(next uint64) bool { return next >= half })
	require.GreaterOrEqual(t, got, half)
	e.follower.store.xfer.mu.Lock()
	abandoned := slices.Clone(e.follower.store.xfer.staging.refs)
	e.follower.store.xfer.mu.Unlock()
	require.NotEmpty(t, abandoned, "records were already journaled when the receiver died")

	e.restartFollower()
	next, err := xferSend(tr, e.follower, 1, int(got), 1<<20)
	require.NoError(t, err)
	require.Zero(t, next, "staging is memory-only, so the receiver asks for the stream from the start")
	xferPump(t, tr, e.follower, 1<<20, nil)
	e.install(msg)
	e.requireSameBodies(true)
	for owner, pins := range pinsSnapshot(e.fnode.pinStore()) {
		for _, span := range pins.spans {
			for _, ref := range abandoned {
				require.False(t, span.start == ref.SpanStart && span.end == ref.SpanEnd,
					"abandoned span [%d,%d) is still pinned by %s", span.start, span.end, owner.name)
			}
		}
	}
	require.Empty(t, xferPinOwners(e.fnode, journalPinTransferPrefix))
}

func TestTransferResumesAfterChunkLoss(t *testing.T) {
	e := newXferEnv(t, journalServingExtentBytes, journalServingExtentBytes)
	e.seedRecords(xferSizes(10))
	msg := e.snapshotMessage()
	tr := e.open(msg)
	const chunk = 300_000
	next, err := xferSend(tr, e.follower, 1, 0, chunk)
	require.NoError(t, err)
	require.EqualValues(t, chunk, next)
	// The second chunk is lost; the third arrives and is answered with the
	// position the receiver still wants.
	next, err = xferSend(tr, e.follower, 1, 2*chunk, chunk)
	require.NoError(t, err)
	require.EqualValues(t, chunk, next)
	// A retry of an already staged chunk is answered the same way.
	next, err = xferSend(tr, e.follower, 1, 0, chunk)
	require.NoError(t, err)
	require.EqualValues(t, chunk, next)
	// A chunk of an older transfer is refused and does not disturb the staging.
	_, err = e.follower.store.receiveChunk(snapshotKey{from: 1, index: tr.Index(), term: tr.Term() - 1, checksum: 1}, 5, 100, []byte("x"))
	require.ErrorIs(t, err, errStaleTransfer)
	e.follower.store.xfer.mu.Lock()
	require.EqualValues(t, chunk, e.follower.store.xfer.staging.next)
	e.follower.store.xfer.mu.Unlock()
	xferPump(t, tr, e.follower, chunk, nil)
	// Re-sending a finished stream is harmless.
	next, err = xferSend(tr, e.follower, 1, 0, chunk)
	require.NoError(t, err)
	require.EqualValues(t, tr.Size(), next)
	e.install(msg)
	e.requireSameBodies(true)
}

func TestTransferAbortsOnSenderTermChange(t *testing.T) {
	e := newXferEnv(t, journalServingExtentBytes, journalServingExtentBytes)
	e.seedRecords(xferSizes(6))
	msg := e.snapshotMessage()
	tr := e.open(msg)
	buf := make([]byte, 4096)
	_, err := tr.ReadAt(buf, 0)
	require.NoError(t, err)
	term := tr.Term()

	// A higher-term message deposes the leader.
	require.NoError(t, e.leader.Step(t.Context(), &pb.Message{
		Type: pb.MsgHeartbeat.Enum(), From: new(uint64(2)), To: new(uint64(1)), Term: new(term + 1),
	}))
	_, err = tr.ReadAt(buf, 0)
	require.ErrorIs(t, err, ErrSnapshotTransferAborted)

	// Leading again, in a later term, is not the term the stream opened in.
	require.NoError(t, e.leader.Campaign(t.Context()))
	require.Equal(t, uint64(1), e.leader.Leader())
	require.Greater(t, e.leader.Status().Term, term)
	_, err = tr.ReadAt(buf, 0)
	require.ErrorIs(t, err, ErrSnapshotTransferAborted)

	// A fresh transfer in the new term works.
	msg = e.snapshotMessage()
	fresh := e.open(msg)
	require.Greater(t, fresh.Term(), term)
	_, err = fresh.ReadAt(buf, 0)
	require.NoError(t, err)
	require.NoError(t, tr.Close())
	require.NoError(t, tr.Close(), "close is idempotent")
}

func TestStaleStagingDroppedOnNewTerm(t *testing.T) {
	e := newXferEnv(t, journalServingExtentBytes, journalServingExtentBytes)
	e.seedRecords(slices.Repeat([]int{1 << 20}, 12))
	msg := e.snapshotMessage()
	tr := e.open(msg)
	total := uint64(tr.Size())
	buf := make([]byte, 6<<20)
	_, err := tr.ReadAt(buf, 0)
	require.NoError(t, err)
	send := func(term, index uint64) (uint64, error) {
		return e.follower.ReceiveSnapshotChunk(1, index, term, tr.Checksum(), 0, total, buf)
	}
	next, err := send(5, tr.Index())
	require.NoError(t, err)
	require.EqualValues(t, len(buf), next)
	require.Len(t, xferPinOwners(e.fnode, journalPinTransferPrefix+"recv:"), 1, "the first records are pinned as they land")

	// A newer term replaces the staging and releases its pins.
	next, err = send(6, tr.Index())
	require.NoError(t, err)
	require.EqualValues(t, len(buf), next)
	owners := xferPinOwners(e.fnode, journalPinTransferPrefix+"recv:")
	require.Len(t, owners, 1)
	require.Contains(t, owners[0], ".6.")
	// The old term and an older index in the same term are stale.
	_, err = send(5, tr.Index())
	require.ErrorIs(t, err, errStaleTransfer)
	_, err = send(6, tr.Index()-1)
	require.ErrorIs(t, err, errStaleTransfer)
	// A newer index in the same term replaces it as well.
	next, err = send(6, tr.Index()+1)
	require.NoError(t, err)
	require.EqualValues(t, len(buf), next)
	require.Len(t, xferPinOwners(e.fnode, journalPinTransferPrefix+"recv:"), 1)
	// A chunk that disagrees about the total is refused and drops the staging.
	_, err = e.follower.ReceiveSnapshotChunk(1, tr.Index()+1, 6, tr.Checksum(), uint64(len(buf)), total+1, buf[:10])
	require.ErrorIs(t, err, errInvalidChunk)
	require.Empty(t, xferPinOwners(e.fnode, journalPinTransferPrefix))
}

func TestStagingIdleCleanup(t *testing.T) {
	e := newXferEnv(t, journalServingExtentBytes, journalServingExtentBytes)
	e.seedRecords(slices.Repeat([]int{1 << 20}, 8))
	msg := e.snapshotMessage()
	tr := e.open(msg)
	buf := make([]byte, 5<<20)
	_, err := tr.ReadAt(buf, 0)
	require.NoError(t, err)
	_, err = e.follower.ReceiveSnapshotChunk(1, tr.Index(), tr.Term(), tr.Checksum(), 0, uint64(tr.Size()), buf)
	require.NoError(t, err)
	// The idle timer fires, as it would one TTL after an earlier chunk.
	x := &e.follower.store.xfer
	x.mu.Lock()
	st := x.staging
	x.mu.Unlock()
	require.NotNil(t, st)
	e.follower.store.expireStaging(st)
	require.NotEmpty(t, xferPinOwners(e.fnode, journalPinTransferPrefix+"recv:"), "activity within the TTL keeps the staging")
	// Its last chunk is now a TTL old.
	x.mu.Lock()
	st.last = st.last.Add(-snapshotStagingIdleTTL)
	x.mu.Unlock()
	e.follower.store.expireStaging(st)
	x.mu.Lock()
	cleared := x.staging == nil
	x.mu.Unlock()
	require.True(t, cleared, "an idle staging is cleared")
	require.Empty(t, xferPinOwners(e.fnode, journalPinTransferPrefix), "and its pins are released")
	next, err := xferSend(tr, e.follower, 1, 1<<20, 1<<20)
	require.NoError(t, err)
	require.Zero(t, next)
}

func TestReceiverPinsSurviveReclaimMidTransfer(t *testing.T) {
	e := newXferEnv(t, journalServingExtentBytes, pinTestExtentBytes)
	e.seedRecords(slices.Repeat([]int{20 << 10}, 30))
	msg := e.snapshotMessage()
	tr := e.open(msg)
	xferPump(t, tr, e.follower, 64<<10, func(next uint64) bool { return next >= uint64(tr.Size())*7/10 })
	e.follower.store.xfer.mu.Lock()
	refs := slices.Clone(e.follower.store.xfer.staging.refs)
	e.follower.store.xfer.mu.Unlock()
	require.NotEmpty(t, refs)
	require.Greater(t, len(manifestExtents(e.fnode.pinStore())), 1, "the received records span several extents")

	require.False(t, churn(t, e.fnode, 98, false), "the first extent holds received bodies and must not be reclaimed")
	requirePinnedRefsReadable(t, e.fnode, refs)
	require.Zero(t, manifestExtents(e.fnode.pinStore())[0].base)

	// Control: with the transfer gone the same workload reclaims it.
	e.follower.store.xfer.mu.Lock()
	e.follower.store.dropStaging(e.follower.store.xfer.staging)
	e.follower.store.xfer.mu.Unlock()
	require.True(t, churn(t, e.fnode, 99, false), "without the pins the same workload reclaims the extent")
}

func TestTransferCorruptBodyInStreamLeaksNothing(t *testing.T) {
	e := newXferEnv(t, journalServingExtentBytes, journalServingExtentBytes)
	e.seedRecords(xferSizes(12))
	msg := e.snapshotMessage()
	tr := e.open(msg)
	before := e.fnode.snapshotBytes.Load()
	blobs := snapshotBlobsOnDisk(t, e.fnode.dir)

	stream := make([]byte, tr.Size())
	_, err := tr.ReadAt(stream, 0)
	require.NoError(t, err)
	stream[len(stream)-100] ^= 0xff // Inside the last body.
	var failed error
	for off := 0; off < len(stream) && failed == nil; off += 1 << 20 {
		end := min(off+1<<20, len(stream))
		_, failed = e.follower.ReceiveSnapshotChunk(1, tr.Index(), tr.Term(), tr.Checksum(), uint64(off), uint64(len(stream)), stream[off:end])
	}
	require.ErrorIs(t, failed, errJournalCorrupt)
	e.follower.store.xfer.mu.Lock()
	require.Nil(t, e.follower.store.xfer.staging, "a failed stream leaves no staging")
	e.follower.store.xfer.mu.Unlock()
	require.Empty(t, xferPinOwners(e.fnode, journalPinTransferPrefix), "no pins leak")
	require.Equal(t, before, e.fnode.snapshotBytes.Load())
	require.Equal(t, blobs, snapshotBlobsOnDisk(t, e.fnode.dir), "no blob was staged")
	_, err = e.follower.PrepareSnapshotInstall(msg)
	require.ErrorIs(t, err, ErrSnapshotPending)

	// The same transfer starts over cleanly.
	xferPump(t, tr, e.follower, 1<<20, nil)
	e.install(msg)
	e.requireSameBodies(true)
}

func TestSenderRefusesCorruptJournalBody(t *testing.T) {
	e := newXferEnv(t, journalServingExtentBytes, journalServingExtentBytes)
	e.seedRecords(xferSizes(6))
	e.lm.mu.Lock()
	bad := e.lm.msgs[3]
	bad.ref.CRC ^= 1
	e.lm.mu.Unlock()
	msg := e.snapshotMessage()
	tr := e.open(msg)
	buf := make([]byte, tr.Size())
	n, err := tr.ReadAt(buf, 0)
	require.ErrorIs(t, err, errJournalCorrupt)
	require.Less(t, n, len(buf), "no byte of the corrupt body is returned")
}

func TestSnapshotTransferReadAtWindows(t *testing.T) {
	e := newXferEnv(t, journalServingExtentBytes, journalServingExtentBytes)
	e.seedRecords(xferSizes(14))
	tr := e.open(e.snapshotMessage())
	whole := make([]byte, tr.Size())
	n, err := tr.ReadAt(whole, 0)
	require.NoError(t, err)
	require.Equal(t, len(whole), n)
	require.Equal(t, snapshotStreamMagic, string(whole[:8]))

	rng := rand.New(rand.NewPCG(1, 2))
	for range 300 {
		off := rng.IntN(len(whole))
		size := 1 + rng.IntN(1<<20)
		buf := make([]byte, size)
		n, err := tr.ReadAt(buf, int64(off))
		if off+size > len(whole) {
			require.ErrorIs(t, err, io.EOF)
			require.Equal(t, len(whole)-off, n)
		} else {
			require.NoError(t, err)
		}
		require.True(t, bytes.Equal(whole[off:off+n], buf[:n]), "window at %d+%d", off, size)
	}
	n, err = tr.ReadAt(make([]byte, 8), int64(len(whole)))
	require.Zero(t, n)
	require.ErrorIs(t, err, io.EOF)
	_, err = tr.ReadAt(make([]byte, 8), -1)
	require.Error(t, err)
}

func TestHoldPreventsCompactionDuringTransfer(t *testing.T) {
	node := openPinNode(t, t.TempDir(), true, journalSegmentHooks{})
	t.Cleanup(func() { _ = node.close() })
	config := refGroupConfig(node, 42, newRefTestMachine())
	config.SnapshotEntries = 3
	config.RefSnapshotTransfer = true
	group := openRefGroup(t, node, config)
	for range 4 {
		proposeRef(t, group, refTestBody(200, 'h'))
	}
	require.NoError(t, group.Snapshot(t.Context()))
	group.mu.Lock()
	snap, err := group.store.Snapshot()
	group.mu.Unlock()
	require.NoError(t, err)
	before, _ := snapshotLocked(group)

	tr, err := group.OpenSnapshotTransfer(snap.GetData())
	require.NoError(t, err)
	for range 12 {
		proposeRef(t, group, refTestBody(200, 'h'))
	}
	after, _ := snapshotLocked(group)
	require.Equal(t, before, after, "no checkpoint compacts the log while the transfer is open")
	_, err = tr.ReadAt(make([]byte, 16), 0)
	require.NoError(t, err)
	require.NoError(t, tr.Close())
	for range 12 {
		proposeRef(t, group, refTestBody(200, 'h'))
	}
	require.Eventually(t, func() bool { index, _ := snapshotLocked(group); return index > before }, 5*time.Second, time.Millisecond,
		"checkpoints resume once the transfer closes")
}

func TestTransferAbortsWhenHoldLost(t *testing.T) {
	node := openPinNode(t, t.TempDir(), true, journalSegmentHooks{})
	t.Cleanup(func() { _ = node.close() })
	config := refGroupConfig(node, 43, newRefTestMachine())
	config.RefSnapshotTransfer = true
	group := openRefGroup(t, node, config)
	proposeRef(t, group, refTestBody(200, 'a'))
	require.NoError(t, group.Snapshot(t.Context()))
	token := func() []byte {
		group.mu.Lock()
		defer group.mu.Unlock()
		snap, err := group.store.Snapshot()
		require.NoError(t, err)
		return snap.GetData()
	}
	buf := make([]byte, 8)

	// A configuration change makes the hold obsolete.
	tr, err := group.OpenSnapshotTransfer(token())
	require.NoError(t, err)
	proposeRef(t, group, refTestBody(200, 'b'))
	require.NoError(t, group.AddLearner(t.Context(), 2))
	_, err = tr.ReadAt(buf, 0)
	require.ErrorIs(t, err, ErrSnapshotTransferAborted)
	require.NoError(t, tr.Close())

	// An expired hold aborts the transfer too.
	require.NoError(t, group.Snapshot(t.Context()))
	tr, err = group.OpenSnapshotTransfer(token())
	require.NoError(t, err)
	group.holdMu.Lock()
	tr.hold.deadline = time.Now() // the TTL ran out without a refresh
	group.holdMu.Unlock()
	_, err = tr.ReadAt(buf, 0)
	require.ErrorIs(t, err, ErrSnapshotTransferAborted)
	require.NoError(t, tr.Close())
	_, err = tr.ReadAt(buf, 0)
	require.ErrorIs(t, err, ErrSnapshotTransferAborted, "a closed transfer cannot be read")
}

func TestOpenSnapshotTransferRefusals(t *testing.T) {
	e := newXferEnv(t, journalServingExtentBytes, journalServingExtentBytes)
	e.seedRecords(xferSizes(3))
	msg := e.snapshotMessage()
	token := msg.GetSnapshot().GetData()
	decoded, err := decodeSnapshotToken(token)
	require.NoError(t, err)

	_, err = e.leader.OpenSnapshotTransfer([]byte("junk"))
	require.ErrorIs(t, err, errInvalidSnapshotToken)
	for name, mutate := range map[string]func(*snapshotToken){
		"group":    func(t *snapshotToken) { t.group++ },
		"sender":   func(t *snapshotToken) { t.sender++ },
		"index":    func(t *snapshotToken) { t.index++ },
		"term":     func(t *snapshotToken) { t.term++ },
		"checksum": func(t *snapshotToken) { t.checksum++ },
		"size":     func(t *snapshotToken) { t.size++ },
		"blob":     func(t *snapshotToken) { t.blob += "x" },
	} {
		stale := decoded
		mutate(&stale)
		_, err := e.leader.OpenSnapshotTransfer(encodeSnapshotToken(stale))
		require.ErrorIs(t, err, ErrSnapshotTransferAborted, name)
	}
	// A token left over from before a newer checkpoint no longer opens.
	proposeRef(t, e.leader, refTestBody(10, 'x'))
	require.NoError(t, e.leader.Snapshot(t.Context()))
	_, err = e.leader.OpenSnapshotTransfer(token)
	require.ErrorIs(t, err, ErrSnapshotTransferAborted)
	require.Empty(t, xferPinOwners(e.lnode, journalPinTransferPrefix), "a refused open pins nothing")
	require.False(t, e.leader.checkpointsHeld(), "a refused open holds nothing")

	// A follower cannot serve a transfer, and a stopped group cannot either.
	e.leader.mu.Lock()
	e.leader.node.TransferLeader(2)
	e.leader.mu.Unlock()
	require.NoError(t, e.leader.Step(t.Context(), &pb.Message{Type: pb.MsgHeartbeat.Enum(), From: new(uint64(2)), To: new(uint64(1)), Term: new(decoded.term + 5)}))
	_, err = e.leader.OpenSnapshotTransfer(token)
	require.ErrorIs(t, err, ErrNotLeader)
	require.NoError(t, e.leader.Close())
	_, err = e.leader.OpenSnapshotTransfer(token)
	require.ErrorIs(t, err, ErrStopped)
}

func TestGroupCloseClosesOpenTransfers(t *testing.T) {
	e := newXferEnv(t, journalServingExtentBytes, journalServingExtentBytes)
	e.seedRecords(xferSizes(4))
	tr := e.open(e.snapshotMessage())
	require.NotEmpty(t, xferPinOwners(e.lnode, journalPinTransferPrefix+"send:"))
	require.NoError(t, e.leader.Close())
	require.Empty(t, xferPinOwners(e.lnode, journalPinTransferPrefix), "closing the group releases its senders' pins")
	_, err := tr.ReadAt(make([]byte, 8), 0)
	require.ErrorIs(t, err, ErrSnapshotTransferAborted)
	// A closed store takes no more chunks and prepares nothing.
	_, err = e.leader.ReceiveSnapshotChunk(1, 5, 5, 0, 0, 10, []byte("x"))
	require.ErrorIs(t, err, ErrStopped)
	_, err = e.leader.PrepareSnapshotInstall(&pb.Message{Type: pb.MsgSnap.Enum(), From: new(uint64(1)), Snapshot: &pb.Snapshot{}})
	require.Error(t, err)
}

func xferStream(configIndex uint64, state []byte, bodies [][]byte) []byte {
	out := []byte(snapshotStreamMagic)
	out = binary.BigEndian.AppendUint64(out, configIndex)
	out = binary.BigEndian.AppendUint64(out, uint64(len(state)))
	out = binary.BigEndian.AppendUint32(out, uint32(len(bodies)))
	out = binary.BigEndian.AppendUint32(out, crc32.Checksum(out, journalChecksum))
	out = append(out, state...)
	for _, body := range bodies {
		out = binary.BigEndian.AppendUint32(out, uint32(len(body)))
		out = binary.BigEndian.AppendUint32(out, crc32.Checksum(body, journalChecksum))
		out = append(out, body...)
	}
	return out
}

func TestReceiverRejectsMalformedStreams(t *testing.T) {
	e := newXferEnv(t, journalServingExtentBytes, journalServingExtentBytes)
	good := xferStream(3, []byte(`{}`), [][]byte{xferBody(1, 100), xferBody(2, 200)})
	key := func(i int) (uint64, uint64, uint32) { return 10, 4, uint32(i) }
	send := func(i int, stream []byte, total uint64) error {
		index, term, sum := key(i)
		_, err := e.follower.ReceiveSnapshotChunk(1, index, term, sum, 0, total, stream)
		return err
	}
	mutate := func(f func([]byte)) []byte {
		out := slices.Clone(good)
		f(out)
		return out
	}
	refreshCRC := func(b []byte) { binary.BigEndian.PutUint32(b[28:], crc32.Checksum(b[:28], journalChecksum)) }
	cases := map[string]struct {
		stream []byte
		total  uint64
	}{
		"bad magic":         {mutate(func(b []byte) { b[0] = 'X' }), uint64(len(good))},
		"bad header crc":    {mutate(func(b []byte) { b[9] ^= 1 }), uint64(len(good))},
		"zero config index": {mutate(func(b []byte) { binary.BigEndian.PutUint64(b[8:], 0); refreshCRC(b) }), uint64(len(good))},
		"config past index": {mutate(func(b []byte) { binary.BigEndian.PutUint64(b[8:], 11); refreshCRC(b) }), uint64(len(good))},
		"huge state":        {mutate(func(b []byte) { binary.BigEndian.PutUint64(b[16:], 1<<40); refreshCRC(b) }), uint64(len(good))},
		"too many refs":     {mutate(func(b []byte) { binary.BigEndian.PutUint32(b[24:], 1<<30); refreshCRC(b) }), uint64(len(good))},
		"total too small":   {good[:40], 40},
		"zero body":         {mutate(func(b []byte) { binary.BigEndian.PutUint32(b[34:], 0) }), uint64(len(good))},
		"body too large":    {mutate(func(b []byte) { binary.BigEndian.PutUint32(b[34:], 1<<30) }), uint64(len(good))},
		"body crc":          {mutate(func(b []byte) { b[50] ^= 1 }), uint64(len(good))},
		"truncated stream":  {good[:len(good)-1], uint64(len(good) - 1)},
		"trailing bytes":    {append(slices.Clone(good), 1), uint64(len(good) + 1)},
	}
	i := 0
	for name, c := range cases {
		i++
		require.Error(t, send(i, c.stream, c.total), name)
		require.Empty(t, xferPinOwners(e.fnode, journalPinTransferPrefix), name)
		e.follower.store.xfer.mu.Lock()
		require.Nil(t, e.follower.store.xfer.staging, name)
		e.follower.store.xfer.mu.Unlock()
	}
	// Invalid addressing.
	for name, args := range map[string][5]uint64{
		"no sender": {0, 4, 4, 0, 10}, "no index": {1, 0, 4, 0, 10}, "no term": {1, 4, 0, 0, 10},
		"no total": {1, 4, 4, 0, 0}, "offset past total": {1, 4, 4, 11, 10},
	} {
		_, err := e.follower.ReceiveSnapshotChunk(args[0], args[1], args[2], 0, args[3], args[4], []byte("x"))
		require.ErrorIs(t, err, errInvalidChunk, name)
	}
	_, err := e.follower.ReceiveSnapshotChunk(1, 4, 4, 0, 5, 10, bytes.Repeat([]byte("x"), 6))
	require.ErrorIs(t, err, errInvalidChunk, "data past the total")

	// The well-formed stream arrives byte by byte, and a zero-ref stream works.
	for off := range good {
		next, err := e.follower.ReceiveSnapshotChunk(1, 10, 4, 77, uint64(off), uint64(len(good)), good[off:off+1])
		require.NoError(t, err)
		require.EqualValues(t, off+1, next)
	}
	empty := xferStream(2, []byte("state"), nil)
	next, err := e.follower.ReceiveSnapshotChunk(1, 11, 4, 78, 0, uint64(len(empty)), empty)
	require.NoError(t, err)
	require.EqualValues(t, len(empty), next)
	zeroState := xferStream(2, nil, [][]byte{xferBody(5, 10)})
	next, err = e.follower.ReceiveSnapshotChunk(1, 12, 4, 79, 0, uint64(len(zeroState)), zeroState)
	require.NoError(t, err)
	require.EqualValues(t, len(zeroState), next)
}

func TestReceiverBodyRecordFailure(t *testing.T) {
	e := newXferEnv(t, journalServingExtentBytes, journalServingExtentBytes)
	stream := xferStream(2, []byte("s"), [][]byte{xferBody(1, 1000)})
	e.fnode.writer.limits.pendingBytes = 100 // Smaller than any body record.
	_, err := e.follower.ReceiveSnapshotChunk(1, 10, 4, 1, 0, uint64(len(stream)), stream)
	require.ErrorIs(t, err, errJournalTooLarge)
	require.Empty(t, xferPinOwners(e.fnode, journalPinTransferPrefix))
	e.follower.store.xfer.mu.Lock()
	require.Nil(t, e.follower.store.xfer.staging)
	e.follower.store.xfer.mu.Unlock()
}

func TestPrepareInstallValidation(t *testing.T) {
	e := newXferEnv(t, journalServingExtentBytes, journalServingExtentBytes)
	e.seedRecords(xferSizes(3))
	msg := e.snapshotMessage()
	tr := e.open(msg)
	xferPump(t, tr, e.follower, 1<<20, nil)

	bad := func(mutate func(*pb.Message)) error {
		clone := proto.CloneOf(msg)
		mutate(clone)
		_, err := e.follower.PrepareSnapshotInstall(clone)
		return err
	}
	require.ErrorIs(t, bad(func(m *pb.Message) { m.Type = pb.MsgApp.Enum() }), errInvalidSnapshotToken)
	require.ErrorIs(t, bad(func(m *pb.Message) { m.Snapshot.Data = []byte("junk") }), errInvalidSnapshotToken)
	require.ErrorIs(t, bad(func(m *pb.Message) { m.From = new(uint64(3)) }), errInvalidSnapshotToken)
	require.ErrorIs(t, bad(func(m *pb.Message) { m.Snapshot.Metadata.Index = new(uint64(1 << 30)) }), errInvalidSnapshotToken)
	require.ErrorIs(t, bad(func(m *pb.Message) { m.Snapshot.Metadata.ConfState = nil }), errInvalidSnapshotToken)
	require.ErrorIs(t, bad(func(m *pb.Message) { m.Term = new(uint64(99)) }), ErrSnapshotPending, "another term is another transfer")
	_, err := e.leader.PrepareSnapshotInstall(msg)
	require.Error(t, err, "the leader's machine is fine but nothing is staged on it")
	plain, err := openTestPlainGroup(t)
	require.NoError(t, err)
	_, err = plain.PrepareSnapshotInstall(msg)
	require.Error(t, err, "a machine that cannot restore refs cannot install a stream")

	first, err := e.follower.PrepareSnapshotInstall(msg)
	require.NoError(t, err)
	again, err := e.follower.PrepareSnapshotInstall(msg)
	require.NoError(t, err)
	require.Equal(t, first.GetSnapshot().GetData(), again.GetSnapshot().GetData(), "a retried prepare returns the same install")
	require.Len(t, snapshotBlobsOnDisk(t, e.fnode.dir), 2, "and stages one blob")

	// Once the install is gone the staged copy is too, and the sender starts over.
	e.follower.store.xfer.mu.Lock()
	for _, in := range e.follower.store.xfer.installs {
		require.NoError(t, e.fnode.unlinkSnapshot(xferGroup, in.ref.name))
		delete(e.follower.store.xfer.installs, in.nonce)
	}
	e.follower.store.xfer.mu.Unlock()
	_, err = e.follower.PrepareSnapshotInstall(msg)
	require.ErrorIs(t, err, ErrSnapshotPending)
	next, err := xferSend(tr, e.follower, 1, int(tr.Size())-10, 10)
	require.NoError(t, err)
	require.Zero(t, next)
}

func openTestPlainGroup(t *testing.T) (*Group, error) {
	node := openPinNode(t, t.TempDir(), true, journalSegmentHooks{})
	t.Cleanup(func() { _ = node.close() })
	return node.openGroup(Config{
		ID: 2, GroupID: 77, Dir: filepath.Join(node.dir, "group"), Peers: []uint64{1, 2}, Machine: &testMachine{}, TickInterval: -1,
	})
}

func TestPrepareInstallFailureKeepsStaging(t *testing.T) {
	e := newXferEnv(t, journalServingExtentBytes, journalServingExtentBytes)
	e.seedRecords(xferSizes(4))
	msg := e.snapshotMessage()
	tr := e.open(msg)
	xferPump(t, tr, e.follower, 1<<20, nil)
	before := e.fnode.snapshotBytes.Load()

	e.fnode.syncFile = func(*os.File) error { return errors.New("injected sync failure") }
	_, err := e.follower.PrepareSnapshotInstall(msg)
	require.ErrorContains(t, err, "injected sync failure")
	require.Equal(t, before, e.fnode.snapshotBytes.Load(), "the failed blob is not counted")
	require.Len(t, xferPinOwners(e.fnode, journalPinTransferPrefix+"recv:"), 1, "the staging keeps its pins for a retry")

	e.fnode.syncFile = syncJournalFile
	e.install(msg)
	e.requireSameBodies(true)
}

func TestLocalDescriptorRejectedFromPeer(t *testing.T) {
	e := newXferEnv(t, journalServingExtentBytes, journalServingExtentBytes)
	e.seedRecords(xferSizes(3))
	msg := e.snapshotMessage()
	tr := e.open(msg)
	xferPump(t, tr, e.follower, 1<<20, nil)
	meta := msg.GetSnapshot().GetMetadata()
	step := func(data []byte, mutate func(*pb.SnapshotMetadata)) error {
		m := proto.CloneOf(meta)
		if mutate != nil {
			mutate(m)
		}
		return e.follower.Step(t.Context(), &pb.Message{
			Type: pb.MsgSnap.Enum(), From: new(uint64(1)), To: new(uint64(2)), Term: new(uint64(9)),
			Snapshot: &pb.Snapshot{Data: data, Metadata: m},
		})
	}
	random := bytes.Repeat([]byte{7}, snapshotLocalNonceBytes)
	require.ErrorIs(t, step(localSnapshotDescriptor(string(random)), nil), errUnknownLocalInstall, "a peer cannot guess a nonce")
	require.ErrorIs(t, step([]byte(snapshotLocalMagic), nil), errUnknownLocalInstall, "an empty nonce")
	require.ErrorIs(t, step(msg.GetSnapshot().GetData(), nil), errUnpreparedSnapshot, "a token must be prepared first")
	container, _, err := encodeJournalSnapshotContainer(journalSnapshotContainer{configIndex: 1, state: []byte("s")})
	require.NoError(t, err)
	require.ErrorIs(t, step(container, nil), errUnpreparedSnapshot, "a peer's container names its own journal")
	require.ErrorIs(t, step([]byte("whatever"), nil), errUnpreparedSnapshot)

	// A nonce that exists still must match the snapshot it was built for.
	prepared, err := e.follower.PrepareSnapshotInstall(msg)
	require.NoError(t, err)
	data := prepared.GetSnapshot().GetData()
	require.ErrorIs(t, step(data, func(m *pb.SnapshotMetadata) { m.Index = new(m.GetIndex() + 1) }), errUnknownLocalInstall)
	require.ErrorIs(t, step(data, func(m *pb.SnapshotMetadata) { m.Term = new(m.GetTerm() + 1) }), errUnknownLocalInstall)
	require.ErrorIs(t, step(append(slices.Clone(data), 0), nil), errUnknownLocalInstall)

	// Reaching the journal layer with an unknown descriptor fails before any write.
	_, err = e.follower.store.persistReady(readyWrite{ready: raft.Ready{Snapshot: &pb.Snapshot{
		Data: localSnapshotDescriptor(string(random)), Metadata: meta,
	}}})
	require.ErrorIs(t, err, errUnknownLocalInstall)

	// None of that stopped the group, and the real install still goes through.
	require.NoError(t, e.follower.stopped())
	require.NoError(t, e.follower.Step(t.Context(), prepared))
	require.NoError(t, waitTestLocalWrites(t.Context(), e.follower))
	e.requireSameBodies(true)
}

func TestInstallSweeps(t *testing.T) {
	saved := snapshotInstallTTL
	e := newXferEnv(t, journalServingExtentBytes, journalServingExtentBytes)
	prepare := func(n int) (*pb.Message, *snapshotInstall) {
		e.seedRecords([]int{500 + n})
		proposeRef(t, e.leader, refTestBody(10, 'x'))
		msg := e.snapshotMessage()
		tr := e.open(msg)
		xferPump(t, tr, e.follower, 1<<20, nil)
		prepared, err := e.follower.PrepareSnapshotInstall(msg)
		require.NoError(t, err)
		x := &e.follower.store.xfer
		x.mu.Lock()
		defer x.mu.Unlock()
		in := x.installs[string(prepared.GetSnapshot().GetData()[len(snapshotLocalMagic):])]
		require.NotNil(t, in)
		return prepared, in
	}
	installs := func() int {
		x := &e.follower.store.xfer
		x.mu.Lock()
		defer x.mu.Unlock()
		return len(x.installs)
	}

	// An install at or below the committed index can never be adopted.
	_, in := prepare(1)
	e.follower.store.sweepInstalls(in.index - 1)
	require.Equal(t, 1, installs(), "above the committed index it stays")
	e.follower.store.sweepInstalls(in.index)
	require.Zero(t, installs())
	require.NoFileExists(t, filepath.Join(e.fnode.dir, in.ref.name))

	// A young install being adopted is never swept.
	_, in = prepare(2)
	in.adopting = true
	e.follower.store.sweepInstalls(1 << 40)
	require.Equal(t, 1, installs())
	in.adopting = false

	// An old one is unlinked by its timer, and its descriptor is then unknown.
	snapshotInstallTTL = 30 * time.Millisecond
	t.Cleanup(func() { snapshotInstallTTL = saved })
	prepared2, in2 := prepare(3)
	require.Eventually(t, func() bool { return installs() == 1 }, 5*time.Second, 5*time.Millisecond, "the idle install expires")
	require.NoFileExists(t, filepath.Join(e.fnode.dir, in2.ref.name))
	require.ErrorIs(t, e.follower.Step(t.Context(), prepared2), errUnknownLocalInstall)

	// Closing the group applies the same rule to what is left.
	snapshotInstallTTL = saved
	require.NoError(t, e.follower.Close())
	require.FileExists(t, filepath.Join(e.fnode.dir, in.ref.name), "a young install above the committed index survives close")
}

// quotaXferEnv is a strict node with a small quota holding a snapshot
// receiver (group 41, follower of node 1) and an unrelated leader group.
type quotaXferEnv struct {
	node      *journalGroupNode
	follower  *Group
	unrelated *Group
}

func newQuotaXferEnv(t *testing.T, extent, quota int64) *quotaXferEnv {
	t.Helper()
	node, err := openSegmentedGroupNode(t.TempDir(), true, false, extent, quota, nil, journalSegmentHooks{})
	require.NoError(t, err)
	t.Cleanup(func() { _ = node.close() })
	follower := openTestJournalGroup(t, node, xferFollowerConfig(node, newRefTestMachine()))
	unrelated := openRefGroup(t, node, refGroupConfig(node, xferGroup+1, newRefTestMachine()))
	return &quotaXferEnv{node: node, follower: follower, unrelated: unrelated}
}

func quotaXferStream(bodies, size int) []byte {
	var all [][]byte
	for i := range bodies {
		all = append(all, xferBody(uint64(i+1), size))
	}
	return xferStream(2, []byte("s"), all)
}

func (e *quotaXferEnv) chunk(stream []byte, offset, size int) (uint64, error) {
	end := min(len(stream), offset+size)
	return e.follower.ReceiveSnapshotChunk(1, 10, 4, 1, uint64(offset), uint64(len(stream)), stream[offset:end])
}

func (e *quotaXferEnv) requireClean(t *testing.T) {
	t.Helper()
	require.NoError(t, e.node.writer.failure(), "a refused install must not stop the shared writer")
	require.Empty(t, xferPinOwners(e.node, journalPinTransferPrefix+"recv:"))
	e.follower.store.xfer.mu.Lock()
	require.Nil(t, e.follower.store.xfer.staging)
	e.follower.store.xfer.mu.Unlock()
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	_, err := e.unrelated.Propose(ctx, []byte("still alive"))
	require.NoError(t, err)
}

func TestSnapshotInstallLargerThanQuotaRoomIsBusy(t *testing.T) {
	e := newQuotaXferEnv(t, 1<<20, 16<<20)
	stream := quotaXferStream(40, 512<<10)
	_, err := e.chunk(stream, 0, 64<<10)
	require.ErrorIs(t, err, ErrBusy, "the stream is refused before anything is staged")
	e.requireClean(t)
}

// A stream is reserved whole when it starts, so what other groups are
// admitted while it stages can't take its room: they are refused first, and
// the stream completes without passing the line it was admitted under.
func TestSnapshotStreamKeepsItsRoomWhileOthersFill(t *testing.T) {
	const quota = 256 << 20
	e := newQuotaXferEnv(t, 4<<20, quota)
	stream := quotaXferStream(40, 512<<10)
	next, err := e.chunk(stream, 0, 1<<20)
	require.NoError(t, err)
	require.EqualValues(t, 1<<20, next)

	// Another group's Free commands are admitted and written until their
	// line refuses them.
	q := e.node.pinStore().quota
	filler := journalPinOwner{group: xferGroup + 1, name: journalPinTransferPrefix + "filler"}
	for q.reserveClass(clusterproposal.Free, 1<<20) {
		span, err := e.node.appendBodyRecord(xferGroup+1, make([]byte, 1<<20-boundedEntryOverhead))
		require.NoError(t, err)
		require.NoError(t, e.node.pinStore().registerPins(filler, journalPinSet{spans: []journalRetirementRange{span}}))
		q.releaseBounded(1 << 20)
	}
	for offset := int(next); offset < len(stream); offset += 1 << 20 {
		_, err = e.chunk(stream, offset, 1<<20)
		require.NoError(t, err, "the stream's room was reserved when it started")
	}
	e.follower.store.xfer.mu.Lock()
	require.True(t, e.follower.store.xfer.staging.complete, "the whole stream is staged")
	e.follower.store.dropStaging(e.follower.store.xfer.staging)
	e.follower.store.xfer.mu.Unlock()
	require.LessOrEqual(t, q.usedBytes(), freeLine(q), "nothing passed the free line")
	require.Zero(t, q.boundedBytes(), "the stream's reservation is spent or given back")
}
