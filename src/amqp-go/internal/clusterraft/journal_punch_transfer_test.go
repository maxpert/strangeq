//go:build darwin || linux

package clusterraft

import (
	"hash/crc32"
	"path/filepath"
	"slices"
	"testing"

	"github.com/maxpert/amqp-go/internal/clusterproposal"
	"github.com/stretchr/testify/require"
)

const (
	punchXferExtent = 1 << 20
	punchXferBody   = 200 << 10
)

// punchXfer is a transfer env whose leader journals 200 KiB published bodies in
// 1 MiB extents. A second, stateless group on the leader's node drives the
// node checkpoint past them, so the punch worker may free the bodies that were
// acked.
type punchXfer struct {
	*xferEnv
	other *Group
}

func newPunchXfer(t *testing.T) *punchXfer {
	t.Helper()
	setPunchVars(t, 64<<10, 64<<10)
	// punch waits for the pressure episode to end; with no grace it ends as
	// soon as usage is below the clear line.
	grace := pressureEpisodeGrace
	pressureEpisodeGrace = 0
	t.Cleanup(func() { pressureEpisodeGrace = grace })
	e := newXferEnv(t, punchXferExtent, punchXferExtent)
	// The other group keeps no state, so its snapshots stay small however
	// much it journals.
	other := openTestJournalGroup(t, e.lnode, Config{
		ID: 1, GroupID: 99, Dir: filepath.Join(e.lnode.dir, "other"), Peers: []uint64{1},
		Machine: livenessMachine{}, TickInterval: -1,
	})
	require.NoError(t, other.Campaign(t.Context()))
	return &punchXfer{xferEnv: e, other: other}
}

func (p *punchXfer) store() *journalSegmentStorage { return p.lnode.pinStore() }

func (p *punchXfer) publish(n int) []uint64 {
	p.t.Helper()
	ids := make([]uint64, n)
	for i := range ids {
		ids[i] = proposeRef(p.t, p.leader, refTestBody(punchXferBody, byte('a'+(len(p.lm.ids())+i)%26)))
		require.NotZero(p.t, ids[i])
	}
	return ids
}

// ack settles the bodies and returns their refs as they were before.
func (p *punchXfer) ack(ids ...uint64) []clusterproposal.BodyRef {
	p.t.Helper()
	refs := xferRefs(p.lm)
	var acked []clusterproposal.BodyRef
	for _, id := range ids {
		acked = append(acked, refs[id])
		proposeRef(p.t, p.leader, refTestAck(id))
	}
	return acked
}

func (p *punchXfer) punchedBytes() uint64 {
	return p.store().retentionStats(&p.store().punch).PunchedBytes
}

// punch moves the node checkpoint past the leader's journaled bodies and runs
// a full punch pass on the journal at rest. Until the first call stops it, the
// punch worker also runs on its own whenever bytes die, so callers compare
// punchedBytes across the whole step.
func (p *punchXfer) punch(checkpointLeader bool) {
	p.t.Helper()
	store := p.store()
	store.mu.RLock()
	horizon := store.end
	store.mu.RUnlock()
	// A checkpoint already in flight may predate the caller's last snapshot, so
	// the second one installed after this point is the one that counts.
	names := map[string]struct{}{}
	for round := 0; ; round++ {
		require.Less(p.t, round, 200, "the node checkpoint never passed offset %d", horizon)
		_, err := p.other.Propose(p.t.Context(), make([]byte, 100<<10))
		require.NoError(p.t, err)
		require.NoError(p.t, p.other.Snapshot(p.t.Context()))
		if checkpointLeader {
			require.NoError(p.t, p.leader.Snapshot(p.t.Context()))
		}
		store.mu.RLock()
		ck := store.manifest.checkpoint
		store.mu.RUnlock()
		if ck.valid() {
			names[ck.name] = struct{}{}
		}
		if ck.valid() && ck.end >= horizon && len(names) >= 3 {
			break
		}
	}
	// A pass that looks finished still releases its bytes after it leaves the
	// store lock, and a writer installs an index build only when it wakes, so
	// the quota is compared on a journal at rest after a pass run here.
	settleJournal(p.t, p.lnode)
	require.Zero(p.t, store.retentionStats(&store.punch).PunchFailures)
}

// requireHoles checks that the middle of at least one dead body reads as a
// hole, the proof that the bytes were really freed and not just unreferenced.
func (p *punchXfer) requireHoles(dead []clusterproposal.BodyRef) {
	p.t.Helper()
	var holes int
	for _, ref := range dead {
		window := make([]byte, 8<<10)
		if err := readJournalAt(p.lnode.reader, window, ref.SpanStart+int64(ref.Offset)+int64(ref.Size)/2); err == nil && !slices.ContainsFunc(window, func(b byte) bool { return b != 0 }) {
			holes++
		}
	}
	require.NotZero(p.t, holes, "no acked body reads as a hole")
}

// requireLeaderPinnedIntact reads every ref straight off the leader's journal
// and checks its CRC, whether or not the machine still holds the body.
func (p *punchXfer) requireLeaderPinnedIntact(refs map[uint64]clusterproposal.BodyRef) {
	p.t.Helper()
	for id, ref := range refs {
		raw := make([]byte, ref.Size)
		require.NoError(p.t, readJournalAt(p.lnode.reader, raw, ref.SpanStart+int64(ref.Offset)), "pinned body %d", id)
		require.Equal(p.t, ref.CRC, crc32.Checksum(raw, journalChecksum), "pinned body %d was punched", id)
	}
}

func (p *punchXfer) requireLeaderBodiesIntact() {
	p.t.Helper()
	p.lm.bodiesReadable(p.t, p.lnode)
}

// requireFollowerHolds checks the follower restored exactly want and that every
// body passes its CRC.
func (p *punchXfer) requireFollowerHolds(want map[uint64]clusterproposal.BodyRef) {
	p.t.Helper()
	got := xferRefs(p.fm)
	require.Len(p.t, got, len(want))
	for id, ref := range want {
		require.Equal(p.t, ref.CRC, got[id].CRC, "body %d", id)
		require.Equal(p.t, ref.Size, got[id].Size, "body %d", id)
	}
	p.fm.bodiesReadable(p.t, p.fnode)
}

func evens(ids []uint64) []uint64 {
	var out []uint64
	for i := 0; i < len(ids); i += 2 {
		out = append(out, ids[i])
	}
	return out
}

// A leader that already punched the dead bodies between its live ones still
// serves a complete snapshot: every body the follower installs passes its CRC.
func TestPunchedLeaderSnapshotInstallsOnFollower(t *testing.T) {
	p := newPunchXfer(t)
	ids := p.publish(24)
	before := p.punchedBytes()
	dead := p.ack(evens(ids)...)
	p.punch(true)
	require.Greater(t, p.punchedBytes(), before, "nothing was punched")
	p.requireHoles(dead)
	p.requireLeaderBodiesIntact()

	msg := p.snapshotMessage()
	tr := p.open(msg)
	require.EqualValues(t, tr.Size(), xferPump(t, tr, p.follower, 100_003, nil))
	p.install(msg)
	p.requireSameBodies(true)
	require.Len(t, p.fm.ids(), 12)
	require.Empty(t, xferPinOwners(p.fnode, journalPinTransferPrefix))

	p.restartFollower()
	p.requireSameBodies(true)
}

// While a transfer is open its checkpoint pins the bodies it covers, so acking
// them frees nothing. Once the transfer closes and a newer checkpoint replaces
// it, the same acked bodies are punched.
func TestPunchDuringTransferKeepsSnapshotBodies(t *testing.T) {
	p := newPunchXfer(t)
	ids := p.publish(24)
	before := p.punchedBytes()
	p.ack(evens(ids)...)
	p.punch(true)
	require.Greater(t, p.punchedBytes(), before)
	msg := p.snapshotMessage()
	tr := p.open(msg)
	want := xferRefs(p.lm)
	require.Len(t, want, 12)
	xferPump(t, tr, p.follower, 64<<10, func(next uint64) bool { return next >= uint64(tr.Size())/3 })

	// Every second live body is acked now. The open transfer still pins them.
	var settled []uint64
	for i := 1; i < len(ids); i += 4 {
		settled = append(settled, ids[i])
	}
	dead := p.ack(settled...)
	p.punch(false)
	p.requireLeaderPinnedIntact(want)

	require.EqualValues(t, tr.Size(), xferPump(t, tr, p.follower, 64<<10, nil))
	p.install(msg)
	p.requireFollowerHolds(want)
	require.Empty(t, xferPinOwners(p.fnode, journalPinTransferPrefix))

	// Control: with the transfer closed and the checkpoint replaced, nothing
	// pins the acked bodies and the same pass frees them.
	require.NoError(t, tr.Close())
	before = p.punchedBytes()
	require.NoError(t, p.leader.Snapshot(t.Context()))
	p.punch(true)
	require.Greater(t, p.punchedBytes(), before, "the acked bodies stayed allocated after the pins were gone")
	p.requireHoles(dead)
	p.requireLeaderBodiesIntact()
}

// A stream dies half way, the leader keeps working and punches, and
// a fresh snapshot installs completely. Nothing of the abandoned stream lingers.
func TestPunchedLeaderStreamAbortThenFreshInstall(t *testing.T) {
	p := newPunchXfer(t)
	ids := p.publish(24)
	before := p.punchedBytes()
	p.ack(evens(ids)...)
	p.punch(true)
	require.Greater(t, p.punchedBytes(), before)

	first := p.snapshotMessage()
	tr := p.open(first)
	xferPump(t, tr, p.follower, 64<<10, func(next uint64) bool { return next >= uint64(tr.Size())/2 })
	p.follower.store.xfer.mu.Lock()
	abandoned := slices.Clone(p.follower.store.xfer.staging.refs)
	p.follower.store.xfer.mu.Unlock()
	require.NotEmpty(t, abandoned, "the receiver journaled part of the stream")
	require.NoError(t, tr.Close())

	// The leader moves on: new bodies, more acks, another punch.
	before = p.punchedBytes()
	live := slices.DeleteFunc(slices.Clone(p.lm.ids()), func(id uint64) bool { return id%3 == 0 })
	p.ack(live...)
	fresh := p.publish(10)
	dead := p.ack(evens(fresh)...)
	p.punch(true)
	require.Greater(t, p.punchedBytes(), before, "the second punch freed nothing")
	p.requireHoles(dead)
	p.requireLeaderBodiesIntact()

	second := p.snapshotMessage()
	require.NotEqual(t, first.GetSnapshot().GetMetadata().GetIndex(), second.GetSnapshot().GetMetadata().GetIndex())
	tr2 := p.open(second)
	require.EqualValues(t, tr2.Size(), xferPump(t, tr2, p.follower, 100_003, nil))
	p.install(second)
	p.requireSameBodies(true)
	require.Empty(t, xferPinOwners(p.fnode, journalPinTransferPrefix))
	for _, pins := range pinsSnapshot(p.fnode.pinStore()) {
		for _, span := range pins.spans {
			for _, ref := range abandoned {
				require.False(t, span.start == ref.SpanStart && span.end == ref.SpanEnd, "abandoned span [%d,%d) is still pinned", span.start, span.end)
			}
		}
	}
	p.restartFollower()
	p.requireSameBodies(true)
}
