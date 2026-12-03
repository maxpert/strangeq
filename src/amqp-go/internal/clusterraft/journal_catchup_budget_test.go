package clusterraft

import (
	"slices"
	"testing"
	"time"

	"github.com/maxpert/amqp-go/internal/clusterproposal"
	"github.com/stretchr/testify/require"
)

const catchupTestQuota = 256 << 20

// newCatchupXferEnv is an xferEnv whose follower node has a small quota and
// small extents, so its lines are reached with little data.
func newCatchupXferEnv(t *testing.T) *xferEnv {
	t.Helper()
	e := &xferEnv{t: t, ldir: t.TempDir(), fdir: t.TempDir(), lext: journalServingExtentBytes, fext: 4 << 20,
		lm: newRefTestMachine(), fm: newRefTestMachine()}
	e.lnode = openXferNode(t, e.ldir, true, e.lext)
	fnode, err := openSegmentedGroupNode(e.fdir, true, false, e.fext, catchupTestQuota, nil, journalSegmentHooks{})
	require.NoError(t, err)
	e.fnode = fnode
	t.Cleanup(func() { _ = e.fnode.close() })
	t.Cleanup(func() { _ = e.lnode.close() })
	config := refGroupConfig(e.lnode, xferGroup, e.lm)
	config.RefSnapshotTransfer = true
	e.leader = openRefGroup(t, e.lnode, config)
	e.follower = openTestJournalGroup(t, e.fnode, xferFollowerConfig(e.fnode, e.fm))
	return e
}

// lineUsage is what the class lines compare: usage less the catch-up debt.
func lineUsage(q *journalSegmentQuota) int64 {
	q.mu.Lock()
	defer q.mu.Unlock()
	return q.used - q.catchupDebt
}

func catchupState(q *journalSegmentQuota) (reserved, debt int64) {
	q.mu.Lock()
	defer q.mu.Unlock()
	return q.catchupReserved, q.catchupDebt
}

// fillPinned journals 1 MiB body records for group under owner until usage
// less debt reaches at least target.
func fillPinned(t *testing.T, node *journalGroupNode, owner journalPinOwner, target int64) {
	t.Helper()
	q := node.pinStore().quota
	for lineUsage(q) < target {
		span, err := node.appendBodyRecord(owner.group, make([]byte, 1<<20))
		require.NoError(t, err)
		require.NoError(t, node.pinStore().registerPins(owner, journalPinSet{spans: []journalRetirementRange{span}}))
	}
}

// requireSpansReleased checks that no lease or pin holds any of the spans.
func requireSpansReleased(t *testing.T, store *journalSegmentStorage, refs map[uint64]clusterproposal.BodyRef) {
	t.Helper()
	store.mu.RLock()
	defer store.mu.RUnlock()
	for id, ref := range refs {
		for _, groups := range store.retainedByExtent {
			for _, set := range groups {
				for _, r := range set.ranges {
					require.False(t, r.start <= ref.SpanStart && ref.SpanStart < r.end, "body %d is still leased", id)
				}
			}
		}
		for owner, pins := range store.pins {
			for _, span := range pins.spans {
				require.False(t, span.start <= ref.SpanStart && ref.SpanStart < span.end, "body %d is still pinned by %v", id, owner)
			}
		}
	}
}

// A follower whose stale copy of a group holds its journal past the addsBody
// line must still take the snapshot that replaces that copy: the stream fits
// in the catch-up budget, the install releases the stale bodies, and reclaim
// brings usage back below the alarm's clear line. While the stream's bytes
// are debt, Free commands keep their room below the free line.
func TestCatchupStreamReplacesStaleStateAtTheFreeLine(t *testing.T) {
	setPressureVars(t, 0, 0, maxJournalSegmentCount/2)
	e := newCatchupXferEnv(t)
	lines := expectedClassLines(catchupTestQuota, 1)
	store := e.fnode.pinStore()
	q := store.quota
	out := e.fnode.writer.file.(*journalSegmentOutput)

	// The follower installs a large state: the copy that goes stale.
	e.seedRecords(slices.Repeat([]int{1 << 20}, 48))
	first := e.snapshotMessage()
	xferPump(t, e.open(first), e.follower, 1<<20, nil)
	e.install(first)
	stale := xferRefs(e.fm)
	require.Len(t, stale, 48)

	// The leader drains its backlog; its next snapshot is small.
	e.lm.mu.Lock()
	clear(e.lm.msgs)
	e.lm.order = nil
	e.lm.mu.Unlock()
	e.seedRecords(slices.Repeat([]int{1 << 20}, 4))
	proposeRef(t, e.leader, refTestAck(0))
	second := e.snapshotMessage()
	tr := e.open(second)
	require.Greater(t, tr.Size(), int64(4<<20))

	// Other groups fill the follower to a little below its free line.
	filler := journalPinOwner{group: xferGroup + 1, name: journalPinTransferPrefix + "filler"}
	fillPinned(t, e.fnode, filler, lines.free-3<<20)
	require.Greater(t, lineUsage(q), lines.addsBody, "the follower is past the addsBody line")

	high := q.usedBytes()
	next := xferPump(t, tr, e.follower, 256<<10, func(uint64) bool { high = max(high, q.usedBytes()); return false })
	require.EqualValues(t, tr.Size(), next, "the catch-up stream is staged")
	high = max(high, q.usedBytes())
	require.LessOrEqual(t, high, lines.frame, "staging stays below the frame line")
	reserved, debt := catchupState(q)
	require.Zero(t, reserved, "a staged stream holds no reservation")
	require.GreaterOrEqual(t, debt, int64(4<<20), "the staged bodies are catch-up debt")
	require.True(t, q.reserveClass(clusterproposal.Free, 1<<20), "Free commands keep their room while the debt is out")
	q.releaseBounded(1 << 20)

	e.install(second)
	requireSpansReleased(t, store, stale)

	store.releasePins(filler)
	require.Eventually(t, func() bool {
		out.checkpointReady()
		return q.usedBytes() < lines.clear
	}, 30*time.Second, 10*time.Millisecond, "reclaim brings usage below the clear line: %s", store.retentionSummary())
	_, debt = catchupState(q)
	require.Zero(t, debt, "reclaim repays the debt")
	e.requireSameBodies(true)
}

// The catch-up budget is shared: holders of stale state are admitted while
// their whole streams fit in it, the rest are busy, and a joiner, which holds
// nothing it would replace, is never admitted past the addsBody line. The
// reservations take no room from Bounded or Free commands.
func TestCatchupBudgetCapsCoHoldersAndKeepsBoundedAndFree(t *testing.T) {
	node, err := openSegmentedGroupNode(t.TempDir(), true, false, 4<<20, catchupTestQuota, nil, journalSegmentHooks{})
	require.NoError(t, err)
	t.Cleanup(func() { _ = node.close() })
	lines := expectedClassLines(catchupTestQuota, 1)
	q := node.pinStore().quota

	const holders = 4
	stream := quotaXferStream(22, 512<<10) // 11 MiB: two fit in C = 32 MiB, three don't.
	require.Greater(t, 3*int64(len(stream)), lines.catchup)
	require.LessOrEqual(t, 2*int64(len(stream)), lines.catchup)
	groups := make([]*Group, holders+1)
	for i := range groups {
		config := xferFollowerConfig(node, newRefTestMachine())
		config.GroupID = xferGroup + 10 + uint64(i)
		groups[i] = openTestJournalGroup(t, node, config)
		if i < holders {
			// Each holder's stale state is 12 MiB of its own bodies.
			fillPinned(t, node, journalPinOwner{group: config.GroupID, name: journalPinTransferPrefix + "stale"}, lineUsage(q)+12<<20)
		}
	}
	joiner := groups[holders]
	fillPinned(t, node, journalPinOwner{group: xferGroup + 1, name: journalPinTransferPrefix + "filler"}, lines.addsBody+1<<20)
	start := func(g *Group, data []byte) error {
		_, err := g.ReceiveSnapshotChunk(1, 10, 4, 1, 0, uint64(len(data)), data[:64<<10])
		return err
	}

	require.ErrorIs(t, start(joiner, quotaXferStream(2, 512<<10)), ErrBusy, "a joiner stays on the addsBody line")
	require.NoError(t, start(groups[0], stream), "a holder's stream fits in the budget")
	require.NoError(t, start(groups[1], stream), "so does a second one")
	require.ErrorIs(t, start(groups[2], stream), ErrBusy, "a third would pass the budget")
	require.ErrorIs(t, start(groups[3], stream), ErrBusy)
	reserved, debt := catchupState(q)
	require.Equal(t, int64(0), debt)
	require.GreaterOrEqual(t, reserved, 2*int64(len(stream)), "each admitted stream is reserved whole")
	require.LessOrEqual(t, reserved, lines.catchup)

	require.True(t, q.reserveClass(clusterproposal.Bounded, 1<<20), "Bounded commands keep their room")
	require.True(t, q.reserveClass(clusterproposal.Free, 1<<20), "and so do Free ones")
	q.releaseBounded(2 << 20)

	// A dropped stream gives its reservation back.
	x := &groups[0].store.xfer
	x.mu.Lock()
	groups[0].store.dropStaging(x.staging)
	x.mu.Unlock()
	require.NoError(t, start(groups[2], stream), "the budget a dropped stream held is free again")
}
