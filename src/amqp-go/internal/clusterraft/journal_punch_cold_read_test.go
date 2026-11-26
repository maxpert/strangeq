//go:build darwin || linux

package clusterraft

import (
	"context"
	"slices"
	"testing"
	"time"

	"github.com/maxpert/amqp-go/internal/clusterqueue"
	"github.com/stretchr/testify/require"
)

// The coalesced cold read joins bodies at most 16 KiB apart, while the punch
// planner only frees runs of 64 KiB or more, so a shared read never meets a hole
// the planner made. This test pins that down on a real journal and also checks
// the fallback if a range is fenced anyway: the shared read is refused with
// errJournalBusy and the claim splits into per-body reads, so the caller gets
// the bodies, never zeros.
func TestColdReadCoalescedAcrossPunchedGap(t *testing.T) {
	setPunchVars(t, 64<<10, 64<<10)
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
	defer cancel()
	node, err := openSegmentedGroupNode(t.TempDir(), true, false, 1<<20, 128*mib, nil, journalSegmentHooks{})
	require.NoError(t, err)
	node.writer.durability = &journalDurability{}
	t.Cleanup(func() { _ = node.close() })
	store := node.pinStore()
	r := &coldClaimRig{t: t, ctx: ctx, node: node, group: openRefGroup(t, node, coldClaimConfig(node))}
	other := openPinGroup(t, node, 99, false)

	r.propose(clusterqueue.QueueCommand{Kind: clusterqueue.UpgradeMachine, MachineVersion: clusterqueue.MachineVersionPublishDedup})
	a, b, c, d := r.declare("a"), r.declare("b"), r.declare("c"), r.declare("d")
	for range coldClaimFillerBatches {
		r.publish("a", a, clusterqueue.MaxPublishBatchMessages)
	}
	end := func() int64 {
		store.mu.RLock()
		defer store.mu.RUnlock()
		return store.end
	}

	// Queue b's bodies sit on both sides of 256 KiB of queue c, which is purged
	// later, and of 8 KiB of queue d that stays live.
	b1 := r.publish("b", b, 16)
	deadStart := end()
	for range 4 {
		r.publish("c", c, clusterqueue.MaxPublishBatchMessages)
	}
	deadEnd := end()
	b2 := r.publish("b", b, 16)
	b3 := r.publish("b", b, 16)
	liveStart := end()
	r.publish("d", d, 8)
	liveEnd := end()
	b4 := r.publish("b", b, 16)
	require.Greater(t, deadEnd-deadStart, int64(256<<10))

	r.propose(clusterqueue.QueueCommand{Kind: clusterqueue.PurgeQueue, Queue: "c", Incarnation: c})
	require.NoError(t, r.group.Snapshot(ctx))
	before := store.retentionStats(&store.punch).PunchedBytes
	punchTo := func(horizon int64) {
		t.Helper()
		for round := 0; ; round++ {
			require.Less(t, round, 200, "the node checkpoint never passed %d", horizon)
			_, err := other.Propose(ctx, make([]byte, 100<<10))
			require.NoError(t, err)
			require.NoError(t, other.Snapshot(ctx))
			store.mu.RLock()
			covered := store.manifest.checkpoint.valid() && store.manifest.checkpoint.end >= horizon
			store.mu.RUnlock()
			if covered {
				return
			}
		}
	}
	punchTo(end())
	store.quota.mu.Lock()
	store.quota.limit = store.quota.used * 3
	store.quota.mu.Unlock()
	store.requestFullPunch()
	require.Eventually(t, func() bool {
		store.mu.RLock()
		defer store.mu.RUnlock()
		return !store.punchFull.Load() && len(store.punching) == 0 && store.retentionStats(&store.punch).PunchedBytes > before
	}, 10*time.Second, 5*time.Millisecond, "the dead queue was never punched: %+v", store.retentionStats(&store.punch))
	requireQuotaMatchesCharges(t, store)

	// The purged queue's bytes now read as a hole, and only that.
	hole := make([]byte, 16<<10)
	require.NoError(t, readJournalAt(node.reader, hole, deadStart+(deadEnd-deadStart)/2))
	require.False(t, slices.ContainsFunc(hole, func(b byte) bool { return b != 0 }), "the purged queue's bytes were not freed")

	// Queue b's first 32 bodies span the hole. Every body arrives intact.
	sess := r.open("b", b, 1)
	claim := sess
	claim.Kind, claim.Sequence, claim.ClaimLimit, claim.ClaimBytes = clusterqueue.ClaimBatch, 1, 32, clusterqueue.MaxClaimBatchBytes
	claimed, reads := r.proposeCounted(claim)
	coldClaimCheck(t, slices.Concat(b1, b2), claimed, 0)
	require.LessOrEqual(t, reads, uint64(3), "32 cold bodies on two sides of a hole took %d journal reads", reads)

	// Fence the bytes between b3 and b4, as the worker does while it punches
	// them. A read that only spans the fence is refused, never answered with
	// zeros, and the claim that would have shared one read over it splits.
	require.Greater(t, liveEnd, liveStart)
	store.mu.Lock()
	store.punching = append(store.punching, journalReadRange{start: liveStart, end: liveEnd})
	store.mu.Unlock()
	probe := make([]byte, 1<<10)
	require.ErrorIs(t, readJournalAt(node.reader, probe, liveStart+(liveEnd-liveStart)/2), errJournalBusy)
	require.NotContains(t, probe, byte(0x7f), "a refused read must not fill the buffer")
	sess2 := r.open("b", b, 2)
	claim2 := sess2
	claim2.Kind, claim2.Sequence, claim2.ClaimLimit, claim2.ClaimBytes = clusterqueue.ClaimBatch, 1, 32, clusterqueue.MaxClaimBatchBytes
	fenced, splitReads := r.proposeCounted(claim2)
	coldClaimCheck(t, slices.Concat(b3, b4), fenced, 0)
	require.Greater(t, splitReads, uint64(8), "the fenced gap must split the shared read into per-body reads, took %d", splitReads)

	store.mu.Lock()
	store.punching = slices.DeleteFunc(store.punching, func(f journalReadRange) bool { return f.start == liveStart })
	store.mu.Unlock()
	require.NoError(t, readJournalAt(node.reader, probe, liveStart+(liveEnd-liveStart)/2), "the range reads again once the fence is gone")
}
