package clusterraft

import (
	"testing"

	"github.com/stretchr/testify/require"
)

// Staged packs carry message bodies, so a snapshot stream stops at the
// addsBody line like a publish-bearing append: it stages a stream that fits
// below that line, and refuses one that doesn't before staging anything, so
// the band above it stays for dead-letter moves and acks.
func TestSnapshotStagesUpToTheAddsBodyLine(t *testing.T) {
	const quota = 128 << 20
	e := newQuotaXferEnv(t, 4<<20, quota)
	q := e.node.pinStore().quota
	filler := journalPinOwner{group: xferGroup + 1, name: journalPinTransferPrefix + "filler"}
	for addsBodyLine(q)-q.usedBytes() > 12<<20 {
		span, err := e.node.appendBodyRecord(xferGroup+1, make([]byte, 1<<20))
		require.NoError(t, err)
		require.NoError(t, e.node.pinStore().registerPins(filler, journalPinSet{spans: []journalRetirementRange{span}}))
	}
	stageLine := quota - journalFrameHeadroom(q) - journalQuotaReserve(quota)/2 - journalQuotaReserve(quota)/2
	require.Greater(t, stageLine-q.usedBytes(), int64(8<<20), "8 MiB below the addsBody line is still free")

	small := quotaXferStream(4, 512<<10)
	for offset := 0; offset < len(small); offset += 1 << 20 {
		next, err := e.chunk(small, offset, 1<<20)
		require.NoError(t, err, "a stream that fits below the addsBody line is staged")
		require.EqualValues(t, min(len(small), offset+1<<20), next)
	}
	e.follower.store.xfer.mu.Lock()
	require.True(t, e.follower.store.xfer.staging.complete, "the whole stream is staged")
	e.follower.store.dropStaging(e.follower.store.xfer.staging)
	e.follower.store.xfer.mu.Unlock()

	large := quotaXferStream(int(stageLine-q.usedBytes())/(512<<10)+1, 512<<10)
	_, err := e.chunk(large, 0, 1<<20)
	require.ErrorIs(t, err, ErrBusy, "a stream past the staging line is refused before anything is staged")
	e.requireClean(t)
}
