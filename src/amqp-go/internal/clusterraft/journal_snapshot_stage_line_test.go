package clusterraft

import (
	"testing"

	"github.com/stretchr/testify/require"
)

// A follower past its peer-append refusal line catches up only by snapshot,
// so it still stages a stream that fits a quarter reserve past that line, and
// refuses one that doesn't before staging anything.
func TestSnapshotStagesPastThePeerAppendRefusalLine(t *testing.T) {
	const quota = 128 << 20
	e := newQuotaXferEnv(t, 4<<20, quota)
	q := e.node.pinStore().quota
	filler := journalPinOwner{group: xferGroup + 1, name: journalPinTransferPrefix + "filler"}
	for !q.peerAppendRefused() {
		span, err := e.node.appendBodyRecord(xferGroup+1, make([]byte, 1<<20))
		require.NoError(t, err)
		require.NoError(t, e.node.pinStore().registerPins(filler, journalPinSet{spans: []journalRetirementRange{span}}))
	}
	stageLine := quota - journalFrameHeadroom(q) - journalQuotaReserve(quota)/4
	require.Greater(t, stageLine-q.usedBytes(), int64(8<<20), "the quarter reserve past the refusal line is still free")

	small := quotaXferStream(4, 512<<10)
	for offset := 0; offset < len(small); offset += 1 << 20 {
		next, err := e.chunk(small, offset, 1<<20)
		require.NoError(t, err, "a stream that fits past the refusal line is staged")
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
