package clusterraft

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	"github.com/maxpert/amqp-go/internal/clusterproposal"
	"github.com/stretchr/testify/require"
)

// Proposals admitted together must not land past the pressure line by more
// than one command: each one is charged its worst-case growth until its append
// returns, and the charges count toward the line. Without that, many shards' publishes admitted just
// below the line fill the band dead-letter moves need.
func TestAdmittedProposalsChargeTowardPressure(t *testing.T) {
	group, q, _ := openBoundedGroup(t, 128*mib, 4<<20, 0, true)
	command := boundedCommand('p', 1<<20)
	n := int64(len(command)) + int64(len(key{})) + boundedEntryOverhead
	require.NoError(t, q.reserve(probePressureLine(q)-2*n-1-q.usedBytes()))

	var charges []int64
	for range 3 {
		charge, err := group.admitUnderPressure(command, func([]byte) bool { return false }, nil)
		require.NoError(t, err)
		require.Equal(t, n, charge)
		charges = append(charges, charge)
	}
	require.Equal(t, 3*n, q.boundedBytes())
	require.True(t, q.underPressure(), "the charges in flight reach the line before any append does")
	_, err := group.admitUnderPressure(command, func([]byte) bool { return false }, nil)
	require.ErrorIs(t, err, ErrQuotaPressure, "a fourth body is refused while three are in flight")
	require.Equal(t, 3*n, q.boundedBytes(), "a refusal charges nothing")

	for _, charge := range charges {
		group.releaseBounded(charge)
	}
	charge, err := group.admitUnderPressure(command, func([]byte) bool { return false }, nil)
	require.NoError(t, err, "released charges make room again")
	group.releaseBounded(charge)
	require.Zero(t, q.boundedBytes())
}

// The group releases the charge it took over once the append returns, on the
// plain and the owned publish paths, and on refusals before the log.
func TestProposalChargesReleasedAfterAppend(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	group, q, _ := openBoundedGroup(t, 128*mib, 4<<20, 0, true)
	var released atomic.Int64
	q.boundedTrace = func(kind byte, _, _, _ int64) {
		if kind == 'f' {
			released.Add(1)
		}
	}
	for range 4 {
		_, err := group.Propose(ctx, boundedCommand('p', 4<<10))
		require.NoError(t, err)
		owned, err := clusterproposal.Adopt(make([]byte, clusterproposal.PrefixBytes+4<<10))
		require.NoError(t, err)
		submission, err := owned.Begin()
		require.NoError(t, err)
		_, err = group.ProposeOwned(ctx, submission)
		require.NoError(t, err)
	}
	require.Eventually(t, func() bool { return q.boundedBytes() == 0 }, 5*time.Second, time.Millisecond)
	require.Positive(t, released.Load(), "the appends released their charges")
	group.mu.Lock()
	require.Zero(t, group.boundedQueued)
	group.mu.Unlock()

	group.cfg.MaxEntryBytes = uint64(len(key{})) + 1
	_, err := group.Propose(ctx, boundedCommand('p', 4<<10))
	require.ErrorIs(t, err, ErrTooLarge)
	owned, err := clusterproposal.Adopt(make([]byte, clusterproposal.PrefixBytes+4<<10))
	require.NoError(t, err)
	submission, err := owned.Begin()
	require.NoError(t, err)
	_, err = group.ProposeOwned(ctx, submission)
	require.ErrorIs(t, err, ErrTooLarge)
	require.Zero(t, q.boundedBytes(), "a refusal before the log gives its charge back")
}

// The async paths hand the charge to the group like the synchronous ones, so
// windowed publishes don't leave bounded charged and the node pressured.
func TestAsyncProposalChargesReleasedAfterAppend(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	group, q, _ := openBoundedGroup(t, 128*mib, 4<<20, 0, true)
	ownedSubmission := func() *clusterproposal.Submission {
		owned, err := clusterproposal.Adopt(make([]byte, clusterproposal.PrefixBytes+4<<10))
		require.NoError(t, err)
		submission, err := owned.Begin()
		require.NoError(t, err)
		return submission
	}
	for range 64 {
		wait, err := group.ProposeAsync(ctx, boundedCommand('p', 4<<10))
		require.NoError(t, err)
		ownedWait, err := group.ProposeOwnedAsync(ctx, ownedSubmission())
		require.NoError(t, err)
		_, err = wait(ctx)
		require.NoError(t, err)
		_, err = ownedWait(ctx)
		require.NoError(t, err)
	}
	require.Eventually(t, func() bool { return q.boundedBytes() == 0 }, 5*time.Second, time.Millisecond,
		"bounded charges outlived their appends")
	require.False(t, q.underPressure())
	group.mu.Lock()
	require.Zero(t, group.boundedQueued)
	group.mu.Unlock()

	group.cfg.MaxEntryBytes = uint64(len(key{})) + 1
	_, err := group.ProposeAsync(ctx, boundedCommand('p', 4<<10))
	require.ErrorIs(t, err, ErrTooLarge)
	_, err = group.ProposeOwnedAsync(ctx, ownedSubmission())
	require.ErrorIs(t, err, ErrTooLarge)
	require.Zero(t, q.boundedBytes(), "a refusal before the log gives its charge back")
}

// The band between the pressure line and the bounded ceiling, less the slack
// pressured voters keep, must cover a by-reference or lent move of every
// 64 KiB message the quota can hold, at about 700 journal bytes each (Lend
// fence, kind 26 record, receipt). Then a dead-letter backlog never needs an
// extent reclaim before it can move. The followers' refusal line stays
// a quarter of the reserve above the ceiling.
func TestPressureBandCoversDeadLetterMoves(t *testing.T) {
	const moveBytes = 700
	for limit := int64(1 << 30); limit <= 8<<30; limit *= 2 {
		for streams := int64(1); streams <= 2; streams++ {
			q := &journalSegmentQuota{limit: limit, streams: streams}
			reserve := journalQuotaReserve(limit)
			pressure := probePressureLine(q)
			ceiling := boundedCeiling(q)
			follower := limit - journalFrameHeadroom(q) - reserve/2
			require.GreaterOrEqual(t, ceiling-pressure-PeerBoundedSlack, limit/65536*moveBytes, "limit %d streams %d", limit, streams)
			require.Equal(t, reserve/4, follower-ceiling, "limit %d streams %d", limit, streams)
			set, clear := journalAlarmThresholds(limit, streams)
			require.Less(t, clear, set)
			require.Less(t, set, pressure, "the alarm raises before publishes park")
		}
	}
}

// probePressureLine finds the smallest used value at which q is under
// pressure with nothing charged, and leaves used where it found it.
func probePressureLine(q *journalSegmentQuota) int64 {
	q.mu.Lock()
	saved := q.used
	q.mu.Unlock()
	lo, hi := int64(0), q.limit
	for lo < hi {
		mid := lo + (hi-lo)/2
		q.mu.Lock()
		q.used = mid
		q.mu.Unlock()
		if q.underPressure() {
			hi = mid
		} else {
			lo = mid + 1
		}
	}
	q.mu.Lock()
	q.used = saved
	q.mu.Unlock()
	return lo
}

func TestPreviouslyReservedPeerAppendsReduceLocalPublishAndBoundedRoom(t *testing.T) {
	const mib = int64(1 << 20)
	q := &journalSegmentQuota{limit: 1024 * mib, streams: 2}
	pressure := q.limit - journalFrameHeadroom(q) - journalPressureReserve(q.limit)
	q.used = pressure - 8*mib

	require.True(t, q.reservePeerAppend(7*mib))
	require.Equal(t, mib, q.publishRoom())
	require.True(t, q.chargeBelowPressure(2*mib), "one publish can cross the pressure line")
	require.True(t, q.underPressure())
	require.Equal(t, -mib, q.publishRoom())
	require.False(t, q.chargeBelowPressure(1), "another publish must wait behind the inbound appends")

	expected := boundedCeiling(q) - q.used - 7*mib - 2*mib
	_, advertised := q.pressureRoom()
	require.Equal(t, expected+7*mib, advertised, "peer leaders apply their own debit")
	require.False(t, q.reserveBounded(expected+1), "bounded work cannot reuse space reserved for peers")
	require.True(t, q.reserveBounded(expected))

	q.releaseBounded(expected + 2*mib)
	q.releaseInbound(7 * mib)
	require.False(t, q.underPressure())
	require.Equal(t, 8*mib, q.publishRoom())
}
