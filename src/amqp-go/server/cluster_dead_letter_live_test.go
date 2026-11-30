package server

import (
	"bytes"
	"slices"
	"testing"
	"time"

	"github.com/maxpert/amqp-go/internal/clusterqueue"
	"github.com/maxpert/amqp-go/protocol"
	"github.com/stretchr/testify/require"
)

// stageDeadLetters publishes one message per body to source and rejects each
// without requeue.
func stageDeadLetters(t *testing.T, b *ClusterBroker, source string, bodies [][]byte) {
	t.Helper()
	for _, body := range bodies {
		require.NoError(t, b.PublishMessage("", source, &protocol.Message{Body: body, MessageID: "m"}))
		_, tag, _, err := b.GetMessageForGetOwned(source, false, "reader")
		require.NoError(t, err)
		require.NoError(t, b.NackGetDelivery(tag, false))
	}
}

// liveBodies returns count distinct bodies of size bytes, marked by start.
func liveBodies(start, count, size int) [][]byte {
	bodies := make([][]byte, count)
	for i := range bodies {
		bodies[i] = bytes.Repeat([]byte{byte('A' + start + i)}, size)
	}
	return bodies
}

// openLiveConsumer gives queue a consumer session that claims nothing, so its
// messages stay ready.
func openLiveConsumer(t *testing.T, b *ClusterBroker, queue string) {
	t.Helper()
	session, err := b.openSession(t.Context(), queue, true, 1, false)
	require.NoError(t, err)
	t.Cleanup(func() { _ = session.release() })
}

func TestClusterDeadLetterLendsIntoLiveDestinationWithoutPressure(t *testing.T) {
	first := liveBodies(0, 2, 8<<10)
	b, f := newLendRig(t, lendOptions{}, first)
	openLiveConsumer(t, b, lendDLQ)

	cursor := f.drain(t, b, deadLetterCursor{}, 6)
	require.Zero(t, f.kind26(), "nothing is known about the destination yet, so the first batch is a copy")
	require.Equal(t, 1, f.copiesApplied)

	second := liveBodies(2, 3, 8<<10)
	stageDeadLetters(t, b, lendSource, second)
	cursor = f.drain(t, b, cursor, 6)
	require.Equal(t, 1, f.kind26(), "the copy's reply showed a consumer, so the next batch is lent")
	require.Equal(t, []int{3}, f.records26)

	third := liveBodies(5, 3, 8<<10)
	stageDeadLetters(t, b, lendSource, third)
	f.drain(t, b, cursor, 6)
	require.Equal(t, 2, f.kind26(), "the loan's reply keeps the destination live")
	require.Equal(t, 1, f.copiesApplied, "no copy after the first")
	require.EqualValues(t, 6, b.DeadLetterLends())
	require.Zero(t, f.authorizeOnlyRounds(lendCustodian))

	want := slices.Concat(first, second, third)
	require.Equal(t, want, consume(t, b, lendDLQ, len(want)), "lent deliveries carry the original bodies in order")
}

func TestClusterDeadLetterCopiesIntoParkingLot(t *testing.T) {
	b, f := newLendRig(t, lendOptions{}, liveBodies(0, 2, 8<<10))
	cursor := f.drain(t, b, deadLetterCursor{}, 6)
	stageDeadLetters(t, b, lendSource, liveBodies(2, 2, 8<<10))
	f.drain(t, b, cursor, 6)
	require.Zero(t, f.kind26(), "a destination without consumers never borrows")
	require.Equal(t, 2, f.copiesApplied)
	require.Zero(t, b.DeadLetterLends())
	require.EqualValues(t, 4, readyOf(t, b, lendDLQ))
	require.GreaterOrEqual(t, b.DeadLetterCopyBytes(), uint64(4*8<<10), "every copied body is counted")
	require.Zero(t, b.LendCapacityHolds())
}

func TestClusterDeadLetterHeldLiveDestinationTakesCopies(t *testing.T) {
	b, f := newLendRig(t, lendOptions{}, liveBodies(0, 2, 8<<10))
	openLiveConsumer(t, b, lendDLQ)
	cursor := f.drain(t, b, deadLetterCursor{}, 6)
	require.True(t, b.deadLetterLive.live(lendDLQ, time.Now()))

	// The borrower's shard refused a loan for a reason other than pressure.
	cursor.holdLend(lendBorrower, time.Now())
	stageDeadLetters(t, b, lendSource, liveBodies(2, 2, 8<<10))
	f.drain(t, b, cursor, 6)
	require.Zero(t, f.kind26(), "a held shard takes no loans")
	require.Equal(t, 2, f.copiesApplied, "its live destination takes copies instead of stalling")
	require.EqualValues(t, 4, readyOf(t, b, lendDLQ))
}

func TestClusterDeadLetterRefMovesIntoLiveDestinationWithoutPressure(t *testing.T) {
	const source, target = "source", "destination"
	b, f := newRefMoveFixture(t)
	first := liveBodies(0, 2, 4<<10)
	stageRefSource(t, b, source, target, first)
	openLiveConsumer(t, b, target)

	drain(t, b, f)
	require.Zero(t, f.count(clusterqueue.MoveDeadLetterRefs), "the first batch is a copy")
	require.Equal(t, 1, f.copies())

	second := liveBodies(2, 3, 4<<10)
	stageDeadLetters(t, b, source, second)
	drain(t, b, f)
	require.Equal(t, 1, f.count(clusterqueue.MoveDeadLetterRefs), "the copy's reply showed a consumer")

	third := liveBodies(5, 3, 4<<10)
	stageDeadLetters(t, b, source, third)
	drain(t, b, f)
	require.Equal(t, 2, f.count(clusterqueue.MoveDeadLetterRefs), "the by-reference reply keeps it live")
	require.Equal(t, 1, f.copies())
	require.EqualValues(t, 6, b.DeadLetterRefMoves())

	want := slices.Concat(first, second, third)
	deliveries := claimAll(t, b, target, len(want))
	for i, delivery := range deliveries {
		message, err := decodeStoredClusterMessage(delivery.Body, delivery.Packed)
		require.NoError(t, err)
		require.Equal(t, want[i], message.Body, "delivery %d", i)
	}
}

func TestDeadLetterLivenessFollowsReplies(t *testing.T) {
	var l deadLetterLiveness
	reply := func(consumers, ready, unacked uint64) clusterqueue.QueueResponse {
		return clusterqueue.QueueResponse{Queue: clusterqueue.QueueInfo{Consumers: consumers, Ready: ready, Unacknowledged: unacked}}
	}
	require.False(t, l.live("q", time.Now()), "unknown destinations take copies")

	l.observe("q", reply(1, clusterDeadLetterLiveDepth-1, 1))
	require.True(t, l.live("q", time.Now()), "consumers and a depth at the bound")
	l.observe("q", reply(1, clusterDeadLetterLiveDepth, 1))
	require.False(t, l.live("q", time.Now()), "one past the bound is a parking lot")

	observed := time.Now()
	l.observe("q", reply(2, 0, 0))
	require.True(t, l.live("q", observed.Add(clusterDeadLetterDeadline+clusterDeadLetterMaxBackoff)),
		"a live reply spans a legal worker round and its maximum backoff")
	l.observe("q", clusterqueue.QueueResponse{})
	require.False(t, l.live("q", time.Now()), "a reply without consumers revokes the hint immediately")

	l.observe("q", reply(1, 0, 0))
	require.False(t, l.live("other", time.Now()), "liveness is per queue")
	require.False(t, l.live("q", time.Now().Add(clusterDeadLetterLiveWindow+time.Millisecond)), "it expires without replies")
	require.Empty(t, l.until, "an expired entry is forgotten")
}

func capacityRefusal(t *testing.T) []byte {
	t.Helper()
	return fakeRefReply(t, clusterqueue.QueueResponse{
		Code:  "capacity",
		Queue: clusterqueue.QueueInfo{Consumers: 1, Ready: 1},
	})
}

// A capacity refusal from a live destination is the release outbox lagging, not
// a parking lot: the lend is retried at the plain rate, no hold is set and no
// copy is made, and the lend lands once the shard has room.
func TestClusterDeadLetterTransientCapacityToLiveDestinationRetriesLend(t *testing.T) {
	b, f := newLendRig(t, lendOptions{}, liveBodies(0, 2, 8<<10))
	openLiveConsumer(t, b, lendDLQ)
	cursor := f.drain(t, b, deadLetterCursor{}, 6)
	require.Equal(t, 1, f.copiesApplied, "the first batch is a copy that shows the consumer")
	copies := f.copyCommands()

	second := liveBodies(2, 3, 8<<10)
	stageDeadLetters(t, b, lendSource, second)
	f.lend26Resp = capacityRefusal(t)
	for round := 1; round <= 3; round++ {
		cursor, _ = f.advance(t, b, lendCustodian, cursor)
		require.Equal(t, round, f.kind26(), "round %d retries the lend", round)
		require.False(t, cursor.lendSkipped(lendBorrower, time.Now()), "a transient refusal sets no hold")
		require.Equal(t, clusterDeadLetterRetry, cursor.backoffWait, "the retry waits the plain interval")
		require.True(t, f.pending(f.s), "the entries stay pending")
	}
	require.Equal(t, copies, f.copyCommands(), "no copy while the refusals are transient")
	require.Zero(t, b.DeadLetterLends())

	f.lend26Resp = nil
	cursor = f.drain(t, b, cursor, 6)
	require.Equal(t, copies, f.copyCommands(), "the lend lands once capacity frees")
	require.EqualValues(t, 3, b.DeadLetterLends())
	want := slices.Concat(liveBodies(0, 2, 8<<10), second)
	require.Equal(t, want, consume(t, b, lendDLQ, len(want)), "each dead letter is delivered once")
}

// Refusals that go on for a second leave the destination parked: the hold and
// the copies return so the lot drains.
func TestClusterDeadLetterSustainedCapacityToLiveDestinationCopies(t *testing.T) {
	b, f := newLendRig(t, lendOptions{}, liveBodies(0, 2, 8<<10))
	openLiveConsumer(t, b, lendDLQ)
	cursor := f.drain(t, b, deadLetterCursor{}, 6)
	copies := f.copyCommands()

	second := liveBodies(2, 3, 8<<10)
	stageDeadLetters(t, b, lendSource, second)
	f.lend26Resp = capacityRefusal(t)
	cursor, _ = f.advance(t, b, lendCustodian, cursor)
	require.False(t, cursor.lendSkipped(lendBorrower, time.Now()))
	// Rounds follow each other the way the worker's retries do: refusals that
	// are far apart are separate runs.
	for end := time.Now().Add(clusterDeadLetterLendWindow + 50*time.Millisecond); time.Now().Before(end); {
		time.Sleep(clusterDeadLetterRetry)
		cursor, _ = f.advance(t, b, lendCustodian, cursor)
	}
	require.True(t, cursor.lendSkipped(lendBorrower, time.Now()), "a second of refusals holds the shard")
	require.EqualValues(t, 1, b.LendCapacityHolds())

	third := liveBodies(5, 2, 8<<10)
	stageDeadLetters(t, b, lendSource, third)
	cursor, _ = f.advance(t, b, lendCustodian, cursor)
	require.Greater(t, f.copyCommands(), copies, "held, new dead letters are copied")
	require.EqualValues(t, 1, b.LendCapacityHolds(), "one hold, not one per round")
	require.Positive(t, b.DeadLetterCopyBytes())

	f.lend26Resp = nil
	deadline := time.Now().Add(15 * time.Second)
	for f.pending(f.s) && time.Now().Before(deadline) {
		cursor, _ = f.advance(t, b, lendCustodian, cursor)
		time.Sleep(100 * time.Millisecond)
	}
	require.False(t, f.pending(f.s))
	want := slices.Concat(liveBodies(0, 2, 8<<10), second, third)
	got := consume(t, b, lendDLQ, len(want))
	slices.SortFunc(got, bytes.Compare)
	slices.SortFunc(want, bytes.Compare)
	require.Equal(t, want, got, "each dead letter is delivered exactly once")
}

func TestDeadLetterLendCapacityRunEndsOnAcceptance(t *testing.T) {
	var cursor deadLetterCursor
	now := time.Now()
	require.False(t, cursor.lendCapacityParked(7, now), "the first refusal starts the run")
	require.False(t, cursor.lendCapacityParked(7, now.Add(clusterDeadLetterLendCapacityGrace-time.Millisecond)))
	require.True(t, cursor.lendCapacityParked(7, now.Add(clusterDeadLetterLendCapacityGrace)))
	require.False(t, cursor.lendCapacityParked(8, now.Add(time.Hour)), "the run is per shard")
	cursor.releaseLendHold(7)
	require.False(t, cursor.lendCapacityParked(7, now.Add(time.Hour)), "an accepted record ends the run")
}

// A run is refusals that follow each other. One that arrives long after the
// last starts a fresh run with its own grace, so it isn't parked at once.
func TestDeadLetterLendCapacityRunRestartsAfterGap(t *testing.T) {
	var cursor deadLetterCursor
	now := time.Now()
	require.False(t, cursor.lendCapacityParked(7, now))
	later := now.Add(10 * time.Minute)
	require.False(t, cursor.lendCapacityParked(7, later), "a refusal ten minutes on gets a fresh grace")
	require.False(t, cursor.lendCapacityParked(7, later.Add(clusterDeadLetterLendCapacityGrace-time.Millisecond)))
	require.True(t, cursor.lendCapacityParked(7, later.Add(clusterDeadLetterLendCapacityGrace)), "the fresh run still parks after the grace")

	var steady deadLetterCursor
	for at := time.Duration(0); at < clusterDeadLetterLendCapacityGrace; at += clusterDeadLetterRetry {
		require.False(t, steady.lendCapacityParked(7, now.Add(at)))
	}
	require.True(t, steady.lendCapacityParked(7, now.Add(clusterDeadLetterLendCapacityGrace)), "refusals at the retry rate park after the grace")
}

// Refusals from a live destination's shard retry on the retry clock. A page
// refused whole waits the plain interval and then goes again, and a page that
// was taken in part does not hold the sweep up at all. Either way the refused
// entries are read again before the sweep wraps, one page at a time.
func TestClusterDeadLetterCapacityRefusalRewindsToRefusedEntries(t *testing.T) {
	setup := func(t *testing.T) (*ClusterBroker, *lendFixture, deadLetterCursor, []uint64) {
		b, f := newLendRig(t, lendOptions{}, liveBodies(0, 2, 1<<10))
		openLiveConsumer(t, b, lendDLQ)
		cursor := f.drain(t, b, deadLetterCursor{}, 6)
		stageDeadLetters(t, b, lendSource, liveBodies(2, 40, 1<<10))
		ids := f.deadLetterIDs(t, f.s)
		require.Len(t, ids, 40, "two pages of dead letters")
		return b, f, cursor, ids
	}
	hasReceipt := func(cursor deadLetterCursor, id uint64) bool {
		return slices.ContainsFunc(cursor.receipts, func(u clusterqueue.DeadLetterUpdate) bool { return u.ID == id })
	}

	t.Run("refused whole", func(t *testing.T) {
		b, f, cursor, ids := setup(t)
		f.lend26Resp = capacityRefusal(t)
		cursor, _ = f.advance(t, b, lendCustodian, cursor)
		require.Equal(t, ids[31], cursor.after, "the sweep moves on to the next page")
		require.Equal(t, clusterDeadLetterRetry, cursor.backoffWait, "nothing was accepted, so the retry waits")
		require.Equal(t, ids[0]-1, cursor.retryAfter, "the refused entries are where the sweep rewinds to")
		require.EqualValues(t, 32, b.LendCapacityRetries())

		f.lend26Resp = nil
		time.Sleep(clusterDeadLetterRetry + 20*time.Millisecond)
		cursor, _ = f.advance(t, b, lendCustodian, cursor)
		require.Equal(t, ids[31], cursor.after, "the refused page is read again, not the one after it")
		require.True(t, hasReceipt(cursor, ids[0]), "and its lends land")
		require.True(t, cursor.retryAt.IsZero(), "the rewind is spent")
	})

	t.Run("taken in part", func(t *testing.T) {
		b, f, cursor, ids := setup(t)
		f.lend26Resp = fakeRefReply(t, clusterqueue.QueueResponse{
			Code: "capacity", Count: 1, DeadLetterApplied: 1, Queue: clusterqueue.QueueInfo{Consumers: 1, Ready: 1},
		})
		cursor, _ = f.advance(t, b, lendCustodian, cursor)
		require.Zero(t, cursor.backoffWait, "an accepted record means progress, so no wait")
		require.Equal(t, ids[1]-1, cursor.retryAfter, "the sweep rewinds to the first refused entry")
		require.EqualValues(t, 31, b.LendCapacityRetries())

		cursor, _ = f.advance(t, b, lendCustodian, cursor)
		require.Equal(t, ids[39], cursor.after, "the next page is not held up by the refused one")
		require.Equal(t, ids[1]-1, cursor.retryAfter, "the earliest refused entry keeps its place")

		f.lend26Resp = nil
		time.Sleep(clusterDeadLetterRetry + 20*time.Millisecond)
		cursor, _ = f.advance(t, b, lendCustodian, cursor)
		require.Less(t, cursor.after, ids[39], "once the retry is due the sweep rewinds")
		require.True(t, hasReceipt(cursor, ids[1]), "the first refused entry is lent")
	})
}

// A copy the destination's shard refuses for capacity was still journaled with
// its body, so its bytes count with the accepted ones.
func TestClusterDeadLetterCopyBytesCountCopiesRefusedAtApply(t *testing.T) {
	b, f := newLendRig(t, lendOptions{}, liveBodies(0, 2, 8<<10))
	f.mu.Lock()
	f.copyResp = fakeRefReply(t, clusterqueue.QueueResponse{Code: "capacity"})
	f.mu.Unlock()
	f.advance(t, b, lendCustodian, deadLetterCursor{})
	require.Equal(t, 1, f.copyCommands(), "the copy reached the destination")
	require.Zero(t, f.copiesApplied, "and was refused")
	require.GreaterOrEqual(t, b.DeadLetterCopyBytes(), uint64(2*8<<10), "its bodies are in the count")
	require.True(t, f.pending(f.s))
}
