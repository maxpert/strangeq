package server

import (
	"bytes"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/maxpert/amqp-go/internal/clusterqueue"
	"github.com/maxpert/amqp-go/protocol"
	"github.com/stretchr/testify/require"
)

// lendsCommitted counts the Lend updates the custodian was sent.
func (f *lendFixture) lendsCommitted() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	lends := 0
	for _, commit := range f.commits {
		for _, update := range commit {
			if update.Lend != "" {
				lends++
			}
		}
	}
	return lends
}

func (f *lendFixture) recordsSent() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	sent := 0
	for _, records := range f.records26 {
		sent += records
	}
	return sent
}

// A round that carries the last round's receipts and plans a full page would
// send more updates than one reply has bits for. Every Lend the custodian
// applies must still be followed by its kind 26 in the same round.
func TestClusterDeadLetterRoundLendsEveryAppliedLend(t *testing.T) {
	const n = 96
	bodies := refBodies(n, 1<<10)
	b, f := newLendRig(t, lendOptions{}, bodies)
	require.Len(t, f.deadLetterIDs(t, f.s), n)

	cursor := f.armed(t, b)
	cursor, _ = f.advance(t, b, lendCustodian, cursor)
	require.NotEmpty(t, cursor.receipts, "the first lending round leaves receipts for the next")
	cursor, _ = f.advance(t, b, lendCustodian, cursor)
	f.mu.Lock()
	for _, commit := range f.commits {
		require.LessOrEqual(t, len(commit), clusterqueue.MaxDeadLetterUpdateBatch, "one source command per round")
	}
	f.mu.Unlock()
	require.Equal(t, f.lendsCommitted(), f.recordsSent(), "each applied Lend is sent in its round")

	f.drain(t, b, cursor, 40)
	require.EqualValues(t, n, readyOf(t, b, lendDLQ))
	got := consume(t, b, lendDLQ, n)
	slices.SortFunc(got, bytes.Compare)
	want := slices.Clone(bodies)
	slices.SortFunc(want, bytes.Compare)
	require.Equal(t, want, got, "every dead letter arrives once")
}

// A round's kind 26 batches to different destinations go out at once, so the
// round waits for the slowest destination instead of the sum of them.
func TestClusterDeadLetterRoundSendsDestinationsAtOnce(t *testing.T) {
	b, f := newLendRig(t, lendOptions{}, refBodies(1, 4<<10))
	_, err := b.DeclareQueue("dlqb", true, false, false, nil)
	require.NoError(t, err)
	_, err = b.DeclareQueue("source-b", true, false, false, refPolicy("dlqb"))
	require.NoError(t, err)
	require.NoError(t, b.PublishMessage("", "source-b", &protocol.Message{Body: []byte("other"), MessageID: "m"}))
	_, tag, _, err := b.GetMessageForGetOwned("source-b", false, "reader")
	require.NoError(t, err)
	require.NoError(t, b.NackGetDelivery(tag, false))

	cursor := f.armed(t, b)
	require.Contains(t, cursor.lendUntil, uint64(3), "both destination shards are under pressure")

	// Each kind 26 waits for the other to arrive. Sent one after the other,
	// the first gives up waiting before the second is sent.
	var mu sync.Mutex
	arrived := 0
	both := make(chan struct{})
	overlapped := false
	f.mu.Lock()
	f.onLend26 = func(string) {
		mu.Lock()
		arrived++
		last := arrived == 2
		if last {
			close(both)
		}
		mu.Unlock()
		if last {
			return
		}
		select {
		case <-both:
			mu.Lock()
			overlapped = true
			mu.Unlock()
		case <-time.After(300 * time.Millisecond):
		}
	}
	f.mu.Unlock()

	cursor, progress := f.advance(t, b, lendCustodian, cursor)
	require.True(t, progress)
	require.Equal(t, 1, f.count(lendBorrower, clusterqueue.PublishBorrowedDeadLetters))
	require.Equal(t, 1, f.count(3, clusterqueue.PublishBorrowedDeadLetters))
	mu.Lock()
	require.True(t, overlapped, "the two destinations' sends overlapped")
	mu.Unlock()
	require.Len(t, cursor.receipts, 2, "both lends were accepted")

	f.mu.Lock()
	f.onLend26 = nil
	f.mu.Unlock()
	f.setCopyErr(nil)
	f.drain(t, b, cursor, 8)
	require.EqualValues(t, 1, readyOf(t, b, lendDLQ))
	require.EqualValues(t, 1, readyOf(t, b, "dlqb"))
	require.Zero(t, f.copiesApplied)
}
