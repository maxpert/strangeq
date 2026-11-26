package clusterqueue

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"math"
	"math/rand/v2"
	"testing"
	"unsafe"

	"github.com/stretchr/testify/require"
)

func orderedTag(n, seq uint64, ms int64, predecessor uint64) PublishTag {
	tag := tagOf(n, seq, ms)
	tag.P = predecessor
	return tag
}

// enqueuerImage is what a refused publish must leave alone.
type enqueuerImage struct {
	record    enqueuerState
	known     bool
	count     int
	horizon   int64
	ready     int
	lastQueue QueueID
}

func imageOf(m *Machine, id uint64) enqueuerImage {
	record, known := m.state.enqueuers[eid(id)]
	img := enqueuerImage{record: record, known: known, count: len(m.state.enqueuers), horizon: m.state.DedupHorizon}
	if q := m.state.Queues[queueName]; q != nil {
		img.ready, img.lastQueue = len(q.Ready), q.ID
	}
	return img
}

func TestPublishPredecessorRefusedUntilStored(t *testing.T) {
	for _, n := range []int{1, 4} {
		t.Run(fmt.Sprintf("records=%d", n), func(t *testing.T) {
			m, inc := dedupMachine(t, MachineVersionPipelines)
			stored := applyTagged(t, m, inc, tagOf(1, 1, 100), 4)
			require.NoError(t, stored.Err())
			// Sequences 5-8 are the predecessor batch. It has not arrived.
			next := orderedTag(1, 9, 100, 8)
			before := imageOf(m, 1)
			refused := applyTagged(t, m, inc, next, n)
			require.ErrorIs(t, refused.Err(), ErrPublishOrder)
			require.Equal(t, "publish-order", refused.Code)
			require.Zero(t, refused.Count)
			require.Equal(t, before, imageOf(m, 1), "a refused publish marks nothing")
			require.Equal(t, []string{"m1", "m2", "m3", "m4"}, bodies(m))

			again := applyTagged(t, m, inc, next, n)
			require.ErrorIs(t, again.Err(), ErrPublishOrder, "the refusal repeats until the predecessor lands")

			require.NoError(t, applyTagged(t, m, inc, tagOf(1, 5, 100), 4).Err())
			accepted := applyTagged(t, m, inc, next, n)
			require.NoError(t, accepted.Err())
			if n > 1 {
				require.EqualValues(t, n, accepted.Count)
			}
			require.Len(t, bodies(m), 8+n)
			for seq := uint64(1); seq < 9+uint64(n); seq++ {
				require.Equal(t, seqStored, classifyAt(m, 1, seq), "sequence %d", seq)
			}
		})
	}
}

func TestPublishPredecessorClasses(t *testing.T) {
	t.Run("fenced is refused", func(t *testing.T) {
		m, inc := dedupMachine(t, MachineVersionPipelines)
		require.NoError(t, applyTagged(t, m, inc, tagOf(1, 1, 100), 4).Err())
		fence := fenceOf(t, m, fenceTag(1, 5, 100, 4))
		require.NoError(t, fence.Err())
		require.Zero(t, fence.Stored)
		require.Equal(t, seqFenced, classifyAt(m, 1, 8))
		before := imageOf(m, 1)
		require.ErrorIs(t, applyTagged(t, m, inc, orderedTag(1, 9, 100, 8), 2).Err(), ErrPublishOrder,
			"a fenced predecessor will never be stored, so the successor waits for its resubmission")
		require.Equal(t, before, imageOf(m, 1))
	})
	t.Run("open gap is refused", func(t *testing.T) {
		m, inc := dedupMachine(t, MachineVersionPipelines)
		require.NoError(t, applyTagged(t, m, inc, tagOf(1, 1, 100), 4).Err())
		require.NoError(t, applyTagged(t, m, inc, tagOf(1, 7, 100), 2).Err())
		require.Equal(t, seqOpen, classifyAt(m, 1, 6))
		require.ErrorIs(t, applyTagged(t, m, inc, orderedTag(1, 9, 100, 6), 2).Err(), ErrPublishOrder)
	})
	t.Run("older than the window is satisfied", func(t *testing.T) {
		m, inc := dedupMachine(t, MachineVersionPipelines)
		for seq := uint64(1); seq <= 1088; seq += 64 {
			require.NoError(t, applyTagged(t, m, inc, tagOf(1, seq, 100), 64).Err())
		}
		require.Equal(t, seqStale, classifyAt(m, 1, 5), "1088 sequences in, sequence 5 left the window")
		require.NoError(t, applyTagged(t, m, inc, orderedTag(1, 1089, 100, 5), 2).Err())
		require.Equal(t, seqStored, classifyAt(m, 1, 1089))
	})
	t.Run("below the floor is refused", func(t *testing.T) {
		m, inc := dedupMachine(t, MachineVersionPipelines)
		require.NoError(t, applyTagged(t, m, inc, tagOf(1, 10, 100), 2).Err())
		before := imageOf(m, 1)
		require.ErrorIs(t, applyTagged(t, m, inc, orderedTag(1, 20, 100, 5), 2).Err(), ErrPublishOrder,
			"sequence 5 predates the record: its publish may have been lost")
		require.Equal(t, before, imageOf(m, 1))
	})
	t.Run("an unseen enqueuer is refused and gets no record", func(t *testing.T) {
		m, inc := dedupMachine(t, MachineVersionPipelines)
		before := imageOf(m, 7)
		reply := applyTagged(t, m, inc, orderedTag(7, 10, 500, 9), 2)
		require.ErrorIs(t, reply.Err(), ErrPublishOrder)
		require.Equal(t, before, imageOf(m, 7))
		require.False(t, imageOf(m, 7).known)
		require.Empty(t, bodies(m))
		// Without a predecessor the same sequences are stored.
		require.NoError(t, applyTagged(t, m, inc, orderedTag(7, 10, 500, 0), 2).Err())
	})
	t.Run("a late copy of a stored publish is still a duplicate", func(t *testing.T) {
		m, inc := dedupMachine(t, MachineVersionPipelines)
		require.NoError(t, applyTagged(t, m, inc, tagOf(1, 1, 100), 4).Err())
		require.NoError(t, applyTagged(t, m, inc, orderedTag(1, 5, 100, 4), 4).Err())
		late := applyTagged(t, m, inc, orderedTag(1, 5, 100, 4), 4)
		require.NoError(t, late.Err())
		require.EqualValues(t, 4, late.Count)
		require.Len(t, bodies(m), 8)
	})
	t.Run("the enqueuer cap lets an untracked publish through", func(t *testing.T) {
		m, inc := dedupMachine(t, MachineVersionPipelines)
		fillEnqueuers(t, m, maxEnqueuers, 50)
		reply := applyTagged(t, m, inc, orderedTag(1<<30, 10, 500, 9), 2)
		require.NoError(t, reply.Err(), "with no record there is nothing to check the predecessor against")
		require.Len(t, bodies(m), 2)
	})
}

func TestPublishPredecessorNeedsVersionFive(t *testing.T) {
	m, inc := dedupMachine(t, MachineVersionPublishDedup)
	require.NoError(t, applyTagged(t, m, inc, tagOf(1, 1, 100), 4).Err())
	before := imageOf(m, 1)
	for _, n := range []int{1, 3} {
		reply := applyTagged(t, m, inc, orderedTag(1, 5, 100, 4), n)
		require.ErrorIs(t, reply.Err(), ErrInvalidCommand, "a version 4 shard answers as a binary that cannot decode P")
	}
	require.Equal(t, before, imageOf(m, 1))
	toVersion(t, m, MachineVersionPipelines)
	require.NoError(t, applyTagged(t, m, inc, orderedTag(1, 5, 100, 4), 3).Err(), "the same command applies at version 5")
}

func TestPublishPredecessorValidation(t *testing.T) {
	record := PublishRecord{Body: []byte("x")}
	records := []PublishRecord{record, record}
	for name, tag := range map[string]PublishTag{
		"P equals Seq":  orderedTag(1, 5, 1, 5),
		"P above Seq":   orderedTag(1, 5, 1, 6),
		"P with N":      {ID: eid(1), Seq: 5, T: 1, P: 4, N: 1},
		"P untracked":   {Seq: 5, T: 1, P: 4},
		"P without Seq": {ID: eid(1), T: 1, P: 4},
	} {
		_, err := EncodeTaggedPublishCommand(queueName, 1, record, tag)
		require.ErrorIs(t, err, ErrInvalidCommand, "single %s", name)
		_, err = EncodeTaggedPublishBatchRecords(queueName, 1, records, tag)
		require.ErrorIs(t, err, ErrInvalidCommand, "batch %s", name)
	}
	fence := fenceTag(1, 5, 1, 2)
	fence.P = 4
	_, err := EncodeFencePublishes(queueName, fence)
	require.ErrorIs(t, err, ErrInvalidCommand, "a fence has no predecessor")
	_, err = EncodeTaggedPublishCommand(queueName, 1, record, orderedTag(1, 5, 1, 4))
	require.NoError(t, err)
	wire, err := EncodeTaggedPublishBatchRecords(queueName, 1, records, orderedTag(1, 5, 1, 4))
	require.NoError(t, err)
	decoded, err := DecodeCommand(wire)
	require.NoError(t, err)
	require.EqualValues(t, 4, decoded.PublisherTag().P)
}

// storeRange stores the sequences first..last of enqueuer n, 64 at a time.
func storeRange(t *testing.T, m *Machine, inc QueueID, n uint64, first, last uint64) {
	t.Helper()
	for seq := first; seq <= last; seq += 64 {
		count := int(min(64, last-seq+1))
		require.NoError(t, applyTagged(t, m, inc, tagOf(n, seq, 100), count).Err())
	}
}

func TestFenceOfTheOldestOfSixteenInFlightBatchesIsExact(t *testing.T) {
	// 16 batches of 64 are in flight. The first one's reply is lost and the
	// other 15 are stored before its fence arrives.
	run := func(t *testing.T, version uint8) (*Machine, QueueID, QueueResponse) {
		m, inc := dedupMachine(t, version)
		// The oldest batch stored its first 10 records and no more.
		require.NoError(t, applyTagged(t, m, inc, tagOf(1, 1, 100), 10).Err())
		storeRange(t, m, inc, 1, 65, 1024)
		return m, inc, fenceOf(t, m, fenceTag(1, 1, 200, 64))
	}
	m, inc, fence := run(t, MachineVersionPipelines)
	require.NoError(t, fence.Err())
	require.EqualValues(t, 1<<10-1, fence.Stored, "exactly the 10 stored records are reported")
	require.Equal(t, seqStored, classifyAt(m, 1, 10))
	require.Equal(t, seqFenced, classifyAt(m, 1, 11), "the rest can never be stored")
	require.Equal(t, seqFenced, classifyAt(m, 1, 64))
	require.Equal(t, seqStored, classifyAt(m, 1, 1024))
	late := applyTagged(t, m, inc, tagOf(1, 11, 100), 54)
	require.Error(t, late.Err(), "a late copy of the fenced tail is refused")
	require.Len(t, bodies(m), 1024-54)

	_, _, narrow := run(t, MachineVersionPublishDedup)
	require.ErrorIs(t, narrow.Err(), ErrStaleSequence, "a 128-sequence window has already forgotten the oldest batch")
}

func TestDedupWindowBoundaryAtVersionFive(t *testing.T) {
	m, inc := dedupMachine(t, MachineVersionPipelines)
	storeRange(t, m, inc, 1, 1, 1024)
	require.Equal(t, seqStored, classifyAt(m, 1, 1), "1023 behind High is the oldest sequence in the window")
	require.NoError(t, applyTagged(t, m, inc, tagOf(1, 1025, 100), 1).Err())
	require.Equal(t, seqStale, classifyAt(m, 1, 1), "1024 behind High is stale")
	require.Equal(t, seqStored, classifyAt(m, 1, 2))
	stale := applyTagged(t, m, inc, tagOf(1, 1, 100), 2)
	require.ErrorIs(t, stale.Err(), ErrStaleSequence)
	require.Zero(t, stale.Count)
	require.Len(t, bodies(m), 1025)
}

func TestUpgradeToVersionFiveKeepsOldSequencesStale(t *testing.T) {
	m, inc := dedupMachine(t, MachineVersionPublishDedup)
	storeRange(t, m, inc, 1, 1, 500)
	require.Equal(t, seqStale, classifyAt(m, 1, 372), "128 behind High is stale at version 4")
	require.Equal(t, seqStored, classifyAt(m, 1, 373))
	toVersion(t, m, MachineVersionPipelines)
	// A sequence version 4 had already forgotten may have been stored. It must
	// not read as open, or a late copy of it would be stored a second time.
	require.Equal(t, seqStale, classifyAt(m, 1, 372))
	require.Equal(t, seqStale, classifyAt(m, 1, 1))
	require.Equal(t, seqStored, classifyAt(m, 1, 373))
	ready := len(bodies(m))
	late := applyTagged(t, m, inc, tagOf(1, 300, 100), 2)
	require.ErrorIs(t, late.Err(), ErrStaleSequence)
	require.Len(t, bodies(m), ready)
	// From here the window grows toward 1024.
	storeRange(t, m, inc, 1, 501, 1000)
	require.Equal(t, seqStored, classifyAt(m, 1, 373), "373 is 627 behind High and stays in the widened window")
	require.Equal(t, seqStale, classifyAt(m, 1, 372))
	again := applyTagged(t, m, inc, tagOf(1, 373, 100), 2)
	require.NoError(t, again.Err())
	require.EqualValues(t, 2, again.Count)
	require.Len(t, bodies(m), ready+500, "a late copy inside the widened window stores nothing")

	// Upgrading again changes nothing.
	before := stateImage(t, m)
	toVersion(t, m, MachineVersionPipelines)
	require.Equal(t, before, stateImage(t, m))
	jump, _ := dedupMachine(t, MachineVersionCrossLend)
	toVersion(t, jump, MachineVersionPipelines)
}

// ringFixture is a machine at version with one queue holding 40 messages and a
// pull consumer with prefetch 40, whose next command has sequence 1.
func ringFixture(t *testing.T, version uint8) (*Machine, QueueCommand) {
	t.Helper()
	m, inc := dedupMachine(t, version)
	for i := range 40 {
		require.NoError(t, apply(t, m, QueueCommand{Kind: PublishMessage, Queue: queueName, Body: fmt.Appendf(nil, "body%d", i+1)}).Err())
	}
	c := QueueCommand{Kind: OpenQueueSession, Queue: queueName, Incarnation: inc, Session: 1, Owner: "ring", Prefetch: 40, Consumer: true, Deadline: 1 << 40}
	require.NoError(t, apply(t, m, c).Err())
	c.Kind, c.Prefetch, c.Consumer, c.Deadline = 0, 0, false, 0
	return m, c
}

func runSession(t *testing.T, m *Machine, c QueueCommand, kind QueueCommandKind, seq uint64) QueueResponse {
	t.Helper()
	c.Kind, c.Sequence = kind, seq
	return apply(t, m, c)
}

func TestSessionReplayOfAnOlderCommandReturnsItsOutcome(t *testing.T) {
	m, c := ringFixture(t, MachineVersionPipelines)
	var claimed [10]QueueResponse
	for seq := uint64(1); seq <= 4; seq++ {
		claimed[seq] = runSession(t, m, c, ClaimMessage, seq)
		require.NoError(t, claimed[seq].Err())
		require.Equal(t, fmt.Sprintf("body%d", seq), string(claimed[seq].Result.Delivery.Body))
	}
	image := stateImage(t, m)

	replay := runSession(t, m, c, ClaimMessage, 2)
	require.NoError(t, replay.Err(), "sequence 2 after sequence 4 applied")
	require.Equal(t, claimed[2].Result.Delivery.Attempt, replay.Result.Delivery.Attempt)
	require.Equal(t, claimed[2].Result.Delivery.MessageID, replay.Result.Delivery.MessageID)
	require.Equal(t, "body2", string(replay.Result.Delivery.Body))
	require.Equal(t, claimed[2].Queue.Ready, replay.Queue.Ready)
	require.Equal(t, claimed[4].Result.Delivery.Attempt, runSession(t, m, c, ClaimMessage, 4).Result.Delivery.Attempt, "the newest still repeats")
	require.Equal(t, image, stateImage(t, m), "a replay changes nothing")

	other := c
	other.Attempt = claimed[1].Result.Delivery.Attempt
	require.ErrorIs(t, runSession(t, m, other, AckMessage, 2).Err(), ErrSequenceConflict, "sequence 2 ran a claim, not this ack")
	require.ErrorIs(t, runSession(t, m, c, ClaimMessage, 6).Err(), ErrSequenceGap)
	require.ErrorIs(t, runSession(t, m, c, ClaimMessage, 0).Err(), ErrInvalidSequence)
	require.Equal(t, image, stateImage(t, m))

	for seq := uint64(5); seq <= 9; seq++ {
		require.NoError(t, runSession(t, m, c, ClaimMessage, seq).Err())
	}
	require.ErrorIs(t, runSession(t, m, c, ClaimMessage, 1).Err(), ErrStaleSequence, "9 - 1 is past the ring of 8")
	for seq := uint64(2); seq <= 8; seq++ {
		replayed := runSession(t, m, c, ClaimMessage, seq)
		require.NoError(t, replayed.Err(), "sequence %d", seq)
		require.Equal(t, fmt.Sprintf("body%d", seq), string(replayed.Result.Delivery.Body))
	}
	require.NoError(t, runSession(t, m, c, ClaimMessage, 10).Err(), "the next sequence still applies")
	require.ErrorIs(t, runSession(t, m, c, ClaimMessage, 2).Err(), ErrStaleSequence, "10 - 2 is 8")
	require.NoError(t, runSession(t, m, c, ClaimMessage, 3).Err())
}

func TestSessionReplayBelowVersionFiveIsStale(t *testing.T) {
	m, c := ringFixture(t, MachineVersionPublishDedup)
	for seq := uint64(1); seq <= 4; seq++ {
		require.NoError(t, runSession(t, m, c, ClaimMessage, seq).Err())
	}
	require.ErrorIs(t, runSession(t, m, c, ClaimMessage, 2).Err(), ErrStaleSequence)
	require.Empty(t, m.state.Queues[queueName].Sessions[1].Ring, "a version 4 session keeps one outcome")
	require.NoError(t, runSession(t, m, c, ClaimMessage, 4).Err())
}

func TestSessionReplayOfASettledDeliveryIsStale(t *testing.T) {
	m, c := ringFixture(t, MachineVersionPipelines)
	batch := c
	batch.ClaimLimit, batch.ClaimBytes = 3, 1<<20
	first := runSession(t, m, batch, ClaimBatch, 1)
	require.NoError(t, first.Err())
	require.Len(t, first.Deliveries, 3)
	ack := batch
	ack.ClaimLimit = 2
	ack.Attempts = []AttemptID{first.Deliveries[0].Attempt}
	both := runSession(t, m, ack, AckAndClaim, 2)
	require.NoError(t, both.Err())
	require.True(t, both.AckClaim)
	require.Len(t, both.Deliveries, 2)
	require.NoError(t, runSession(t, m, c, ClaimMessage, 3).Err())

	again := runSession(t, m, ack, AckAndClaim, 2)
	require.NoError(t, again.Err())
	require.True(t, again.AckClaim)
	require.Equal(t, both.Settled, again.Settled)
	require.Equal(t, both.Deliveries, again.Deliveries)

	// Sequence 1 delivered the message that sequence 2 acknowledged.
	require.ErrorIs(t, runSession(t, m, batch, ClaimBatch, 1).Err(), ErrStaleSequence)
	changed := ack
	changed.Attempts = []AttemptID{first.Deliveries[1].Attempt}
	require.ErrorIs(t, runSession(t, m, changed, AckAndClaim, 2).Err(), ErrSequenceConflict)
	require.NoError(t, runSession(t, m, ack, AckAndClaim, 2).Err())
}

func TestSessionRingSnapshotRoundTrip(t *testing.T) {
	m, c := ringFixture(t, MachineVersionPipelines)
	for seq := uint64(1); seq <= 12; seq++ {
		require.NoError(t, runSession(t, m, c, ClaimMessage, seq).Err())
	}
	state, refs, _ := capture(t, m)
	again, _, _ := capture(t, m)
	require.Equal(t, state, again, "a snapshot has one encoding")

	restored := &Machine{}
	require.NoError(t, restored.RestoreRefs(state, refs, (&fakeJournal{}).retain))
	after, _, _ := capture(t, restored)
	require.Equal(t, state, after, "restore then capture is byte-identical")
	require.Equal(t, m.state.Queues[queueName].Sessions[1].Ring, restored.state.Queues[queueName].Sessions[1].Ring)
	for seq := uint64(5); seq <= 11; seq++ {
		want := runSession(t, m, c, ClaimMessage, seq)
		require.NoError(t, want.Err(), "sequence %d", seq)
		require.Equal(t, want.Result.Delivery.Attempt, runSession(t, restored, c, ClaimMessage, seq).Result.Delivery.Attempt)
	}
	require.ErrorIs(t, runSession(t, restored, c, ClaimMessage, 4).Err(), ErrStaleSequence)
	require.NoError(t, runSession(t, restored, c, ClaimMessage, 13).Err())
	require.NoError(t, runSession(t, m, c, ClaimMessage, 13).Err())
	left, _, _ := capture(t, m)
	right, _, _ := capture(t, restored)
	require.Equal(t, left, right)
}

func TestSessionRingCaptureIsNotAliasedByLaterApply(t *testing.T) {
	m, c := ringFixture(t, MachineVersionPipelines)
	for seq := uint64(1); seq <= 9; seq++ {
		require.NoError(t, runSession(t, m, c, ClaimMessage, seq).Err())
	}
	encode := m.CaptureRefSnapshot()
	want := stateImage(t, m)
	for seq := uint64(10); seq <= 14; seq++ {
		require.NoError(t, runSession(t, m, c, ClaimMessage, seq).Err())
	}
	got, _, _, err := encode()
	require.NoError(t, err)
	require.Equal(t, want, got, "apply after capture overwrites live ring slots, never the captured ones")
}

func TestSessionRingRejectsForgedSnapshots(t *testing.T) {
	m, c := ringFixture(t, MachineVersionPipelines)
	for seq := uint64(1); seq <= 12; seq++ {
		require.NoError(t, runSession(t, m, c, ClaimMessage, seq).Err())
	}
	state, refs, _ := capture(t, m)
	ring := func(h *refSnapshotHeader) *[]ringEntry { return &h.State.Queues[queueName].Sessions[1].Ring }
	restore := func(blob []byte) error {
		return (&Machine{}).RestoreRefs(blob, refs, (&fakeJournal{}).retain)
	}
	require.NoError(t, restore(forgeRefHeader(t, state, func(*refSnapshotHeader) {})))
	for name, mutate := range map[string]func(*refSnapshotHeader){
		"version 4 with a ring":    func(h *refSnapshotHeader) { h.State.Version = MachineVersionPublishDedup },
		"short ring":               func(h *refSnapshotHeader) { *ring(h) = (*ring(h))[:3] },
		"long ring":                func(h *refSnapshotHeader) { *ring(h) = append(*ring(h), ringEntry{}) },
		"entry in the wrong slot":  func(h *refSnapshotHeader) { r := *ring(h); r[0], r[1] = r[1], r[0] },
		"entry ahead of the head":  func(h *refSnapshotHeader) { (*ring(h))[13%ringSlots].Seq = 13 },
		"entry past the ring":      func(h *refSnapshotHeader) { (*ring(h))[3%ringSlots].Seq = 3 },
		"zero sequence entry":      func(h *refSnapshotHeader) { (*ring(h))[0].Seq = 0 },
		"unknown kind":             func(h *refSnapshotHeader) { (*ring(h))[2].Key.Kind = DeclareQueue },
		"unknown code":             func(h *refSnapshotHeader) { (*ring(h))[2].Last.Code = "nope" },
		"attempt past the queue":   func(h *refSnapshotHeader) { (*ring(h))[2].Last.Attempt = 1 << 40 },
		"batch on a plain claim":   func(h *refSnapshotHeader) { (*ring(h))[2].Last.BatchCount = 1 },
		"settled on a plain claim": func(h *refSnapshotHeader) { (*ring(h))[2].Last.Settled = 1 },
		"message on a claim":       func(h *refSnapshotHeader) { (*ring(h))[2].Last.Message = 1 },
	} {
		require.Error(t, restore(forgeRefHeader(t, state, mutate)), name)
	}

	// A ring that holds fewer entries than the sequence allows is what a
	// version 4 session looks like right after the upgrade, and is valid.
	require.NoError(t, restore(forgeRefHeader(t, state, func(h *refSnapshotHeader) {
		r := *ring(h)
		r[12%ringSlots] = ringEntry{}
	})))
}

func TestSessionStartedAtVersionFourFillsItsRingAfterTheUpgrade(t *testing.T) {
	m, c := ringFixture(t, MachineVersionPublishDedup)
	for seq := uint64(1); seq <= 5; seq++ {
		require.NoError(t, runSession(t, m, c, ClaimMessage, seq).Err())
	}
	toVersion(t, m, MachineVersionPipelines)
	require.ErrorIs(t, runSession(t, m, c, ClaimMessage, 4).Err(), ErrStaleSequence, "no ring entry yet for what ran at version 4")
	require.NoError(t, runSession(t, m, c, ClaimMessage, 5).Err(), "the newest repeats as it always did")
	require.NoError(t, runSession(t, m, c, ClaimMessage, 6).Err())
	require.NoError(t, runSession(t, m, c, ClaimMessage, 7).Err())
	require.NoError(t, runSession(t, m, c, ClaimMessage, 5).Err(), "sequence 5 entered the ring when 6 applied")
	require.ErrorIs(t, runSession(t, m, c, ClaimMessage, 4).Err(), ErrStaleSequence)
	state, refs, _ := capture(t, m)
	restored := &Machine{}
	require.NoError(t, restored.RestoreRefs(state, refs, (&fakeJournal{}).retain))
	after, _, _ := capture(t, restored)
	require.Equal(t, state, after)
}

// oldDedupFormat rewrites the dedup bitmaps of a version 3 snapshot the way a
// binary with two-word windows wrote them.
func oldDedupFormat(t *testing.T, state []byte) []byte {
	t.Helper()
	return forgeRefHeaderAny(t, state, func(header map[any]any) {
		records, _ := header["State"].(map[any]any)["Enqueuers"].([]any)
		for _, r := range records {
			record := r.(map[any]any)
			for _, name := range []string{"Seen", "Stored"} {
				words := record[name].([]any)
				for _, w := range words[2:] {
					require.Zero(t, w, "version 4 never sets a word above the second")
				}
				record[name] = words[:2]
			}
		}
	})
}

func TestVersionFourSnapshotRestoresIntoVersionFive(t *testing.T) {
	m, inc := dedupMachine(t, MachineVersionPublishDedup)
	storeRange(t, m, inc, 5, 1, 500)
	require.NoError(t, applyTagged(t, m, inc, tagOf(6, 1, 100), 3).Err())
	require.NoError(t, fenceOf(t, m, fenceTag(6, 4, 200, 5)).Err())
	require.NoError(t, applyTagged(t, m, inc, tagOf(7, 40, 100), 2).Err())
	require.EqualValues(t, MachineVersionPublishDedup, m.MachineVersion())
	state, refs, _ := capture(t, m)
	old := oldDedupFormat(t, state)
	require.NotEqual(t, state, old)
	require.Less(t, len(old), len(state), "the old format is shorter")

	restore := func(blob []byte) *Machine {
		restored := &Machine{}
		require.NoError(t, restored.RestoreRefs(blob, refs, (&fakeJournal{}).retain))
		return restored
	}
	for name, blob := range map[string][]byte{"two-word arrays": old, "sixteen-word arrays": state} {
		restored := restore(blob)
		require.EqualValues(t, MachineVersionPublishDedup, restored.MachineVersion())
		require.Equal(t, m.state.enqueuers, restored.state.enqueuers, name)
		again, _, _ := capture(t, restored)
		require.Equal(t, state, again, "%s: identical state encodes identically", name)

		toVersion(t, restored, MachineVersionPipelines)
		upgraded := restore(state)
		toVersion(t, upgraded, MachineVersionPipelines)
		left, _, _ := capture(t, restored)
		right, _, _ := capture(t, upgraded)
		require.Equal(t, left, right, name)
		e := restored.state.enqueuers[eid(5)]
		require.EqualValues(t, 500, e.High)
		require.EqualValues(t, 373, e.Floor, "the old window's oldest sequence becomes the floor")
		require.EqualValues(t, 1, restored.state.enqueuers[eid(6)].Floor, "a record inside its first 128 sequences keeps its floor")
		require.Equal(t, seqStale, classifyAt(restored, 5, 372))
		require.Equal(t, seqStored, classifyAt(restored, 6, 3))
		require.Equal(t, seqFenced, classifyAt(restored, 6, 5))
	}

	// A version 4 binary reads the sixteen-word encoding of a version 4 state
	// too, since the words it ignores are zero.
	type v4Record struct {
		ID           EnqueuerID
		Floor, High  uint64
		Seen, Stored [2]uint64
		LastT        int64
		Touched      uint64
		Horizon      int64
	}
	for id, e := range m.state.enqueuers {
		blob, err := snapshotEncoding.Marshal(EnqueuerRecord{ID: id, Floor: e.Floor, High: e.High, Seen: e.Seen, Stored: e.Stored,
			LastT: e.LastT, Touched: e.Touched, Horizon: e.Horizon})
		require.NoError(t, err)
		var decoded v4Record
		require.NoError(t, snapshotDecoding.Unmarshal(blob, &decoded))
		require.Equal(t, [2]uint64{e.Seen[0], e.Seen[1]}, decoded.Seen)
		require.Equal(t, [2]uint64{e.Stored[0], e.Stored[1]}, decoded.Stored)
		require.Equal(t, make([]uint64, dedupWords-2), e.Seen[2:])
	}
}

func TestEnqueuerRecordsStayInsideTheEstimate(t *testing.T) {
	for _, version := range []uint8{MachineVersionPublishDedup, MachineVersionPipelines} {
		m, _ := dedupMachine(t, version)
		base, _, _ := capture(t, m)
		m.state.DedupTick, m.state.DedupHorizon = math.MaxUint64, math.MaxInt64
		const records = 500
		m.state.enqueuers = make(map[EnqueuerID]enqueuerState, records)
		dense := enqueuerState{Floor: 1, High: 1 << 62, LastT: math.MaxInt64, Touched: math.MaxUint64, Horizon: math.MaxInt64}
		for i := range int(dedupWindowFor(version) / 64) {
			dense.Seen[i], dense.Stored[i] = math.MaxUint64, math.MaxUint64
		}
		for i := range uint64(records) {
			e := dense
			e.High = math.MaxUint64 - i
			e.Floor = e.High - dedupWindowFor(version) + 1
			m.state.enqueuers[EnqueuerID{math.MaxUint64 - i, math.MaxUint64 - 3*i}] = e
		}
		state, _, _ := capture(t, m)
		perRecord := (len(state) - len(base)) / records
		require.LessOrEqual(t, uint64(perRecord), m.state.enqueuerBytes(), "version %d: %d bytes per record", version, perRecord)
		require.GreaterOrEqual(t, m.EstimatedSnapshotBytes(), uint64(len(state)))
	}
}

// TestPublishGateFlushMatchesSequentialMarks checks that marking a command's
// stored records together leaves the state a mark per record gives.
func TestPublishGateFlushMatchesSequentialMarks(t *testing.T) {
	rng := rand.New(rand.NewPCG(3, 5))
	for _, window := range []uint64{dedupWindowV4, dedupWindow} {
		for run := range 2000 {
			e := enqueuerState{Floor: 1 + rng.Uint64N(300), High: 0}
			e.High = e.Floor - 1
			// Fill part of the window with random history first.
			for range rng.IntN(3 * int(window)) {
				s := e.High + 1 + rng.Uint64N(3)
				if class := e.classify(s, window); class == seqNew || class == seqOpen {
					e.mark(s, rng.IntN(3) != 0, window)
				}
			}
			count := 1 + rng.IntN(MaxPublishBatchMessages)
			first := max(e.Floor, e.High+1-min(e.High+1, uint64(rng.IntN(70))))
			var pending uint64
			want := e
			for i := range count {
				s := first + uint64(i)
				if class := e.classify(s, window); (class == seqNew || class == seqOpen) && rng.IntN(4) != 0 {
					pending |= 1 << i
					want.mark(s, true, window)
				}
			}
			g := publishGate{tag: PublishTag{Seq: first}, e: e, window: window, pending: pending, tracked: true, touched: true}
			g.flush()
			require.Equal(t, want, g.e, "window %d run %d", window, run)
		}
	}
}

func TestEstimatedSnapshotBytesCoversSessionRings(t *testing.T) {
	m, inc := dedupMachine(t, MachineVersionPipelines)
	for i := range 40 {
		require.NoError(t, apply(t, m, QueueCommand{Kind: PublishMessage, Queue: queueName, Body: []byte("x")}).Err())
		c := QueueCommand{Kind: OpenQueueSession, Queue: queueName, Incarnation: inc, Session: SessionID(i + 1),
			Owner: fmt.Sprintf("ring%d", i), Prefetch: 1000, Consumer: true, Deadline: 1 << 40}
		require.NoError(t, apply(t, m, c).Err())
	}
	for id := SessionID(1); id <= 40; id++ {
		c := QueueCommand{Queue: queueName, Incarnation: inc, Session: id, Owner: fmt.Sprintf("ring%d", id-1), ClaimLimit: 1, ClaimBytes: 1 << 20}
		for seq := uint64(1); seq <= 12; seq++ {
			c.Attempts = nil
			kind := ClaimBatch
			if seq > 1 {
				kind, c.Attempts = AckAndClaim, []AttemptID{AttemptID(seq - 1)}
			}
			_ = runSession(t, m, c, kind, seq)
		}
	}
	state, _, _ := capture(t, m)
	require.GreaterOrEqual(t, m.EstimatedSnapshotBytes(), uint64(len(state)), "the estimate is an upper bound")
	require.Less(t, m.EstimatedSnapshotBytes(), 4*uint64(len(state)))
}

// TestPipelinesFootprint is the fence for what V5 adds to replicated
// state. The original design said 280 B per enqueuer, but two 128-byte bitmaps plus
// five words are 296 B in memory. A session ring costs 136 B per entry in
// memory and, encoded, stays inside the K x 96 B bound.
func TestPipelinesFootprint(t *testing.T) {
	require.EqualValues(t, 296, unsafe.Sizeof(enqueuerState{}))
	require.EqualValues(t, 136, unsafe.Sizeof(ringEntry{}))
	require.EqualValues(t, 7, ringSlots)
	require.EqualValues(t, 8, sessionRingSize)
	require.LessOrEqual(t, ringSlots*unsafe.Sizeof(ringEntry{}), uintptr(1<<10), "a full ring is under 1 KiB per session")

	// The largest outcome a session keeps is an AckAndClaim: a 32-byte key hash
	// plus the settled count, a batch range and the depth.
	grow := func(version uint8) int {
		m, c := ringFixture(t, version)
		c.ClaimLimit, c.ClaimBytes = 1, 1<<20
		first := runSession(t, m, c, ClaimBatch, 1)
		require.NoError(t, first.Err())
		held := first.Deliveries[0].Attempt
		for seq := uint64(2); seq <= 20; seq++ {
			c.Attempts = []AttemptID{held}
			reply := runSession(t, m, c, AckAndClaim, seq)
			require.NoError(t, reply.Err())
			held = reply.Deliveries[0].Attempt
		}
		return len(stateImage(t, m))
	}
	grown := grow(MachineVersionPipelines) - grow(MachineVersionPublishDedup)
	require.Positive(t, grown)
	require.LessOrEqual(t, grown, sessionRingSize*96, "snapshot header bytes a full ring adds to one session: K x 96")
}

// forgeRefHeaderAny is forgeRefHeader over the generic CBOR tree, for edits
// that change the shape of a field.
func forgeRefHeaderAny(t *testing.T, state []byte, mutate func(map[any]any)) []byte {
	t.Helper()
	hdrLen, n := binary.Uvarint(state[1:])
	var header map[any]any
	require.NoError(t, refSnapshotDecoding.Unmarshal(state[1+n:1+n+int(hdrLen)], &header))
	mutate(header)
	var hdr bytes.Buffer
	require.NoError(t, snapshotEncoding.MarshalToBuffer(&header, &hdr))
	out := binary.AppendUvarint([]byte{refSnapshotVersion}, uint64(hdr.Len()))
	out = append(out, hdr.Bytes()...)
	return append(out, state[1+n+int(hdrLen):]...)
}
