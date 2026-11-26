package clusterqueue

import (
	"encoding/binary"
	"fmt"
	"math"
	"math/rand/v2"
	"testing"

	"github.com/stretchr/testify/require"
)

// copyFix is a destination shard with one durable queue, borrowDLQ, at a
// machine version.
type copyFix struct{ *borrowFix }

func newCopyFix(t *testing.T, version uint8) *copyFix {
	t.Helper()
	f := &borrowFix{t: t, m: &Machine{}, inc: map[string]QueueID{}, sess: map[string]QueueCommand{}}
	toVersion(t, f.m, version)
	f.declare(borrowDLQ, false)
	return &copyFix{f}
}

func copyRecord(id uint64) PublishRecord { return PublishRecord{Body: fmt.Appendf(nil, "copy-%d", id)} }

// copy applies one kind 21 keyed copy.
func (f *copyFix) copy(source, id uint64) QueueResponse {
	f.t.Helper()
	wire, err := EncodeDeadLetterCopy(borrowDLQ, f.inc[borrowDLQ], source, id, copyRecord(id))
	require.NoError(f.t, err)
	return mustDecode(f.t, f.m.Apply(wire))
}

// copyBatch applies one kind 22 keyed copy batch.
func (f *copyFix) copyBatch(source uint64, ids ...uint64) QueueResponse {
	f.t.Helper()
	records := make([]DeadLetterPublishRecord, len(ids))
	for i, id := range ids {
		records[i].Record = copyRecord(id)
	}
	wire, err := EncodeDeadLetterCopyBatch(borrowDLQ, f.inc[borrowDLQ], source, ids, records)
	require.NoError(f.t, err)
	return mustDecode(f.t, f.m.Apply(wire))
}

func (f *copyFix) depth() int { return len(f.m.state.Queues[borrowDLQ].Ready) }

func (f *copyFix) hasKey(source, id uint64) bool {
	_, ok := f.m.state.copyIndex[copyKey{source, id, f.inc[borrowDLQ]}]
	return ok
}

func (f *copyFix) tick(n int) {
	f.t.Helper()
	for range n {
		expireTick(f.t, f.m, 1)
	}
}

// requireCopyState requires the copy-key index to describe the slice exactly.
func requireCopyState(t *testing.T, m *Machine) {
	t.Helper()
	s := &m.state
	require.LessOrEqual(t, len(s.CopyKeys), maxCopyKeys)
	require.Len(t, s.copyIndex, len(s.CopyKeys))
	var prev uint64
	for _, k := range s.CopyKeys {
		require.NotZero(t, k.Source)
		require.NotZero(t, k.DeadLetter)
		require.NotZero(t, k.Queue)
		require.GreaterOrEqual(t, k.Touched, prev, "copy keys are in apply order")
		require.LessOrEqual(t, k.Touched, s.DedupTick)
		prev = k.Touched
		_, ok := s.copyIndex[copyKey{k.Source, k.DeadLetter, k.Queue}]
		require.True(t, ok)
	}
}

func TestCopyKeyDedupesResentCopy(t *testing.T) {
	f := newCopyFix(t, MachineVersionPublishDedup)

	first := f.copy(7, 5)
	require.NoError(t, first.Err())
	require.Equal(t, 1, f.depth())
	again := f.copy(7, 5)
	require.NoError(t, again.Err(), "the resent copy is accepted")
	require.Empty(t, again.Code)
	require.Equal(t, 1, f.depth(), "and stores nothing")

	batch := f.copyBatch(7, 5, 6, 6)
	require.NoError(t, batch.Err())
	require.EqualValues(t, 3, batch.Count, "every record is accepted, a kept key counts")
	require.EqualValues(t, 0b111, batch.DeadLetterApplied)
	require.Equal(t, 2, f.depth(), "only 6 is new, once")

	require.NoError(t, f.copy(8, 5).Err())
	require.NoError(t, f.copy(7, 9).Err())
	require.Equal(t, 4, f.depth(), "another source or another dead letter is a new copy")

	old := f.inc[borrowDLQ]
	require.NoError(t, apply(t, f.m, QueueCommand{Kind: DeleteQueue, Queue: borrowDLQ, Incarnation: old}).Err())
	f.declare(borrowDLQ, false)
	require.NotEqual(t, old, f.inc[borrowDLQ])
	require.NoError(t, f.copy(7, 5).Err())
	require.NoError(t, f.copyBatch(7, 6).Err())
	require.Equal(t, 2, f.depth(), "a redeclared queue has fresh keys")
	require.True(t, f.hasKey(7, 5))
	requireCopyState(t, f.m)
}

func TestCopyKeyRecordsNothingForARefusedCopy(t *testing.T) {
	f := newCopyFix(t, MachineVersionPublishDedup)
	f.m.state.messages = maxIndexedMessages
	refused := f.copy(7, 5)
	require.ErrorIs(t, refused.Err(), ErrCapacity)
	batch := f.copyBatch(7, 6)
	require.ErrorIs(t, batch.Err(), ErrCapacity)
	require.Zero(t, batch.Count)
	require.Empty(t, f.m.state.CopyKeys, "a refused copy leaves no key")
	f.m.state.messages = 0

	require.NoError(t, f.copy(7, 5).Err())
	require.NoError(t, f.copyBatch(7, 6).Err())
	require.Equal(t, 2, f.depth(), "the retry stores them")
	requireCopyState(t, f.m)
}

func TestCopyKeyEvictionAndTTL(t *testing.T) {
	t.Run("the oldest key goes at the cap", func(t *testing.T) {
		f := newCopyFix(t, MachineVersionPublishDedup)
		for id := uint64(1); id <= maxCopyKeys; id++ {
			wire, err := EncodeDeadLetterCopy(borrowDLQ, f.inc[borrowDLQ], 7, id, PublishRecord{Body: []byte("x")})
			require.NoError(t, err)
			require.NoError(t, mustDecode(t, f.m.Apply(wire)).Err())
		}
		require.Len(t, f.m.state.CopyKeys, maxCopyKeys)
		require.Equal(t, maxCopyKeys, f.depth())
		require.NoError(t, f.copy(7, 1).Err())
		require.Equal(t, maxCopyKeys, f.depth(), "the 16,384th key is still held")

		require.NoError(t, f.copy(7, maxCopyKeys+1).Err())
		require.Equal(t, maxCopyKeys+1, f.depth())
		require.Len(t, f.m.state.CopyKeys, maxCopyKeys, "over the cap the head drops")
		require.EqualValues(t, 7, f.m.state.CopyKeys[0].Source)
		require.EqualValues(t, 2, f.m.state.CopyKeys[0].DeadLetter)
		require.False(t, f.hasKey(7, 1))
		require.True(t, f.hasKey(7, 2))
		require.True(t, f.hasKey(7, maxCopyKeys))
		requireCopyState(t, f.m)

		require.NoError(t, f.copy(7, 2).Err())
		require.Equal(t, maxCopyKeys+1, f.depth(), "the second key survived and dedupes")
		require.NoError(t, f.copy(7, maxCopyKeys).Err())
		require.Equal(t, maxCopyKeys+1, f.depth(), "so does the newest but one")
		require.NoError(t, f.copy(7, 1).Err())
		require.Equal(t, maxCopyKeys+2, f.depth(), "the evicted key's copy is stored again")
		require.False(t, f.hasKey(7, 2), "which evicts the next oldest")
		requireCopyState(t, f.m)
	})

	t.Run("120 ticks drop the head only", func(t *testing.T) {
		f := newCopyFix(t, MachineVersionPublishDedup)
		require.NoError(t, f.copy(7, 1).Err()) // tick 0
		f.tick(5)
		require.NoError(t, f.copy(7, 2).Err()) // tick 5
		require.NoError(t, f.copyBatch(7, 3, 4).Err())
		f.tick(114) // tick 119
		require.EqualValues(t, 119, f.m.state.DedupTick)
		require.Len(t, f.m.state.CopyKeys, 4, "119 ticks keep everything")
		f.tick(1) // tick 120: key 1 is 120 old, key 2 is 115
		require.Len(t, f.m.state.CopyKeys, 3)
		require.False(t, f.hasKey(7, 1))
		require.True(t, f.hasKey(7, 2))
		requireCopyState(t, f.m)
		f.tick(4)
		require.Len(t, f.m.state.CopyKeys, 3, "tick 124: key 2 is 119 old")
		f.tick(1)
		require.Empty(t, f.m.state.CopyKeys, "tick 125 drops 2, 3 and 4 together")
		require.NoError(t, f.copy(7, 1).Err())
		require.Equal(t, 5, f.depth(), "after expiry the same copy is stored again")
		require.EqualValues(t, 125, f.m.state.CopyKeys[0].Touched)
		requireCopyState(t, f.m)
	})

	t.Run("a wall clock never expires a key", func(t *testing.T) {
		f := newCopyFix(t, MachineVersionPublishDedup)
		require.NoError(t, f.copy(7, 1).Err())
		for i := range 119 {
			expireTick(t, f.m, deadLetterTestTime/2+int64(i)*int64(3600e9))
		}
		require.True(t, f.hasKey(7, 1), "an hour a tick is still 119 ticks")
		require.NoError(t, f.copy(7, 1).Err())
		require.Equal(t, 1, f.depth(), "the late copy is still dropped")
		expireTick(t, f.m, 1)
		require.False(t, f.hasKey(7, 1), "a backwards deadline still counts a tick")
	})
}

func TestCopySourceVersionGate(t *testing.T) {
	for _, version := range []uint8{0, MachineVersionIndexed, MachineVersionCrossLend} {
		t.Run(fmt.Sprintf("v%d", version), func(t *testing.T) {
			m := &Machine{}
			if version != 0 {
				toVersion(t, m, version)
			}
			wireCopy, err := EncodeDeadLetterCopy("nowhere", 0, 7, 5, copyRecord(5))
			require.NoError(t, err)
			wireBatch, err := EncodeDeadLetterCopyBatch("nowhere", 0, 7, []uint64{5}, []DeadLetterPublishRecord{{Record: copyRecord(5)}})
			require.NoError(t, err)
			before := stateImage(t, m)
			for _, wire := range [][]byte{wireCopy, wireBatch} {
				require.ErrorIs(t, mustDecode(t, m.Apply(wire)).Err(), ErrInvalidCommand,
					"refused before the queue lookup, so before ErrQueueNotFound")
			}
			require.Equal(t, before, stateImage(t, m), "state is unchanged")
		})
	}

	t.Run("an existing queue stores nothing", func(t *testing.T) {
		f := newCopyFix(t, MachineVersionCrossLend)
		require.ErrorIs(t, f.copy(7, 5).Err(), ErrInvalidCommand)
		require.ErrorIs(t, f.copyBatch(7, 5).Err(), ErrInvalidCommand)
		require.Zero(t, f.depth())
		require.Empty(t, f.m.state.CopyKeys)
	})

	t.Run("version 4 reaches the queue lookup", func(t *testing.T) {
		m, _ := dedupMachine(t, MachineVersionPublishDedup)
		wire, err := EncodeDeadLetterCopy("nowhere", 0, 7, 5, copyRecord(5))
		require.NoError(t, err)
		require.ErrorIs(t, mustDecode(t, m.Apply(wire)).Err(), ErrQueueNotFound)
	})

	t.Run("plain dead-letter publishes are unchanged below 4", func(t *testing.T) {
		f := newCopyFix(t, MachineVersionCrossLend)
		wire, err := EncodeDeadLetterPublish(borrowDLQ, f.inc[borrowDLQ], 0, copyRecord(5))
		require.NoError(t, err)
		require.NoError(t, mustDecode(t, f.m.Apply(wire)).Err())
		batch, err := EncodeDeadLetterPublishBatch(borrowDLQ, f.inc[borrowDLQ], []DeadLetterPublishRecord{{Record: copyRecord(6)}})
		require.NoError(t, err)
		require.NoError(t, mustDecode(t, f.m.Apply(batch)).Err())
		require.Equal(t, 2, f.depth())
	})
}

func TestCopyToNonDurableQueueIsRefusedWholesale(t *testing.T) {
	m := &Machine{}
	toVersion(t, m, MachineVersionPublishDedup)
	declared := apply(t, m, QueueCommand{Kind: DeclareQueue, Queue: "transient"})
	require.NoError(t, declared.Err())
	wire, err := EncodeDeadLetterCopy("transient", declared.Queue.Incarnation, 7, 5, copyRecord(5))
	require.NoError(t, err)
	require.ErrorIs(t, mustDecode(t, m.Apply(wire)).Err(), ErrInvalidCommand)
	batch, err := EncodeDeadLetterCopyBatch("transient", declared.Queue.Incarnation, 7, []uint64{5},
		[]DeadLetterPublishRecord{{Record: copyRecord(5)}})
	require.NoError(t, err)
	require.ErrorIs(t, mustDecode(t, m.Apply(batch)).Err(), ErrInvalidCommand)
	require.Empty(t, m.state.CopyKeys)
}

func TestLendAfterCopyQueuesRelease(t *testing.T) {
	custodian := newCustodyFix(t, MachineVersionPublishDedup, 1, 40<<10, borrowDLQ)
	id := custodian.ids[0]
	dest := newCopyFix(t, MachineVersionPublishDedup)

	require.NoError(t, dest.copy(borrowCustodian, id).Err())
	require.Equal(t, 1, dest.depth())
	require.EqualValues(t, 1, custodian.update(DeadLetterUpdate{ID: id, Lend: borrowDLQ}), "S still owes D, so the lend is fenced")

	reply := dest.borrow(borrowDLQ, dest.env(borrowDLQ, id))
	require.NoError(t, reply.Err())
	require.EqualValues(t, 1, reply.DeadLetterApplied, "the lend is reported applied")
	require.EqualValues(t, 1, reply.Count)
	require.Equal(t, 1, dest.depth(), "no borrowed message is stored beside the copy")
	require.Empty(t, dest.m.state.borrows)
	require.Zero(t, dest.m.state.borrowedBytes)
	require.Equal(t, []BorrowRelease{{Custodian: borrowCustodian, DeadLetter: id, Queue: borrowDLQ}}, outbox(dest.m),
		"one outbox entry that charges no bytes")
	requireBorrowState(t, dest.m)
	requireCopyState(t, dest.m)

	repeat := dest.borrow(borrowDLQ, dest.env(borrowDLQ, id))
	require.EqualValues(t, 1, repeat.DeadLetterApplied)
	require.Len(t, outbox(dest.m), 1, "a repeated lend adds nothing")

	release := outbox(dest.m)[0]
	require.EqualValues(t, 1, custodian.update(DeadLetterUpdate{ID: release.DeadLetter, Release: release.Queue}),
		"the release the worker sends")
	require.Equal(t, 1, custodian.j.released, "the body is freed")
	require.Empty(t, custodian.m.state.spanLeases)
	require.Empty(t, custodian.m.state.DeadLetters)
	custodian.requireNoLeak()

	dest.clearAll(release)
	require.Empty(t, outbox(dest.m))
	requireBorrowState(t, dest.m)
	require.Equal(t, 1, dest.depth())
}

func TestCopyAfterLendIsNoOp(t *testing.T) {
	t.Run("a live borrow", func(t *testing.T) {
		f := newCopyFix(t, MachineVersionPublishDedup)
		require.EqualValues(t, 1, f.borrow(borrowDLQ, f.env(borrowDLQ, 5)).DeadLetterApplied)
		require.Equal(t, 1, f.depth())

		single := f.copy(borrowCustodian, 5)
		require.NoError(t, single.Err())
		require.Equal(t, 1, f.depth(), "the late copy is not stored beside the loan")
		batch := f.copyBatch(borrowCustodian, 5, 6)
		require.NoError(t, batch.Err())
		require.EqualValues(t, 2, batch.Count)
		require.EqualValues(t, 0b11, batch.DeadLetterApplied, "its bit is set so the source completes it")
		require.Equal(t, 2, f.depth(), "only 6 is stored")
		requireBorrowState(t, f.m)
	})

	t.Run("a release waiting in the outbox", func(t *testing.T) {
		f := newCopyFix(t, MachineVersionPublishDedup)
		require.EqualValues(t, 1, f.borrow(borrowDLQ, f.env(borrowDLQ, 5)).DeadLetterApplied)
		f.settle(borrowDLQ, AckMessage, f.claim(borrowDLQ))
		require.Len(t, outbox(f.m), 1)
		require.Zero(t, f.depth())

		require.NoError(t, f.copy(borrowCustodian, 5).Err())
		require.NoError(t, f.copyBatch(borrowCustodian, 5).Err())
		require.Zero(t, f.depth())
		requireBorrowState(t, f.m)
	})

	t.Run("a loan made before the upgrade has no copy key", func(t *testing.T) {
		f := newCopyFix(t, MachineVersionCrossLend)
		require.EqualValues(t, 1, f.borrow(borrowDLQ, f.env(borrowDLQ, 5)).DeadLetterApplied)
		require.EqualValues(t, 1, f.borrow(borrowDLQ, f.env(borrowDLQ, 6)).DeadLetterApplied)
		f.settle(borrowDLQ, AckMessage, f.claim(borrowDLQ))
		toVersion(t, f.m, MachineVersionPublishDedup)
		require.Empty(t, f.m.state.CopyKeys)
		require.Len(t, outbox(f.m), 1, "5 waits in the outbox, 6 is live")

		require.NoError(t, f.copy(borrowCustodian, 5).Err())
		require.NoError(t, f.copy(borrowCustodian, 6).Err())
		require.NoError(t, f.copyBatch(borrowCustodian, 5, 6).Err())
		require.Equal(t, 1, f.depth(), "the live loan and the waiting release both hold the copy off")
		require.Empty(t, f.m.state.CopyKeys, "and the no-op records no key")
	})
}

func TestLendAddsCopyKeyAfterClear(t *testing.T) {
	f := newCopyFix(t, MachineVersionPublishDedup)
	require.EqualValues(t, 1, f.borrow(borrowDLQ, f.env(borrowDLQ, 5)).DeadLetterApplied)
	require.True(t, f.hasKey(borrowCustodian, 5), "a stored lend leaves a copy key")
	f.settle(borrowDLQ, AckMessage, f.claim(borrowDLQ))
	f.clearAll(outbox(f.m)...)
	require.Empty(t, outbox(f.m))
	require.Empty(t, f.m.state.borrows)
	require.Zero(t, f.depth())

	require.NoError(t, f.copy(borrowCustodian, 5).Err())
	batch := f.copyBatch(borrowCustodian, 5)
	require.NoError(t, batch.Err())
	require.EqualValues(t, 1, batch.DeadLetterApplied)
	require.Zero(t, f.depth(), "a copy after the loan was cleared is dropped")

	resend := f.borrow(borrowDLQ, f.env(borrowDLQ, 5))
	require.NoError(t, resend.Err())
	require.EqualValues(t, 1, resend.DeadLetterApplied)
	require.Zero(t, f.depth(), "a resent lend after the clear stores no second message")
	require.Equal(t, []BorrowRelease{{Custodian: borrowCustodian, DeadLetter: 5, Queue: borrowDLQ}}, outbox(f.m),
		"it becomes a release that charges nothing")
	requireBorrowState(t, f.m)
	requireCopyState(t, f.m)
}

func TestLendWithCopyKeyBeatsTheHeapCap(t *testing.T) {
	f := newCopyFix(t, MachineVersionPublishDedup)
	require.NoError(t, f.copy(borrowCustodian, 5).Err())
	f.m.state.splicedBytes = maxSplicedBytes - f.m.state.borrowedBytes
	over := f.borrow(borrowDLQ, f.env(borrowDLQ, 6))
	require.ErrorIs(t, over.Err(), ErrCapacity, "a lend that needs room is refused at the cap")

	reply := f.borrow(borrowDLQ, f.env(borrowDLQ, 5))
	require.NoError(t, reply.Err(), "a lend that needs none is not")
	require.EqualValues(t, 1, reply.DeadLetterApplied)
	require.Len(t, outbox(f.m), 1)
}

func TestLendBelowVersion4AddsNoCopyKey(t *testing.T) {
	f := newCopyFix(t, MachineVersionCrossLend)
	require.EqualValues(t, 1, f.borrow(borrowDLQ, f.env(borrowDLQ, 5)).DeadLetterApplied)
	require.Empty(t, f.m.state.CopyKeys)
	require.Empty(t, f.m.state.copyIndex)
	f.settle(borrowDLQ, AckMessage, f.claim(borrowDLQ))
	f.clearAll(outbox(f.m)...)
	again := f.borrow(borrowDLQ, f.env(borrowDLQ, 5))
	require.EqualValues(t, 1, again.DeadLetterApplied)
	require.Equal(t, 1, f.depth(), "version 3 still makes the orphan it always did")
}

// A copy carries the source shard's dead-letter ID in the move slot. It must
// never be taken for a local move of a pending dead letter with the same ID.
func TestCopyNeverTouchesALocalPendingDeadLetter(t *testing.T) {
	f := newCustodyFix(t, MachineVersionPublishDedup, 2, 100, borrowDLQ)
	declared := apply(t, f.m, QueueCommand{Kind: DeclareQueue, Queue: borrowDLQ, QueueSpec: QueueSpec{Durable: true}})
	require.NoError(t, declared.Err())
	pending := func() (pendingDeadLetter, pendingDeadLetter) { return f.entry(0), f.entry(1) }
	before0, before1 := pending()
	require.Equal(t, []string{borrowDLQ}, before0.Remaining)

	single, err := EncodeDeadLetterCopy(borrowDLQ, declared.Queue.Incarnation, 99, f.ids[0], copyRecord(1))
	require.NoError(t, err)
	require.NoError(t, mustDecode(t, f.m.Apply(single)).Err())
	batch, err := EncodeDeadLetterCopyBatch(borrowDLQ, declared.Queue.Incarnation, 99, []uint64{f.ids[1]},
		[]DeadLetterPublishRecord{{Record: copyRecord(2)}})
	require.NoError(t, err)
	reply := mustDecode(t, f.m.Apply(batch))
	require.NoError(t, reply.Err())
	require.EqualValues(t, 1, reply.DeadLetterApplied)

	require.Len(t, f.m.state.Queues[borrowDLQ].Ready, 2, "both copies are stored")
	after0, after1 := pending()
	require.Equal(t, before0, after0, "the pending dead letter with the same ID is untouched")
	require.Equal(t, before1, after1)
	require.Len(t, f.m.state.DeadLetters, 2)

	// The same copies again are dropped, and still do not touch the entries.
	require.NoError(t, mustDecode(t, f.m.Apply(single)).Err())
	require.Len(t, f.m.state.Queues[borrowDLQ].Ready, 2)
	after0, _ = pending()
	require.Equal(t, before0, after0)
}

func TestValidCommandPayloadCopyRules(t *testing.T) {
	valid := func(c QueueCommand) bool { return validCommandPayload(c) }
	copyOf := &CommandDedup{CopySource: 7}

	require.True(t, valid(QueueCommand{Kind: PublishDeadLetter, Queue: queueName, Body: []byte("x"), DeadLetterMove: 5, CommandDedup: copyOf}))
	require.False(t, valid(QueueCommand{Kind: PublishDeadLetter, Queue: queueName, Body: []byte("x"), CommandDedup: copyOf}),
		"a copy names its source dead letter")
	require.True(t, valid(QueueCommand{Kind: PublishDeadLetter, Queue: queueName, Body: []byte("x")}),
		"a plain publish still has no move")
	require.True(t, valid(QueueCommand{Kind: PublishDeadLetter, Queue: queueName, Body: []byte("x"), DeadLetterMove: 5}))

	record := func(move uint64, payload string) []byte {
		out := binary.BigEndian.AppendUint64(nil, move)
		out = binary.BigEndian.AppendUint32(out, uint32(len(payload)))
		return append(out, payload...)
	}
	two := append(record(5, "a"), record(6, "b")...)
	withZero := append(record(5, "a"), record(0, "b")...)
	require.True(t, valid(QueueCommand{Kind: PublishDeadLetterBatch, Queue: queueName, Body: two, CommandDedup: copyOf}))
	require.False(t, valid(QueueCommand{Kind: PublishDeadLetterBatch, Queue: queueName, Body: withZero, CommandDedup: copyOf}),
		"every record of a copy batch names its source")
	require.True(t, valid(QueueCommand{Kind: PublishDeadLetterBatch, Queue: queueName, Body: withZero}),
		"a plain batch keeps its zero moves")

	for _, kind := range []QueueCommandKind{PublishMessage, PublishBatch, ClearBorrowReleases, PublishBorrowedDeadLetters, UpdateDeadLetterBatch} {
		require.False(t, valid(QueueCommand{Kind: kind, Queue: queueName, Body: two, CommandDedup: copyOf}), "kind %d takes no copy source", kind)
	}

	_, err := EncodeDeadLetterCopy(queueName, 0, 0, 5, copyRecord(1))
	require.ErrorIs(t, err, ErrInvalidCommand)
	_, err = EncodeDeadLetterCopy(queueName, 0, 7, 0, copyRecord(1))
	require.ErrorIs(t, err, ErrInvalidCommand)
	_, err = EncodeDeadLetterCopyBatch(queueName, 0, 0, []uint64{1}, []DeadLetterPublishRecord{{Record: copyRecord(1)}})
	require.ErrorIs(t, err, ErrInvalidCommand)
	_, err = EncodeDeadLetterCopyBatch(queueName, 0, 7, []uint64{1, 2}, []DeadLetterPublishRecord{{Record: copyRecord(1)}})
	require.ErrorIs(t, err, ErrInvalidCommand, "one id per record")
	_, err = EncodeDeadLetterCopyBatch(queueName, 0, 7, []uint64{0}, []DeadLetterPublishRecord{{Record: copyRecord(1)}})
	require.ErrorIs(t, err, ErrInvalidCommand)
	_, err = EncodeDeadLetterCopyBatch(queueName, 0, 7, nil, nil)
	require.ErrorIs(t, err, ErrInvalidCommand)
}

func TestDeadLetterCopyWireFormat(t *testing.T) {
	single, err := EncodeDeadLetterCopy(queueName, 3, 7, 9, copyRecord(9))
	require.NoError(t, err)
	c, err := DecodeCommand(single)
	require.NoError(t, err)
	require.Equal(t, PublishDeadLetter, c.Kind)
	require.EqualValues(t, 7, c.copySource())
	require.EqualValues(t, 9, c.DeadLetterMove)
	require.Equal(t, copyRecord(9).Body, c.Body)
	plain, err := EncodeDeadLetterPublish(queueName, 3, 9, copyRecord(9))
	require.NoError(t, err)
	require.Equal(t, len(plain)+len(`,"CopyOf":7`), len(single), "the copy adds one member and nothing else")

	records := []DeadLetterPublishRecord{{Record: copyRecord(1)}, {Move: 99, Record: copyRecord(2)}}
	batch, err := EncodeDeadLetterCopyBatch(queueName, 3, 7, []uint64{11, 12}, records)
	require.NoError(t, err)
	require.EqualValues(t, 99, records[1].Move, "the caller's records are not edited")
	c, err = DecodeCommand(batch)
	require.NoError(t, err)
	require.Equal(t, PublishDeadLetterBatch, c.Kind)
	require.EqualValues(t, 7, c.copySource())
	body := c.Body
	for _, want := range []uint64{11, 12} {
		require.Equal(t, want, binary.BigEndian.Uint64(body), "the slot holds the source ID, not Move")
		body = body[deadLetterRecordHeaderBytes+int(binary.BigEndian.Uint32(body[8:12])):]
	}
	require.Empty(t, body)

	// Without the source the same records encode as they always did.
	local, err := EncodeDeadLetterPublishBatch(queueName, 3, []DeadLetterPublishRecord{{Move: 11, Record: copyRecord(1)}, {Move: 12, Record: copyRecord(2)}})
	require.NoError(t, err)
	require.Equal(t, len(local)+len(`,"CopyOf":7`), len(batch))
	tail := func(frame []byte) []byte { return frame[framePrefix+int(binary.BigEndian.Uint32(frame[1:5])):] }
	require.Equal(t, tail(local), tail(batch), "the records are byte-identical")
	require.NotContains(t, string(local), "CopyOf")
}

func TestDeadLetterPageAdvertisesCopyKeys(t *testing.T) {
	for version, want := range map[uint8]bool{MachineVersionCrossLend: false, MachineVersionPublishDedup: true} {
		f := newCustodyFix(t, version, 1, 100, borrowDLQ)
		require.Equal(t, want, f.page().CopyKeys, "version %d", version)
	}
}

func TestCopyKeySnapshotRoundTrip(t *testing.T) {
	f := newCopyFix(t, MachineVersionPublishDedup)
	require.NoError(t, f.copy(7, 1).Err())
	f.tick(3)
	require.NoError(t, f.copyBatch(7, 2, 3).Err())
	require.EqualValues(t, 1, f.borrow(borrowDLQ, f.env(borrowDLQ, 4)).DeadLetterApplied)
	f.tick(2)
	f.settle(borrowDLQ, AckMessage, f.claim(borrowDLQ)) // message 1 (copy 1)
	require.EqualValues(t, 1, f.borrow(borrowDLQ, f.env(borrowDLQ, 1)).DeadLetterApplied,
		"copy-then-lend: a zero-byte outbox entry")
	var zero int
	for _, r := range outbox(f.m) {
		if r.Bytes == 0 {
			zero++
		}
	}
	require.Equal(t, 1, zero)

	state, refs, legacy := capture(t, f.m)
	require.False(t, legacy)
	require.Empty(t, f.m.state.Enqueuers)
	restored := &Machine{}
	require.NoError(t, restored.RestoreRefs(state, refs, nil))
	require.Equal(t, f.m.state.CopyKeys, restored.state.CopyKeys)
	require.Equal(t, outbox(f.m), outbox(restored))
	requireCopyState(t, restored)
	requireBorrowState(t, restored)
	again, _, _ := capture(t, restored)
	require.Equal(t, state, again, "restore then capture is byte-identical")

	// The restored machine dedupes the same copies and expires keys alike.
	for _, m := range []*Machine{f.m, restored} {
		fix := &copyFix{&borrowFix{t: t, m: m, inc: f.inc, sess: f.sess}}
		before := fix.depth()
		require.NoError(t, fix.copy(7, 2).Err())
		require.NoError(t, fix.copy(7, 4).Err())
		require.Equal(t, before, fix.depth())
		fix.tick(118)
	}
	left, _, _ := capture(t, f.m)
	right, _, _ := capture(t, restored)
	require.Equal(t, left, right)
	require.Empty(t, restored.state.CopyKeys, "the old keys expired on both")
	requireCopyState(t, restored)
}

func TestRestoreRejectsZeroByteReleaseBelowVersion4(t *testing.T) {
	f := newCopyFix(t, MachineVersionPublishDedup)
	require.NoError(t, f.copy(7, 1).Err())
	require.EqualValues(t, 1, f.borrow(borrowDLQ, f.env(borrowDLQ, 1)).DeadLetterApplied)
	require.Len(t, outbox(f.m), 1)
	state, refs, _ := capture(t, f.m)
	require.NoError(t, (&Machine{}).RestoreRefs(state, refs, nil), "at version 4 a zero-byte entry restores")

	below := forgeRefHeader(t, state, func(h *refSnapshotHeader) {
		h.State.Version = MachineVersionCrossLend
		h.State.CopyKeys, h.State.Enqueuers, h.State.DedupTick = nil, nil, 0
	})
	target := &Machine{}
	require.ErrorIs(t, target.RestoreRefs(below, refs, nil), errInvalidBorrowSnapshot)
	require.Zero(t, target.state.Version, "a refused restore changes nothing")

	for name, mutate := range map[string]func(*refSnapshotHeader){
		"outbox bytes above the maximum": func(h *refSnapshotHeader) { h.State.BorrowReleases[0].Bytes = maxMessageBytes + 1 },
	} {
		blob := forgeRefHeader(t, state, mutate)
		require.ErrorIs(t, (&Machine{}).RestoreRefs(blob, refs, nil), errInvalidBorrowSnapshot, name)
	}
}

// A capture is encoded off the apply lock, so later commands must not reach it.
func TestCaptureCopyKeysIsIsolatedFromLaterApplies(t *testing.T) {
	f := newCopyFix(t, MachineVersionPublishDedup)
	for id := uint64(1); id <= 40; id++ {
		require.NoError(t, f.copy(7, id).Err())
		if id%10 == 0 {
			f.tick(1)
		}
	}
	require.Less(t, len(f.m.state.CopyKeys), cap(f.m.state.CopyKeys), "the array has room, so appends share it")
	encode := f.m.CaptureRefSnapshot()
	want, _, _ := capture(t, f.m)

	// The head expires while the tail stays, so the live slice is resliced and
	// appended to, never edited under the capture.
	for id := uint64(100); id < 120; id++ {
		require.NoError(t, f.copy(7, id).Err())
	}
	f.tick(119)
	require.Len(t, f.m.state.CopyKeys, 20, "the first 40 keys expired")
	for id := uint64(200); id < 220; id++ {
		require.NoError(t, f.copy(7, id).Err())
	}
	require.Len(t, f.m.state.CopyKeys, 40)
	require.EqualValues(t, 100, f.m.state.CopyKeys[0].DeadLetter)

	got, _, legacy, err := encode()
	require.NoError(t, err)
	require.False(t, legacy)
	require.Equal(t, want, got)
}

func TestEstimatedSnapshotBytesCoversCopyKeysAtTheCaps(t *testing.T) {
	m, _ := dedupMachine(t, MachineVersionPublishDedup)
	m.state.DedupTick = math.MaxUint64
	m.state.DedupHorizon = math.MaxInt64
	m.state.CopyKeys = make([]CopyKey, maxCopyKeys)
	for i := range m.state.CopyKeys {
		m.state.CopyKeys[i] = CopyKey{Source: math.MaxUint64 - uint64(i), DeadLetter: math.MaxUint64 - 3*uint64(i),
			Queue: math.MaxUint64 - QueueID(i), Touched: math.MaxUint64}
	}
	with, _, _ := capture(t, m)
	estimate := m.EstimatedSnapshotBytes()
	require.GreaterOrEqual(t, estimate, uint64(len(with)), "the estimate is an upper bound")
	require.Less(t, estimate, 2*uint64(len(with)), "and not a wild one")
}

type modelKey struct{ source, id uint64 }

// A model of the copy-key rules, checked against the machine and against a
// replica restored from a snapshot partway through.
func TestCopyKeysAgainstModel(t *testing.T) {
	rng := rand.New(rand.NewPCG(7, 11))
	a := newCopyFix(t, MachineVersionPublishDedup)
	b := (*copyFix)(nil)

	keys := map[modelKey]uint64{}
	live := map[modelKey]bool{}
	waiting := map[modelKey]bool{}
	stored, tick := 0, uint64(0)
	copied := func(k modelKey) bool { _, ok := keys[k]; return ok || live[k] || waiting[k] }
	both := func(f func(*copyFix)) {
		f(a)
		if b != nil {
			f(b)
		}
	}
	same := func(run func(f *copyFix) QueueResponse) {
		ra := run(a)
		if b != nil {
			require.Equal(t, ra, run(b), "a restored replica answers alike")
		}
		require.NoError(t, ra.Err())
	}

	for step := 0; step < 4000; step++ {
		source := uint64(7 + rng.IntN(2))
		id := uint64(1 + rng.IntN(60))
		switch op := rng.IntN(20); {
		case op < 8:
			k := modelKey{source, id}
			if !copied(k) {
				stored++
				keys[k] = tick
			}
			same(func(f *copyFix) QueueResponse { return f.copy(source, id) })
		case op < 12:
			ids := make([]uint64, 1+rng.IntN(4))
			for i := range ids {
				ids[i] = uint64(1 + rng.IntN(60))
				if k := (modelKey{source, ids[i]}); !copied(k) {
					stored++
					keys[k] = tick
				}
			}
			same(func(f *copyFix) QueueResponse { return f.copyBatch(source, ids...) })
		case op < 17:
			k := modelKey{borrowCustodian, id}
			switch {
			case live[k] || waiting[k]:
			case copied(k):
				waiting[k] = true
			default:
				stored++
				live[k] = true
				keys[k] = tick
			}
			same(func(f *copyFix) QueueResponse { return f.borrow(borrowDLQ, f.env(borrowDLQ, id)) })
		default:
			tick++
			for k, touched := range keys {
				if tick-touched >= copyKeyTTLTicks {
					delete(keys, k)
				}
			}
			both(func(f *copyFix) { f.tick(1) })
		}
		if step == 1500 {
			state, refs, _ := capture(t, a.m)
			restored := &Machine{}
			require.NoError(t, restored.RestoreRefs(state, refs, nil))
			b = &copyFix{&borrowFix{t: t, m: restored, inc: a.inc, sess: a.sess}}
		}
		if step%250 == 0 {
			requireCopyState(t, a.m)
			requireBorrowState(t, a.m)
		}
	}

	require.Equal(t, stored, a.depth(), "the machine stored exactly what the model did")
	require.Len(t, a.m.state.CopyKeys, len(keys))
	for k := range keys {
		require.True(t, a.hasKey(k.source, k.id), "%v", k)
	}
	require.Len(t, outbox(a.m), len(waiting))
	requireCopyState(t, a.m)
	requireBorrowState(t, a.m)
	requireCopyState(t, b.m)
	left, _, _ := capture(t, a.m)
	right, _, _ := capture(t, b.m)
	require.Equal(t, left, right, "the restored replica is byte-identical")
}
