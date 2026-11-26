package clusterqueue

import (
	"bytes"
	"encoding/binary"
	"encoding/hex"
	"fmt"
	"math"
	"math/bits"
	"math/rand/v2"
	"testing"
	"unsafe"

	"github.com/stretchr/testify/require"
)

func eid(n uint64) EnqueuerID { return EnqueuerID{1, n} }

func tagOf(n, seq uint64, ms int64) PublishTag { return PublishTag{ID: eid(n), Seq: seq, T: ms} }

// dedupMachine is a machine at version with one queue, which has the given incarnation.
func dedupMachine(t *testing.T, version uint8) (*Machine, QueueID) {
	t.Helper()
	m := &Machine{}
	incarnation := apply(t, m, QueueCommand{Kind: DeclareQueue, Queue: queueName}).Queue.Incarnation
	if version != 0 {
		toVersion(t, m, version)
	}
	return m, incarnation
}

func dedupRecords(seq uint64, n int) []PublishRecord {
	records := make([]PublishRecord, n)
	for i := range records {
		records[i].Body = fmt.Appendf(nil, "m%d", seq+uint64(i))
	}
	return records
}

func taggedCommand(t *testing.T, incarnation QueueID, tag PublishTag, n int) []byte {
	t.Helper()
	var data []byte
	var err error
	if n == 1 {
		data, err = EncodeTaggedPublishCommand(queueName, incarnation, dedupRecords(tag.Seq, 1)[0], tag)
	} else {
		data, err = EncodeTaggedPublishBatchRecords(queueName, incarnation, dedupRecords(tag.Seq, n), tag)
	}
	require.NoError(t, err)
	return data
}

func applyTagged(t *testing.T, m *Machine, incarnation QueueID, tag PublishTag, n int) QueueResponse {
	t.Helper()
	return mustDecode(t, m.Apply(taggedCommand(t, incarnation, tag, n)))
}

func fenceOf(t *testing.T, m *Machine, tag PublishTag) QueueResponse {
	t.Helper()
	data, err := EncodeFencePublishes(queueName, tag)
	require.NoError(t, err)
	return mustDecode(t, m.Apply(data))
}

func fenceTag(n, seq uint64, ms int64, count uint8) PublishTag {
	tag := tagOf(n, seq, ms)
	tag.N = count
	return tag
}

func expireTick(t *testing.T, m *Machine, deadline int64) {
	t.Helper()
	data, err := EncodeCommand(QueueCommand{Kind: ExpireSessions, Deadline: deadline})
	require.NoError(t, err)
	require.NoError(t, mustDecode(t, m.Apply(data)).Err())
}

func bodies(m *Machine) []string {
	var out []string
	if q := m.state.Queues[queueName]; q != nil {
		for _, message := range q.Ready {
			out = append(out, string(message.Body))
		}
	}
	return out
}

func classifyAt(m *Machine, id, seq uint64) seqClass {
	e := m.state.enqueuers[eid(id)]
	return e.classify(seq, dedupWindowFor(m.state.Version))
}

func storedBits(e enqueuerState) int {
	n := 0
	for _, w := range e.Stored {
		n += bits.OnesCount64(w)
	}
	return n
}

func TestTaggedPublishDedupesLateCopy(t *testing.T) {
	m, inc := dedupMachine(t, MachineVersionPublishDedup)
	batch := taggedCommand(t, inc, tagOf(1, 1, 100), 5)
	first := mustDecode(t, m.Apply(batch))
	require.NoError(t, first.Err())
	require.EqualValues(t, 5, first.Count)
	require.Len(t, bodies(m), 5)

	late := mustDecode(t, m.Apply(batch))
	require.NoError(t, late.Err())
	require.EqualValues(t, 5, late.Count, "a duplicate counts as accepted")
	require.Equal(t, []string{"m1", "m2", "m3", "m4", "m5"}, bodies(m), "the late copy stored nothing")

	single := taggedCommand(t, inc, tagOf(1, 6, 100), 1)
	reply := mustDecode(t, m.Apply(single))
	require.NoError(t, reply.Err())
	require.NotZero(t, reply.Result.MessageID)
	again := mustDecode(t, m.Apply(single))
	require.NoError(t, again.Err())
	require.EqualValues(t, 1, again.Count)
	require.Len(t, bodies(m), 6)

	overlap := applyTagged(t, m, inc, tagOf(1, 4, 100), 5)
	require.NoError(t, overlap.Err())
	require.EqualValues(t, 5, overlap.Count)
	require.Equal(t, []string{"m1", "m2", "m3", "m4", "m5", "m6", "m7", "m8"}, bodies(m), "only 7 and 8 were new")
	require.Equal(t, 8, storedBits(m.state.enqueuers[eid(1)]))

	other := applyTagged(t, m, inc, tagOf(2, 1, 100), 2)
	require.EqualValues(t, 2, other.Count)
	require.Len(t, bodies(m), 10, "another enqueuer has its own window")
}

func TestTaggedBatchPartialCapacityKeepsBitsClear(t *testing.T) {
	m, inc := dedupMachine(t, MachineVersionPublishDedup)
	real := m.state.messages
	const k = 3
	m.state.messages = m.state.messageCap() - k
	reply := applyTagged(t, m, inc, tagOf(1, 10, 100), 6)
	require.ErrorIs(t, reply.Err(), ErrCapacity)
	require.EqualValues(t, k, reply.Count)
	m.state.messages = real + k

	e := m.state.enqueuers[eid(1)]
	require.Equal(t, k, storedBits(e))
	for i := range 6 {
		want := seqNew
		if i < k {
			want = seqStored
		}
		require.Equal(t, want, e.classify(10+uint64(i), dedupWindowV4), "sequence %d", 10+i)
	}

	fresh := applyTagged(t, m, inc, tagOf(1, 16, 101), 3)
	require.NoError(t, fresh.Err())
	require.EqualValues(t, 3, fresh.Count)
	require.Equal(t, []string{"m10", "m11", "m12", "m16", "m17", "m18"}, bodies(m), "the refused suffix gets fresh sequences and is stored once")

	m2, inc2 := dedupMachine(t, MachineVersionPublishDedup)
	m2.state.messages = m2.state.messageCap()
	refused := applyTagged(t, m2, inc2, tagOf(1, 1, 100), 1)
	require.ErrorIs(t, refused.Err(), ErrCapacity)
	require.Empty(t, m2.state.enqueuers, "a refused publish leaves no record")
}

func TestFenceReportsStoredAndBlocksLateCopy(t *testing.T) {
	m, inc := dedupMachine(t, MachineVersionPublishDedup)
	fence := fenceOf(t, m, fenceTag(1, 1, 100, 4))
	require.NoError(t, fence.Err())
	require.Zero(t, fence.Stored, "nothing was stored before the fence")
	e := m.state.enqueuers[eid(1)]
	require.Zero(t, storedBits(e))
	require.EqualValues(t, 4, bits.OnesCount64(e.Seen[0]))

	late := applyTagged(t, m, inc, tagOf(1, 1, 100), 4)
	require.ErrorIs(t, late.Err(), ErrStaleSequence, "the fenced batch stops at its first record")
	require.Zero(t, late.Count)
	lateSingle := applyTagged(t, m, inc, tagOf(1, 2, 100), 1)
	require.ErrorIs(t, lateSingle.Err(), ErrStaleSequence)
	require.Empty(t, bodies(m))
	require.NoError(t, applyTagged(t, m, inc, tagOf(1, 5, 101), 2).Err())
	require.Len(t, bodies(m), 2, "fresh sequences are unaffected")

	replay := fenceOf(t, m, fenceTag(1, 1, 100, 4))
	require.NoError(t, replay.Err())
	require.Equal(t, fence.Stored, replay.Stored, "a replayed fence gives the same answer")

	// A fence after the apply sees every sequence stored.
	m2, inc2 := dedupMachine(t, MachineVersionPublishDedup)
	require.NoError(t, applyTagged(t, m2, inc2, tagOf(1, 1, 100), 4).Err())
	after := fenceOf(t, m2, fenceTag(1, 1, 100, 4))
	require.NoError(t, after.Err())
	require.EqualValues(t, 0b1111, after.Stored)
	require.Equal(t, after, fenceOf(t, m2, fenceTag(1, 1, 100, 4)))

	// A fence over a partly applied attempt reports the prefix and blocks the rest.
	m3, inc3 := dedupMachine(t, MachineVersionPublishDedup)
	require.NoError(t, applyTagged(t, m3, inc3, tagOf(1, 1, 100), 3).Err())
	partial := fenceOf(t, m3, fenceTag(1, 1, 100, 5))
	require.EqualValues(t, 0b00111, partial.Stored)
	blocked := applyTagged(t, m3, inc3, tagOf(1, 4, 100), 2)
	require.ErrorIs(t, blocked.Err(), ErrStaleSequence)
	require.Len(t, bodies(m3), 3)

	// A fence over the last sequence of a different size is independent.
	wide := fenceOf(t, m3, fenceTag(1, 1, 100, 64))
	require.NoError(t, wide.Err())
	require.EqualValues(t, 0b00111, wide.Stored)
}

func TestFenceAbsentRecordRespectsHorizon(t *testing.T) {
	m, _ := dedupMachine(t, MachineVersionPublishDedup)
	m.state.DedupHorizon = 100
	before := stateImage(t, m)
	for _, ms := range []int64{100, 99, 0, -5} {
		reply := fenceOf(t, m, fenceTag(1, 1, ms, 2))
		require.ErrorIs(t, reply.Err(), ErrStaleSequence, "T %d", ms)
		require.Equal(t, before, stateImage(t, m), "an unknown answer changes nothing (T %d)", ms)
	}
	reply := fenceOf(t, m, fenceTag(1, 1, 101, 2))
	require.NoError(t, reply.Err())
	require.Zero(t, reply.Stored)
	require.Contains(t, m.state.enqueuers, eid(1), "an answered fence leaves a record")

	known := fenceOf(t, m, fenceTag(1, 1, 50, 2))
	require.NoError(t, known.Err(), "a present record answers its marked sequences whatever T the fence carries")
	require.EqualValues(t, 101, m.state.enqueuers[eid(1)].LastT, "LastT only grows")
}

// A record vouches for the sequences it never marked only above the horizon it
// was created at, and that horizon stays fixed while DedupHorizon moves on.
func TestFenceRecordHorizon(t *testing.T) {
	m, inc := dedupMachine(t, MachineVersionCrossLend)
	require.NoError(t, applyTagged(t, m, inc, tagOf(9, 1, 200), 1).Err())
	toVersion(t, m, MachineVersionPublishDedup)
	require.NoError(t, applyTagged(t, m, inc, tagOf(1, 1, 150), 2).Err())
	require.EqualValues(t, 200, m.state.enqueuers[eid(1)].Horizon, "a publish creates the record at the horizon")

	stored := fenceOf(t, m, fenceTag(1, 1, 150, 2))
	require.NoError(t, stored.Err(), "marked sequences answer at any T")
	require.EqualValues(t, 0b11, stored.Stored)
	later := fenceOf(t, m, fenceTag(1, 3, 201, 2))
	require.NoError(t, later.Err(), "an attempt above the record's horizon is answered")
	require.Zero(t, later.Stored)
	require.Equal(t, later, fenceOf(t, m, fenceTag(1, 3, 201, 2)), "a replayed fence gives the same answer")

	before := stateImage(t, m)
	for _, tag := range []PublishTag{fenceTag(1, 5, 200, 1), fenceTag(1, 5, 120, 3), fenceTag(1, 6, 150, 1)} {
		require.ErrorIs(t, fenceOf(t, m, tag).Err(), ErrStaleSequence, "%+v: an unmarked sequence at or below the record's horizon", tag)
		require.Equal(t, before, stateImage(t, m), "an unknown answer changes nothing (%+v)", tag)
	}
	require.NoError(t, applyTagged(t, m, inc, tagOf(1, 5, 120), 1).Err(), "the unknown answer fenced nothing")
	require.Contains(t, bodies(m), "m5")

	// A fence creates its record at the horizon too.
	require.NoError(t, fenceOf(t, m, fenceTag(2, 4, 201, 1)).Err())
	require.EqualValues(t, 200, m.state.enqueuers[eid(2)].Horizon)
	require.ErrorIs(t, fenceOf(t, m, fenceTag(2, 5, 200, 1)).Err(), ErrStaleSequence)

	// DedupHorizon rising later does not reach a record created below it.
	m2, inc2 := dedupMachine(t, MachineVersionPublishDedup)
	require.NoError(t, applyTagged(t, m2, inc2, tagOf(1, 1, 100), 1).Err())
	require.NoError(t, fenceOf(t, m2, fenceTag(3, 1, 10_000, 1)).Err())
	for range enqueuerTTLTicks - 1 {
		expireTick(t, m2, 1)
	}
	require.NoError(t, applyTagged(t, m2, inc2, tagOf(1, 2, 101), 1).Err())
	expireTick(t, m2, 1)
	require.NotContains(t, m2.state.enqueuers, eid(3))
	require.EqualValues(t, 10_000, m2.state.DedupHorizon)
	answered := fenceOf(t, m2, fenceTag(1, 3, 500, 1))
	require.NoError(t, answered.Err(), "T below DedupHorizon but above the record's horizon")
	require.Zero(t, answered.Stored)
	require.Zero(t, m2.state.enqueuers[eid(1)].Horizon)

	// The record's horizon survives a snapshot.
	state, refs, _ := capture(t, m)
	restored := &Machine{}
	require.NoError(t, restored.RestoreRefs(state, refs, nil))
	require.Equal(t, m.state.enqueuers, restored.state.enqueuers)
	require.ErrorIs(t, fenceOf(t, restored, fenceTag(1, 7, 200, 1)).Err(), ErrStaleSequence)
}

func TestDedupWindowStaleAndFloor(t *testing.T) {
	m, inc := dedupMachine(t, MachineVersionPublishDedup)
	require.NoError(t, applyTagged(t, m, inc, tagOf(1, 10, 1), 1).Err())
	below := applyTagged(t, m, inc, tagOf(1, 9, 1), 1)
	require.ErrorIs(t, below.Err(), ErrStaleSequence, "below the floor")
	require.Len(t, bodies(m), 1)

	m2, inc2 := dedupMachine(t, MachineVersionPublishDedup)
	require.NoError(t, applyTagged(t, m2, inc2, tagOf(1, 1, 1), 64).Err())
	require.NoError(t, applyTagged(t, m2, inc2, tagOf(1, 65, 1), 64).Err())
	e := m2.state.enqueuers[eid(1)]
	require.EqualValues(t, 128, e.High)
	require.Equal(t, seqStored, e.classify(1, dedupWindowV4), "127 behind High is still in the window")
	require.NoError(t, applyTagged(t, m2, inc2, tagOf(1, 129, 1), 1).Err())
	require.Equal(t, seqStale, classifyAt(m2, 1, 1), "128 behind High is stale")
	stale := applyTagged(t, m2, inc2, tagOf(1, 1, 1), 2)
	require.ErrorIs(t, stale.Err(), ErrStaleSequence)
	require.Zero(t, stale.Count)
	require.Len(t, bodies(m2), 129)
	fence := fenceOf(t, m2, fenceTag(1, 1, 1, 2))
	require.ErrorIs(t, fence.Err(), ErrStaleSequence, "a fence over a stale sequence changes nothing")

	m3, inc3 := dedupMachine(t, MachineVersionPublishDedup)
	require.NoError(t, applyTagged(t, m3, inc3, tagOf(1, 5, 1), 1).Err())
	require.NoError(t, applyTagged(t, m3, inc3, tagOf(1, 200, 1), 1).Err())
	jumped := m3.state.enqueuers[eid(1)]
	require.EqualValues(t, 200, jumped.High)
	require.Equal(t, [dedupWords]uint64{1}, jumped.Seen, "a jump of 128 or more clears the bitmaps")
	require.Equal(t, jumped.Seen, jumped.Stored)
	require.Equal(t, seqStale, jumped.classify(5, dedupWindowV4))
	require.Equal(t, seqOpen, jumped.classify(199, dedupWindowV4), "an unseen sequence inside the window stays open")
	require.NoError(t, applyTagged(t, m3, inc3, tagOf(1, 199, 1), 1).Err(), "an open sequence can still be stored")
	require.Equal(t, seqStored, classifyAt(m3, 1, 199))
}

func TestEnqueuerWindowMatchesModel(t *testing.T) {
	type mark struct{ seen, stored bool }
	for _, window := range []uint64{dedupWindowV4, dedupWindow} {
		rng := rand.New(rand.NewPCG(7, 11+window))
		for run := range 300 {
			floor := 1 + rng.Uint64N(2000)
			e := enqueuerState{Floor: floor, High: floor - 1}
			model := map[uint64]mark{}
			for range 400 {
				var s uint64
				switch rng.IntN(4) {
				case 0:
					s = e.High + 1 + rng.Uint64N(3)
				case 1:
					s = e.High + rng.Uint64N(window+window/4)
				default:
					s = e.High - min(e.High, rng.Uint64N(window+window/8))
				}
				class := e.classify(s, window)
				var want seqClass
				switch {
				case s < e.Floor || s <= e.High && e.High-s >= window:
					want = seqStale
				case s > e.High:
					want = seqNew
				case model[s].stored:
					want = seqStored
				case model[s].seen:
					want = seqFenced
				default:
					want = seqOpen
				}
				require.Equal(t, want, class, "window %d run %d sequence %d high %d", window, run, s, e.High)
				if class == seqNew || class == seqOpen {
					stored := rng.IntN(2) == 0
					e.mark(s, stored, window)
					model[s] = mark{seen: true, stored: stored}
				}
				allowed := windowMask(e.Floor, e.High, window)
				for w := range e.Seen {
					require.Zero(t, e.Stored[w]&^e.Seen[w], "stored implies seen")
					require.Zero(t, e.Seen[w]&^allowed[w], "no bit below the floor or past the window")
				}
			}
		}
		for _, k := range []uint64{1, 63, 64, 65, 127, 128, 129, 1023, 1024, 1025, 1 << 40} {
			w := [dedupWords]uint64{}
			for i := range int(window / 64) {
				w[i] = math.MaxUint64
			}
			w2 := w
			shiftWindow(&w, &w2, k, int(window/64))
			ones := 0
			for _, word := range w {
				ones += bits.OnesCount64(word)
			}
			require.Equal(t, max(0, int(window)-int(min(k, window))), ones, "window %d shift %d", window, k)
			require.Equal(t, w, w2)
		}
	}
}

func TestEnqueuerCapGoesUntracked(t *testing.T) {
	m, inc := dedupMachine(t, MachineVersionPublishDedup)
	for i := range uint64(maxEnqueuers) {
		require.NoError(t, applyTagged(t, m, inc, tagOf(i, 1, 10), 1).Err())
	}
	require.Len(t, m.state.enqueuers, maxEnqueuers)
	require.Zero(t, m.state.DedupHorizon)

	extra := tagOf(maxEnqueuers, 1, 77)
	require.NoError(t, applyTagged(t, m, inc, extra, 1).Err())
	require.Len(t, m.state.enqueuers, maxEnqueuers, "the 16,385th enqueuer is not tracked")
	require.Len(t, bodies(m), maxEnqueuers+1, "it still stored its message, as an untagged publish does")
	require.EqualValues(t, 77, m.state.DedupHorizon)
	require.NoError(t, applyTagged(t, m, inc, extra, 1).Err())
	require.Len(t, bodies(m), maxEnqueuers+2, "untracked means a resend duplicates")

	unknown := fenceOf(t, m, fenceTag(maxEnqueuers, 1, 77, 1))
	require.ErrorIs(t, unknown.Err(), ErrStaleSequence, "the fence for an untracked publish answers unknown")

	dup := applyTagged(t, m, inc, tagOf(5, 1, 10), 1)
	require.EqualValues(t, 1, dup.Count, "a tracked enqueuer is still deduped at the cap")
	require.Len(t, bodies(m), maxEnqueuers+2)

	for i := range uint64(fenceSlack) {
		require.NoError(t, fenceOf(t, m, fenceTag(maxEnqueuers+1+i, 1, 1000, 1)).Err(), "fence %d", i)
	}
	require.Len(t, m.state.enqueuers, maxEnqueuers+fenceSlack)
	require.ErrorIs(t, fenceOf(t, m, fenceTag(maxEnqueuers+fenceSlack+1, 1, 1000, 1)).Err(), ErrStaleSequence,
		"fences stop at cap + 1,024")
	require.NoError(t, fenceOf(t, m, fenceTag(5, 1, 1000, 1)).Err(), "an existing record still answers")
}

func TestExpireSessionsSweepsEnqueuers(t *testing.T) {
	m, _ := dedupMachine(t, MachineVersionPublishDedup)
	require.NoError(t, fenceOf(t, m, fenceTag(1, 1, 500, 2)).Err())
	for tick := 1; tick < enqueuerTTLTicks; tick++ {
		expireTick(t, m, int64(tick))
		require.Contains(t, m.state.enqueuers, eid(1), "tick %d", tick)
	}
	require.Zero(t, m.state.DedupHorizon)
	expireTick(t, m, 24)
	require.EqualValues(t, enqueuerTTLTicks, m.state.DedupTick)
	require.Empty(t, m.state.enqueuers, "48 ticks without use drop the record")
	require.EqualValues(t, 500, m.state.DedupHorizon, "the horizon takes the record's LastT")
	require.ErrorIs(t, fenceOf(t, m, fenceTag(1, 1, 500, 2)).Err(), ErrStaleSequence)
	require.NoError(t, fenceOf(t, m, fenceTag(1, 1, 501, 2)).Err())

	// Use refreshes the record, and the horizon is the maximum over what is dropped.
	m2, _ := dedupMachine(t, MachineVersionPublishDedup)
	require.NoError(t, fenceOf(t, m2, fenceTag(1, 1, 100, 1)).Err())
	require.NoError(t, fenceOf(t, m2, fenceTag(2, 1, 900, 1)).Err())
	require.NoError(t, fenceOf(t, m2, fenceTag(3, 1, 300, 1)).Err())
	for range 20 {
		expireTick(t, m2, 1)
	}
	require.NoError(t, fenceOf(t, m2, fenceTag(3, 2, 301, 1)).Err())
	for range enqueuerTTLTicks - 20 {
		expireTick(t, m2, 1)
	}
	require.Len(t, m2.state.enqueuers, 1, "enqueuer 3 was used at tick 20")
	require.Contains(t, m2.state.enqueuers, eid(3))
	require.EqualValues(t, 900, m2.state.DedupHorizon)
	for range 19 {
		expireTick(t, m2, 1)
	}
	require.Contains(t, m2.state.enqueuers, eid(3), "47 ticks after its last use")
	expireTick(t, m2, 1)
	require.Empty(t, m2.state.enqueuers)
	require.EqualValues(t, 900, m2.state.DedupHorizon, "300 and 301 are below 900")

	// Ticks ignore the Deadline: a backwards or far-future clock changes nothing.
	m3, _ := dedupMachine(t, MachineVersionPublishDedup)
	require.NoError(t, fenceOf(t, m3, fenceTag(1, 1, 5, 1)).Err())
	for i := range enqueuerTTLTicks - 1 {
		expireTick(t, m3, []int64{math.MaxInt64, 1, math.MaxInt64 / 2}[i%3])
	}
	require.Contains(t, m3.state.enqueuers, eid(1))

	// At 3/4 of the cap the TTL drops to 36 ticks.
	pressured := func(records int) *Machine {
		m, _ := dedupMachine(t, MachineVersionPublishDedup)
		for i := range uint64(records) {
			require.NoError(t, fenceOf(t, m, fenceTag(i, 1, 10, 1)).Err())
		}
		return m
	}
	hot := pressured(pressuredEnqueuers)
	for range enqueuerTTLTicksPressured - 1 {
		expireTick(t, hot, 1)
	}
	require.Len(t, hot.state.enqueuers, pressuredEnqueuers)
	expireTick(t, hot, 1)
	require.Empty(t, hot.state.enqueuers, "36 ticks at >= 12,288 records")
	require.EqualValues(t, 10, hot.state.DedupHorizon)
	cool := pressured(pressuredEnqueuers - 1)
	for range enqueuerTTLTicksPressured {
		expireTick(t, cool, 1)
	}
	require.Len(t, cool.state.enqueuers, pressuredEnqueuers-1, "one record short of 3/4 keeps 48 ticks")

	// Below version 4 a tick is not counted and nothing is kept: V3 bytes do not change.
	for _, version := range []uint8{0, MachineVersionIndexed, MachineVersionRefMove, MachineVersionCrossLend} {
		m, _ := dedupMachine(t, version)
		before := stateImage(t, m)
		for range 30 {
			expireTick(t, m, 5)
		}
		require.Zero(t, m.state.DedupTick, "version %d", version)
		require.Equal(t, before, stateImage(t, m), "version %d", version)
	}
}

func TestLateCopyAfterClockJumpStaysDeduped(t *testing.T) {
	m, inc := dedupMachine(t, MachineVersionPublishDedup)
	require.NoError(t, fenceOf(t, m, fenceTag(1, 1, 100, 4)).Err())
	const hour = int64(3600e9)
	expireTick(t, m, 1_000_000_000_000_000_000+hour)
	expireTick(t, m, 1_000_000_000_000_000_000+2*hour)
	late := applyTagged(t, m, inc, tagOf(1, 1, 100), 4)
	require.ErrorIs(t, late.Err(), ErrStaleSequence)
	require.Empty(t, bodies(m), "the late copy stored nothing after the leader's clock jumped")
	require.Contains(t, m.state.enqueuers, eid(1))

	// A clock that stops forever does not freeze expiry either.
	for range enqueuerTTLTicks {
		expireTick(t, m, 1)
	}
	require.Empty(t, m.state.enqueuers)
}

// The fastest legal tick rate is one ExpireSessions per node per 5 s, with at
// most four voters. A fenced record has to outlive the 38 s in which a late copy
// can still enter a log: peer auth freshness, the handler bound and clock skew.
func TestEnqueuerTTLOutlivesLateCopyAtFastestTickRate(t *testing.T) {
	const (
		interval = 5.0  // seconds between one node's ExpireSessions proposals
		lateCopy = 38.0 // seconds a copy can still enter a log after its fence
	)
	for nodes := 1; nodes <= 4; nodes++ {
		step := interval / float64(nodes)
		for _, records := range []int{1, pressuredEnqueuers} {
			m, _ := dedupMachine(t, MachineVersionPublishDedup)
			for i := range uint64(records) {
				require.NoError(t, fenceOf(t, m, fenceTag(i, 1, 10, 1)).Err())
			}
			var gone float64
			for tick := 1; tick <= 3*enqueuerTTLTicks; tick++ {
				expireTick(t, m, 1)
				if _, ok := m.state.enqueuers[eid(0)]; !ok {
					gone = float64(tick) * step
					break
				}
			}
			require.NotZero(t, gone, "nodes %d records %d", nodes, records)
			require.GreaterOrEqual(t, gone, lateCopy, "nodes %d records %d: dropped after %.1f s", nodes, records, gone)
		}
	}
}

func TestTaggedBelowVersion4Untracked(t *testing.T) {
	for _, version := range []uint8{0, MachineVersionIndexed, MachineVersionRefMove, MachineVersionCrossLend} {
		tagged, inc := dedupMachine(t, version)
		plain, plainInc := dedupMachine(t, version)
		batch := taggedCommand(t, inc, tagOf(1, 1, 400), 3)
		require.NoError(t, mustDecode(t, tagged.Apply(batch)).Err())
		require.NoError(t, mustDecode(t, tagged.Apply(batch)).Err(), "untracked: a resend stores again")
		single := taggedCommand(t, inc, tagOf(2, 1, 300), 1)
		require.NoError(t, mustDecode(t, tagged.Apply(single)).Err())
		for range 2 {
			data, err := EncodePublishBatchRecords(queueName, plainInc, dedupRecords(1, 3))
			require.NoError(t, err)
			require.NoError(t, mustDecode(t, plain.Apply(data)).Err())
		}
		data, err := EncodePublishCommand(queueName, plainInc, dedupRecords(1, 1)[0])
		require.NoError(t, err)
		require.NoError(t, mustDecode(t, plain.Apply(data)).Err())

		require.Len(t, bodies(tagged), 7, "version %d", version)
		require.Empty(t, tagged.state.enqueuers)
		require.EqualValues(t, 400, tagged.state.DedupHorizon, "the horizon takes the largest T (version %d)", version)
		require.Zero(t, plain.state.DedupHorizon)
		tagged.state.DedupHorizon = 0
		require.Equal(t, stateImage(t, plain), stateImage(t, tagged), "tagged equals untagged apart from the horizon (version %d)", version)

		before := stateImage(t, plain)
		require.ErrorIs(t, fenceOf(t, plain, fenceTag(1, 1, 5, 1)).Err(), ErrInvalidCommand, "version %d", version)
		require.Equal(t, before, stateImage(t, plain))
		for _, name := range []string{"DedupTick", "DedupHorizon", "Enqueuers", "CopyKeys"} {
			require.NotContains(t, string(stateImage(t, plain)), name, "an untagged state encodes no %s (version %d)", name, version)
		}
	}
}

func TestUpgradeMachineReachesVersionFourFromEveryVersion(t *testing.T) {
	data, err := EncodeUpgradeMachine(MachineVersionPublishDedup)
	require.NoError(t, err)
	for _, from := range []uint8{0, MachineVersionIndexed, MachineVersionRefMove, MachineVersionCrossLend, MachineVersionPublishDedup} {
		m := &Machine{}
		m.state.Version = from
		require.NoError(t, mustDecode(t, m.Apply(data)).Err(), "from %d", from)
		require.EqualValues(t, MachineVersionPublishDedup, m.MachineVersion(), "from %d", from)
	}
	m := &Machine{}
	m.state.Version = MachineVersionPublishDedup
	lower, err := EncodeUpgradeMachine(MachineVersionCrossLend)
	require.NoError(t, err)
	require.NoError(t, mustDecode(t, m.Apply(lower)).Err())
	require.EqualValues(t, MachineVersionPublishDedup, m.MachineVersion(), "an older upgrade never lowers version 4")
}

// The upgrade window: a publish applied untracked at version 3 is later fenced at version 4.
func TestFenceAfterUpgradeSeesUntrackedPublishAsUnknown(t *testing.T) {
	m, inc := dedupMachine(t, MachineVersionCrossLend)
	require.NoError(t, applyTagged(t, m, inc, tagOf(1, 1, 250), 3).Err())
	toVersion(t, m, MachineVersionPublishDedup)
	require.ErrorIs(t, fenceOf(t, m, fenceTag(1, 1, 250, 3)).Err(), ErrStaleSequence)
	require.NoError(t, fenceOf(t, m, fenceTag(1, 1, 251, 3)).Err(), "a later attempt is unaffected")
}

func TestUntaggedEncodersByteIdentical(t *testing.T) {
	// Golden bytes of the four existing encoders, captured from the original encoders.
	golden := map[string]string{
		"single":      "0100000031000000087b224b696e64223a392c225175657565223a222f696e746567726174696f6e222c22496e6361726e6174696f6e223a377d70726568656c6c6f",
		"batch":       "01000000320000001c7b224b696e64223a31362c225175657565223a222f696e746567726174696f6e222c22496e6361726e6174696f6e223a377d0000000870726568656c6c6f00000005776f726c6400000003703221",
		"zero":        "0100000021000000017b224b696e64223a392c225175657565223a222f696e746567726174696f6e227d78",
		"ownedSingle": "0100000031000000087b224b696e64223a392c225175657565223a222f696e746567726174696f6e222c22496e6361726e6174696f6e223a377d70726568656c6c6f",
		"ownedBatch":  "01000000320000001c7b224b696e64223a31362c225175657565223a222f696e746567726174696f6e222c22496e6361726e6174696f6e223a377d0000000870726568656c6c6f00000005776f726c6400000003703221",
	}
	record := PublishRecord{Prefix: []byte("pre"), Body: []byte("hello")}
	records := []PublishRecord{record, {Body: []byte("world")}, {Prefix: []byte("p2"), Body: []byte("!")}}
	single, err := EncodePublishCommand(queueName, 7, record)
	require.NoError(t, err)
	batch, err := EncodePublishBatchRecords(queueName, 7, records)
	require.NoError(t, err)
	zero, err := EncodePublishCommand(queueName, 0, PublishRecord{Body: []byte("x")})
	require.NoError(t, err)
	ownedSingle, err := EncodeOwnedPublishCommand(queueName, 7, record)
	require.NoError(t, err)
	ownedBatch, err := EncodeOwnedPublishBatchRecords(queueName, 7, records)
	require.NoError(t, err)
	for name, got := range map[string][]byte{"single": single, "batch": batch, "zero": zero,
		"ownedSingle": ownedSingle.Command(), "ownedBatch": ownedBatch.Command()} {
		require.Equal(t, golden[name], hex.EncodeToString(got), name)
	}

	// An untagged call through the tagged encoders is the same bytes, and a tagged
	// command keeps the kind prefix that the pressure classifiers match.
	viaTagged, err := EncodeTaggedPublishBatchRecords(queueName, 7, records, PublishTag{})
	require.NoError(t, err)
	require.Equal(t, batch, viaTagged)
	tag := PublishTag{ID: EnqueuerID{3, 4}, Seq: 5, T: 6}
	tagged, err := EncodeTaggedPublishCommand(queueName, 7, record, tag)
	require.NoError(t, err)
	require.True(t, bytes.HasPrefix(tagged[framePrefix:], []byte(`{"Kind":9,`)))
	require.Contains(t, string(tagged), `,"PT":{"I":[3,4],"S":5,"T":6}}`)
	taggedBatch, err := EncodeTaggedPublishBatchRecords(queueName, 7, records, tag)
	require.NoError(t, err)
	require.True(t, bytes.HasPrefix(taggedBatch[framePrefix:], []byte(`{"Kind":16,`)))
	require.Contains(t, string(taggedBatch), `"PT":{"I":[3,4],"S":5,"T":6}}`)
	ownedTagged, err := EncodeOwnedTaggedPublishCommand(queueName, 7, record, tag)
	require.NoError(t, err)
	require.Equal(t, tagged, ownedTagged.Command())
	ownedTaggedBatch, err := EncodeOwnedTaggedPublishBatchRecords(queueName, 7, records, tag)
	require.NoError(t, err)
	require.Equal(t, taggedBatch, ownedTaggedBatch.Command())
	fence, err := EncodeFencePublishes(queueName, PublishTag{ID: EnqueuerID{3, 4}, Seq: 5, T: 6, N: 2})
	require.NoError(t, err)
	require.Equal(t, `{"Kind":28,"Queue":"/integration","PT":{"I":[3,4],"S":5,"T":6,"N":2}}`, string(fence[framePrefix:]))
	decoded, err := DecodeCommand(fence)
	require.NoError(t, err)
	require.Equal(t, PublishTag{ID: EnqueuerID{3, 4}, Seq: 5, T: 6, N: 2}, decoded.PublisherTag())

	bad := []PublishTag{{ID: EnqueuerID{3, 4}, Seq: 0}, {Seq: 5}, {ID: EnqueuerID{3, 4}, Seq: 5, N: 1},
		{ID: EnqueuerID{3, 4}, Seq: math.MaxUint64 - 1}}
	for _, tag := range bad {
		_, err := EncodeTaggedPublishBatchRecords(queueName, 7, records, tag)
		require.ErrorIs(t, err, ErrInvalidCommand, "%+v", tag)
	}
	_, err = EncodeOwnedTaggedPublishBatchRecords(queueName, 7, records, bad[0])
	require.ErrorIs(t, err, ErrInvalidCommand)
	_, err = EncodeTaggedPublishCommand(queueName, 7, record, bad[1])
	require.ErrorIs(t, err, ErrInvalidCommand)
	_, err = EncodeOwnedTaggedPublishCommand(queueName, 7, record, bad[2])
	require.ErrorIs(t, err, ErrInvalidCommand)
}

func TestValidCommandPayloadTagRules(t *testing.T) {
	tag := PublishTag{ID: EnqueuerID{1, 2}, Seq: 5, T: 9}
	fenceFor := func(n uint8) PublishTag { t := tag; t.N = n; return t }
	valid := func(c QueueCommand) bool { return validCommandPayload(c) }

	body := []byte("x")
	two := binary.BigEndian.AppendUint32(nil, 1)
	two = append(append(two, 'a'), binary.BigEndian.AppendUint32(nil, 1)...)
	two = append(two, 'b')
	three := append(bytes.Clone(two), binary.BigEndian.AppendUint32(nil, 1)...)
	three = append(three, 'c')

	require.True(t, valid(QueueCommand{Kind: PublishMessage, Queue: queueName, Body: body, CommandDedup: &CommandDedup{Publisher: tag}}))
	require.True(t, valid(QueueCommand{Kind: PublishMessage, Queue: queueName, Body: body}))
	require.True(t, valid(QueueCommand{Kind: PublishBatch, Queue: queueName, Body: two, CommandDedup: &CommandDedup{Publisher: tag}}))
	require.True(t, valid(QueueCommand{Kind: FencePublishes, Queue: queueName, CommandDedup: &CommandDedup{Publisher: fenceFor(64)}}))
	require.False(t, valid(QueueCommand{Kind: PublishMessage, Queue: queueName, Body: body, Session: 1, Sequence: 1, Owner: "o", CommandDedup: &CommandDedup{Publisher: tag}}),
		"a session publish carries no tag")

	for name, c := range map[string]QueueCommand{
		"no tag on a fence":      {Kind: FencePublishes, Queue: queueName},
		"zero sequence":          {Kind: PublishMessage, Queue: queueName, Body: body, CommandDedup: &CommandDedup{Publisher: PublishTag{ID: tag.ID}}},
		"untracked ID":           {Kind: PublishMessage, Queue: queueName, Body: body, CommandDedup: &CommandDedup{Publisher: PublishTag{Seq: 1}}},
		"N on a single publish":  {Kind: PublishMessage, Queue: queueName, Body: body, CommandDedup: &CommandDedup{Publisher: fenceFor(1)}},
		"N on a batch":           {Kind: PublishBatch, Queue: queueName, Body: two, CommandDedup: &CommandDedup{Publisher: fenceFor(2)}},
		"fence N zero":           {Kind: FencePublishes, Queue: queueName, CommandDedup: &CommandDedup{Publisher: fenceFor(0)}},
		"fence N 65":             {Kind: FencePublishes, Queue: queueName, CommandDedup: &CommandDedup{Publisher: fenceFor(65)}},
		"fence sequence 0":       {Kind: FencePublishes, Queue: queueName, CommandDedup: &CommandDedup{Publisher: PublishTag{ID: tag.ID, N: 1}}},
		"fence overflow":         {Kind: FencePublishes, Queue: queueName, CommandDedup: &CommandDedup{Publisher: PublishTag{ID: tag.ID, Seq: math.MaxUint64, N: 2}}},
		"batch overflow":         {Kind: PublishBatch, Queue: queueName, Body: three, CommandDedup: &CommandDedup{Publisher: PublishTag{ID: tag.ID, Seq: math.MaxUint64 - 1}}},
		"fence with a body":      {Kind: FencePublishes, Queue: queueName, Body: body, CommandDedup: &CommandDedup{Publisher: fenceFor(1)}},
		"fence incarnation":      {Kind: FencePublishes, Queue: queueName, Incarnation: 1, CommandDedup: &CommandDedup{Publisher: fenceFor(1)}},
		"fence version":          {Kind: FencePublishes, Queue: queueName, MachineVersion: 1, CommandDedup: &CommandDedup{Publisher: fenceFor(1)}},
		"fence copy source":      {Kind: FencePublishes, Queue: queueName, CommandDedup: &CommandDedup{CopySource: 1, Publisher: fenceFor(1)}},
		"fence move":             {Kind: FencePublishes, Queue: queueName, DeadLetterMove: 1, CommandDedup: &CommandDedup{Publisher: fenceFor(1)}},
		"fence updates":          {Kind: FencePublishes, Queue: queueName, DeadLetterUpdates: &[]DeadLetterUpdate{{ID: 1, Authorize: "a"}}, CommandDedup: &CommandDedup{Publisher: fenceFor(1)}},
		"fence session":          {Kind: FencePublishes, Queue: queueName, Session: 1, CommandDedup: &CommandDedup{Publisher: fenceFor(1)}},
		"fence owner":            {Kind: FencePublishes, Queue: queueName, Owner: "o", CommandDedup: &CommandDedup{Publisher: fenceFor(1)}},
		"fence no queue":         {Kind: FencePublishes, CommandDedup: &CommandDedup{Publisher: fenceFor(1)}},
		"copy source on publish": {Kind: PublishMessage, Queue: queueName, Body: body, CommandDedup: &CommandDedup{CopySource: 1}},
		"copy source on batch":   {Kind: PublishBatch, Queue: queueName, Body: two, CommandDedup: &CommandDedup{CopySource: 1}},
		"copy source on update":  {Kind: UpdateDeadLetterBatch, DeadLetterUpdates: &[]DeadLetterUpdate{{ID: 1, Authorize: "a"}}, CommandDedup: &CommandDedup{CopySource: 1}},
		"copy source on upgrade": {Kind: UpgradeMachine, MachineVersion: 1, CommandDedup: &CommandDedup{CopySource: 1}},
	} {
		require.False(t, valid(c), name)
	}
	require.True(t, valid(QueueCommand{Kind: PublishBatch, Queue: queueName, Body: three, CommandDedup: &CommandDedup{Publisher: PublishTag{ID: tag.ID, Seq: math.MaxUint64 - 2}}}))
	require.True(t, valid(QueueCommand{Kind: FencePublishes, Queue: queueName, CommandDedup: &CommandDedup{Publisher: PublishTag{ID: tag.ID, Seq: math.MaxUint64 - 1, N: 2}}}))
	require.True(t, valid(QueueCommand{Kind: PublishMessage, Queue: queueName, Body: body, CommandDedup: &CommandDedup{Publisher: PublishTag{ID: tag.ID, Seq: math.MaxUint64}}}))

	// A tag is refused on every other kind, including kinds 24-27 that return early.
	record := PublishRecord{Body: body}
	deadLetter, err := EncodeDeadLetterPublish(queueName, 1, 0, record)
	require.NoError(t, err)
	deadLetterBatch, err := EncodeDeadLetterPublishBatch(queueName, 1, []DeadLetterPublishRecord{{Move: 1, Record: record}, {Move: 2, Record: record}})
	require.NoError(t, err)
	refMove, err := EncodeDeadLetterRefMoves(queueName, 1, []DeadLetterRefRecord{{Move: 1, Skip: 21, Prefix: refPrefix(1, 40, 1, 1)}})
	require.NoError(t, err)
	borrowed, err := EncodeBorrowedDeadLetters(queueName, 1, [][]byte{borrowedEnvelope(t, queueName, 1, 100, 20)})
	require.NoError(t, err)
	clearRelease, err := EncodeClearBorrowReleases([]BorrowRelease{{Custodian: 1, DeadLetter: 1, Queue: queueName}})
	require.NoError(t, err)
	upgradeCommand, err := EncodeUpgradeMachine(MachineVersionIndexed)
	require.NoError(t, err)
	plan := []DeadLetterUpdate{{ID: 1, Completed: "dlx"}}
	others := map[QueueCommandKind][]byte{PublishDeadLetter: deadLetter, PublishDeadLetterBatch: deadLetterBatch, MoveDeadLetterRefs: refMove,
		PublishBorrowedDeadLetters: borrowed, ClearBorrowReleases: clearRelease, UpgradeMachine: upgradeCommand}
	for kind, data := range others {
		c, err := DecodeCommand(data)
		require.NoError(t, err, "kind %d", kind)
		require.True(t, valid(c), "kind %d is valid without a tag", kind)
		c.CommandDedup = &CommandDedup{Publisher: tag, CopySource: c.copySource()}
		require.False(t, valid(c), "kind %d refuses a tag", kind)
	}
	for kind, c := range map[QueueCommandKind]QueueCommand{
		DeclareQueue:          {Kind: DeclareQueue, Queue: queueName},
		OpenQueueSession:      {Kind: OpenQueueSession, Queue: queueName, Session: 1, Owner: "o"},
		ExpireSessions:        {Kind: ExpireSessions, Deadline: 5},
		ClaimMessage:          {Kind: ClaimMessage, Queue: queueName, Session: 1, Sequence: 1, Owner: "o"},
		AckMessage:            {Kind: AckMessage, Queue: queueName, Incarnation: 1, Session: 1, Sequence: 1, Owner: "o", Attempt: 1},
		UpdateDeadLetterBatch: {Kind: UpdateDeadLetterBatch, DeadLetterUpdates: &plan},
		ListQueues:            {Kind: ListQueues},
	} {
		require.True(t, valid(c), "kind %d is valid without a tag", kind)
		c.CommandDedup = &CommandDedup{Publisher: tag}
		require.False(t, valid(c), "kind %d refuses a tag", kind)
	}

	// Copy sources are allowed on the two dead-letter publish kinds only.
	for _, data := range [][]byte{deadLetter, deadLetterBatch} {
		c, err := DecodeCommand(data)
		require.NoError(t, err)
		c.CommandDedup = &CommandDedup{CopySource: 3}
		if c.Kind == PublishDeadLetter {
			require.False(t, valid(c), "a copy names its source dead letter in the move slot")
			c.DeadLetterMove = 3
		}
		require.True(t, valid(c), "kind %d", c.Kind)
	}

	// The same rules hold on the decoding side, where the machine reads them.
	require.ErrorIs(t, mustDecode(t, (&Machine{}).Apply(mustTagFrame(t, `{"Kind":9,"Queue":"/integration","PT":{"I":[1,2],"S":0,"T":1}}`))).Err(), ErrInvalidCommand)
	require.ErrorIs(t, mustDecode(t, (&Machine{}).Apply(mustTagFrame(t, `{"Kind":28,"Queue":"/integration","PT":{"I":[1,2],"S":1,"T":1,"N":300}}`))).Err(), ErrInvalidCommand)
	require.ErrorIs(t, mustDecode(t, (&Machine{}).Apply(mustTagFrame(t, `{"Kind":28,"Queue":"/integration","PT":{"I":[1,2],"S":1,"T":1,"N":2},"CopyOf":4}`))).Err(), ErrInvalidCommand)
}

func mustTagFrame(t *testing.T, header string) []byte {
	t.Helper()
	return rawFrame(header, nil)
}

func TestDedupStateSizes(t *testing.T) {
	require.EqualValues(t, 64, unsafe.Sizeof(messageState{}))
	require.EqualValues(t, 296, unsafe.Sizeof(enqueuerState{}), "two 1024-bit bitmaps and five words: the original design said 280, which two 128-byte bitmaps alone leave no room for")
	require.LessOrEqual(t, unsafe.Sizeof(journalBody{}), uintptr(136))
}
