package clusterqueue

import (
	"bytes"
	"math"
	"testing"

	"github.com/stretchr/testify/require"
)

const dedupSnapshotQueue = "plain"

// dedupSnapshotMachine is the golden machine at version 4 with enqueuers that
// hold stored and fenced sequences, copy keys, and journaled bodies.
func dedupSnapshotMachine(t *testing.T, j *fakeJournal) *Machine {
	t.Helper()
	m := goldenMachine(t, j, true)
	toVersion(t, m, MachineVersionPublishDedup)
	big := func(seq uint64) PublishRecord { return PublishRecord{Body: filled(40<<10, byte(seq))} }
	publish := func(n, seq uint64, ms int64, count int) {
		tag := tagOf(n, seq, ms)
		var wire []byte
		var err error
		if count == 1 {
			wire, err = EncodeTaggedPublishCommand(dedupSnapshotQueue, 0, big(seq), tag)
		} else {
			wire, err = EncodeTaggedPublishBatchRecords(dedupSnapshotQueue, 0, []PublishRecord{big(seq), big(seq + 1)}, tag)
		}
		require.NoError(t, err)
		require.NoError(t, mustDecode(t, applyWire(t, m, wire, j.source(wire))).Err())
	}
	publish(1, 1, 1000, 2)
	publish(2, 7, 1010, 1)
	for range 3 {
		expireTick(t, m, 1)
	}
	publish(1, 3, 1020, 1)
	require.NoError(t, fenceOf(t, m, fenceTag(3, 10, 1030, 5)).Err())
	publish(4, 400, 1040, 2)
	require.NoError(t, fenceOf(t, m, fenceTag(4, 402, 1050, 2)).Err())
	expireTick(t, m, 1)
	m.state.CopyKeys = []CopyKey{{Source: 1, DeadLetter: 5, Queue: 2, Touched: 1}, {Source: 1, DeadLetter: 6, Queue: 2, Touched: 3},
		{Source: 2, DeadLetter: 5, Queue: 3, Touched: 3}}
	require.Len(t, m.state.enqueuers, 4)
	return m
}

func TestRefSnapshotDedupRoundTrip(t *testing.T) {
	var j fakeJournal
	m := dedupSnapshotMachine(t, &j)
	state, refs, legacy := capture(t, m)
	require.False(t, legacy)
	require.Empty(t, m.state.Enqueuers, "capture fills the header on the clone, never the live state")
	again, _, _ := capture(t, m)
	require.Equal(t, state, again, "a snapshot has one encoding")

	jj := &fakeJournal{data: j.data}
	restored := &Machine{}
	require.NoError(t, restored.RestoreRefs(state, refs, jj.retain))
	require.Empty(t, restored.state.Enqueuers, "the header slice moves into the map")
	require.Equal(t, m.state.enqueuers, restored.state.enqueuers)
	require.Equal(t, m.state.DedupTick, restored.state.DedupTick)
	require.Equal(t, m.state.DedupHorizon, restored.state.DedupHorizon)
	require.Equal(t, m.state.CopyKeys, restored.state.CopyKeys)
	require.Len(t, restored.state.copyIndex, 3)
	after, afterRefs, _ := capture(t, restored)
	require.Equal(t, state, after, "restore then capture is byte-identical")
	require.Equal(t, refs, afterRefs)

	// The restored machine still dedupes and still blocks what was fenced.
	storedBefore := len(restored.state.Queues[dedupSnapshotQueue].Ready)
	late, err := EncodeTaggedPublishBatchRecords(dedupSnapshotQueue, 0,
		[]PublishRecord{{Body: filled(40<<10, 1)}, {Body: filled(40<<10, 2)}}, tagOf(1, 1, 1000))
	require.NoError(t, err)
	reply := mustDecode(t, restored.Apply(late))
	require.NoError(t, reply.Err())
	require.EqualValues(t, 2, reply.Count)
	blocked, err := EncodeTaggedPublishCommand(dedupSnapshotQueue, 0, PublishRecord{Body: []byte("x")}, tagOf(3, 11, 1030))
	require.NoError(t, err)
	require.ErrorIs(t, mustDecode(t, restored.Apply(blocked)).Err(), ErrStaleSequence)
	require.Len(t, restored.state.Queues[dedupSnapshotQueue].Ready, storedBefore, "neither stored anything")
	require.Equal(t, fenceOf(t, m, fenceTag(1, 1, 1000, 3)), fenceOf(t, restored, fenceTag(1, 1, 1000, 3)),
		"a fence answers the same before and after a restore")

	// Replicas that diverge by a restore stay byte-identical afterwards.
	for _, machine := range []*Machine{m, restored} {
		require.NoError(t, fenceOf(t, machine, fenceTag(9, 1, 2000, 1)).Err())
		expireTick(t, machine, 1)
	}
	left, _, _ := capture(t, m)
	right, _, _ := capture(t, restored)
	require.Equal(t, left, right)
}

func TestRefSnapshotRestoresEveryReachableEnqueuerCount(t *testing.T) {
	m, _ := dedupMachine(t, MachineVersionPublishDedup)
	for i := range uint64(maxEnqueuers + fenceSlack) {
		require.NoError(t, fenceOf(t, m, fenceTag(i, 1, 10, 1)).Err())
	}
	state, _, _ := capture(t, m)
	restored := &Machine{}
	require.NoError(t, restored.RestoreRefs(state, nil, nil), "cap + slack records restore")
	require.Len(t, restored.state.enqueuers, maxEnqueuers+fenceSlack)
	after, _, _ := capture(t, restored)
	require.Equal(t, state, after)
}

func TestLegacySnapshotCarriesHorizonAndRefusesDedupState(t *testing.T) {
	m, inc := dedupMachine(t, 0)
	require.NoError(t, applyTagged(t, m, inc, tagOf(1, 1, 321), 2).Err())
	require.EqualValues(t, 321, m.state.DedupHorizon)
	snapshot := mustSnapshot(t, m)
	restored := &Machine{}
	require.NoError(t, restored.Restore(snapshot))
	require.EqualValues(t, 321, restored.state.DedupHorizon, "the horizon survives a version 0 snapshot")
	require.Equal(t, snapshot, mustSnapshot(t, restored))

	forge := func(mutate func(*machineState)) []byte {
		var state machineState
		require.NoError(t, snapshotDecoding.Unmarshal(snapshot[1:], &state))
		mutate(&state)
		var out bytes.Buffer
		out.WriteByte(snapshotVersion)
		require.NoError(t, snapshotEncoding.MarshalToBuffer(&state, &out))
		return out.Bytes()
	}
	for name, mutate := range map[string]func(*machineState){
		"enqueuers":        func(s *machineState) { s.Enqueuers = []EnqueuerRecord{{ID: eid(1), Floor: 1, High: 1}} },
		"copy keys":        func(s *machineState) { s.CopyKeys = []CopyKey{{Source: 1, DeadLetter: 1, Queue: 1}} },
		"tick":             func(s *machineState) { s.DedupTick = 1 },
		"negative horizon": func(s *machineState) { s.DedupHorizon = -1 },
	} {
		target := &Machine{}
		require.ErrorIs(t, target.Restore(forge(mutate)), errInvalidDedupSnapshot, name)
		require.Zero(t, target.state.DedupHorizon, "a refused restore changes nothing")
	}
}

func TestEstimatedSnapshotBytesCoversEnqueuerRecordsAtTheCaps(t *testing.T) {
	m, _ := dedupMachine(t, MachineVersionPublishDedup)
	m.state.DedupTick = math.MaxUint64
	m.state.DedupHorizon = math.MaxInt64
	m.state.enqueuers = make(map[EnqueuerID]enqueuerState, maxEnqueuers+fenceSlack)
	for i := range uint64(maxEnqueuers + fenceSlack) {
		m.state.enqueuers[EnqueuerID{math.MaxUint64 - i, math.MaxUint64 - 3*i}] = enqueuerState{
			Floor: math.MaxUint64 - i, High: math.MaxUint64 - i, Seen: [dedupWords]uint64{math.MaxUint64, math.MaxUint64},
			Stored: [dedupWords]uint64{math.MaxUint64, math.MaxUint64}, LastT: math.MaxInt64, Touched: math.MaxUint64,
			Horizon: math.MaxInt64,
		}
	}
	state, _, _ := capture(t, m)
	require.GreaterOrEqual(t, m.EstimatedSnapshotBytes(), uint64(len(state)), "the estimate is an upper bound")
	require.Less(t, m.EstimatedSnapshotBytes(), 2*uint64(len(state)), "and not a wild one")
}

func TestRefSnapshotRejectsBadDedup(t *testing.T) {
	var j fakeJournal
	m := dedupSnapshotMachine(t, &j)
	state, refs, _ := capture(t, m)
	restore := func(blob []byte) error {
		target := goldenMachine(t, nil, true)
		before, _, _ := capture(t, target)
		jj := &fakeJournal{data: j.data}
		err := target.RestoreRefs(blob, refs, jj.retain)
		if err != nil {
			require.Zero(t, jj.live(), "a failed restore holds no lease")
			after, _, _ := capture(t, target)
			require.Equal(t, before, after, "a failed restore leaves the machine unchanged")
		}
		return err
	}
	require.NoError(t, restore(forgeRefHeader(t, state, func(*refSnapshotHeader) {})), "the re-encoding itself is valid")

	var tick = m.state.DedupTick
	manyRecords := func(n int) []EnqueuerRecord {
		records := make([]EnqueuerRecord, n)
		for i := range records {
			records[i] = EnqueuerRecord{ID: EnqueuerID{9, uint64(i) + 1}, Floor: 1, High: 1}
		}
		return records
	}
	for name, mutate := range map[string]func(*machineState){
		"enqueuers below version 4": func(s *machineState) { s.Version = MachineVersionCrossLend },
		"copy keys below version 4": func(s *machineState) { s.Version, s.Enqueuers, s.DedupTick = MachineVersionCrossLend, nil, 0 },
		"tick below version 4":      func(s *machineState) { s.Version, s.Enqueuers, s.CopyKeys = MachineVersionCrossLend, nil, nil },
		"unsorted IDs":              func(s *machineState) { s.Enqueuers[0], s.Enqueuers[1] = s.Enqueuers[1], s.Enqueuers[0] },
		"duplicate IDs":             func(s *machineState) { s.Enqueuers[1].ID = s.Enqueuers[0].ID },
		"zero ID":                   func(s *machineState) { s.Enqueuers[0].ID = EnqueuerID{} },
		"zero floor": func(s *machineState) {
			s.Enqueuers[0].Floor, s.Enqueuers[0].High = 0, 0
			s.Enqueuers[0].Seen, s.Enqueuers[0].Stored = [dedupWords]uint64{}, [dedupWords]uint64{}
		},
		"floor above high plus one": func(s *machineState) {
			s.Enqueuers[0].Floor, s.Enqueuers[0].High = 8, 5
			s.Enqueuers[0].Seen, s.Enqueuers[0].Stored = [dedupWords]uint64{}, [dedupWords]uint64{}
		},
		"seen bit below the floor": func(s *machineState) {
			s.Enqueuers[0].Floor, s.Enqueuers[0].High = 5, 5
			s.Enqueuers[0].Seen, s.Enqueuers[0].Stored = [dedupWords]uint64{0b10}, [dedupWords]uint64{}
		},
		"seen bit in a record with no sequences": func(s *machineState) {
			s.Enqueuers[0].Floor, s.Enqueuers[0].High = 6, 5
			s.Enqueuers[0].Seen, s.Enqueuers[0].Stored = [dedupWords]uint64{1}, [dedupWords]uint64{}
		},
		"stored without seen": func(s *machineState) {
			s.Enqueuers[0].Floor, s.Enqueuers[0].High = 1, 5
			s.Enqueuers[0].Seen, s.Enqueuers[0].Stored = [dedupWords]uint64{0b1}, [dedupWords]uint64{0b10}
		},
		"touched after the tick":  func(s *machineState) { s.Enqueuers[0].Touched = tick + 1 },
		"negative record horizon": func(s *machineState) { s.Enqueuers[0].Horizon = -1 },
		"record horizon above the horizon": func(s *machineState) {
			s.DedupHorizon = 7
			s.Enqueuers[0].Horizon, s.Enqueuers[1].Horizon = 7, 8
		},
		"too many records": func(s *machineState) {
			s.Enqueuers = manyRecords(maxEnqueuers + fenceSlack + 1)
		},
		"copy key without a source":      func(s *machineState) { s.CopyKeys[0].Source = 0 },
		"copy key without a dead letter": func(s *machineState) { s.CopyKeys[0].DeadLetter = 0 },
		"copy key without a queue":       func(s *machineState) { s.CopyKeys[0].Queue = 0 },
		"duplicate copy keys":            func(s *machineState) { s.CopyKeys[1] = s.CopyKeys[0] },
		"decreasing copy key touch":      func(s *machineState) { s.CopyKeys[0].Touched, s.CopyKeys[1].Touched = 3, 1 },
		"copy key touched after tick":    func(s *machineState) { s.CopyKeys[2].Touched = tick + 1 },
		"too many copy keys": func(s *machineState) {
			s.CopyKeys = make([]CopyKey, maxCopyKeys+1)
			for i := range s.CopyKeys {
				s.CopyKeys[i] = CopyKey{Source: 1, DeadLetter: uint64(i) + 1, Queue: 1}
			}
		},
		"negative horizon": func(s *machineState) { s.DedupHorizon = -1 },
	} {
		t.Run(name, func(t *testing.T) {
			blob := forgeRefHeader(t, state, func(h *refSnapshotHeader) { mutate(&h.State) })
			require.ErrorIs(t, restore(blob), errInvalidDedupSnapshot)
		})
	}
}

// A capture is encoded off the apply lock, so later commands must not reach it.
func TestCaptureDedupStateIsIsolatedFromLaterApplies(t *testing.T) {
	var j fakeJournal
	m := dedupSnapshotMachine(t, &j)
	encode := m.CaptureRefSnapshot()
	want, _, _ := capture(t, m)

	for i := range uint64(40) {
		require.NoError(t, fenceOf(t, m, fenceTag(100+i, 1, 5000, 1)).Err())
	}
	require.NoError(t, fenceOf(t, m, fenceTag(1, 1, 5000, 3)).Err())
	for range enqueuerTTLTicks {
		expireTick(t, m, 1)
	}
	require.NotContains(t, m.state.enqueuers, eid(2), "the live state dropped a record")

	got, _, legacy, err := encode()
	require.NoError(t, err)
	require.False(t, legacy)
	require.Equal(t, want, got)
}
