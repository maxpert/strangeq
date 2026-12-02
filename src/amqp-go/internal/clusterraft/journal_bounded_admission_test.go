package clusterraft

import (
	"context"
	"crypto/rand"
	"errors"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/maxpert/amqp-go/internal/clusterproposal"
	"github.com/stretchr/testify/require"
)

// boundedMachine keeps no state, so a command costs journal bytes only. Data
// starting with 'a' is Free, data starting with 'r' is Bounded, anything else
// adds a body.
type boundedMachine struct{ classCalls atomic.Int64 }

func (*boundedMachine) Apply([]byte) []byte       { return nil }
func (*boundedMachine) Snapshot() ([]byte, error) { return []byte("s"), nil }
func (*boundedMachine) Restore([]byte) error      { return nil }
func (m *boundedMachine) JournalClass(data []byte) clusterproposal.Class {
	m.classCalls.Add(1)
	return letterClass(data)
}

// letterClass classifies the test commands by their first byte.
func letterClass(data []byte) clusterproposal.Class {
	switch {
	case len(data) > 0 && data[0] == 'a':
		return clusterproposal.Free
	case len(data) > 0 && data[0] == 'r':
		return clusterproposal.Bounded
	}
	return clusterproposal.AddsBody
}

// followerAdmits reports whether the follower gate would admit an n-byte
// append of the given kind now, and gives the charge back if it did.
func followerAdmits(q *journalSegmentQuota, n int64, addsBody bool) bool {
	if !q.reservePeerAppend(n, func() bool { return addsBody }) {
		return false
	}
	q.releaseInbound(n)
	return true
}

func boundedCommand(kind byte, size int) []byte {
	// Random bytes, so nothing between the command and the file shrinks them.
	payload := make([]byte, size-1)
	_, _ = rand.Read(payload)
	return append([]byte{kind}, payload...)
}

// boundedEvent is one decision or release the quota made.
type boundedEvent struct {
	kind                byte // 'g' grant, 'x' refusal, 'f' free
	used, bounded, size int64
}

type boundedRecorder struct {
	mu     sync.Mutex
	events []boundedEvent
}

func (r *boundedRecorder) record(kind byte, used, bounded, n int64) {
	r.mu.Lock()
	r.events = append(r.events, boundedEvent{kind, used, bounded, n})
	r.mu.Unlock()
}

func (r *boundedRecorder) snapshot() []boundedEvent {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]boundedEvent(nil), r.events...)
}

// openBoundedGroup opens a single-voter group that never checkpoints on its
// own, so the stateless machine's journal grows by what is proposed.
func openBoundedGroup(t *testing.T, limit, extent int64, maxEntry uint64, campaign bool) (*Group, *journalSegmentQuota, *boundedMachine) {
	t.Helper()
	dir := t.TempDir()
	node, err := openSegmentedGroupNode(dir, true, false, extent, limit, nil, journalSegmentHooks{})
	require.NoError(t, err)
	t.Cleanup(func() { _ = node.close() })
	machine := &boundedMachine{}
	config := Config{
		ID: 1, GroupID: 11, Dir: filepath.Join(dir, "group"), Peers: []uint64{1}, Machine: machine,
		TickInterval: -1, SnapshotEntries: 1 << 40, SnapshotBytes: 1 << 40, MaxEntryBytes: maxEntry,
	}
	group := openTestJournalGroup(t, node, config)
	if campaign {
		require.NoError(t, group.Campaign(t.Context()))
	}
	return group, group.groupQuota(), machine
}

// reachPressure raises used to exactly the pressure line with a reservation,
// which no maintenance pass can give back.
func reachPressure(t *testing.T, q *journalSegmentQuota) {
	t.Helper()
	pressure := q.limit - journalFrameHeadroom(q) - journalPressureReserve(q.limit)
	require.NoError(t, q.reserve(pressure-q.usedBytes()))
	require.True(t, q.underPressure())
}

// reachCeilingRoom raises used to room bytes below the bounded line, so a
// fill reaches it before pressure maintenance can reclaim what it wrote.
func reachCeilingRoom(t *testing.T, q *journalSegmentQuota, room int64) {
	t.Helper()
	reachPressure(t, q)
	require.NoError(t, q.reserve(boundedLine(q)-room-q.usedBytes()))
}

func TestBoundedCeilingThresholds(t *testing.T) {
	const mib = int64(1 << 20)
	// p pressure, a addsBody, b bounded, f free.
	table := []struct {
		limit, streams, h, r, p, a, b, f int64
	}{
		// Every line sits the catch-up budget C = R/2 below L - H - its fraction of R.
		{1024 * mib, 1, 64 * mib, 64 * mib, 848 * mib, 896 * mib, 912 * mib, 920 * mib},
		{1024 * mib, 2, 128 * mib, 64 * mib, 784 * mib, 832 * mib, 848 * mib, 856 * mib},
		{8192 * mib, 1, 64 * mib, 256 * mib, 7680 * mib, 7872 * mib, 7936 * mib, 7968 * mib},
		{8192 * mib, 2, 128 * mib, 256 * mib, 7616 * mib, 7808 * mib, 7872 * mib, 7904 * mib},
		{256 * mib, 1, 32 * mib, 64 * mib, 112 * mib, 160 * mib, 176 * mib, 184 * mib},
		{128 * mib, 1, 16 * mib, 64 * mib, 0, 48 * mib, 64 * mib, 72 * mib},
	}
	for _, row := range table {
		q := &journalSegmentQuota{limit: row.limit, streams: row.streams}
		require.Equal(t, row.h, journalFrameHeadroom(q))
		require.Equal(t, row.r, journalQuotaReserve(row.limit))
		require.Equal(t, row.a, addsBodyLine(q), "limit %d streams %d", row.limit, row.streams)
		require.Equal(t, row.b, boundedLine(q), "limit %d streams %d", row.limit, row.streams)
		require.Equal(t, row.f, freeLine(q), "limit %d streams %d", row.limit, row.streams)
		q.used = row.p - 1
		require.False(t, q.underPressure())
		q.used = row.p
		require.True(t, q.underPressure(), "pressure starts at P")
		q.used = row.a - 1
		require.True(t, followerAdmits(q, 1, true))
		q.used = row.a
		require.False(t, followerAdmits(q, 1, true), "followers refuse body-adding appends past the addsBody line")
		require.True(t, followerAdmits(q, 1, false), "and admit the rest")
		q.used = row.f - 1
		require.True(t, followerAdmits(q, 1, false))
		q.used = row.f
		require.False(t, followerAdmits(q, 1, false), "followers refuse every append past the free line")
	}
	for limit := int64(128 * mib); limit <= 8192*mib; limit *= 2 {
		for streams := int64(1); streams <= 2; streams++ {
			q := &journalSegmentQuota{limit: limit, streams: streams}
			p := limit - journalFrameHeadroom(q) - journalPressureReserve(limit)
			require.Less(t, p, addsBodyLine(q), "limit %d streams %d", limit, streams)
			require.Less(t, addsBodyLine(q), boundedLine(q), "limit %d streams %d", limit, streams)
			require.Less(t, boundedLine(q), freeLine(q), "limit %d streams %d", limit, streams)
			require.Less(t, freeLine(q), limit-journalFrameHeadroom(q), "limit %d streams %d", limit, streams)
		}
	}
	// An aborted catch-up stream's debt is paid back by a forced seal, which
	// frees at least extentBytes/16: C must stay above it at every quota a
	// node can be configured with (1 GiB to 8 GiB).
	for limit := int64(1 << 30); limit <= 8<<30; limit *= 2 {
		require.Greater(t, journalCatchupBudget(limit), int64(journalServingExtentBytes/16), "limit %d", limit)
	}
}

func TestReserveBoundedArithmetic(t *testing.T) {
	q := &journalSegmentQuota{limit: 128 << 20, streams: 1}
	c := boundedLine(q)
	q.used = c - 100
	require.True(t, q.reserveBounded(60))
	require.Equal(t, int64(60), q.boundedBytes())
	require.False(t, q.reserveBounded(41), "used + bounded + n > C")
	require.True(t, q.reserveBounded(40), "exactly C is admitted")
	require.False(t, q.reserveBounded(1))
	require.False(t, q.reserveBounded(-1))
	q.releaseBounded(100)
	require.Zero(t, q.boundedBytes())
	require.Panics(t, func() { q.releaseBounded(1) }, "a double release is a bug and must not go unnoticed")
}

// journalEnd is the end of the group's journal. Unlike used, it counts only
// frames, not the segment index files that rotation writes and replaces.
func journalEnd(group *Group) int64 {
	store := group.store.node.reader.(*journalSegmentReader).store
	store.mu.RLock()
	defer store.mu.RUnlock()
	return store.end
}

func TestBoundedCommandsStopAtCeiling(t *testing.T) {
	t.Run("256MiB", func(t *testing.T) { testBoundedCommandsStopAtCeiling(t, 256*mib, 4<<20) })
	t.Run("1GiB serving extents", func(t *testing.T) {
		if testing.Short() {
			t.Skip("fills 16 MiB of a 1 GiB journal")
		}
		testBoundedCommandsStopAtCeiling(t, 1<<30, journalServingExtentBytes)
	})
}

func testBoundedCommandsStopAtCeiling(t *testing.T, limit, extent int64) {
	ctx, cancel := context.WithTimeout(t.Context(), 120*time.Second)
	defer cancel()
	group, q, _ := openBoundedGroup(t, limit, extent, 0, true)
	reachCeilingRoom(t, q, 16*mib)
	var rec boundedRecorder
	q.boundedTrace = rec.record
	ceiling := boundedLine(q)
	startUsed, startEnd := q.usedBytes(), journalEnd(group)

	const size = 64 << 10
	n := int64(size) + 16 + boundedEntryOverhead
	admitted := 0
	var refusal error
	var maxGrowth int64
	for ; admitted < 1000; admitted++ {
		before := journalEnd(group)
		if _, refusal = group.Propose(ctx, boundedCommand('r', size)); refusal != nil {
			break
		}
		require.Zero(t, q.boundedBytes(), "the charge is gone before Propose returns")
		// The entry's frame, which also carries the previous command's commit
		// floor, is written before apply answers: the command's whole footprint.
		end := journalEnd(group)
		maxGrowth = max(maxGrowth, end-before)
		require.LessOrEqual(t, end-before, n, "a command never grows the journal by more than its charge")
		require.LessOrEqual(t, startUsed+end-startEnd, ceiling, "admitted commands never take the journal past C")
	}
	t.Logf("admitted %d commands, largest growth %d bytes for a %d byte charge", admitted, maxGrowth, n)
	require.ErrorIs(t, refusal, ErrQuotaPressure)
	require.ErrorIs(t, refusal, ErrBusy, "routing and pacing still see a plain busy")
	// Segment index files also count in used, so allow 4 MiB of them.
	require.GreaterOrEqual(t, int64(admitted), (ceiling-startUsed-4*mib)/n, "C is %d MiB above the pressure line", (ceiling-startUsed)>>20)

	events := rec.snapshot()
	var grants int
	var granted boundedEvent
	for i, e := range events {
		switch e.kind {
		case 'g':
			grants++
			granted = e
			require.LessOrEqual(t, e.used+e.bounded+e.size, ceiling, "every grant fits under C")
		case 'f':
			// The charge is held until the entry is in the journal.
			require.Equal(t, byte('g'), events[i-1].kind)
			// Rotating to a new extent trims the sealed one, so the growth
			// can be a little under the command, but never nothing.
			require.Greater(t, e.used, granted.used, "released before the append finished")
			require.Zero(t, e.bounded)
		case 'x':
			require.Greater(t, e.used+e.bounded+e.size, ceiling, "a refusal means it did not fit")
		}
	}
	require.Equal(t, admitted, grants)
	require.Equal(t, byte('x'), events[len(events)-1].kind)

	_, err := group.Propose(ctx, boundedCommand('p', 1024))
	require.ErrorIs(t, err, ErrQuotaPressure, "publishes stay busy")
	_, err = group.Propose(ctx, boundedCommand('a', 1024))
	require.NoError(t, err, "space-freeing commands still commit after a bounded refusal")
	require.Zero(t, q.boundedBytes())
}

func TestBoundedChargesReleasedExactlyOnce(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 120*time.Second)
	defer cancel()

	t.Run("async writer", func(t *testing.T) {
		group, q, _ := openBoundedGroup(t, 256*mib, 4<<20, 0, true)
		reachPressure(t, q)
		for range 20 {
			_, err := group.Propose(ctx, boundedCommand('r', 8<<10))
			require.NoError(t, err)
			require.Zero(t, q.boundedBytes())
		}
	})

	t.Run("inline persist", func(t *testing.T) {
		group, q, _ := openBoundedGroup(t, 256*mib, 4<<20, 0, true)
		reachPressure(t, q)
		for range 5 {
			command := boundedCommand('r', 8<<10)
			n := int64(len(command)) + 16 + boundedEntryOverhead
			require.True(t, q.reserveBounded(n))
			group.mu.Lock()
			group.boundedQueued += n
			var id key
			id[0] = 7
			require.NoError(t, group.node.Propose(newProposalCommand(id, command)))
			require.NoError(t, group.drive(true), "synchronous writes persist inline")
			require.Zero(t, group.boundedQueued)
			group.mu.Unlock()
			require.Zero(t, q.boundedBytes(), "the inline path releases after persistReady")
		}
	})

	t.Run("submit refused", func(t *testing.T) {
		group, q, _ := openBoundedGroup(t, 256*mib, 4<<20, 0, false)
		reachPressure(t, q)
		_, err := group.Propose(ctx, boundedCommand('r', 8<<10))
		require.ErrorIs(t, err, ErrNotLeader)
		require.Zero(t, q.boundedBytes(), "a follower's refusal gives the charge back")
		require.Zero(t, group.boundedQueued)
	})

	t.Run("too large", func(t *testing.T) {
		group, q, _ := openBoundedGroup(t, 256*mib, 4<<20, raftAppendMessageBytes/4, true)
		reachPressure(t, q)
		_, err := group.Propose(ctx, boundedCommand('r', raftAppendMessageBytes/4+1))
		require.ErrorIs(t, err, ErrTooLarge)
		require.Zero(t, q.boundedBytes())
	})

	t.Run("stop with queued and in-flight charges", func(t *testing.T) {
		group, q, _ := openBoundedGroup(t, 256*mib, 4<<20, 0, true)
		reachPressure(t, q)
		require.True(t, q.reserveBounded(1000))
		require.True(t, q.reserveBounded(2000))
		group.mu.Lock()
		group.boundedQueued = 1000
		group.appending = &appendJob{bounded: 2000, done: make(chan struct{})}
		group.stop(errors.New("test stop"))
		queued, inflight := group.boundedQueued, group.appending.bounded
		group.appending = nil
		group.mu.Unlock()
		require.Zero(t, queued)
		require.Zero(t, inflight)
		require.Zero(t, q.boundedBytes(), "stop gives back both")
		group.mu.Lock()
		group.stop(errors.New("again"))
		group.mu.Unlock()
		require.Zero(t, q.boundedBytes(), "and only once")
	})
}

func TestBoundedConcurrentProposersRespectCeiling(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 120*time.Second)
	defer cancel()
	group, q, _ := openBoundedGroup(t, 256*mib, 4<<20, 0, true)
	reachCeilingRoom(t, q, 16*mib)
	var rec boundedRecorder
	q.boundedTrace = rec.record
	ceiling := boundedLine(q)
	startUsed, startEnd := q.usedBytes(), journalEnd(group)

	var wg sync.WaitGroup
	var refused atomic.Int64
	for range 8 {
		wg.Go(func() {
			for range 400 {
				if _, err := group.Propose(ctx, boundedCommand('r', 64<<10)); err != nil {
					if errors.Is(err, ErrQuotaPressure) {
						refused.Add(1)
						return
					}
					t.Errorf("unexpected error: %v", err)
					return
				}
			}
		})
	}
	wg.Wait()
	require.EqualValues(t, 8, refused.Load(), "every proposer ends at the ceiling")
	var charged int64
	for _, e := range rec.snapshot() {
		switch e.kind {
		case 'g':
			charged += e.size
			require.LessOrEqual(t, e.used+e.bounded+e.size, ceiling)
		case 'x':
			require.Greater(t, e.used+e.bounded+e.size, ceiling)
		}
	}
	require.Zero(t, q.boundedBytes())
	growth := journalEnd(group) - startEnd
	require.LessOrEqual(t, growth, charged, "the commands grew the journal by no more than they were charged")
	require.LessOrEqual(t, startUsed+growth, ceiling, "and never took it past C")
	require.LessOrEqual(t, q.usedBytes(), ceiling+4*mib, "segment checkpoints may add a little")
}

// Without pressure the classifiers never run and nothing is granted against
// the ceiling. Each command is charged in flight and released after its append.
func TestBoundedNotChargedWithoutPressure(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 60*time.Second)
	defer cancel()
	group, q, machine := openBoundedGroup(t, 256*mib, 4<<20, 0, true)
	var rec boundedRecorder
	q.boundedTrace = rec.record
	for _, kind := range []byte{'r', 'p', 'a'} {
		_, err := group.Propose(ctx, boundedCommand(kind, 4<<10))
		require.NoError(t, err)
	}
	require.False(t, q.underPressure())
	require.Zero(t, machine.classCalls.Load(), "the classifier runs only under pressure")
	require.Zero(t, q.boundedBytes())
	for _, e := range rec.snapshot() {
		require.Equal(t, byte('f'), e.kind, "only in-flight charges are released")
	}
	require.Zero(t, group.boundedQueued)
}

func TestAdmitUnderPressureBoundedPaths(t *testing.T) {
	group, q, _ := openBoundedGroup(t, 256*mib, 4<<20, 0, true)
	reachPressure(t, q)
	charge, err := group.admitUnderPressure(boundedCommand('a', 100), letterClass)
	require.NoError(t, err)
	require.EqualValues(t, 100+16+boundedEntryOverhead, charge, "Free commands are charged against the free line")
	require.Equal(t, charge, q.boundedBytes())
	q.releaseBounded(charge)
	charge, err = group.admitUnderPressure(boundedCommand('r', 100), letterClass)
	require.NoError(t, err)
	require.EqualValues(t, 100+16+boundedEntryOverhead, charge)
	require.Equal(t, charge, q.boundedBytes())
	q.releaseBounded(charge)
	_, err = group.admitUnderPressure(boundedCommand('r', 100), nil)
	require.ErrorIs(t, err, ErrQuotaPressure, "no classifier means AddsBody, refused")
	_, err = group.admitUnderPressure(boundedCommand('p', 100), letterClass)
	require.ErrorIs(t, err, ErrQuotaPressure)
	require.Zero(t, q.boundedBytes())
}
