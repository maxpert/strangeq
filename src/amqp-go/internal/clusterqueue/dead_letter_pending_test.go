package clusterqueue

import (
	"testing"

	"github.com/stretchr/testify/require"
)

// recountDeadLetterPending is the definition of the derived counter: per
// source, the entries that are not parked.
func recountDeadLetterPending(s *machineState) map[string]uint64 {
	var counts map[string]uint64
	for _, entry := range s.DeadLetters {
		if len(entry.Remaining) == 0 && len(entry.Lent) != 0 {
			continue
		}
		if counts == nil {
			counts = make(map[string]uint64)
		}
		counts[entry.Source]++
	}
	return counts
}

func requireDeadLetterPending(t *testing.T, m *Machine, msgAndArgs ...any) {
	t.Helper()
	require.Equal(t, recountDeadLetterPending(&m.state), m.state.deadLetterPending, msgAndArgs...)
}

func TestDeadLetterPendingFollowsEveryTransition(t *testing.T) {
	f := newCustodyFix(t, MachineVersionCrossLend, 3, 40<<10)
	other := rejectBodies(t, f.m, f.j, "other", [][]byte{filled(40<<10, 7), filled(40<<10, 8), filled(40<<10, 9)}, nil)
	step := func(src, others uint64, what string) {
		t.Helper()
		require.Equal(t, src, f.m.DeadLettering("src"), what)
		require.Equal(t, others, f.m.DeadLettering("other"), what)
		require.Zero(t, f.m.DeadLettering("nobody"), what)
		requireDeadLetterPending(t, f.m, what)
		requireRestoreMatches(t, f.m, f.j)
	}
	step(3, 3, "staged: every entry waits for a plan")

	for _, id := range f.ids {
		require.EqualValues(t, 1, f.update(DeadLetterUpdate{ID: id, Plan: []string{"a"}}))
	}
	step(3, 3, "planned")

	require.EqualValues(t, 1, f.update(DeadLetterUpdate{ID: f.ids[0], Lend: "a"}))
	step(3, 3, "a lent destination is still unconfirmed")

	require.EqualValues(t, 1, f.update(DeadLetterUpdate{ID: f.ids[0], Completed: "a"}))
	step(2, 3, "confirmed and lent parks the entry")

	require.EqualValues(t, 1, f.update(DeadLetterUpdate{ID: f.ids[2], Completed: "a"}))
	step(1, 3, "the last copy frees an unlent entry")

	require.EqualValues(t, 1, f.update(DeadLetterUpdate{ID: f.ids[0], Release: "a"}))
	step(1, 3, "releasing a parked entry frees it without touching the count")

	require.EqualValues(t, 1, f.update(DeadLetterUpdate{ID: f.ids[1], Lend: "a"}))
	require.EqualValues(t, 1, f.update(DeadLetterUpdate{ID: f.ids[1], Release: "a"}))
	step(0, 3, "a release settles the pending copy of an unconfirmed lend")

	for _, id := range other {
		require.EqualValues(t, 1, f.update(DeadLetterUpdate{ID: id, Plan: []string{"a", "b"}}))
	}
	require.EqualValues(t, 1, f.update(DeadLetterUpdate{ID: other[0], Lend: "a"}))
	require.EqualValues(t, 1, f.update(DeadLetterUpdate{ID: other[0], Lend: "b"}))
	require.EqualValues(t, 1, f.update(DeadLetterUpdate{ID: other[0], Completed: "a"}))
	step(0, 3, "one destination of two is done")
	require.EqualValues(t, 1, f.update(DeadLetterUpdate{ID: other[0], Completed: "b"}))
	step(0, 2, "parked on both lends")

	deleteQueue(t, f.m, "other")
	step(0, 0, "deleting the source drops what it can and parks what is lent")
	require.Len(t, f.m.state.DeadLetters, 1, "the lent entry stays for its borrowers")

	require.EqualValues(t, 1, f.update(DeadLetterUpdate{ID: other[0], Release: "a"}))
	require.EqualValues(t, 1, f.update(DeadLetterUpdate{ID: other[0], Release: "b"}))
	step(0, 0, "drained")
	require.Nil(t, f.m.state.deadLetterPending, "an empty counter holds no map")
	f.requireNoLeak()
}

func TestDeadLetterPendingSurvivesAChangedMessageBody(t *testing.T) {
	f := newCustodyFix(t, MachineVersionCrossLend, 2, 40<<10, "a")
	require.EqualValues(t, 1, f.update(DeadLetterUpdate{ID: f.ids[0], Lend: "a"}))
	require.EqualValues(t, 1, f.update(DeadLetterUpdate{ID: f.ids[0], Completed: "a"}))
	require.EqualValues(t, 1, f.m.DeadLettering("src"))
	// A snapshot capture clears and reloads entry bodies in place.
	f.m.state.clearJournalBodies()
	require.EqualValues(t, 1, f.m.DeadLettering("src"))
	requireDeadLetterPending(t, f.m)
	f.requireRestoreRebuilds()
}

// The snapshot encoder runs on the clone off the apply loop, so the clone must
// not share the live pending count.
func TestCloneForSnapshotDoesNotShareDeadLetterPending(t *testing.T) {
	f := newCustodyFix(t, MachineVersionCrossLend, 3, 40<<10)
	require.Equal(t, uint64(3), f.m.DeadLettering("src"))
	clone := f.m.CloneForSnapshot()
	require.Equal(t, uint64(3), clone.DeadLettering("src"))

	clone.state.deleteDeadLetter(f.ids[0])
	clone.state.deleteDeadLetter(f.ids[1])
	require.Equal(t, uint64(1), clone.DeadLettering("src"))
	require.Equal(t, uint64(3), f.m.DeadLettering("src"), "the clone's change reached live state")
	requireDeadLetterPending(t, f.m)

	require.EqualValues(t, 1, f.update(DeadLetterUpdate{ID: f.ids[2], Plan: []string{"a"}}))
	require.EqualValues(t, 1, f.update(DeadLetterUpdate{ID: f.ids[2], Completed: "a"}))
	require.Equal(t, uint64(2), f.m.DeadLettering("src"))
	require.Equal(t, uint64(1), clone.DeadLettering("src"), "live apply reached the clone")
}
