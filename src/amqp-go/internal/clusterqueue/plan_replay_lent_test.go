package clusterqueue

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestPlanReplayRefusedWhileLent(t *testing.T) {
	f := newCustodyFix(t, 1, 40<<10, "a", "b")
	id := f.ids[0]
	require.EqualValues(t, 1, f.update(DeadLetterUpdate{ID: id, Plan: []string{"a", "b"}}), "an exact replay is acked while nothing is lent")
	require.EqualValues(t, 1, f.update(DeadLetterUpdate{ID: id, Lend: "a"}))
	before := mustSnapshot(t, f.m)
	require.Zero(t, f.update(DeadLetterUpdate{ID: id, Plan: []string{"a", "b"}}), "a replay must not fence a copy while a destination is lent")
	require.Equal(t, before, mustSnapshot(t, f.m), "a refused replay changes nothing")
	require.Equal(t, QueueNames{"a"}, f.entry(0).Lent)

	// The other updates of a batch keep their own bits.
	require.EqualValues(t, 0b10, f.update(DeadLetterUpdate{ID: id, Plan: []string{"a", "b"}}, DeadLetterUpdate{ID: id, Authorize: "b"}))

	old := newCustodyFix(t, 1, 40<<10, "a", "b")
	oldImage := mustSnapshot(t, old.m)
	require.EqualValues(t, 1, old.update(DeadLetterUpdate{ID: old.ids[0], Plan: []string{"a", "b"}}), "below version 3 a replay is acked as before")
	require.Equal(t, oldImage, mustSnapshot(t, old.m))
}
