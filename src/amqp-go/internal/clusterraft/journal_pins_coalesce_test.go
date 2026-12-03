package clusterraft

import (
	"testing"

	"github.com/stretchr/testify/require"
)

// I6: a registered pin set is held as ranges coalesced under the held-range
// rules, so a checkpoint of one message per span pins a fraction of a range per
// message. Coalescing never crosses an extent boundary.
func TestCoalescePinsWithinExtent(t *testing.T) {
	const extent = 1 << 20
	s := &journalSegmentStorage{manifest: journalSegmentManifest{extents: []journalSegmentExtent{
		{base: 0, sealedBytes: extent}, {base: extent, sealedBytes: extent},
	}}}
	r := func(start, end int64) journalRetirementRange { return journalRetirementRange{start: start, end: end} }
	for _, c := range []struct {
		name     string
		in, want []journalRetirementRange
	}{
		{"gaps up to journalHeldGap merge", []journalRetirementRange{r(0, 100), r(200, 300), r(300+journalHeldGap, 5000)},
			[]journalRetirementRange{r(0, 5000)}},
		{"a wider gap starts a range", []journalRetirementRange{r(0, 100), r(100+journalHeldGap+1, 5000)},
			[]journalRetirementRange{r(0, 100), r(100+journalHeldGap+1, 5000)}},
		{"a range stops at journalHeldRangeMax", []journalRetirementRange{r(0, journalHeldRangeMax-10), r(journalHeldRangeMax-10, journalHeldRangeMax), r(journalHeldRangeMax, journalHeldRangeMax+1)},
			[]journalRetirementRange{r(0, journalHeldRangeMax), r(journalHeldRangeMax, journalHeldRangeMax+1)}},
		{"overlaps merge past the cap", []journalRetirementRange{r(0, journalHeldRangeMax), r(10, journalHeldRangeMax+10)},
			[]journalRetirementRange{r(0, journalHeldRangeMax+10)}},
		{"never across an extent boundary", []journalRetirementRange{r(extent-100, extent-2), r(extent+2, extent+100)},
			[]journalRetirementRange{r(extent-100, extent-2), r(extent+2, extent+100)}},
	} {
		got := s.coalescePinsLocked(c.in)
		require.Equal(t, c.want, got, "I6: %s", c.name)
	}
}

func TestRegisterPinsCoalescesWithinExtent(t *testing.T) {
	_, reader, extentBytes := pinFixtureStore(t, false)
	store := reader.store
	store.processRoots = &journalProcessRoots{} // bases are derived only on a rooted store
	extents := manifestExtents(store)
	second := extents[1].base
	require.Equal(t, extentBytes, second)
	r := func(start, end int64) journalRetirementRange { return journalRetirementRange{start: start, end: end} }
	exact := []journalRetirementRange{r(10, 20), r(30, 40), r(second-8, second-2), r(second+2, second+9)}

	blob := journalPinOwner{group: 3, name: "raft-snap-c"}
	require.NoError(t, store.registerPins(blob, journalPinSet{spans: exact}),
		"a set with spans either side of an extent boundary registers")
	require.Equal(t, journalPinSet{
		spans: []journalRetirementRange{r(10, second-2), r(second+2, second+9)},
		bases: []int64{extents[0].base, second},
	}, pinsSnapshot(store)[blob], "I6: pins coalesce inside an extent, never across one; bases are the exact spans' extents")
	require.NoError(t, store.registerPins(blob, journalPinSet{spans: exact}), "I6: re-registering the exact set is a no-op")

	xfer := journalPinOwner{group: 3, name: journalPinTransferPrefix + "9"}
	require.NoError(t, store.registerPins(xfer, journalPinSet{spans: exact[1:2]}))
	require.NoError(t, store.registerPins(xfer, journalPinSet{spans: []journalRetirementRange{exact[0], exact[3]}}))
	require.Equal(t, journalPinSet{spans: []journalRetirementRange{r(10, 40), r(second+2, second+9)}},
		pinsSnapshot(store)[xfer], "I6: a transfer's union is re-coalesced")
}
