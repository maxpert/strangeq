package clusterqueue

import (
	"bytes"
	"testing"

	"github.com/stretchr/testify/require"
)

// Each target feeds mutated frames to one decoder. A decode must not panic, must stay within 64 KiB
// plus the largest repeated element per input byte, and on success its value must re-encode and
// decode to the same bytes.
func io8FuzzDecoder(f *testing.F, name string) {
	maxElem := io8MaxElem(QueueCommand{}, QueueResponse{}, DeadLetterPage{}, borrowedBodyRequest{}, borrowedBodyReply{}, borrowReleasePage{})
	require.GreaterOrEqual(f, int(maxElem), 16)
	for _, d := range io8Decoders(io8SeedT()) {
		if d.name != name {
			continue
		}
		for _, seed := range d.seeds {
			f.Add(seed)
		}
		f.Fuzz(func(t *testing.T, data []byte) {
			input := bytes.Clone(data)
			var check func(*testing.T)
			var err error
			io8CheckAlloc(t, input, maxElem, func() { check, err = d.decode(input) })
			if err == nil {
				check(t)
			}
		})
		return
	}
	f.Fatalf("no decoder %s", name)
}

func FuzzIO8DecodeCommand(f *testing.F)           { io8FuzzDecoder(f, "Command") }
func FuzzIO8DecodeResponse(f *testing.F)          { io8FuzzDecoder(f, "Response") }
func FuzzIO8DecodeAssignmentRequest(f *testing.F) { io8FuzzDecoder(f, "AssignmentRequest") }
func FuzzIO8DecodeAssignmentReplicaRequest(f *testing.F) {
	io8FuzzDecoder(f, "AssignmentReplicaRequest")
}
func FuzzIO8DecodeAssignmentPage(f *testing.F)        { io8FuzzDecoder(f, "AssignmentPage") }
func FuzzIO8DecodeAssignmentReplicaPage(f *testing.F) { io8FuzzDecoder(f, "AssignmentReplicaPage") }
func FuzzIO8DecodeDeadLetterPage(f *testing.F)        { io8FuzzDecoder(f, "DeadLetterPage") }
func FuzzIO8DecodeBorrowedBodyRequest(f *testing.F)   { io8FuzzDecoder(f, "BorrowedBodyRequest") }
func FuzzIO8DecodeBorrowedBodies(f *testing.F)        { io8FuzzDecoder(f, "BorrowedBodies") }
func FuzzIO8DecodeBorrowReleasePage(f *testing.F)     { io8FuzzDecoder(f, "BorrowReleasePage") }

// FuzzIO8RestoreRefs mutates the v3 queue state; the refs and journal stay those of the seed. A
// restore that succeeds must snapshot to state that restores to the same snapshot.
func FuzzIO8RestoreRefs(f *testing.F) {
	state, refs, retain := io8RestoreSeed(io8SeedT())
	f.Add(state)
	// The bound is the spec's 160 B/byte.
	f.Fuzz(func(t *testing.T, data []byte) {
		input := bytes.Clone(data)
		var m *Machine
		var err error
		io8CheckAlloc(t, input, 160, func() { m = &Machine{}; err = m.RestoreRefs(input, refs, retain) })
		if err != nil {
			return
		}
		first, firstRefs, err := m.CaptureRefSnapshot()()
		require.NoError(t, err)
		again := &Machine{}
		require.NoError(t, again.RestoreRefs(first, firstRefs, retain))
		second, _, err := again.CaptureRefSnapshot()()
		require.NoError(t, err)
		require.True(t, bytes.Equal(first, second), "a restored snapshot does not snapshot to itself")
	})
}

// io8SeedT is a *testing.T for building seeds: a fuzz target has no *testing.T until f.Fuzz runs, and
// the fixture builders only report failures through it. A failure would panic, and the fuzz run fails.
func io8SeedT() *testing.T { return new(testing.T) }
