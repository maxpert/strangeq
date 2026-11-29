package cluster

import (
	"bytes"
	"testing"

	"github.com/stretchr/testify/require"
)

// Each target feeds mutated bytes to one decoder. A decode must not panic, must stay within 64 KiB
// plus the largest repeated element per input byte, and on success its value must re-encode and
// decode to the same bytes.
func io8FuzzClusterDecoder(f *testing.F, name string) {
	maxElem := io8MaxElem(viewWire{}, catalogCommand{}, catalogReply{}, catalogSnapshot{}, identity{}, peerActivation{})
	require.GreaterOrEqual(f, int(maxElem), 16)
	for _, d := range io8ClusterDecoders(io8SeedT()) {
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

func FuzzIO8CatalogApply(f *testing.F)       { io8FuzzClusterDecoder(f, "CatalogApply") }
func FuzzIO8CatalogRestore(f *testing.F)     { io8FuzzClusterDecoder(f, "CatalogRestore") }
func FuzzIO8DecodeCatalogReply(f *testing.F) { io8FuzzClusterDecoder(f, "CatalogReply") }
func FuzzIO8DecodeView(f *testing.F)         { io8FuzzClusterDecoder(f, "View") }
func FuzzIO8DecodeIdentity(f *testing.F)     { io8FuzzClusterDecoder(f, "Identity") }
func FuzzIO8DecodePeerActivation(f *testing.F) {
	io8FuzzClusterDecoder(f, "PeerActivation")
}

// io8SeedT is a *testing.T for building seeds: a fuzz target has no *testing.T until f.Fuzz runs, and
// the fixture builders only report failures through it. A failure would panic, and the fuzz run fails.
func io8SeedT() *testing.T { return new(testing.T) }
