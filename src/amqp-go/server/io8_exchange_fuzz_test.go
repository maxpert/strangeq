package server

import (
	"bytes"
	"testing"

	"github.com/stretchr/testify/require"
)

// Each target feeds mutated bytes to one decoder. A decode must not panic, must stay within 64 KiB
// plus the largest repeated element per input byte, and on success its value must re-encode and
// decode to the same bytes.
func io8FuzzExchangeDecoder(f *testing.F, name string) {
	maxElem := io8MaxElem(clusterExchangeCommand{}, clusterExchangeReply{}, exchangeSnapshot{})
	require.GreaterOrEqual(f, int(maxElem), 16)
	for _, d := range io8ExchangeDecoders(io8SeedT()) {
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

func FuzzIO8ExchangeApply(f *testing.F)       { io8FuzzExchangeDecoder(f, "ExchangeApply") }
func FuzzIO8ExchangeQuery(f *testing.F)       { io8FuzzExchangeDecoder(f, "ExchangeQuery") }
func FuzzIO8DecodeExchangeReply(f *testing.F) { io8FuzzExchangeDecoder(f, "ExchangeReply") }
func FuzzIO8ExchangeRestore(f *testing.F)     { io8FuzzExchangeDecoder(f, "ExchangeRestore") }

// io8SeedT is a *testing.T for building seeds: a fuzz target has no *testing.T until f.Fuzz runs, and
// the fixture builders only report failures through it. A failure would panic, and the fuzz run fails.
func io8SeedT() *testing.T { return new(testing.T) }
