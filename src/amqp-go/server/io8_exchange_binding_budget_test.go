package server

import (
	"bytes"
	"fmt"
	"math"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/tinylib/msgp/msgp"
)

// exchangeBombPayload is an exchangeSnapshot of count named exchanges whose binding arrays each
// hold bindings copies of one element, so the input is count*bindings*len(element) bytes and the
// decoded slices are count*bindings*sizeof(clusterBinding).
func exchangeBombPayload(count, bindings int, element []byte) []byte {
	b := msgp.AppendMapHeader(nil, 1)
	b = msgp.AppendString(b, "x")
	b = msgp.AppendArrayHeader(b, uint32(count))
	for i := range count {
		b = msgp.AppendMapHeader(b, 3)
		b = msgp.AppendString(b, "n")
		b = msgp.AppendString(b, fmt.Sprintf("e%05d", i))
		b = msgp.AppendString(b, "t")
		b = msgp.AppendString(b, "direct")
		b = msgp.AppendString(b, "b")
		b = msgp.AppendArrayHeader(b, uint32(bindings))
		for range bindings {
			b = append(b, element...)
		}
	}
	return b
}

func minimalBindingWire(t *testing.T) []byte {
	t.Helper()
	wire, err := (&clusterBinding{Target: clusterTarget{Queue: "q", Incarnation: 1}}).MarshalMsg(nil)
	require.NoError(t, err)
	require.Len(t, wire, minBindingWire)
	return wire
}

// An empty map is a valid zero binding to msgp, so 1 input byte used to allocate a 64 byte binding
// and an 8 MiB snapshot of 2000 exchanges allocated about 512 MB before any check ran.
func TestIO8ExchangeSnapshotEmptyBindingBombAllocatesLittle(t *testing.T) {
	payload := exchangeBombPayload(2000, maxExchangeBindings, []byte{0x80})
	require.Less(t, len(payload), maxExchangeSnapshot, "the bomb must fit the snapshot size limit")

	var decodeErr error
	alloc := io8Alloc(func() {
		var snapshot exchangeSnapshot
		decodeErr = unmarshalExchange(&snapshot, payload)
	})
	require.Error(t, decodeErr, "a binding with no queue or incarnation is not a legal binding")
	require.Less(t, alloc, uint64(1<<20), "refusing %d bytes allocated %d", len(payload), alloc)

	var restoreErr error
	snapshot := shardSnapshotWith(t, exchangeSnapshotFormat, payload)
	alloc = io8Alloc(func() { restoreErr = NewClusterMachine().Restore(snapshot) })
	require.Error(t, restoreErr)
	require.Less(t, alloc, uint64(1<<20), "restore of %d bytes allocated %d", len(payload), alloc)
}

// Valid bindings are charged at their Msgsize against one budget shared by every exchange, the
// same total the machine admits, so a snapshot of them cannot decode more than that legal state.
func TestIO8ExchangeSnapshotBindingBudgetIsShared(t *testing.T) {
	element := minimalBindingWire(t)
	count := (maxExchangeSnapshot - 1<<16) / (maxExchangeBindings * len(element))
	payload := exchangeBombPayload(count, maxExchangeBindings, element)
	require.Greater(t, count, 1)
	require.Less(t, len(payload), maxExchangeSnapshot)

	var decodeErr error
	alloc := io8Alloc(func() {
		var snapshot exchangeSnapshot
		decodeErr = unmarshalExchange(&snapshot, payload)
	})
	require.ErrorIs(t, decodeErr, msgp.ErrLimitExceeded, "the exchanges together exceed what the machine admits")
	legal := uint64(maxExchangeSnapshot) / uint64((&clusterBinding{Target: clusterTarget{Queue: "q", Incarnation: 1}}).Msgsize()) * 64
	require.Less(t, alloc, 2*legal, "allocated %d for %d input bytes, legal state holds %d", alloc, len(payload), legal)
}

func TestIO8ExchangeBindingsRefuseIllegalElements(t *testing.T) {
	for name, binding := range map[string]clusterBinding{
		"no queue":       {Target: clusterTarget{Incarnation: 1}},
		"no incarnation": {Target: clusterTarget{Queue: "q"}},
	} {
		t.Run(name, func(t *testing.T) {
			wire, err := binding.MarshalMsg(nil)
			require.NoError(t, err)
			var snapshot exchangeSnapshot
			require.Error(t, unmarshalExchange(&snapshot, exchangeBombPayload(1, 1, wire)))
		})
	}
	var snapshot exchangeSnapshot
	require.NoError(t, unmarshalExchange(&snapshot, exchangeBombPayload(2, 3, minimalBindingWire(t))))
	require.Len(t, snapshot.Exchanges, 2)
	require.Len(t, snapshot.Exchanges[1].Bindings, 3)

	var named exchangeSnapshot
	require.Error(t, unmarshalExchange(&named, rawExchangeSnapshot("a", "")), "an exchange without a name is not legal state")
}

func maximalExchangeCommands() []clusterExchangeCommand {
	name := strings.Repeat("n", 255)
	arguments := make([]byte, 64<<10)
	prune := make(targetList, maxExchangeBindings)
	for i := range prune {
		prune[i] = clusterTarget{Queue: strings.Repeat("q", 255), Incarnation: math.MaxUint64}
	}
	binding := clusterBinding{
		Target: clusterTarget{Queue: strings.Repeat("q", 255), Incarnation: math.MaxUint64},
		Key:    strings.Repeat("k", 255), Arguments: arguments,
	}
	return []clusterExchangeCommand{
		{Kind: exchangePrune, Name: name, Prune: prune},
		{Kind: exchangeBind, Name: name, Binding: binding, Exchange: clusterExchange{Name: name, Type: "headers", Durable: true, Internal: true, Arguments: arguments}},
		{Kind: exchangeDeclare, Name: name, Binding: binding, Exchange: clusterExchange{Name: name, Type: "headers", Durable: true, Internal: true, Arguments: arguments}},
	}
}

func TestIO8ExchangeMaximalCommandFits(t *testing.T) {
	largest := 0
	for _, command := range maximalExchangeCommands() {
		entry := exchangeEntry(t, command)
		largest = max(largest, len(entry))
		require.LessOrEqual(t, len(entry), maxExchangeCommand, "%s", command.Kind)
	}
	require.Greater(t, 2*largest, maxExchangeCommand, "the cap must stay within 2x of the largest legal command (%d bytes)", largest)

	machine := NewClusterMachine()
	declared, err := machine.ApplyCommitted(exchangeEntry(t, maximalExchangeCommands()[2]), true)
	require.NoError(t, err)
	var reply clusterExchangeReply
	require.NoError(t, unmarshalExchange(&reply, declared))
	require.Empty(t, reply.Code, "a maximal declare is applied, not refused")
	require.Contains(t, machine.exchanges, strings.Repeat("n", 255))
}

func TestIO8ExchangeOversizeCommandRefusedBeforeDecode(t *testing.T) {
	// A well formed list command with one unknown key that skips a bin decodes fine at any size,
	// so only the size check refuses the big one. The nest is what a decode would walk to the
	// recursion limit.
	listWithPad := func(pad int) []byte {
		b := msgp.AppendMapHeader([]byte{exchangePrefix}, 2)
		b = msgp.AppendString(b, "k")
		b = msgp.AppendString(b, exchangeList)
		b = msgp.AppendString(b, "z")
		return msgp.AppendBytes(b, make([]byte, pad))
	}
	nest := append([]byte{exchangePrefix}, bytes.Repeat([]byte{0x91}, maxExchangeCommand)...)
	nest = append(nest, 0xc0)

	machine := NewClusterMachine()
	code := func(entry []byte) string {
		reply, err := machine.ApplyCommitted(entry, true)
		require.NoError(t, err)
		var decoded clusterExchangeReply
		require.NoError(t, unmarshalExchange(&decoded, reply))
		return decoded.Code
	}
	require.Empty(t, code(listWithPad(1024)), "the same command under the cap is applied")

	for name, entry := range map[string][]byte{"nested": nest, "padded": listWithPad(maxExchangeCommand)} {
		before := machine.QueueStats().AppliedEntries[0]
		require.Equal(t, "invalid", code(entry), name)
		require.Equal(t, before, machine.QueueStats().AppliedEntries[0], "%s: a refused entry is not counted as applied", name)
		_, err := machine.Query(entry)
		require.Error(t, err, name)
	}
}
