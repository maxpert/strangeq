package server

import (
	"encoding/binary"
	"fmt"
	"reflect"
	"runtime"
	"strings"
	"testing"

	"github.com/maxpert/amqp-go/internal/wirebound/wirelint"
	"github.com/stretchr/testify/require"
	"github.com/tinylib/msgp/msgp"
)

// rawExchangeSnapshot builds an exchange snapshot payload with msgp primitives, independent of the
// generated code: {"x": [{"n": name, "t": "direct"}, ...]}.
func rawExchangeSnapshot(names ...string) []byte {
	b := msgp.AppendMapHeader(nil, 1)
	b = msgp.AppendString(b, "x")
	b = msgp.AppendArrayHeader(b, uint32(len(names)))
	for _, name := range names {
		b = msgp.AppendMapHeader(b, 2)
		b = msgp.AppendString(b, "n")
		b = msgp.AppendString(b, name)
		b = msgp.AppendString(b, "t")
		b = msgp.AppendString(b, "direct")
	}
	return b
}

// shardSnapshotWith replaces the exchange payload of an empty machine's snapshot, keeping its
// queue state, and frames it with the given format byte.
func shardSnapshotWith(t *testing.T, format byte, payload []byte) []byte {
	t.Helper()
	empty := captureShardSnapshot(t, NewClusterMachine())
	length := int(binary.BigEndian.Uint32(empty[1:5]))
	out := binary.BigEndian.AppendUint32([]byte{format}, uint32(len(payload)))
	out = append(out, payload...)
	return append(out, empty[5+length:]...)
}

func declareExchange(t *testing.T, m *ClusterMachine, name string) {
	t.Helper()
	reply, err := m.ApplyCommitted(exchangeEntry(t, clusterExchangeCommand{
		Kind: exchangeDeclare, Name: name, Exchange: clusterExchange{Name: name, Type: "direct", Durable: true},
	}), true)
	require.NoError(t, err)
	require.Equal(t, msgp.MapType, msgp.NextType(reply))
}

func TestIO8ExchangeCommandRoundTrip(t *testing.T) {
	commands := []clusterExchangeCommand{
		{Kind: exchangeDeclare, Name: "events", Exchange: clusterExchange{Name: "events", Type: "topic", Durable: true, Internal: true, Arguments: []byte{0, 0, 0, 0}}},
		{Kind: exchangeDescribe, Name: "events"},
		{Kind: exchangeDelete, Name: "events", IfUnused: true},
		{Kind: exchangeBind, Name: "events", Binding: clusterBinding{Target: clusterTarget{Queue: "jobs", Incarnation: 7}, Key: "a.*", Arguments: []byte{1, 2, 3}}},
		{Kind: exchangeUnbind, Name: "events", Binding: clusterBinding{Target: clusterTarget{Queue: "jobs", Incarnation: 7}, Key: "a.*"}},
		{Kind: exchangePrune, Name: "events", Prune: []clusterTarget{{Queue: "a", Incarnation: 1}, {Queue: "b", Incarnation: 2}}},
		{Kind: exchangeList},
	}
	for _, command := range commands {
		t.Run(command.Kind, func(t *testing.T) {
			wire, err := exchangeRequest(command)
			require.NoError(t, err)
			require.Equal(t, exchangePrefix, wire[0])
			require.Equal(t, msgp.MapType, msgp.NextType(wire[1:]), "the body is a msgp map, not JSON")
		})
	}

	machine := NewClusterMachine()
	for _, command := range commands[:2] {
		reply, err := machine.ApplyCommitted(exchangeEntry(t, command), true)
		require.NoError(t, err)
		require.Equal(t, msgp.MapType, msgp.NextType(reply), "the reply is a msgp map")
	}
	read, err := machine.Query(exchangeEntry(t, commands[1]))
	require.NoError(t, err)
	require.Equal(t, msgp.MapType, msgp.NextType(read))
}

func TestIO8ExchangeSnapshotSortedAndDeterministic(t *testing.T) {
	names := []string{"zeta", "alpha", "mid", "beta", "omega"}
	build := func(order []int) []byte {
		machine := NewClusterMachine()
		for _, i := range order {
			declareExchange(t, machine, names[i])
		}
		for _, i := range order {
			reply, err := machine.ApplyCommitted(exchangeEntry(t, clusterExchangeCommand{
				Kind: exchangeBind, Name: names[i],
				Binding: clusterBinding{Target: clusterTarget{Queue: "q" + names[i], Incarnation: 1}, Key: names[i]},
			}), true)
			require.NoError(t, err)
			require.Equal(t, msgp.MapType, msgp.NextType(reply))
		}
		return captureShardSnapshot(t, machine)
	}
	first := build([]int{0, 1, 2, 3, 4})
	require.Equal(t, exchangeSnapshotFormat, first[0], "the exchange snapshot format byte")
	length := int(binary.BigEndian.Uint32(first[1:5]))
	require.Equal(t, msgp.MapType, msgp.NextType(first[5:5+length]), "the exchange payload is a msgp map")
	for _, order := range [][]int{{4, 3, 2, 1, 0}, {2, 0, 4, 1, 3}, {1, 3, 0, 2, 4}} {
		require.Equal(t, first, build(order), "insertion order must not change the bytes")
	}
	machine := NewClusterMachine()
	for _, name := range names {
		declareExchange(t, machine, name)
	}
	for range 100 {
		require.Equal(t, captureShardSnapshot(t, machine), captureShardSnapshot(t, machine))
	}

	restored := NewClusterMachine()
	require.NoError(t, restored.Restore(first))
	require.Equal(t, first, captureShardSnapshot(t, restored))
}

func TestIO8ExchangeRestoreRefusesUnsortedOrDuplicate(t *testing.T) {
	good := NewClusterMachine()
	require.NoError(t, good.Restore(shardSnapshotWith(t, exchangeSnapshotFormat, rawExchangeSnapshot("a", "b", "c"))), "strictly increasing names restore")
	require.Len(t, good.exchanges, 3)

	for name, names := range map[string][]string{
		"unsorted":            {"b", "a"},
		"duplicate":           {"a", "a"},
		"duplicate after one": {"a", "b", "b"},
		"empty name":          {""},
		"descending tail":     {"a", "c", "b"},
	} {
		t.Run(name, func(t *testing.T) {
			machine := NewClusterMachine()
			declareExchange(t, machine, "kept")
			require.Error(t, machine.Restore(shardSnapshotWith(t, exchangeSnapshotFormat, rawExchangeSnapshot(names...))))
			require.Contains(t, machine.exchanges, "kept", "a refused restore leaves the machine alone")
			require.Len(t, machine.exchanges, 1)
		})
	}
	trailing := append(rawExchangeSnapshot("a"), 0xc0)
	require.Error(t, NewClusterMachine().Restore(shardSnapshotWith(t, exchangeSnapshotFormat, trailing)), "bytes after the snapshot value are refused")
	require.Error(t, NewClusterMachine().Restore(shardSnapshotWith(t, 1, rawExchangeSnapshot("a"))), "format byte 1 is the old JSON format")
}

func TestIO8ExchangeByteCapDecidesAlike(t *testing.T) {
	// The size a record charges against the cap depends on field lengths only, so every replica
	// decides the same limit whatever bytes the strings hold.
	plain := clusterExchange{Name: strings.Repeat("a", 200), Type: "direct", Arguments: []byte(strings.Repeat("a", 100)),
		Bindings: []clusterBinding{{Target: clusterTarget{Queue: strings.Repeat("a", 100), Incarnation: 1}, Key: strings.Repeat("a", 100)}}}
	escaped := clusterExchange{Name: strings.Repeat("\x01", 200), Type: "direct", Arguments: []byte(strings.Repeat("\x00", 100)),
		Bindings: []clusterBinding{{Target: clusterTarget{Queue: strings.Repeat("\x01", 100), Incarnation: 1}, Key: strings.Repeat("\"", 100)}}}
	require.Equal(t, exchangeRecordSize(plain), exchangeRecordSize(escaped))
	require.Zero(t, exchangeRecordSize(clusterExchange{}))

	// A machine that grew record by record and one restored from its snapshot hold the same byte
	// count and refuse the same next command.
	fill := func(m *ClusterMachine) (limitAt int) {
		for id := 0; id < maxClusterExchanges; id++ {
			name := fmt.Sprintf("%04d%s", id, strings.Repeat("\x01", 251))
			declared := m.applyExchange(clusterExchangeCommand{Kind: exchangeDeclare, Name: name, Exchange: clusterExchange{Name: name, Type: "direct", Durable: true}})
			if declared.Code == "limit" {
				return id
			}
			require.NoError(t, declared.err(name))
			for key := range 8 {
				bound := m.applyExchange(clusterExchangeCommand{Kind: exchangeBind, Name: name, Binding: clusterBinding{
					Target: clusterTarget{Queue: strings.Repeat("\x01", 255), Incarnation: 1}, Key: fmt.Sprintf("%s%d", strings.Repeat("\x01", 254), key)}})
				if bound.Code == "limit" {
					return id
				}
				require.NoError(t, bound.err(name))
			}
		}
		return maxClusterExchanges
	}
	grown := NewClusterMachine()
	limitAt := fill(grown)
	require.Less(t, limitAt, maxClusterExchanges, "the fixture reaches the byte cap before the count cap")
	snapshot := captureShardSnapshot(t, grown)
	require.LessOrEqual(t, int(binary.BigEndian.Uint32(snapshot[1:5])), maxExchangeSnapshot)
	restored := NewClusterMachine()
	require.NoError(t, restored.Restore(snapshot))
	require.Equal(t, grown.exchangeBytes, restored.exchangeBytes)
	require.Equal(t, fill(NewClusterMachine()), limitAt, "a second replica stops at the same exchange")
}

// normalize makes nil and empty slices alike: omitempty drops a nil slice but msgp keeps an empty
// non-nil one, so equality is checked after decode.
func normalizeExchange(ex *clusterExchange) {
	if len(ex.Arguments) == 0 {
		ex.Arguments = nil
	}
	if len(ex.Bindings) == 0 {
		ex.Bindings = nil
	}
	for i := range ex.Bindings {
		if len(ex.Bindings[i].Arguments) == 0 {
			ex.Bindings[i].Arguments = nil
		}
	}
}

func normalizeCommand(c *clusterExchangeCommand) {
	normalizeExchange(&c.Exchange)
	if len(c.Binding.Arguments) == 0 {
		c.Binding.Arguments = nil
	}
	if len(c.Prune) == 0 {
		c.Prune = nil
	}
}

func TestIO8ExchangeCodecRoundTripsEveryShape(t *testing.T) {
	full := clusterExchange{Name: "events", Type: "topic", Durable: true, Internal: true, Arguments: []byte{0, 0, 0, 0}, Bindings: bindingList{
		{Target: clusterTarget{Queue: "jobs", Incarnation: 7}, Key: "a.*", Arguments: []byte{1, 2, 3}},
		{Target: clusterTarget{Queue: "other", Incarnation: 1 << 40}},
	}}
	commands := []clusterExchangeCommand{
		{Kind: exchangeDeclare, Name: "events", Exchange: full},
		{Kind: exchangeDescribe, Name: "events"},
		{Kind: exchangeDelete, Name: "events", IfUnused: true},
		{Kind: exchangeBind, Name: "events", Binding: full.Bindings[0]},
		{Kind: exchangeUnbind, Name: "events", Binding: full.Bindings[1]},
		{Kind: exchangePrune, Name: "events", Prune: targetList{{Queue: "a", Incarnation: 1}, {Queue: "b", Incarnation: 2}}},
		{Kind: exchangeList},
		{},
	}
	for _, command := range commands {
		encoded, err := command.MarshalMsg(nil)
		require.NoError(t, err)
		require.LessOrEqual(t, len(encoded), command.Msgsize(), "Msgsize is an upper bound")
		var decoded clusterExchangeCommand
		rest, err := decoded.UnmarshalMsg(encoded)
		require.NoError(t, err)
		require.Empty(t, rest)
		want := command
		normalizeCommand(&want)
		normalizeCommand(&decoded)
		require.Equal(t, want, decoded, command.Kind)
		again, err := decoded.MarshalMsg(nil)
		require.NoError(t, err)
		require.Equal(t, encoded, again)
		for range 100 {
			next, err := command.MarshalMsg(nil)
			require.NoError(t, err)
			require.Equal(t, encoded, next, "encoding is deterministic")
		}
	}

	replies := []clusterExchangeReply{
		{},
		{Code: "missing"},
		{Exchange: full},
		{Exchanges: exchangeRecords{{Name: "a", Type: "direct"}, full}},
	}
	for _, reply := range replies {
		encoded, err := reply.MarshalMsg(nil)
		require.NoError(t, err)
		require.LessOrEqual(t, len(encoded), reply.Msgsize())
		var decoded clusterExchangeReply
		require.NoError(t, unmarshalExchange(&decoded, encoded))
		normalizeExchange(&decoded.Exchange)
		want := reply
		normalizeExchange(&want.Exchange)
		for i := range decoded.Exchanges {
			normalizeExchange(&decoded.Exchanges[i])
		}
		for i := range want.Exchanges {
			normalizeExchange(&want.Exchanges[i])
		}
		if len(decoded.Exchanges) == 0 {
			decoded.Exchanges = nil
		}
		require.Equal(t, want, decoded)
	}

	// The machine answers garbage and trailing bytes with the invalid code, and applies nothing.
	machine := NewClusterMachine()
	valid := exchangeEntry(t, commands[0])
	for name, wire := range map[string][]byte{
		"trailing byte": append(append([]byte(nil), valid...), 0xc0),
		"old json":      append([]byte{exchangePrefix}, `{"Kind":"declare","Name":"events"}`...),
		"empty body":    {exchangePrefix},
		"truncated":     valid[:len(valid)-3],
	} {
		reply, err := machine.ApplyCommitted(wire, true)
		require.NoError(t, err, name)
		var decoded clusterExchangeReply
		require.NoError(t, unmarshalExchange(&decoded, reply), name)
		require.Equal(t, "invalid", decoded.Code, name)
	}
	require.Empty(t, machine.exchanges)
	_, err := machine.Query(append(append([]byte(nil), exchangeEntry(t, commands[1])...), 0xc0))
	require.Error(t, err, "a query with trailing bytes is refused")
}

func TestIO8ExchangeDecodeTargetsStartZero(t *testing.T) {
	machine := NewClusterMachine()
	full := exchangeEntry(t, clusterExchangeCommand{Kind: exchangeDeclare, Name: "full", Exchange: clusterExchange{Name: "full", Type: "topic", Durable: true, Internal: true, Arguments: []byte{9}}})
	minimal := exchangeEntry(t, clusterExchangeCommand{Kind: exchangeDescribe, Name: "full"})
	_, err := machine.ApplyCommitted(full, true)
	require.NoError(t, err)
	reply, err := machine.ApplyCommitted(minimal, true)
	require.NoError(t, err)
	var decoded clusterExchangeReply
	require.NoError(t, unmarshalExchange(&decoded, reply))
	require.Equal(t, "full", decoded.Exchange.Name)
	// A reply that omits every field must not carry over a previous decode.
	var empty clusterExchangeReply
	require.NoError(t, unmarshalExchange(&empty, []byte{0x80}))
	require.Equal(t, clusterExchangeReply{}, empty)
}

func allocated(f func()) uint64 {
	prev := runtime.GOMAXPROCS(1)
	defer runtime.GOMAXPROCS(prev)
	runtime.GC()
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	f()
	runtime.ReadMemStats(&after)
	return after.TotalAlloc - before.TotalAlloc
}

func TestIO8ExchangeBoundedTypesRefuseHugeCounts(t *testing.T) {
	array32 := []byte{0xdd, 0xff, 0xff, 0xff, 0xff}
	keyed := func(key string, value []byte) []byte {
		return append(append(msgp.AppendMapHeader(nil, 1), msgp.AppendString(nil, key)...), value...)
	}
	cases := map[string]func() error{
		"bindings": func() error { var v clusterExchange; _, err := v.UnmarshalMsg(keyed("b", array32)); return err },
		"prune":    func() error { var v clusterExchangeCommand; _, err := v.UnmarshalMsg(keyed("p", array32)); return err },
		"exchanges": func() error {
			var v clusterExchangeReply
			_, err := v.UnmarshalMsg(keyed("X", array32))
			return err
		},
		"snapshot": func() error { var v exchangeSnapshot; _, err := v.UnmarshalMsg(keyed("x", array32)); return err },
		"str32 name": func() error {
			var v clusterExchangeCommand
			_, err := v.UnmarshalMsg(keyed("n", []byte{0xdb, 0xff, 0xff, 0xff, 0xff}))
			return err
		},
		"bin32 arguments": func() error {
			var v clusterExchange
			_, err := v.UnmarshalMsg(keyed("a", []byte{0xc6, 0xff, 0xff, 0xff, 0xff}))
			return err
		},
		"count within cap but beyond input": func() error {
			var v clusterExchange
			_, err := v.UnmarshalMsg(keyed("b", []byte{0xdd, 0, 0, 0x0f, 0xff}))
			return err
		},
	}
	for name, decode := range cases {
		t.Run(name, func(t *testing.T) {
			var err error
			delta := allocated(func() { err = decode() })
			require.Error(t, err)
			require.Less(t, delta, uint64(64<<10))
		})
	}
}

func TestIO8WireFieldsOnePerLine(t *testing.T) {
	wirelint.OnePerLine(t, "cluster_exchange_wire.go")
}

func TestIO8GeneratedDecodersBoundEveryHeader(t *testing.T) {
	wirelint.HeadersBounded(t, "cluster_exchange_wire_gen.go", "Bindings", "Prune", "Exchanges")
}

func TestIO8WireBoundsEveryRepeatedField(t *testing.T) {
	unmarshaler := reflect.TypeOf((*msgp.Unmarshaler)(nil)).Elem()
	seen := map[reflect.Type]bool{}
	var walk func(reflect.Type)
	walk = func(typ reflect.Type) {
		if seen[typ] {
			return
		}
		seen[typ] = true
		switch typ.Kind() {
		case reflect.Pointer:
			walk(typ.Elem())
		case reflect.Struct:
			for i := range typ.NumField() {
				f := typ.Field(i)
				if f.Tag.Get("msg") == "-" {
					continue
				}
				switch f.Type.Kind() {
				case reflect.Slice, reflect.Map:
					if f.Type.Kind() == reflect.Slice && f.Type.Elem().Kind() == reflect.Uint8 {
						continue // msgp checks the input before it allocates bytes
					}
					require.NotEmpty(t, f.Type.Name(), "%s.%s must be a bounded named type", typ.Name(), f.Name)
					require.True(t, reflect.PointerTo(f.Type).Implements(unmarshaler), "%s.%s must decode through its own bounded UnmarshalMsg", typ.Name(), f.Name)
					walk(f.Type.Elem())
				default:
					walk(f.Type)
				}
			}
		}
	}
	for _, root := range []any{clusterExchangeCommand{}, clusterExchangeReply{}, exchangeSnapshot{}} {
		walk(reflect.TypeOf(root))
	}
	require.NotEmpty(t, seen)
}

func TestIO8CatalogCacheViewWalk(t *testing.T) {
	placement := func(group, index uint64) []byte {
		b := msgp.AppendMapHeader(nil, 4)
		b = msgp.AppendString(b, "g")
		b = msgp.AppendUint64(b, group)
		b = msgp.AppendString(b, "x")
		b = msgp.AppendUint64(b, index)
		b = msgp.AppendString(b, "v")
		b = msgp.AppendArrayHeader(b, 1)
		b = msgp.AppendUint64(b, 1)
		b = msgp.AppendString(b, "l")
		return msgp.AppendArrayHeader(b, 0)
	}
	raw := msgp.AppendMapHeader(nil, 4)
	raw = msgp.AppendString(raw, "c")
	raw = msgp.AppendString(raw, "cluster")
	raw = msgp.AppendString(raw, "e")
	raw = msgp.AppendUint64(raw, 5)
	raw = msgp.AppendString(raw, "k")
	raw = append(raw, placement(1, 11)...)
	raw = msgp.AppendString(raw, "p")
	raw = msgp.AppendArrayHeader(raw, 2)
	raw = append(raw, placement(2, 22)...)
	raw = append(raw, placement(3, 33)...)
	view, err := readCatalogCacheView(raw)
	require.NoError(t, err)
	require.Equal(t, catalogCacheView{Epoch: 5, Catalog: cachedPlacement{1, 11}, Placements: []cachedPlacement{{2, 22}, {3, 33}}}, view)
	_, err = readCatalogCacheView(raw[:len(raw)-2])
	require.Error(t, err)
}
