package server

import (
	"bytes"
	"encoding/binary"
	"go/ast"
	"go/parser"
	"go/token"
	"reflect"
	"runtime"
	"strconv"
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/tinylib/msgp/msgp"
)

// io8ExchangeDecoder is one decoder of the exchange wire: seeds it accepts, and the decode itself. A
// successful decode returns the check that its value re-encodes and decodes to the same bytes. The
// restore decoder takes a whole shard snapshot, so wrap puts a bombed payload back into one.
type io8ExchangeDecoder struct {
	name    string
	seeds   [][]byte
	payload func(seed []byte) []byte
	wrap    func(seed, payload []byte) []byte
	decode  func(raw []byte) (check func(*testing.T), err error)
}

var errExchangeInvalid = errorString("invalid")

type errorString string

func (e errorString) Error() string { return string(e) }

func io8ExchangeSeeds(t *testing.T) (commands, queries, replies, snapshots [][]byte) {
	t.Helper()
	full := clusterExchange{Name: "events", Type: "topic", Durable: true, Internal: true, Arguments: []byte{0, 0, 0, 0}, Bindings: bindingList{
		{Target: clusterTarget{Queue: "jobs", Incarnation: 7}, Key: "a.*", Arguments: []byte{1, 2, 3}},
		{Target: clusterTarget{Queue: "other", Incarnation: 1 << 40}},
	}, ExchangeBindings: exchangeBindingList{{Destination: "other-events", Key: "a.*"}}}
	body := func(entry []byte) []byte { return entry[1:] }
	for _, c := range []clusterExchangeCommand{
		{Kind: exchangeDeclare, Name: "events", Exchange: full},
		{Kind: exchangeDelete, Name: "events", IfUnused: true},
		{Kind: exchangeBind, Name: "events", Binding: full.Bindings[0]},
		{Kind: exchangeUnbind, Name: "events", Binding: full.Bindings[1]},
		{Kind: exchangePrune, Name: "events", Prune: targetList{{Queue: "a", Incarnation: 1}, {Queue: "b", Incarnation: 2}}},
		{Kind: exchangeList},
	} {
		commands = append(commands, body(exchangeEntry(t, c)))
	}
	queries = [][]byte{body(exchangeEntry(t, clusterExchangeCommand{Kind: exchangeDescribe, Name: "events"}))}
	for _, r := range []clusterExchangeReply{
		{Code: "missing"},
		{Exchange: full},
		{Exchanges: exchangeRecords{{Name: "a", Type: "direct"}, full}},
	} {
		raw, err := r.MarshalMsg(nil)
		require.NoError(t, err)
		replies = append(replies, raw)
	}
	machine := NewClusterMachine()
	for _, name := range []string{"zeta", "alpha", "mid"} {
		declareExchange(t, machine, name)
		reply, err := machine.ApplyCommitted(exchangeEntry(t, clusterExchangeCommand{
			Kind: exchangeBind, Name: name, Binding: clusterBinding{Target: clusterTarget{Queue: "q" + name, Incarnation: 1}, Key: name, Arguments: []byte{1}},
		}), true)
		require.NoError(t, err)
		require.Equal(t, msgp.MapType, msgp.NextType(reply))
	}
	snapshots = [][]byte{captureShardSnapshot(t, machine), shardSnapshotWith(t, exchangeSnapshotFormat, rawExchangeSnapshot("a", "b", "c"))}
	return
}

func io8ExchangeDecoders(t *testing.T) []io8ExchangeDecoder {
	t.Helper()
	commands, queries, replies, snapshots := io8ExchangeSeeds(t)
	same := func(seed []byte) []byte { return seed }
	keep := func(seed, payload []byte) []byte { return payload }
	prefixed := func(raw []byte) []byte { return append([]byte{exchangePrefix}, raw...) }
	return []io8ExchangeDecoder{
		{"ExchangeApply", commands, same, keep, func(raw []byte) (func(*testing.T), error) {
			reply, err := NewClusterMachine().ApplyCommitted(prefixed(raw), true)
			var decoded clusterExchangeReply
			if err == nil {
				err = unmarshalExchange(&decoded, reply)
			}
			if err == nil && decoded.Code == "invalid" {
				err = errExchangeInvalid
			}
			return func(t *testing.T) {
				var command clusterExchangeCommand
				require.NoError(t, unmarshalExchange(&command, raw))
				io8RoundTrip(t, &command)
				io8RoundTrip(t, &decoded)
			}, err
		}},
		{"ExchangeQuery", queries, same, keep, func(raw []byte) (func(*testing.T), error) {
			reply, err := NewClusterMachine().Query(prefixed(raw))
			var decoded clusterExchangeReply
			if err == nil {
				err = unmarshalExchange(&decoded, reply)
			}
			return func(t *testing.T) { io8RoundTrip(t, &decoded) }, err
		}},
		{"ExchangeReply", replies, same, keep, func(raw []byte) (func(*testing.T), error) {
			var reply clusterExchangeReply
			err := unmarshalExchange(&reply, raw)
			return func(t *testing.T) { io8RoundTrip(t, &reply) }, err
		}},
		{"ExchangeRestore", snapshots, func(seed []byte) []byte {
			return seed[5 : 5+binary.BigEndian.Uint32(seed[1:5])]
		}, func(seed, payload []byte) []byte {
			rest := seed[5+binary.BigEndian.Uint32(seed[1:5]):]
			out := binary.BigEndian.AppendUint32([]byte{seed[0]}, uint32(len(payload)))
			return append(append(out, payload...), rest...)
		}, func(raw []byte) (func(*testing.T), error) {
			m := NewClusterMachine()
			err := m.RestoreRefs(raw, nil, nil)
			return func(t *testing.T) {
				first, _, err := m.CaptureRefSnapshot()()
				require.NoError(t, err)
				again := NewClusterMachine()
				require.NoError(t, again.RestoreRefs(first, nil, nil))
				second, _, err := again.CaptureRefSnapshot()()
				require.NoError(t, err)
				require.True(t, bytes.Equal(first, second))
			}, err
		}},
	}
}

func io8ExchangeBomb(t *testing.T, name string) {
	t.Helper()
	for _, d := range io8ExchangeDecoders(t) {
		if d.name != name {
			continue
		}
		for _, seed := range d.seeds {
			_, err := d.decode(seed)
			require.NoError(t, err, "%s seed decodes", name)
			io8BombMeta(t, d.payload(seed), func(bomb []byte) error {
				_, err := d.decode(d.wrap(seed, bomb))
				return err
			})
		}
		return
	}
	t.Fatalf("no decoder %s", name)
}

func TestIO8AllocBombExchangeApply(t *testing.T)   { io8ExchangeBomb(t, "ExchangeApply") }
func TestIO8AllocBombExchangeQuery(t *testing.T)   { io8ExchangeBomb(t, "ExchangeQuery") }
func TestIO8AllocBombExchangeReply(t *testing.T)   { io8ExchangeBomb(t, "ExchangeReply") }
func TestIO8AllocBombExchangeRestore(t *testing.T) { io8ExchangeBomb(t, "ExchangeRestore") }

// Every array or map the generated decoders size a make from, or hand to a bounded type, appears in
// a fixture the bomb tests start from.
func TestIO8AllocBombsCoverEveryRepeatedField(t *testing.T) {
	var metas [][]byte
	for _, d := range io8ExchangeDecoders(t) {
		for _, seed := range d.seeds {
			metas = append(metas, d.payload(seed))
		}
	}
	io8RequireBombsCoverRepeated(t, metas, "cluster_exchange_wire_gen.go", "cluster_exchange_wire.go", "cluster_exchange_bounded.go")
}

// io8Site is one length header in an encoded msgp value: a map, array, str or bin header.
type io8Site struct {
	off  int
	kind byte   // 'm', 'a', 's' or 'b'
	key  string // the map key whose value holds the header; elements of an array inherit it
}

// io8Sites lists every length header of the msgp value in b.
func io8Sites(t testing.TB, b []byte) []io8Site {
	t.Helper()
	var sites []io8Site
	var walk func(off int, key string) int
	walk = func(off int, key string) int {
		rest := b[off:]
		switch msgp.NextType(rest) {
		case msgp.MapType:
			n, after, err := msgp.ReadMapHeaderBytes(rest)
			if err != nil {
				t.Fatalf("map header at %d: %v", off, err)
			}
			sites = append(sites, io8Site{off, 'm', key})
			off = len(b) - len(after)
			for range n {
				sites = append(sites, io8Site{off, 's', key})
				k, after, err := msgp.ReadStringBytes(b[off:])
				if err != nil {
					t.Fatalf("map key at %d: %v", off, err)
				}
				off = walk(len(b)-len(after), k)
			}
			return off
		case msgp.ArrayType:
			n, after, err := msgp.ReadArrayHeaderBytes(rest)
			if err != nil {
				t.Fatalf("array header at %d: %v", off, err)
			}
			sites = append(sites, io8Site{off, 'a', key})
			off = len(b) - len(after)
			for range n {
				off = walk(off, key)
			}
			return off
		case msgp.StrType, msgp.BinType:
			kind := byte('s')
			if msgp.NextType(rest) == msgp.BinType {
				kind = 'b'
			}
			sites = append(sites, io8Site{off, kind, key})
		}
		after, err := msgp.Skip(rest)
		if err != nil {
			t.Fatalf("value at %d: %v", off, err)
		}
		return len(b) - len(after)
	}
	if rest := walk(0, ""); rest != len(b) {
		t.Fatalf("%d bytes after the msgp value", len(b)-rest)
	}
	return sites
}

// io8Bomb is valid up to the header at s, then a header claiming n elements or bytes and no data.
func io8Bomb(valid []byte, s io8Site, n uint32) []byte {
	out := append([]byte(nil), valid[:s.off]...)
	out = append(out, map[byte]byte{'m': 0xdf, 'a': 0xdd, 's': 0xdb, 'b': 0xc6}[s.kind])
	return binary.BigEndian.AppendUint32(out, n)
}

// io8BombCounts are the counts a repeated-field header claims: above every cap, and each cap's own
// size with no input left behind it.
var io8BombCounts = []uint32{0xffffffff, 1 << 16, 4096, 1024}

// io8Alloc is the TotalAlloc delta of f after a GC, on one P.
func io8Alloc(f func()) uint64 {
	defer runtime.GOMAXPROCS(runtime.GOMAXPROCS(1))
	runtime.GC()
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	f()
	runtime.ReadMemStats(&after)
	return after.TotalAlloc - before.TotalAlloc
}

// io8BombMeta runs decode on every bomb of the msgp value meta: each map, array, str and bin header
// replaced by one that claims 2^32-1 (arrays and maps also each cap), with the input cut right after
// it. Every one must be refused with under 64 KiB allocated.
func io8BombMeta(t *testing.T, meta []byte, decode func(meta []byte) error) {
	t.Helper()
	for _, s := range io8Sites(t, meta) {
		counts := io8BombCounts
		if s.kind == 's' || s.kind == 'b' {
			counts = counts[:1]
		}
		for _, n := range counts {
			input := io8Bomb(meta, s, n)
			var err error
			delta := io8Alloc(func() { err = decode(input) })
			require.Error(t, err, "key %q kind %c count %d at %d", s.key, s.kind, n, s.off)
			require.Less(t, delta, uint64(64<<10), "key %q kind %c count %d at %d allocated for a refused header", s.key, s.kind, n, s.off)
		}
	}
}

// io8RepeatedKeys walks the generated decoders in gen. For every `case "key":` of an UnmarshalMsg
// switch that reads an array or map header into a make, or hands the field to a type declared in
// bounded, it returns Type.key -> key.
func io8RepeatedKeys(t testing.TB, gen, wire, bounded string) map[string]string {
	t.Helper()
	parse := func(path string) *ast.File {
		file, err := parser.ParseFile(token.NewFileSet(), path, nil, parser.SkipObjectResolution)
		if err != nil {
			t.Fatalf("parse %s: %v", path, err)
		}
		return file
	}
	boundedTypes := map[string]bool{}
	if bounded != "" {
		for _, d := range parse(bounded).Decls {
			if g, ok := d.(*ast.GenDecl); ok {
				for _, s := range g.Specs {
					if ts, ok := s.(*ast.TypeSpec); ok {
						switch ts.Type.(type) {
						case *ast.ArrayType, *ast.MapType:
							boundedTypes[ts.Name.Name] = true
						}
					}
				}
			}
		}
	}
	boundedFields := map[string]bool{} // Type.Field
	ast.Inspect(parse(wire), func(n ast.Node) bool {
		ts, ok := n.(*ast.TypeSpec)
		if !ok {
			return true
		}
		if st, ok := ts.Type.(*ast.StructType); ok {
			for _, f := range st.Fields.List {
				typ := f.Type
				if star, ok := typ.(*ast.StarExpr); ok {
					typ = star.X
				}
				if id, ok := typ.(*ast.Ident); ok && boundedTypes[id.Name] {
					for _, name := range f.Names {
						boundedFields[ts.Name.Name+"."+name.Name] = true
					}
				}
			}
		}
		return true
	})

	out := map[string]string{}
	for _, d := range parse(gen).Decls {
		fn, ok := d.(*ast.FuncDecl)
		if !ok || fn.Name.Name != "UnmarshalMsg" || fn.Recv == nil || fn.Body == nil {
			continue
		}
		recv := fn.Recv.List[0].Type
		if star, ok := recv.(*ast.StarExpr); ok {
			recv = star.X
		}
		typeName := recv.(*ast.Ident).Name
		ast.Inspect(fn.Body, func(n ast.Node) bool {
			clause, ok := n.(*ast.CaseClause)
			if !ok || len(clause.List) != 1 {
				return true
			}
			lit, ok := clause.List[0].(*ast.BasicLit)
			if !ok || lit.Kind != token.STRING {
				return true
			}
			key, _ := strconv.Unquote(lit.Value)
			headers := map[string]bool{}
			repeated := false
			for _, stmt := range clause.Body {
				ast.Inspect(stmt, func(n ast.Node) bool {
					switch x := n.(type) {
					case *ast.AssignStmt:
						if len(x.Rhs) == 1 && len(x.Lhs) > 0 {
							if call, ok := x.Rhs[0].(*ast.CallExpr); ok {
								if sel, ok := call.Fun.(*ast.SelectorExpr); ok && (sel.Sel.Name == "ReadArrayHeaderBytes" || sel.Sel.Name == "ReadMapHeaderBytes") {
									if id, ok := x.Lhs[0].(*ast.Ident); ok {
										headers[id.Name] = true
									}
								}
							}
						}
					case *ast.CallExpr:
						if id, ok := x.Fun.(*ast.Ident); ok && id.Name == "make" && len(x.Args) > 1 {
							ast.Inspect(x.Args[1], func(n ast.Node) bool {
								if id, ok := n.(*ast.Ident); ok && headers[id.Name] {
									repeated = true
								}
								return true
							})
						}
						if sel, ok := x.Fun.(*ast.SelectorExpr); ok && sel.Sel.Name == "UnmarshalMsg" {
							if field, ok := sel.X.(*ast.SelectorExpr); ok && boundedFields[typeName+"."+field.Sel.Name] {
								repeated = true
							}
						}
					}
					return true
				})
			}
			if repeated {
				out[typeName+"."+key] = key
			}
			return true
		})
	}
	return out
}

// io8RequireBombsCoverRepeated fails when a repeated field of the generated decoders has no array or
// map header in any of the metas the bomb tests start from.
func io8RequireBombsCoverRepeated(t *testing.T, metas [][]byte, gen, wire, bounded string) {
	t.Helper()
	covered := map[string]bool{}
	for _, meta := range metas {
		for _, s := range io8Sites(t, meta) {
			if s.kind == 'a' || s.kind == 'm' {
				covered[s.key] = true
			}
		}
	}
	repeated := io8RepeatedKeys(t, gen, wire, bounded)
	require.NotEmpty(t, repeated, "the walk found no repeated field in %s", gen)
	for field, key := range repeated {
		require.True(t, covered[key], "%s (key %q) has no bomb: add a fixture that populates it", field, key)
	}
}

// io8MaxElem is the largest element a slice or map reachable from the roots holds.
func io8MaxElem(roots ...any) uintptr {
	seen := map[reflect.Type]bool{}
	largest := uintptr(0)
	var walk func(reflect.Type)
	walk = func(typ reflect.Type) {
		if seen[typ] {
			return
		}
		seen[typ] = true
		switch typ.Kind() {
		case reflect.Pointer, reflect.Array:
			walk(typ.Elem())
		case reflect.Slice:
			largest = max(largest, typ.Elem().Size())
			walk(typ.Elem())
		case reflect.Map:
			largest = max(largest, typ.Key().Size()+typ.Elem().Size())
			walk(typ.Elem())
		case reflect.Struct:
			for i := range typ.NumField() {
				walk(typ.Field(i).Type)
			}
		}
	}
	for _, root := range roots {
		walk(reflect.TypeOf(root))
	}
	return largest
}

// io8CheckAlloc fails when f allocates more than 64 KiB plus maxElem per input byte. f runs once
// first, so a pooled scratch buffer that a GC just emptied, or a lazy init, is not charged to the
// input; the second run is the one measured.
func io8CheckAlloc(t *testing.T, input []byte, maxElem uintptr, f func()) {
	f()
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	f()
	runtime.ReadMemStats(&after)
	if delta, limit := after.TotalAlloc-before.TotalAlloc, uint64(64<<10)+uint64(maxElem)*uint64(len(input)); delta > limit {
		t.Fatalf("decoding %d bytes allocated %d bytes, limit %d", len(input), delta, limit)
	}
}

// io8RoundTrip requires encode(decode(encode(v))) == encode(v) for a wire value.
func io8RoundTrip[T any, P interface {
	*T
	msgp.Marshaler
	msgp.Unmarshaler
}](t *testing.T, v *T) {
	t.Helper()
	first, err := P(v).MarshalMsg(nil)
	if err != nil {
		t.Fatalf("re-encode a decoded %T: %v", v, err)
	}
	var again T
	if rest, err := P(&again).UnmarshalMsg(first); err != nil || len(rest) != 0 {
		t.Fatalf("decode of the re-encoded %T: %v, %d bytes left", v, err, len(rest))
	}
	second, err := P(&again).MarshalMsg(nil)
	if err != nil || !bytes.Equal(first, second) {
		t.Fatalf("%T does not round trip: %x then %x (%v)", v, first, second, err)
	}
}
