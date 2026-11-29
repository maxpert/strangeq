package cluster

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

// io8ClusterDecoder is one decoder of the cluster wire: seed values it accepts, and the decode
// itself. A successful decode returns the check that its value re-encodes and decodes to the same
// bytes.
type io8ClusterDecoder struct {
	name   string
	seeds  [][]byte
	decode func(raw []byte) (check func(*testing.T), err error)
}

func io8ClusterSeeds(t testing.TB) (command, reply, snapshot, view, identityRaw, activation [][]byte) {
	t.Helper()
	seed, joiner := Peer{ID: 7, Address: "broker.example:7001"}, Peer{ID: 40, Address: "127.0.0.1:7040"}
	report := placement{Group: 2, Index: 5, Voters: []uint64{1, 2, 40}, Learners: []uint64{3}}
	for _, c := range []catalogCommand{
		{Join: &joiner, Nonce: "0102030405060708090a0b0c0d0e0f10"},
		{Report: &report},
		{ActivateSeed: &seed},
	} {
		command = append(command, encodeWire(&c))
	}
	w := io8View().wire()
	for _, r := range []catalogReply{{View: w}, {View: w, Error: "invalid catalog command"}} {
		reply = append(reply, encodeWire(&r))
	}
	snapshot = [][]byte{encodeWire(&catalogSnapshot{Version: catalogSnapshotVersion, View: w})}
	view = [][]byte{encodeWire(&w)}
	peers := []Peer{{1, "127.0.0.1:7001"}, {2, "127.0.0.1:7002"}, {3, "127.0.0.1:7003"}}
	for _, id := range []identity{
		{Local: true, Peer: peers[0], Cluster: "io8", Shards: 4, Seeds: peers[:1]},
		{Peer: peers[1], Cluster: "io8-cluster", Shards: 3, Seeds: peers, Nonce: "0102030405060708090a0b0c0d0e0f10"},
	} {
		identityRaw = append(identityRaw, encodeWire(&id))
	}
	activation = [][]byte{encodeWire(&peerActivation{Peer: peers[0], Listen: "127.0.0.1:7001"})}
	return
}

func io8ClusterDecoders(t *testing.T) []io8ClusterDecoder {
	t.Helper()
	command, reply, snapshot, view, identityRaw, activation := io8ClusterSeeds(t)
	peers := []Peer{{1, "127.0.0.1:7001"}, {2, "127.0.0.1:7002"}, {3, "127.0.0.1:7003"}}
	fresh := func() *catalog {
		c, err := newCatalog("io8-cluster", 3, peers)
		require.NoError(t, err)
		return c
	}
	// A catalog snapshot with enrolled nodes, from the state machine itself.
	joined := fresh()
	joiner := Peer{ID: 40, Address: "127.0.0.1:7040"}
	joined.Apply(encodeWire(&catalogCommand{Join: &joiner, Nonce: "0102030405060708090a0b0c0d0e0f10"}))
	real, err := joined.Snapshot()
	require.NoError(t, err)
	snapshot = append(snapshot, real)

	return []io8ClusterDecoder{
		{"CatalogApply", command, func(raw []byte) (func(*testing.T), error) {
			out := fresh().Apply(raw)
			reply, err := decodeCatalogReply(out)
			if err == nil && reply.Error == "invalid catalog command" {
				err = errInvalidCatalogCommand
			}
			return func(t *testing.T) {
				var cmd catalogCommand
				require.NoError(t, decodeWire(raw, &cmd))
				io8RoundTrip(t, &cmd)
				io8RoundTrip(t, &reply)
			}, err
		}},
		{"CatalogRestore", snapshot, func(raw []byte) (func(*testing.T), error) {
			c := fresh()
			err := c.Restore(raw)
			return func(t *testing.T) {
				first, err := c.Snapshot()
				require.NoError(t, err)
				again := fresh()
				require.NoError(t, again.Restore(first))
				second, err := again.Snapshot()
				require.NoError(t, err)
				require.True(t, bytes.Equal(first, second))
			}, err
		}},
		{"CatalogReply", reply, func(raw []byte) (func(*testing.T), error) {
			r, err := decodeCatalogReply(raw)
			return func(t *testing.T) { io8RoundTrip(t, &r) }, err
		}},
		{"View", view, func(raw []byte) (func(*testing.T), error) {
			v, err := decodeView(raw)
			return func(t *testing.T) {
				w := v.wire()
				io8RoundTrip(t, &w)
			}, err
		}},
		{"Identity", identityRaw, func(raw []byte) (func(*testing.T), error) {
			var id identity
			err := decodeWire(raw, &id)
			return func(t *testing.T) { io8RoundTrip(t, &id) }, err
		}},
		{"PeerActivation", activation, func(raw []byte) (func(*testing.T), error) {
			var a peerActivation
			err := decodeWire(raw, &a)
			return func(t *testing.T) { io8RoundTrip(t, &a) }, err
		}},
	}
}

var errInvalidCatalogCommand = errorString("invalid catalog command")

type errorString string

func (e errorString) Error() string { return string(e) }

func io8ClusterBomb(t *testing.T, name string) {
	t.Helper()
	for _, d := range io8ClusterDecoders(t) {
		if d.name != name {
			continue
		}
		for _, seed := range d.seeds {
			_, err := d.decode(seed)
			require.NoError(t, err, "%s seed decodes", name)
			io8BombMeta(t, seed, func(bomb []byte) error {
				_, err := d.decode(bomb)
				return err
			})
		}
		return
	}
	t.Fatalf("no decoder %s", name)
}

func TestIO8AllocBombCatalogApply(t *testing.T)   { io8ClusterBomb(t, "CatalogApply") }
func TestIO8AllocBombCatalogRestore(t *testing.T) { io8ClusterBomb(t, "CatalogRestore") }
func TestIO8AllocBombCatalogReply(t *testing.T)   { io8ClusterBomb(t, "CatalogReply") }
func TestIO8AllocBombView(t *testing.T)           { io8ClusterBomb(t, "View") }
func TestIO8AllocBombIdentity(t *testing.T)       { io8ClusterBomb(t, "Identity") }
func TestIO8AllocBombPeerActivation(t *testing.T) { io8ClusterBomb(t, "PeerActivation") }

// Every array or map the generated decoders size a make from, or hand to a bounded type, appears in
// a fixture the bomb tests start from.
func TestIO8AllocBombsCoverEveryRepeatedField(t *testing.T) {
	var metas [][]byte
	for _, d := range io8ClusterDecoders(t) {
		metas = append(metas, d.seeds...)
	}
	io8RequireBombsCoverRepeated(t, metas, "wire_gen.go", "wire.go", "wire_bounded.go")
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
