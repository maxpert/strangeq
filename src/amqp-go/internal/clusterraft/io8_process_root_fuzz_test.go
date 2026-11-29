package clusterraft

import (
	"bytes"
	"encoding/binary"
	"go/ast"
	"go/parser"
	"go/token"
	"hash/crc32"
	"os"
	"path/filepath"
	"reflect"
	"runtime"
	"strconv"
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/tinylib/msgp/msgp"
)

// io8RootSeed is a valid process root payload: one manifest extent, two snapshots with groups.
func io8RootSeed(t testing.TB) []byte {
	t.Helper()
	manifest, err := journalSegmentManifest{extentBytes: journalGroupMaxFileBytes,
		extents: []journalSegmentExtent{{id: 1, firstSequence: 1}}}.encode()
	require.NoError(t, err)
	names := []string{journalSnapshotPrefix + "b", journalSnapshotPrefix + "a"}
	root := processRecoveryRoot{Version: processRecoveryRootVersion, Boot: "kernel-A", Epoch: "epoch-1", Manifest: manifest,
		End: 4096, Next: 77, Snapshots: names, SnapshotGroups: map[string]uint64{names[0]: 9, names[1]: 4}}
	payload, err := root.MarshalMsg(nil)
	require.NoError(t, err)
	return payload
}

// io8ReadRoot writes payload with a freshly computed CRC32C to path and reads it back the way the
// journal does, so a mutated payload is never refused for its checksum.
func io8ReadRoot(t testing.TB, path string, payload []byte) (processRecoveryRoot, error) {
	t.Helper()
	file := binary.BigEndian.AppendUint32(bytes.Clone(payload), crc32.Checksum(payload, journalChecksum))
	require.NoError(t, os.WriteFile(path, file, 0o600))
	return readProcessRecoveryRoot(path)
}

func TestIO8AllocBombProcessRoot(t *testing.T) {
	seed := io8RootSeed(t)
	path := filepath.Join(t.TempDir(), "root")
	_, err := io8ReadRoot(t, path, seed)
	require.NoError(t, err, "the seed is a valid root")
	io8BombMeta(t, seed, func(bomb []byte) error {
		var root processRecoveryRoot
		rest, err := root.UnmarshalMsg(bomb)
		if err == nil && len(rest) == 0 {
			return nil
		}
		if err == nil {
			err = os.ErrInvalid
		}
		return err
	})
	// Through the reader, with the checksum recomputed: still refused.
	for _, s := range io8Sites(t, seed) {
		_, err := io8ReadRoot(t, path, io8Bomb(seed, s, 0xffffffff))
		require.Error(t, err, "key %q kind %c at %d", s.key, s.kind, s.off)
	}
	io8RequireBombsCoverRepeated(t, [][]byte{seed}, "journal_process_root_wire_gen.go", "journal_process_root_wire.go", "journal_process_root_bounded.go")
}

// Each target mutates the root payload. The decode must not panic, must stay within 64 KiB plus the
// largest repeated element per input byte, and a root that is accepted must re-encode and decode to
// the same bytes.
func FuzzIO8ProcessRoot(f *testing.F) {
	maxElem := io8MaxElem(processRecoveryRoot{})
	require.GreaterOrEqual(f, int(maxElem), 16)
	f.Add(io8RootSeed(f))
	f.Add(msgp.AppendMapHeader(nil, 0))
	path := filepath.Join(f.TempDir(), "root")
	f.Fuzz(func(t *testing.T, data []byte) {
		input := bytes.Clone(data)
		var root processRecoveryRoot
		var err error
		io8CheckAlloc(t, input, maxElem, func() { root, err = io8ReadRoot(t, path, input) })
		if err == nil {
			io8RoundTrip(t, &root)
		}
	})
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
