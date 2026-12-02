package clusterqueue

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"io"
	"reflect"
	"runtime"
	"strconv"
	"testing"

	"github.com/maxpert/amqp-go/internal/clusterproposal"
	"github.com/stretchr/testify/require"
	"github.com/tinylib/msgp/msgp"
)

// io8QueueDecoder is one decoder of the queue wire: seed frames it accepts, and the decode itself.
// A successful decode returns the check that its value re-encodes and decodes to the same bytes.
type io8QueueDecoder struct {
	name   string
	seeds  [][]byte
	decode func(frame []byte) (check func(*testing.T), err error)
}

var (
	io8AssignmentRequest = AssignmentRequest{Queue: "q", Incarnation: 1, Session: 1, Owner: "o", After: 4, Limit: 4, Bytes: 1 << 20}
	io8Coverage          = AssignmentCoverage{Term: 8, First: 90, Last: 95}
)

func io8bFrame(t testing.TB, tag, kind byte, meta msgp.Marshaler, body []byte) []byte {
	t.Helper()
	encoded, err := meta.MarshalMsg(nil)
	require.NoError(t, err)
	frame, err := appendFrame(tag, kind, 0, encoded, len(body), nil)
	require.NoError(t, err)
	return append(frame, body...)
}

func io8bReplies(t testing.TB) [][]byte {
	t.Helper()
	spec := QueueSpec{Durable: true, AutoDelete: true, Exclusive: true, Arguments: []byte("arguments"),
		DeadLetter: &DeadLetterPolicy{Exchange: "dlx", RoutingKey: "dead", HasRoutingKey: true}}
	info := QueueInfo{Name: queueName, Incarnation: 3, Ready: 2, Unacknowledged: 1, Consumers: 1, NextSession: 4, QueueSpec: spec, DeadLettering: 5}
	var out [][]byte
	for _, r := range []QueueResponse{
		{},
		{Code: "empty"},
		{Queue: info, Count: 2},
		{Queues: QueueInfoList{info, {Name: "other"}}},
		{Queue: info, Result: Result{MessageID: 9, Delivery: Delivery{MessageID: 9, Attempt: 2, Body: []byte("hello"), Redelivered: true}}},
	} {
		reply, err := encodeQueueReply(r)
		require.NoError(t, err)
		out = append(out, reply)
	}
	return out
}

func io8InlinePages(t testing.TB) [][]byte {
	t.Helper()
	deliveries := []Delivery{
		{MessageID: 11, Attempt: 5, Body: []byte("first")},
		{MessageID: 12, Attempt: 6, Body: []byte("second"), Redelivered: true},
	}
	encode, _, err := captureInlineAssignmentPage(deliveries, assignmentPageHeader{Through: 6, Count: 2, Ready: 9, DeadLettering: 3}, nil)
	require.NoError(t, err)
	page, err := encode()
	require.NoError(t, err)
	empty := io8bFrame(t, frameTag, kindAssignmentPage, &assignmentPageHeader{Through: io8AssignmentRequest.After, Code: errorsToCode[ErrEmpty]}, nil)
	return [][]byte{page, empty}
}

func io8ReplicaPages(t testing.TB) [][]byte {
	t.Helper()
	body := bytes.Repeat([]byte{0xcd}, 64<<10)
	message, err := (journalBodyOrigin{source: missingAssignmentSource{}, offset: 37}).message(9, body)
	require.NoError(t, err)
	encode, _, err := captureAssignmentReplica([]Delivery{message.delivery(5), {MessageID: 12, Attempt: 6, Body: []byte("restored-inline")}},
		assignmentPageHeader{Through: 7, Count: 2, Ready: 2, DeadLettering: 1}, io8Coverage, nil)
	require.NoError(t, err)
	page, err := encode()
	require.NoError(t, err)
	return [][]byte{page}
}

func io8DeadLetterPages(t testing.TB) [][]byte {
	t.Helper()
	transfer := DeadLetterTransfer{ID: 3, Source: "src", Policy: DeadLetterPolicy{Exchange: "dlx", RoutingKey: "k", HasRoutingKey: true},
		Rejected: 99, Remaining: QueueNames{"a", "b"}, Lent: QueueNames{"c"}}
	page := DeadLetterPage{Through: 9, Entries: []DeadLetterPageEntry{
		{DeadLetterTransfer: transfer, Packed: true, Size: 4},
		{DeadLetterTransfer: DeadLetterTransfer{ID: 7, Source: "s"}, Size: 2},
	}}
	return [][]byte{io8bFrame(t, frameTag, kindDeadLetterPage, &page, []byte("abcdef")), io8bFrame(t, frameTag, kindDeadLetterPage, &DeadLetterPage{}, nil)}
}

func io8Decoders(t *testing.T) []io8QueueDecoder {
	t.Helper()
	var commands [][]byte
	for _, f := range io8Fixtures(t) {
		commands = append(commands, f.wire)
	}
	requestFrame, err := EncodeAssignmentRequest(io8AssignmentRequest)
	require.NoError(t, err)
	itemsFrame, err := EncodeBorrowedBodyRequest([]BorrowedBodyItem{{DeadLetter: 1, Queue: "a"}, {DeadLetter: 2, Queue: "b"}})
	require.NoError(t, err)
	bodiesFrame := io8bFrame(t, frameTag, kindBorrowedBodyReply, &borrowedBodyReply{Records: []borrowedBodyRecord{{Found: true, Size: 3}, {}}}, []byte("abc"))
	releaseFrame := io8bFrame(t, frameTag, kindBorrowReleasePage, &borrowReleasePage{Releases: []BorrowRelease{
		{Custodian: 1, DeadLetter: 2, Queue: "q", Bytes: 3}, {Custodian: 4, DeadLetter: 5, Queue: "r"}}}, nil)

	return []io8QueueDecoder{
		{"Command", commands, func(frame []byte) (func(*testing.T), error) {
			c, err := DecodeCommand(frame)
			return func(t *testing.T) { io8RoundTrip(t, &c) }, err
		}},
		{"Response", io8bReplies(t), func(frame []byte) (func(*testing.T), error) {
			r, err := DecodeResponse(frame)
			return func(t *testing.T) { io8RoundTrip(t, &r) }, err
		}},
		{"AssignmentRequest", [][]byte{requestFrame}, func(frame []byte) (func(*testing.T), error) {
			r, err := DecodeAssignmentRequest(frame)
			return func(t *testing.T) {
				again, err := EncodeAssignmentRequest(r)
				require.NoError(t, err)
				back, err := DecodeAssignmentRequest(again)
				require.NoError(t, err)
				require.Equal(t, r, back)
			}, err
		}},
		{"AssignmentReplicaRequest", [][]byte{EncodeAssignmentReplicaRequest(requestFrame, io8Coverage)}, func(frame []byte) (func(*testing.T), error) {
			r, c, err := DecodeAssignmentReplicaRequest(frame)
			return func(t *testing.T) {
				back, backCoverage, err := DecodeAssignmentReplicaRequest(EncodeAssignmentReplicaRequest(requestFrameOf(t, r), c))
				require.NoError(t, err)
				require.Equal(t, r, back)
				require.Equal(t, c, backCoverage)
			}, err
		}},
		{"AssignmentPage", io8InlinePages(t), func(frame []byte) (func(*testing.T), error) {
			deliveries, through, depth, err := DecodeAssignmentPageReady(frame, io8AssignmentRequest)
			return func(t *testing.T) {
				header := assignmentPageHeader{Through: through, Count: uint32(len(deliveries)), Ready: depth.Ready, DeadLettering: depth.DeadLettering}
				encode, _, err := captureInlineAssignmentPage(deliveries, header, nil)
				require.NoError(t, err)
				again, err := encode()
				require.NoError(t, err)
				back, backThrough, backDepth, err := DecodeAssignmentPageReady(again, io8AssignmentRequest)
				require.NoError(t, err)
				require.Equal(t, through, backThrough)
				require.Equal(t, depth, backDepth)
				require.Len(t, back, len(deliveries))
				for i := range back {
					require.Equal(t, deliveries[i].MessageID, back[i].MessageID)
					require.Equal(t, deliveries[i].Attempt, back[i].Attempt)
					require.Equal(t, deliveries[i].Packed, back[i].Packed)
					require.Equal(t, deliveries[i].Redelivered, back[i].Redelivered)
					require.True(t, bytes.Equal(deliveries[i].Body, back[i].Body))
				}
			}, err
		}},
		{"AssignmentReplicaPage", io8ReplicaPages(t), func(frame []byte) (func(*testing.T), error) {
			_, err := DecodeAssignmentReplicaPage(frame, io8AssignmentRequest, io8Coverage)
			return func(t *testing.T) {
				header, _, err := decodeAssignmentPageHeader(frame, assignmentReplicaTag)
				require.NoError(t, err)
				io8RoundTrip(t, &header)
			}, err
		}},
		{"DeadLetterPage", io8DeadLetterPages(t), func(frame []byte) (func(*testing.T), error) {
			page, err := DecodeDeadLetterPage(frame)
			return func(t *testing.T) { io8RoundTrip(t, &page) }, err
		}},
		{"BorrowedBodyRequest", [][]byte{itemsFrame}, func(frame []byte) (func(*testing.T), error) {
			items, err := decodeBorrowedBodyRequest(frame)
			return func(t *testing.T) {
				again, err := EncodeBorrowedBodyRequest(items)
				require.NoError(t, err)
				back, err := decodeBorrowedBodyRequest(again)
				require.NoError(t, err)
				require.Equal(t, items, back)
			}, err
		}},
		{"BorrowedBodies", [][]byte{bodiesFrame}, func(frame []byte) (func(*testing.T), error) {
			_, err := DecodeBorrowedBodies(frame, 32)
			return func(t *testing.T) {
				_, _, meta, _, err := parseFrame(frame, frameTag)
				require.NoError(t, err)
				var reply borrowedBodyReply
				_, err = reply.UnmarshalMsg(meta)
				require.NoError(t, err)
				io8RoundTrip(t, &reply)
			}, err
		}},
		{"BorrowReleasePage", [][]byte{releaseFrame}, func(frame []byte) (func(*testing.T), error) {
			page, err := DecodeBorrowReleasePage(frame)
			return func(t *testing.T) { io8RoundTrip(t, &borrowReleasePage{Releases: page}) }, err
		}},
	}
}

// requestFrameOf is the assignment request frame of r.
func requestFrameOf(t *testing.T, r AssignmentRequest) []byte {
	t.Helper()
	frame, err := EncodeAssignmentRequest(r)
	require.NoError(t, err)
	return frame
}

// io8MetaOf is the metadata and kind and flags of a frame, whatever its tag.
func io8MetaOf(t testing.TB, frame []byte) (tag, kind, flags byte, meta []byte) {
	t.Helper()
	require.NotEmpty(t, frame)
	kind, flags, meta, _, err := parseFrame(frame, frame[0])
	require.NoError(t, err)
	return frame[0], kind, flags, meta
}

// io8Rebuilt is a frame of the same tag, kind and flags as seed around other metadata and no body.
func io8Rebuilt(seed, meta []byte) []byte {
	frame, err := appendFrame(seed[0], seed[1], seed[2], meta, 0, nil)
	if err != nil {
		panic(err)
	}
	return frame
}

// The replica request wraps an assignment request frame in a 25-byte prefix. Its bombs target the
// wrapped frame, so they rebuild the whole thing.
func io8DecoderBomb(t *testing.T, name string) {
	t.Helper()
	for _, d := range io8Decoders(t) {
		if d.name != name {
			continue
		}
		for _, seed := range d.seeds {
			_, err := d.decode(seed)
			require.NotErrorIs(t, err, ErrInvalidCommand, "%s seed decodes", name)
			inner, prefix := seed, []byte(nil)
			if name == "AssignmentReplicaRequest" {
				prefix, inner = seed[:assignmentReplicaPrefix], seed[assignmentReplicaPrefix:]
			}
			_, _, _, meta := io8MetaOf(t, inner)
			io8BombMeta(t, meta, func(bomb []byte) error {
				_, err := d.decode(append(bytes.Clone(prefix), io8Rebuilt(inner, bomb)...))
				return err
			})
		}
		return
	}
	t.Fatalf("no decoder %s", name)
}

func TestIO8AllocBombCommand(t *testing.T)           { io8DecoderBomb(t, "Command") }
func TestIO8AllocBombResponse(t *testing.T)          { io8DecoderBomb(t, "Response") }
func TestIO8AllocBombAssignmentRequest(t *testing.T) { io8DecoderBomb(t, "AssignmentRequest") }
func TestIO8AllocBombAssignmentReplicaRequest(t *testing.T) {
	io8DecoderBomb(t, "AssignmentReplicaRequest")
}
func TestIO8AllocBombAssignmentPage(t *testing.T)        { io8DecoderBomb(t, "AssignmentPage") }
func TestIO8AllocBombAssignmentReplicaPage(t *testing.T) { io8DecoderBomb(t, "AssignmentReplicaPage") }
func TestIO8AllocBombDeadLetterPage(t *testing.T)        { io8DecoderBomb(t, "DeadLetterPage") }
func TestIO8AllocBombBorrowedBodyRequest(t *testing.T)   { io8DecoderBomb(t, "BorrowedBodyRequest") }
func TestIO8AllocBombBorrowedBodies(t *testing.T)        { io8DecoderBomb(t, "BorrowedBodies") }
func TestIO8AllocBombBorrowReleasePage(t *testing.T)     { io8DecoderBomb(t, "BorrowReleasePage") }

// The frame length fields are bombs too: a claimed metadata or body length far past the input.
func TestIO8AllocBombFrameLengths(t *testing.T) {
	for _, d := range io8Decoders(t) {
		for _, seed := range d.seeds {
			for _, at := range []int{3, 7} {
				if d.name == "AssignmentReplicaRequest" {
					continue
				}
				bomb := bytes.Clone(seed)
				binary.BigEndian.PutUint32(bomb[at:at+4], 0xffffffff)
				var err error
				delta := io8Alloc(func() { _, err = d.decode(bomb) })
				require.Error(t, err, "%s length at %d", d.name, at)
				require.Less(t, delta, uint64(64<<10), "%s length at %d", d.name, at)
			}
		}
	}
}

// Every array or map the generated decoders size a make from, or hand to a bounded type, appears in
// a fixture the bomb tests start from.
func TestIO8AllocBombsCoverEveryRepeatedField(t *testing.T) {
	var metas [][]byte
	for _, d := range io8Decoders(t) {
		for _, seed := range d.seeds {
			if d.name == "AssignmentReplicaRequest" {
				seed = seed[assignmentReplicaPrefix:]
			}
			_, _, _, meta := io8MetaOf(t, seed)
			metas = append(metas, meta)
		}
	}
	io8RequireBombsCoverRepeated(t, metas, "wire_gen.go", "wire.go", "wire_bounded.go")
}

// A ref snapshot is a msgp header and checksummed pages. The headers that size an allocation are
// the header length, each msgp container, string and byte string of the header, and each page
// length. The seed's own header has one queue and one session; io8WideHeader holds one entry of
// every list, so every bounded list of the header meets a bomb.
func TestIO8AllocBombRestoreRefs(t *testing.T) {
	state, refs, retain := io8RestoreSeed(t)
	restore := func(state []byte) error {
		return (&Machine{}).RestoreRefs(state, refs, retain)
	}
	require.NoError(t, restore(state))

	hdrLen, n := binary.Uvarint(state[1:])
	header := state[1+n : 1+n+int(hdrLen)]
	pages := state[1+n+int(hdrLen):]
	frame := func(header, pages []byte) []byte {
		out := binary.AppendUvarint([]byte{state[0]}, uint64(len(header)))
		return append(append(out, header...), pages...)
	}
	bombs := map[string][]byte{
		"header length":    append(binary.AppendUvarint([]byte{state[0]}, 1<<40), header...),
		"page length":      frame(header, binary.LittleEndian.AppendUint32(binary.LittleEndian.AppendUint32(nil, 0xffffffff), 0)),
		"page length 2^31": frame(header, binary.LittleEndian.AppendUint32(binary.LittleEndian.AppendUint32(nil, 1<<31), 0)),
	}
	wide := io8WideHeader(t)
	for name, valid := range map[string][]byte{"seed": header, "wide": wide} {
		for _, s := range io8Sites(t, valid) {
			counts := io8BombCounts
			if s.kind == 's' || s.kind == 'b' {
				counts = counts[:1]
			}
			for _, n := range counts {
				bombs[fmt.Sprintf("%s %d %c %d", name, s.off, s.kind, n)] = frame(io8Bomb(valid, s, n), pages)
			}
		}
	}
	require.Greater(t, len(bombs), 100)
	for name, bomb := range bombs {
		var err error
		delta := io8Alloc(func() { err = restore(bomb) })
		require.Error(t, err, name)
		require.Less(t, delta, uint64(64<<10), name)
	}
}

// io8WideHeader is a header with one entry in every list, down to a full outcome ring.
func io8WideHeader(t testing.TB) []byte {
	t.Helper()
	wire := snapshotHeaderWire{Format: machineFormat, LastQueue: 1, LastDeadLetter: 1,
		Queues: queueHeaderList{{Name: "q", ID: 1, Ready: 1,
			Sessions: sessionHeaderList{{ID: 1, Owner: "o", Ring: make([]wireRingEntry, ringSlots)}},
			Flights:  flightCountList{{Session: 1, Count: 1}}}},
		DeadLetters:    deadLetterList{{ID: 1, Source: "q", Remaining: QueueNames{"a"}, Lent: QueueNames{"b"}}},
		BorrowReleases: borrowReleaseList{{Custodian: 1, DeadLetter: 1, Queue: "q"}},
		Enqueuers:      enqueuerList{{ID: EnqueuerID{1, 1}}},
		CopyKeys:       copyKeyList{{Source: 1, DeadLetter: 1, Queue: 1}},
	}
	header, err := wire.MarshalMsg(nil)
	require.NoError(t, err)
	return header
}

// Every list of the generated header decoder meets an array header in the bomb fixtures.
func TestIO8AllocBombsCoverEveryHeaderList(t *testing.T) {
	io8RequireBombsCoverRepeated(t, [][]byte{io8WideHeader(t)},
		"snapshot_header_wire_gen.go", "snapshot_header_wire.go", "snapshot_header_bounded.go")
}

// io8RestoreSeed is the v3 state of a machine with a few journaled messages, its refs, and a retain
// func over the journal.
func io8RestoreSeed(t *testing.T) ([]byte, []clusterproposal.BodyRef, func(start, end int64) (io.ReaderAt, func(), error)) {
	t.Helper()
	j := &fakeJournal{}
	m, session := claimBatchFixture(t, 4)
	for _, body := range [][]byte{bytes.Repeat([]byte{1}, 2048), []byte("small"), bytes.Repeat([]byte{3}, 40<<10)} {
		wire := publishWire(t, body)
		require.NoError(t, publishJournaled(t, m, wire, j.source(wire)).Err())
	}
	claim := session
	claim.Kind, claim.Sequence = ClaimMessage, 1
	require.NoError(t, apply(t, m, claim).Err())
	state, refs := capture(t, m)
	return state, refs, j.retain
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
