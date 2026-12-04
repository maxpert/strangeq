package clusterraft

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"hash/crc32"
	"io"
	"math"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/maxpert/amqp-go/internal/clusterproposal"
	"github.com/stretchr/testify/require"
	"go.etcd.io/raft/v3"
	pb "go.etcd.io/raft/v3/raftpb"
)

// refTestMachine keeps message bodies in the journal and snapshots only
// references to them. A command is 'P'+body (publish) or 'A'+8-byte id (ack).
type refTestMachine struct {
	mu         sync.Mutex
	next       uint64
	order      []uint64
	msgs       map[uint64]*refTestMsg
	failLegacy bool
	rawState   bool // RestoreRefs ignores state and keeps the refs only.
	journal    io.ReaderAt
	encodeHook func()
	encodeErr  error // The next captured encoder fails with this.
	badRef     bool  // The next captured encoder reports a ref outside the journal.
	spanErr    error
}

type refTestMsg struct {
	ref     clusterproposal.BodyRef
	release func()
}

type refTestState struct {
	Next uint64
	IDs  []uint64
}

func newRefTestMachine() *refTestMachine { return &refTestMachine{msgs: map[uint64]*refTestMsg{}} }

func (m *refTestMachine) Apply([]byte) []byte { return nil }

func (m *refTestMachine) ReleaseJournalSources() {
	m.mu.Lock()
	defer m.mu.Unlock()
	for _, msg := range m.msgs {
		if msg.release != nil {
			msg.release()
			msg.release = nil
		}
	}
}

func (m *refTestMachine) ApplyJournaled(data []byte, wantReply bool, source io.ReaderAt) ([]byte, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if len(data) == 0 {
		return nil, errors.New("empty command")
	}
	if data[0] == 'A' {
		id := binary.BigEndian.Uint64(data[1:])
		if msg := m.msgs[id]; msg != nil {
			msg.release()
			delete(m.msgs, id)
			m.order = slices.DeleteFunc(m.order, func(x uint64) bool { return x == id })
		}
		return nil, nil
	}
	spanned, ok := source.(interface{ JournalSpan() (int64, int64, int64) })
	if !ok {
		return nil, errors.New("source has no JournalSpan")
	}
	start, end, base := spanned.JournalSpan()
	got := make([]byte, len(data))
	if n, err := source.ReadAt(got, 0); n != len(data) && err != nil {
		return nil, err
	}
	if m.journal != nil {
		want := make([]byte, len(data))
		if err := readJournalAt(m.journal, want, base); err != nil || !bytes.Equal(want, got) || !bytes.Equal(got, data) {
			m.spanErr = fmt.Errorf("ReadAt(p,0) differs from journal[%d]: %v", base, err)
		}
	}
	withHolds, ok := source.(interface {
		SpanHolds() clusterproposal.SpanHolds
	})
	if !ok {
		return nil, errors.New("source has no span holds")
	}
	holds := withHolds.SpanHolds()
	if err := holds.RetainSpan(start, end, 1); err != nil {
		return nil, err
	}
	body := data[1:]
	m.next++
	m.msgs[m.next] = &refTestMsg{release: spanRelease(holds, start, end), ref: clusterproposal.BodyRef{
		SpanStart: start, SpanEnd: end, Offset: uint32(base - start + 1), Size: uint32(len(body)),
		CRC: crc32.Checksum(body, journalChecksum),
	}}
	m.order = append(m.order, m.next)
	return binary.BigEndian.AppendUint64(nil, m.next), nil
}

func (m *refTestMachine) state() ([]byte, []clusterproposal.BodyRef) {
	var refs []clusterproposal.BodyRef
	for _, id := range m.order {
		refs = append(refs, m.msgs[id].ref)
	}
	data, _ := json.Marshal(refTestState{Next: m.next, IDs: slices.Clone(m.order)})
	return data, refs
}

func (m *refTestMachine) Snapshot() ([]byte, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.failLegacy {
		return nil, errors.New("legacy snapshot cannot hold this backlog")
	}
	state, _ := m.state()
	return state, nil
}

func (m *refTestMachine) Restore(data []byte) error {
	var state refTestState
	if err := json.Unmarshal(data, &state); err != nil {
		return err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	m.next, m.order, m.msgs = state.Next, state.IDs, map[uint64]*refTestMsg{}
	return nil
}

func (m *refTestMachine) CaptureRefSnapshot() func() ([]byte, []clusterproposal.BodyRef, error) {
	m.mu.Lock()
	state, refs := m.state()
	hook, encodeErr := m.encodeHook, m.encodeErr
	if m.badRef {
		refs = append(refs, clusterproposal.BodyRef{SpanStart: 0, SpanEnd: 1 << 50, Offset: 0, Size: 1, CRC: 1})
	}
	m.mu.Unlock()
	return func() ([]byte, []clusterproposal.BodyRef, error) {
		if hook != nil {
			hook()
		}
		if encodeErr != nil {
			return nil, nil, encodeErr
		}
		return state, refs, nil
	}
}

// spanRelease gives back one hold on [start, end).
func spanRelease(holds clusterproposal.SpanHolds, start, end int64) func() {
	return func() { holds.ReleaseSpans([]clusterproposal.SpanHold{{Start: start, End: end, N: 1}}) }
}

func (m *refTestMachine) RestoreRefs(state []byte, refs []clusterproposal.BodyRef,
	holds clusterproposal.SpanHolds) error {
	var parsed refTestState
	if !m.rawState {
		if err := json.Unmarshal(state, &parsed); err != nil {
			return err
		}
	}
	msgs := map[uint64]*refTestMsg{}
	var order []uint64
	var releases []func()
	fail := func(err error) error {
		for _, release := range releases {
			release()
		}
		return err
	}
	for i, ref := range refs {
		if err := holds.RetainSpan(ref.SpanStart, ref.SpanEnd, 1); err != nil {
			return fail(err)
		}
		release := spanRelease(holds, ref.SpanStart, ref.SpanEnd)
		releases = append(releases, release)
		raw := make([]byte, ref.Size)
		if n, err := holds.SpanReader().ReadAt(raw, ref.SpanStart+int64(ref.Offset)); n != len(raw) && err != nil {
			return fail(err)
		}
		if crc32.Checksum(raw, journalChecksum) != ref.CRC {
			return fail(errors.New("restored body has a bad CRC"))
		}
		id := uint64(i + 1)
		if !m.rawState {
			id = parsed.IDs[i]
		}
		msgs[id] = &refTestMsg{ref: ref, release: release}
		order = append(order, id)
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	for _, old := range m.msgs {
		if old.release != nil {
			old.release()
		}
	}
	m.msgs, m.order, m.next = msgs, order, parsed.Next
	return nil
}

func (m *refTestMachine) bodiesReadable(t *testing.T, node *journalGroupNode) {
	t.Helper()
	m.mu.Lock()
	defer m.mu.Unlock()
	for _, id := range m.order {
		ref := m.msgs[id].ref
		raw := make([]byte, ref.Size)
		require.NoError(t, readJournalAt(node.reader, raw, ref.SpanStart+int64(ref.Offset)))
		require.Equal(t, ref.CRC, crc32.Checksum(raw, journalChecksum))
	}
}

func (m *refTestMachine) ids() []uint64 {
	m.mu.Lock()
	defer m.mu.Unlock()
	return slices.Clone(m.order)
}

func refTestBody(n int, fill byte) []byte {
	return append([]byte{'P'}, bytes.Repeat([]byte{fill}, n)...)
}

func refTestAck(id uint64) []byte { return binary.BigEndian.AppendUint64([]byte{'A'}, id) }

func refGroupConfig(node *journalGroupNode, id uint64, machine Machine) Config {
	return Config{
		ID: 1, GroupID: id, Dir: filepath.Join(node.dir, "group"), Peers: []uint64{1},
		Machine: machine, TickInterval: -1, SnapshotEntries: 1 << 20, SnapshotBytes: 1 << 30,
	}
}

func openRefGroup(t *testing.T, node *journalGroupNode, config Config) *Group {
	t.Helper()
	group := openTestJournalGroup(t, node, config)
	require.NoError(t, group.Campaign(t.Context()))
	return group
}

func proposeRef(t *testing.T, g *Group, command []byte) uint64 {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	reply, err := g.Propose(ctx, command)
	require.NoError(t, err)
	if len(reply) != 8 {
		return 0
	}
	return binary.BigEndian.Uint64(reply)
}

func snapshotLocked(g *Group) (index, config uint64) {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.snapshotIndex, g.configIndex
}

func TestJournalSpanMatchesReadAt(t *testing.T) {
	node := openPinNode(t, t.TempDir(), true, journalSegmentHooks{})
	t.Cleanup(func() { _ = node.close() })
	machine := newRefTestMachine()
	machine.journal = node.reader
	config := refGroupConfig(node, 21, machine)
	config.AssignmentReplicaBodies = true
	group := openRefGroup(t, node, config)
	for i := range 5 {
		require.NotZero(t, proposeRef(t, group, refTestBody(300+i, byte('a'+i))))
	}
	machine.mu.Lock()
	spanErr := machine.spanErr
	refs := make([]clusterproposal.BodyRef, 0, len(machine.order))
	for _, id := range machine.order {
		refs = append(refs, machine.msgs[id].ref)
	}
	machine.mu.Unlock()
	require.NoError(t, spanErr)
	for _, ref := range refs {
		require.Less(t, ref.SpanStart, ref.SpanEnd)
		require.LessOrEqual(t, int64(ref.Offset)+int64(ref.Size), ref.SpanEnd-ref.SpanStart)
	}
	machine.bodiesReadable(t, node)

	// A restored body's hold reads its span through the span reader, at absolute offsets.
	ref := machine.msgs[1].ref
	require.NoError(t, group.store.RetainSpan(ref.SpanStart, ref.SpanEnd, 1))
	defer spanRelease(group.store, ref.SpanStart, ref.SpanEnd)()
	got := make([]byte, 16)
	want := make([]byte, 16)
	_, err := group.store.SpanReader().ReadAt(got, ref.SpanStart)
	require.NoError(t, err)
	require.NoError(t, readJournalAt(node.reader, want, ref.SpanStart))
	require.Equal(t, want, got)
}

type spanProbe struct {
	journalCommandReader
	start, end, base int64
}

func (s *spanProbe) JournalSpan() (int64, int64, int64) { return s.start, s.end, s.base }

type spanlessProbe struct{ journalCommandReader }

func TestEveryWrapperForwardsJournalSpan(t *testing.T) {
	inner := &spanProbe{journalCommandReader: io.NewSectionReader(bytes.NewReader(make([]byte, 64)), 0, 64), start: 100, end: 200, base: 110}
	type spanner interface{ JournalSpan() (int64, int64, int64) }
	wrappers := map[string]spanner{
		"immutable":          &immutableJournalCommandSource{journalCommandReader: inner},
		"assignment":         &assignmentJournalSource{journalCommandReader: inner},
		"checksum":           &journalBodyChecksumSource{source: inner},
		"assignmentChecksum": &assignmentBodyChecksumSource{journalBodyChecksumSource: &journalBodyChecksumSource{source: inner}},
		"stacked": &assignmentBodyChecksumSource{journalBodyChecksumSource: &journalBodyChecksumSource{
			source: &assignmentJournalSource{journalCommandReader: &immutableJournalCommandSource{journalCommandReader: inner}}}},
	}
	for name, wrapper := range wrappers {
		start, end, base := wrapper.JournalSpan()
		require.Equal(t, [3]int64{100, 200, 110}, [3]int64{start, end, base}, name)
	}
	// Without a span below, a wrapper reports an invalid one instead of inventing it.
	start, end, _ := (&assignmentJournalSource{journalCommandReader: &spanlessProbe{inner}}).JournalSpan()
	require.GreaterOrEqual(t, start, end)

	// The wrappers above are a fixed list; this guard catches a new one. Any
	// type that forwards Retain or the immutability certificate is a command
	// source wrapper and must carry JournalSpan itself or by embedding.
	files, err := filepath.Glob("*.go")
	require.NoError(t, err)
	fset := token.NewFileSet()
	methods := map[string]map[string]bool{}
	embeds := map[string][]string{}
	for _, name := range files {
		if strings.HasSuffix(name, "_test.go") {
			continue
		}
		file, err := parser.ParseFile(fset, name, nil, 0)
		require.NoError(t, err)
		for _, decl := range file.Decls {
			switch d := decl.(type) {
			case *ast.FuncDecl:
				if d.Recv == nil {
					continue
				}
				typ := d.Recv.List[0].Type
				if star, ok := typ.(*ast.StarExpr); ok {
					typ = star.X
				}
				recv := typ.(*ast.Ident).Name
				if methods[recv] == nil {
					methods[recv] = map[string]bool{}
				}
				methods[recv][d.Name.Name] = true
			case *ast.GenDecl:
				for _, spec := range d.Specs {
					ts, ok := spec.(*ast.TypeSpec)
					if !ok {
						continue
					}
					if st, ok := ts.Type.(*ast.StructType); ok {
						for _, field := range st.Fields.List {
							if len(field.Names) != 0 {
								continue
							}
							typ := field.Type
							if star, ok := typ.(*ast.StarExpr); ok {
								typ = star.X
							}
							if id, ok := typ.(*ast.Ident); ok {
								embeds[ts.Name.Name] = append(embeds[ts.Name.Name], id.Name)
							}
						}
					}
				}
			}
		}
	}
	var has func(string) bool
	has = func(typ string) bool {
		if methods[typ]["JournalSpan"] {
			return true
		}
		return slices.ContainsFunc(embeds[typ], has)
	}
	checked := 0
	for typ, set := range methods {
		if set["ImmutableJournalCommandBacking"] || set["AssignmentJournalEntry"] || set["SpanHolds"] {
			checked++
			require.True(t, has(typ), "%s wraps a command source but does not forward JournalSpan", typ)
		}
	}
	require.GreaterOrEqual(t, checked, 5)
}

func TestSnapshotTokenRoundTrip(t *testing.T) {
	want := snapshotToken{group: 7, sender: 3, index: 99, term: 4, blob: journalSnapshotPrefix + "abc", size: 123, checksum: 77}
	data := encodeSnapshotToken(want)
	require.True(t, IsSnapshotToken(data))
	got, err := decodeSnapshotToken(data)
	require.NoError(t, err)
	require.Equal(t, want, got)
	require.False(t, IsSnapshotToken(encodeSnapshot(1, []byte("x"))))
	for _, bad := range [][]byte{nil, data[:len(data)-1], append(slices.Clone(data), 'x'), data[:10]} {
		_, err := decodeSnapshotToken(bad)
		require.Error(t, err)
	}
	for _, mutate := range []func(*snapshotToken){
		func(s *snapshotToken) { s.blob = "../raft-snap-x" },
		func(s *snapshotToken) { s.blob = "other" },
		func(s *snapshotToken) { s.index = 0 },
		func(s *snapshotToken) { s.size = 0 },
	} {
		bad := want
		mutate(&bad)
		_, err := decodeSnapshotToken(encodeSnapshotToken(bad))
		require.Error(t, err)
	}
}

func TestRefRestoreAfterReopen(t *testing.T) {
	dir := t.TempDir()
	node := openPinNode(t, dir, true, journalSegmentHooks{})
	machine := newRefTestMachine()
	group := openRefGroup(t, node, refGroupConfig(node, 22, machine))
	var ids []uint64
	for i := range 4 {
		ids = append(ids, proposeRef(t, group, refTestBody(2000, byte('a'+i))))
	}
	proposeRef(t, group, refTestAck(ids[1]))
	require.NoError(t, group.Snapshot(t.Context()))
	index, _ := snapshotLocked(group)
	require.NotZero(t, index)
	snap, err := node.readSnapshot(node.groups[22].snapshot)
	require.NoError(t, err)
	require.True(t, isJournalSnapshotContainer(snap.GetData()), "a ref machine checkpoints as a container")
	// A command after the checkpoint is replayed from the log tail.
	ids = append(ids, proposeRef(t, group, refTestBody(2000, 'z')))
	require.NoError(t, group.Close())
	require.NoError(t, node.close())

	node = openPinNode(t, dir, false, journalSegmentHooks{})
	t.Cleanup(func() { _ = node.close() })
	reopened := newRefTestMachine()
	reopened.journal = node.reader
	group = openRefGroup(t, node, refGroupConfig(node, 22, reopened))
	require.Equal(t, []uint64{ids[0], ids[2], ids[3], ids[4]}, reopened.ids())
	reopened.bodiesReadable(t, node)
	// A restored body can still be acked and a new one published.
	proposeRef(t, group, refTestAck(ids[0]))
	require.NotZero(t, proposeRef(t, group, refTestBody(2000, 'q')))
	require.NoError(t, group.Snapshot(t.Context()))
	reopened.bodiesReadable(t, node)
}

func TestRefCheckpointAtAnyIndexWithStuckMessage(t *testing.T) {
	run := func(t *testing.T, machine Machine) (*Group, *journalGroupNode) {
		node := openPinNode(t, t.TempDir(), true, journalSegmentHooks{})
		t.Cleanup(func() { _ = node.close() })
		group := openRefGroup(t, node, refGroupConfig(node, 24, machine))
		require.NotZero(t, proposeRef(t, group, refTestBody(4000, 's')))
		for i := range 20 {
			id := proposeRef(t, group, refTestBody(500, byte('a'+i)))
			proposeRef(t, group, refTestAck(id))
		}
		return group, node
	}

	// Control: a raw blob cannot snapshot this backlog, so the config change fails the shard.
	failing := newRefTestMachine()
	control, _ := run(t, &rawOnlyMachine{failing})
	failing.mu.Lock()
	failing.failLegacy = true
	failing.mu.Unlock()
	require.Error(t, control.AddLearner(t.Context(), 2))

	machine := newRefTestMachine()
	group, node := run(t, machine)
	require.NoError(t, group.AddLearner(t.Context(), 2))
	index, configIndex := snapshotLocked(group)
	require.NotZero(t, configIndex)
	require.GreaterOrEqual(t, index, configIndex, "the checkpoint lands at or after the configuration change immediately")
	snap, err := node.readSnapshot(node.groups[24].snapshot)
	require.NoError(t, err)
	container, isContainer, err := group.store.loadSnapshotContainer(snap)
	require.NoError(t, err)
	require.True(t, isContainer)
	require.Len(t, container.refs, 1, "only the stuck message is referenced")
	require.Equal(t, configIndex, container.configIndex)
	machine.bodiesReadable(t, node)
}

// rawOnlyMachine hides the ref interface so the Group takes today's blob path.
type rawOnlyMachine struct{ *refTestMachine }

func (m *rawOnlyMachine) CaptureRefSnapshot() {}

func TestCaptureUnpinsAfterPinRegistration(t *testing.T) {
	node := openPinNode(t, t.TempDir(), true, journalSegmentHooks{})
	t.Cleanup(func() { _ = node.close() })
	machine := newRefTestMachine()
	config := refGroupConfig(node, 25, machine)
	config.BackgroundJournalCheckpoints = true
	config.SnapshotEntries = 4
	group := openRefGroup(t, node, config)
	store := node.pinStore()

	var span journalRetirementRange
	acked := make(chan struct{})
	var heldAtStage, pinnedAtStage bool
	var stagedAfterAck bool
	node.stageHook = func(step int) {
		select {
		case <-acked:
		default:
			return
		}
		switch step {
		case 2: // blob is durable, pins are not registered yet
			if stagedAfterAck {
				return
			}
			stagedAfterAck = true
			store.mu.RLock()
			heldAtStage = heldRefsLocked(store, span) > 0
			store.mu.RUnlock()
		case 3:
			store.mu.RLock()
			for _, pins := range store.pins {
				// Pins are coalesced ranges (I6): a pin covers the span.
				pinnedAtStage = pinnedAtStage || slices.ContainsFunc(pins.spans, func(r journalRetirementRange) bool {
					return r.start <= span.start && span.end <= r.end
				})
			}
			store.mu.RUnlock()
		}
	}
	// The acked body fills a whole held range, so no later body can extend that range: every
	// hold on it is the acked body's own, and its release leaves the range with none.
	first := proposeRef(t, group, refTestBody(journalHeldRangeMax, 'k'))
	machine.mu.Lock()
	ref := machine.msgs[first].ref
	machine.mu.Unlock()
	span = journalRetirementRange{group: 25, start: ref.SpanStart, end: ref.SpanEnd}
	var once sync.Once
	var ackErr error
	machine.mu.Lock()
	machine.encodeHook = func() {
		once.Do(func() {
			// The ack arrives while the encoder runs, after the state was captured. The
			// encoder goroutine only records the error: a failure there must not stop it.
			_, ackErr = group.Propose(t.Context(), refTestAck(first))
			close(acked)
		})
	}
	machine.mu.Unlock()
	for range 6 {
		proposeRef(t, group, refTestBody(100, 'x'))
	}
	select {
	case <-acked:
	case <-time.After(5 * time.Second):
		t.Fatal("the routine checkpoint never encoded")
	}
	require.NoError(t, ackErr)
	require.Eventually(t, func() bool {
		group.mu.Lock()
		defer group.mu.Unlock()
		return group.routineCheckpoint == nil && group.snapshotIndex != 0 && group.store.state.snapshot.name != ""
	}, 5*time.Second, 5*time.Millisecond)
	// Every value is read under the lock and asserted after it is released: a failing
	// assertion must not leave store.mu held for the cleanup's close.
	store.mu.RLock()
	refsAfter := heldRefsLocked(store, span)
	_, pinOwned := store.pins[journalPinOwner{group: 25, name: group.store.state.snapshot.name}]
	store.mu.RUnlock()
	require.True(t, heldAtStage, "the acked span must stay leased until the blob's pins are registered")
	require.True(t, pinnedAtStage, "pins are registered before the capture is released")
	require.Zero(t, refsAfter, "the capture releases the acked lease afterwards")
	require.True(t, pinOwned, "the checkpoint's owner pins the acked span")
	body := make([]byte, ref.Size)
	require.NoError(t, readJournalAt(node.reader, body, ref.SpanStart+int64(ref.Offset)))
	require.Equal(t, ref.CRC, crc32.Checksum(body, journalChecksum), "the snapshot's span survives the ack")
}

func TestCheckpointHoldSkipsRoutineAndForced(t *testing.T) {
	for _, background := range []bool{false, true} {
		t.Run(fmt.Sprintf("background=%v", background), func(t *testing.T) {
			node := openPinNode(t, t.TempDir(), true, journalSegmentHooks{})
			t.Cleanup(func() { _ = node.close() })
			config := refGroupConfig(node, 26, newRefTestMachine())
			config.SnapshotEntries = 3
			config.BackgroundJournalCheckpoints = background
			group := openRefGroup(t, node, config)
			before, _ := snapshotLocked(group)
			release := group.holdCheckpoints(before)
			for range 12 {
				proposeRef(t, group, refTestBody(200, 'h'))
			}
			require.Eventually(t, func() bool { group.mu.Lock(); defer group.mu.Unlock(); return group.routineCheckpoint == nil }, 5*time.Second, time.Millisecond)
			after, _ := snapshotLocked(group)
			require.Equal(t, before, after, "no checkpoint while held")
			release()
			release()
			for range 12 {
				proposeRef(t, group, refTestBody(200, 'h'))
			}
			require.Eventually(t, func() bool { index, _ := snapshotLocked(group); return index > before }, 5*time.Second, time.Millisecond)
		})
	}
}

func TestCheckpointHoldExpires(t *testing.T) {
	node := openPinNode(t, t.TempDir(), true, journalSegmentHooks{})
	t.Cleanup(func() { _ = node.close() })
	config := refGroupConfig(node, 27, newRefTestMachine())
	group := openRefGroup(t, node, config)
	hold := group.newCheckpointHold(1)
	require.True(t, hold.refresh())
	require.True(t, group.checkpointsHeld())
	group.holdMu.Lock()
	hold.deadline = time.Now() // the TTL ran out without a refresh
	group.holdMu.Unlock()
	require.False(t, hold.refresh(), "an expired hold cannot be revived")
	require.False(t, group.checkpointsHeld())
}

func TestHoldReleasedOnConfigChange(t *testing.T) {
	node := openPinNode(t, t.TempDir(), true, journalSegmentHooks{})
	t.Cleanup(func() { _ = node.close() })
	group := openRefGroup(t, node, refGroupConfig(node, 28, newRefTestMachine()))
	proposeRef(t, group, refTestBody(200, 'a'))
	index, _ := snapshotLocked(group)
	hold := group.newCheckpointHold(index)
	later := group.newCheckpointHold(index + 1000)
	proposeRef(t, group, refTestBody(200, 'b'))
	require.NoError(t, group.AddLearner(t.Context(), 2))
	_, configIndex := snapshotLocked(group)
	after, _ := snapshotLocked(group)
	require.GreaterOrEqual(t, after, configIndex, "the configuration checkpoint runs despite the hold")
	require.False(t, hold.refresh(), "a hold below the new configuration index is obsolete")
	require.True(t, later.refresh())
	hold.release()
	later.release()
}

func TestSnapshotTokenOnlyWhenEnabled(t *testing.T) {
	for _, enabled := range []bool{false, true} {
		node := openPinNode(t, t.TempDir(), true, journalSegmentHooks{})
		config := refGroupConfig(node, 29, newRefTestMachine())
		config.RefSnapshotTransfer = enabled
		group := openRefGroup(t, node, config)
		proposeRef(t, group, refTestBody(300, 'a'))
		require.NoError(t, group.Snapshot(t.Context()))
		group.mu.Lock()
		snap, err := group.store.Snapshot()
		group.mu.Unlock()
		require.NoError(t, err)
		require.Equal(t, enabled, IsSnapshotToken(snap.GetData()))
		if enabled {
			token, err := decodeSnapshotToken(snap.GetData())
			require.NoError(t, err)
			require.Equal(t, group.store.state.snapshot.name, token.blob)
			require.Equal(t, snap.GetMetadata().GetIndex(), token.index)
			require.Zero(t, group.store.snapshotReads.Load(), "a token never reads the blob")
		} else {
			require.EqualValues(t, 1, group.store.snapshotReads.Load())
		}
		require.NoError(t, group.Close())
		require.NoError(t, node.close())
	}
}

func TestSnapshotGuardBelowConfigIndex(t *testing.T) {
	c := newTestCluster(t)
	var syncReads []int64
	var leader *Group
	open := func(id uint64) *Group {
		node, err := openSegmentedGroupNode(filepath.Join(c.dir, string(rune('a'+id))), true, false, journalServingExtentBytes, journalGroupMaxFileBytes, nil, journalSegmentHooks{})
		require.NoError(t, err)
		group, err := node.openGroup(Config{
			ID: id, GroupID: 1, Dir: filepath.Join(c.dir, string(rune('a'+id))), Peers: []uint64{1, 2, 3}, Machine: &testMachine{},
			TickInterval: -1, SnapshotEntries: 1 << 20, SnapshotBytes: 1 << 30,
			Send: func(msg *pb.Message) error { c.out <- msg; return nil },
		})
		require.NoError(t, err)
		group.store.closeOwner = true
		c.groups[id] = group
		return group
	}
	leader = open(1)
	open(2)
	ctx := context.Background()
	require.NoError(t, leader.Campaign(ctx))
	c.drain()
	require.Equal(t, uint64(1), leader.Leader())
	for i := range 10 {
		require.NoError(t, c.commit(func() error { _, err := leader.Propose(ctx, fmt.Appendf(nil, "cmd-%d", i)); return err }))
	}
	require.NoError(t, leader.Snapshot(ctx))
	c.drain()

	// The next configuration change skips its checkpoint, leaving the stored
	// checkpoint below configIndex.
	leader.mu.Lock()
	leader.skipConfigCheckpoint = func() bool { return true }
	leader.mu.Unlock()
	require.NoError(t, c.commit(func() error { return leader.AddLearner(ctx, 4) }))
	stored, configIndex := snapshotLocked(leader)
	require.Less(t, stored, configIndex)

	node := leader.store.node
	staged := 0
	node.syncFile = func(f *os.File) error {
		staged++
		syncReads = append(syncReads, leader.store.snapshotReads.Load())
		return f.Sync()
	}
	for i := range 3 {
		require.NoError(t, c.commit(func() error { _, err := leader.Propose(ctx, fmt.Appendf(nil, "more-%d", i)); return err }))
	}
	// Voter 3 comes online far behind the compacted log.
	f := open(3)
	for range 50 {
		require.NoError(t, leader.Tick(ctx))
		c.drain()
	}
	require.GreaterOrEqual(t, leader.store.snapshotGuardRefusals.Load(), int64(1))
	require.Zero(t, leader.staleSnapDrops.Load(), "no stale snapshot ever reaches Group.send")
	require.Equal(t, 1, staged, "exactly one checkpoint, taken through checkpointWanted")
	require.Equal(t, []int64{0}, syncReads, "no blob was read before that checkpoint")
	after, _ := snapshotLocked(leader)
	require.GreaterOrEqual(t, after, configIndex)
	fIndex, _ := snapshotLocked(f)
	require.GreaterOrEqual(t, fIndex, configIndex, "the follower installed a current snapshot")
	require.Equal(t, leader.Status().Commit, f.Status().Commit)
}

func TestLoadSnapshotContainerRejectsBadInput(t *testing.T) {
	store := &journalGroupStore{}
	meta := &pb.SnapshotMetadata{Index: new(uint64(10)), Term: new(uint64(1)), ConfState: &pb.ConfState{}}
	_, isContainer, err := store.loadSnapshotContainer(&pb.Snapshot{Data: encodeSnapshot(1, []byte("x")), Metadata: meta})
	require.NoError(t, err)
	require.False(t, isContainer)

	data, _, err := encodeJournalSnapshotContainer(journalSnapshotContainer{configIndex: 3, state: []byte("s")})
	require.NoError(t, err)
	container, isContainer, err := store.loadSnapshotContainer(&pb.Snapshot{Data: data, Metadata: meta})
	require.NoError(t, err)
	require.True(t, isContainer)
	require.EqualValues(t, 3, container.configIndex)
	corrupt := slices.Clone(data)
	corrupt[len(corrupt)/2] ^= 0xff
	_, isContainer, err = store.loadSnapshotContainer(&pb.Snapshot{Data: corrupt, Metadata: meta})
	require.ErrorIs(t, err, errJournalCorrupt)
	require.True(t, isContainer)
	high, _, err := encodeJournalSnapshotContainer(journalSnapshotContainer{configIndex: 11, state: []byte("s")})
	require.NoError(t, err)
	_, _, err = store.loadSnapshotContainer(&pb.Snapshot{Data: high, Metadata: meta})
	require.ErrorIs(t, err, errJournalCorrupt)

	// A container cannot restore into a machine without refs.
	node := openPinNode(t, t.TempDir(), true, journalSegmentHooks{})
	t.Cleanup(func() { _ = node.close() })
	g := &Group{cfg: Config{Machine: &testMachine{}}, store: &journalGroupStore{node: node}}
	_, err = g.restoreSnapshot(&pb.Snapshot{Data: data, Metadata: meta})
	require.Error(t, err)
}

func TestSnapshotGuardIgnoresCurrentCheckpoint(t *testing.T) {
	store := &journalGroupStore{configIndex: func() uint64 { return 5 }, state: &journalGroupState{}}
	require.NoError(t, store.snapshotGuard(), "no checkpoint yet means nothing to refuse")
	store.state.snapshot.metadata = &pb.SnapshotMetadata{Index: new(uint64(5))}
	require.NoError(t, store.snapshotGuard())
	store.state.snapshot.metadata = &pb.SnapshotMetadata{Index: new(uint64(4))}
	require.ErrorIs(t, store.snapshotGuard(), raft.ErrSnapshotTemporarilyUnavailable)
	require.True(t, store.checkpointWanted)
}

// requireCheckpointClean checks what every failed checkpoint must leave
// behind: only the current blob on disk and in the accounting, pins only for
// it, one lease per live message, no capture left pinned, and a current
// snapshot that still restores into a fresh machine holding wantIDs.
func requireCheckpointClean(t *testing.T, node *journalGroupNode, group *Group, machine *refTestMachine, wantIDs []uint64, journalDead ...bool) {
	t.Helper()
	group.mu.Lock()
	ref := group.store.state.snapshot
	group.mu.Unlock()
	blobs := snapshotBlobsOnDisk(t, node.dir)
	require.Equal(t, map[string]int64{ref.name: int64(ref.size)}, blobs, "no orphan or temporary blob")
	require.Equal(t, int64(ref.size), node.snapshotBytes.Load())
	store := node.pinStore()
	store.mu.RLock()
	for owner := range store.pins {
		require.Equal(t, ref.name, owner.name, "no leaked pins")
	}
	require.Empty(t, store.captures, "no capture left pinned")
	owners := heldRefsTotalLocked(store)
	store.mu.RUnlock()
	require.Equal(t, len(machine.ids()), int(owners), "no leaked leases")

	snap, err := node.readSnapshot(ref)
	require.NoError(t, err)
	fresh := newRefTestMachine()
	fresh.rawState = false
	container, isContainer, err := group.store.loadSnapshotContainer(snap)
	require.NoError(t, err)
	if isContainer && len(journalDead) == 0 { // A dead writer refuses new leases.
		require.NoError(t, fresh.RestoreRefs(container.state, container.refs, group.store))
		if wantIDs != nil {
			require.Equal(t, wantIDs, fresh.ids())
		}
		fresh.ReleaseJournalSources()
	}
}

func TestRefCheckpointFailureBranches(t *testing.T) {
	node := openPinNode(t, t.TempDir(), true, journalSegmentHooks{})
	t.Cleanup(func() { _ = node.close() })
	machine := newRefTestMachine()
	group := openRefGroup(t, node, refGroupConfig(node, 30, machine))
	for i := range 3 {
		proposeRef(t, group, refTestBody(800, byte('a'+i)))
	}
	require.NoError(t, group.Snapshot(t.Context()))
	good := machine.ids()
	requireCheckpointClean(t, node, group, machine, good)
	for i := range 2 {
		proposeRef(t, group, refTestBody(800, byte('x'+i)))
	}
	store := node.pinStore()

	direct := func() error {
		group.mu.Lock()
		defer group.mu.Unlock()
		return group.refCheckpoint(machine)
	}
	set := func(f func(m *refTestMachine)) { machine.mu.Lock(); f(machine); machine.mu.Unlock() }
	for _, fault := range []struct {
		name   string
		arm    func()
		disarm func()
		want   string
	}{
		{"encoder error", func() { set(func(m *refTestMachine) { m.encodeErr = errors.New("encoder broke") }) },
			func() { set(func(m *refTestMachine) { m.encodeErr = nil }) }, "encoder broke"},
		{"registerPins failure", func() { set(func(m *refTestMachine) { m.badRef = true }) },
			func() { set(func(m *refTestMachine) { m.badRef = false }) }, "corrupt"},
		{"capture pin failure", func() { store.mu.Lock(); store.closed = true; store.mu.Unlock() },
			func() { store.mu.Lock(); store.closed = false; store.mu.Unlock() }, "closed"},
	} {
		t.Run(fault.name, func(t *testing.T) {
			fault.arm()
			err := direct()
			fault.disarm()
			require.ErrorContains(t, err, fault.want)
			requireCheckpointClean(t, node, group, machine, good)
		})
	}

	require.NoError(t, direct(), "the next checkpoint succeeds")
	index, _ := snapshotLocked(group)
	group.mu.Lock()
	require.Equal(t, group.applied, index)
	group.mu.Unlock()
	requireCheckpointClean(t, node, group, machine, machine.ids())
	machine.bodiesReadable(t, node)

	// Nothing applied since: the term check refuses before anything is staged.
	require.ErrorIs(t, direct(), raft.ErrSnapOutOfDate)
	requireCheckpointClean(t, node, group, machine, machine.ids())
}

func routineRefGroup(t *testing.T, id uint64) (*Group, *journalGroupNode, *refTestMachine) {
	node := openPinNode(t, t.TempDir(), true, journalSegmentHooks{})
	t.Cleanup(func() { _ = node.close() })
	machine := newRefTestMachine()
	config := refGroupConfig(node, id, machine)
	config.BackgroundJournalCheckpoints = true
	config.SnapshotEntries = 4
	group := openRefGroup(t, node, config)
	return group, node, machine
}

func waitRoutineIdle(t *testing.T, group *Group) {
	t.Helper()
	require.Eventually(t, func() bool {
		group.mu.Lock()
		defer group.mu.Unlock()
		return group.routineCheckpoint == nil
	}, 10*time.Second, time.Millisecond)
}

// pauseRoutineCheckpointsLocked keeps any further routine checkpoint from
// coming due and returns the cadence to restore. The caller holds group.mu.
func pauseRoutineCheckpointsLocked(group *Group) (entries uint64) {
	entries = group.cfg.SnapshotEntries
	group.cfg.SnapshotEntries = math.MaxUint64
	return entries
}

// quiesceRoutineCheckpoints pauses the routine cadence and waits for the
// checkpoint in flight, if any, to be published or discarded. A routine
// checkpoint starts whenever enough entries apply, so without the pause a
// check could see the blob of one that started after the wait. resume
// restores the cadence.
func quiesceRoutineCheckpoints(t *testing.T, group *Group) (resume func()) {
	t.Helper()
	group.mu.Lock()
	entries := pauseRoutineCheckpointsLocked(group)
	group.mu.Unlock()
	waitRoutineIdle(t, group)
	group.mu.Lock()
	due, _ := group.checkpointPressure()
	group.mu.Unlock()
	require.False(t, due, "no checkpoint can come due while paused")
	return func() {
		group.mu.Lock()
		defer group.mu.Unlock()
		group.cfg.SnapshotEntries = entries
	}
}

func settleFirstRoutineCheckpoint(t *testing.T, group *Group) uint64 {
	t.Helper()
	for range 6 {
		proposeRef(t, group, refTestBody(600, 'a'))
	}
	require.Eventually(t, func() bool { index, _ := snapshotLocked(group); return index > 1 }, 10*time.Second, time.Millisecond)
	resume := quiesceRoutineCheckpoints(t, group)
	defer resume()
	index, _ := snapshotLocked(group)
	return index
}

func TestRoutineCheckpointDiscardedBranches(t *testing.T) {
	t.Run("hold appears mid-stage", func(t *testing.T) {
		group, node, machine := routineRefGroup(t, 31)
		before := settleFirstRoutineCheckpoint(t, group)
		var hold *checkpointHold
		fired := make(chan struct{})
		var armed atomic.Bool
		armed.Store(true)
		machine.mu.Lock()
		machine.encodeHook = func() {
			if armed.CompareAndSwap(true, false) {
				hold = group.newCheckpointHold(before)
				close(fired)
			}
		}
		machine.mu.Unlock()
		for range 6 {
			proposeRef(t, group, refTestBody(600, 'b'))
		}
		<-fired
		waitRoutineIdle(t, group)
		after, _ := snapshotLocked(group)
		require.Equal(t, before, after, "the staged checkpoint is discarded, not published")
		requireCheckpointClean(t, node, group, machine, nil)

		hold.release()
		for range 6 {
			proposeRef(t, group, refTestBody(600, 'c'))
		}
		require.Eventually(t, func() bool { index, _ := snapshotLocked(group); return index > before }, 10*time.Second, time.Millisecond)
		quiesceRoutineCheckpoints(t, group)
		requireCheckpointClean(t, node, group, machine, nil)
		machine.bodiesReadable(t, node)
	})

	t.Run("config change mid-stage", func(t *testing.T) {
		group, node, machine := routineRefGroup(t, 32)
		before := settleFirstRoutineCheckpoint(t, group)
		fired := make(chan struct{})
		var armed atomic.Bool
		armed.Store(true)
		machine.mu.Lock()
		machine.encodeHook = func() {
			if armed.CompareAndSwap(true, false) {
				ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
				defer cancel()
				_ = group.AddLearner(ctx, 2)
				close(fired)
			}
		}
		machine.mu.Unlock()
		// AddLearner on the checkpoint goroutine is an exclusive waiter: it
		// reserves the writer's next admission, so a proposal racing it is
		// refused with ErrBusy before entering the log. It is retried once
		// BusyDone says the exclusive change was let in.
		for range 6 {
			ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
			for {
				_, err := group.Propose(ctx, refTestBody(600, 'b'))
				if !errors.Is(err, ErrBusy) {
					require.NoError(t, err)
					break
				}
				if busy := group.BusyDone(); busy != nil {
					select {
					case <-busy:
					case <-ctx.Done():
						t.Fatal("the exclusive change never let proposals in")
					}
				}
			}
			cancel()
		}
		<-fired
		quiesceRoutineCheckpoints(t, group)
		index, configIndex := snapshotLocked(group)
		require.Greater(t, index, before)
		require.GreaterOrEqual(t, index, configIndex)
		requireCheckpointClean(t, node, group, machine, nil)
		machine.bodiesReadable(t, node)
	})

	t.Run("encoder error stops the shard cleanly", func(t *testing.T) {
		group, node, machine := routineRefGroup(t, 33)
		settleFirstRoutineCheckpoint(t, group)
		machine.mu.Lock()
		machine.encodeErr = errors.New("encoder broke")
		machine.mu.Unlock()
		for range 6 {
			if _, err := group.Propose(t.Context(), refTestBody(600, 'b')); err != nil {
				break // The shard stopped under the failed checkpoint.
			}
		}
		select {
		case <-group.Done():
		case <-time.After(10 * time.Second):
			t.Fatal("a failed routine checkpoint must stop the shard")
		}
		waitRoutineIdle(t, group)
		requireCheckpointClean(t, node, group, machine, nil)
		require.ErrorContains(t, group.Close(), "encoder broke")
		store := node.pinStore()
		store.mu.RLock()
		defer store.mu.RUnlock()
		require.Zero(t, heldRefsTotalLocked(store), "closing releases every lease")
	})
}

func TestRefCheckpointFenceFailures(t *testing.T) {
	setup := func(t *testing.T) (*Group, *journalGroupNode, *refTestMachine, *atomic.Bool) {
		fail := &atomic.Bool{}
		node, err := openSegmentedGroupNode(t.TempDir(), true, false, pinTestExtentBytes, 4<<20, nil, journalSegmentHooks{
			writeAt: func(f *os.File, p []byte, at int64) (int, error) {
				if fail.Load() {
					return 0, errors.New("injected write failure")
				}
				return f.WriteAt(p, at)
			},
		})
		require.NoError(t, err)
		node.writer.durability = &journalDurability{}
		t.Cleanup(func() { _ = node.close() })
		machine := newRefTestMachine()
		group := openRefGroup(t, node, refGroupConfig(node, 34, machine))
		for i := range 3 {
			proposeRef(t, group, refTestBody(700, byte('a'+i)))
		}
		require.NoError(t, group.Snapshot(t.Context()))
		proposeRef(t, group, refTestBody(700, 'z'))
		return group, node, machine, fail
	}
	direct := func(group *Group, machine *refTestMachine) error {
		group.mu.Lock()
		defer group.mu.Unlock()
		return group.refCheckpoint(machine)
	}

	t.Run("term changes while staging", func(t *testing.T) {
		group, node, machine, _ := setup(t)
		good := machine.ids()[:3]
		node.stageHook = func(step int) {
			if step == 4 {
				base := group.store.state.snapshot.metadata.GetIndex()
				group.store.state.entries[group.applied-base-1].term++
			}
		}
		err := direct(group, machine)
		node.stageHook = nil
		require.ErrorContains(t, err, "term changed")
		group.mu.Lock()
		base := group.store.state.snapshot.metadata.GetIndex()
		group.store.state.entries[group.applied-base-1].term--
		group.mu.Unlock()
		requireCheckpointClean(t, node, group, machine, good)
		require.NoError(t, direct(group, machine), "the next checkpoint succeeds")
		requireCheckpointClean(t, node, group, machine, machine.ids())
	})

	t.Run("commit fence fails", func(t *testing.T) {
		group, node, machine, fail := setup(t)
		good := machine.ids()[:3]
		group.mu.Lock()
		group.store.pendingCommit = group.store.state.hard.GetCommit()
		group.mu.Unlock()
		node.stageHook = func(step int) {
			if step == 4 {
				fail.Store(true)
			}
		}
		err := direct(group, machine)
		node.stageHook = nil
		require.ErrorContains(t, err, "injected write failure")
		requireCheckpointClean(t, node, group, machine, good, true)
	})

	t.Run("snapshot record fails", func(t *testing.T) {
		group, node, machine, fail := setup(t)
		node.stageHook = func(step int) {
			if step == 4 {
				fail.Store(true)
			}
		}
		err := direct(group, machine)
		node.stageHook = nil
		require.ErrorContains(t, err, "injected write failure")
		// The record may have reached disk, so its blob and pins stay for recovery.
		store := node.pinStore()
		group.mu.Lock()
		name := group.store.state.snapshot.name
		group.mu.Unlock()
		store.mu.RLock()
		for owner := range store.pins {
			require.Contains(t, []string{name, owner.name}, owner.name)
		}
		store.mu.RUnlock()
	})
}

func TestRoutineCheckpointPublishFailures(t *testing.T) {
	setup := func(t *testing.T) (*Group, *journalGroupNode, *refTestMachine, *atomic.Bool) {
		fail := &atomic.Bool{}
		node, err := openSegmentedGroupNode(t.TempDir(), true, false, pinTestExtentBytes, 4<<20, nil, journalSegmentHooks{
			writeAt: func(f *os.File, p []byte, at int64) (int, error) {
				if fail.Load() {
					return 0, errors.New("injected write failure")
				}
				return f.WriteAt(p, at)
			},
		})
		require.NoError(t, err)
		node.writer.durability = &journalDurability{}
		t.Cleanup(func() { _ = node.close() })
		machine := newRefTestMachine()
		config := refGroupConfig(node, 35, machine)
		config.BackgroundJournalCheckpoints = true
		config.SnapshotEntries = 4
		group := openRefGroup(t, node, config)
		settleFirstRoutineCheckpoint(t, group)
		return group, node, machine, fail
	}
	drive := func(group *Group) {
		for range 6 {
			if _, err := group.Propose(t.Context(), refTestBody(600, 'b')); err != nil {
				return
			}
		}
	}

	t.Run("term changes before publication", func(t *testing.T) {
		group, node, machine, _ := setup(t)
		before, _ := snapshotLocked(group)
		var armed atomic.Bool
		var mutated atomic.Uint64
		armed.Store(true)
		// The term changes under the staged checkpoint, and the cadence pauses
		// in the same step: until the term is restored, a routine checkpoint
		// started after the discard would capture the changed term, and its
		// blob, staged after the wait below, would sit beside the published one.
		var entries uint64
		node.stageHook = func(step int) {
			if step == 4 && armed.CompareAndSwap(true, false) {
				group.mu.Lock()
				defer group.mu.Unlock()
				base := group.store.state.snapshot.metadata.GetIndex()
				mutated.Store(group.routineCheckpoint.index)
				group.store.state.entries[group.routineCheckpoint.index-base-1].term++
				entries = pauseRoutineCheckpointsLocked(group)
			}
		}
		drive(group)
		require.Eventually(t, func() bool { return !armed.Load() }, 10*time.Second, time.Millisecond)
		waitRoutineIdle(t, group)
		node.stageHook = nil
		require.NotZero(t, mutated.Load())
		group.mu.Lock()
		base := group.store.state.snapshot.metadata.GetIndex()
		group.store.state.entries[mutated.Load()-base-1].term--
		group.cfg.SnapshotEntries = entries
		group.mu.Unlock()
		after, _ := snapshotLocked(group)
		require.Equal(t, before, after, "the mismatched checkpoint is never published")
		requireCheckpointClean(t, node, group, machine, nil)
		drive(group)
		require.Eventually(t, func() bool { index, _ := snapshotLocked(group); return index > before }, 10*time.Second, time.Millisecond)
		quiesceRoutineCheckpoints(t, group)
		requireCheckpointClean(t, node, group, machine, nil)
	})

	t.Run("snapshot record write fails", func(t *testing.T) {
		group, node, _, fail := setup(t)
		node.stageHook = func(step int) {
			if step == 4 {
				fail.Store(true)
			}
		}
		drive(group)
		select {
		case <-group.Done():
		case <-time.After(10 * time.Second):
			t.Fatal("a failed snapshot record stops the shard")
		}
		require.ErrorContains(t, group.Close(), "injected write failure")
	})
}

func TestBootstrapSnapshotDataMatchesCheckpointEncoding(t *testing.T) {
	plain := &testMachine{entries: []string{"a"}}
	data, err := bootstrapSnapshotData(plain)
	require.NoError(t, err)
	state, err := plain.Snapshot()
	require.NoError(t, err)
	require.Equal(t, encodeSnapshot(1, state), data, "a machine without ref snapshots keeps the plain format")

	// A ref machine can only be captured by reference, so the first snapshot
	// is a container, with no references for a new machine.
	indexed := newRefTestMachine()
	indexed.failLegacy = true
	data, err = bootstrapSnapshotData(indexed)
	require.NoError(t, err)
	require.True(t, isJournalSnapshotContainer(data))
	container, pins, err := decodeJournalSnapshotContainer(data)
	require.NoError(t, err)
	require.EqualValues(t, 1, container.configIndex)
	require.Empty(t, container.refs)
	require.Empty(t, pins.spans)
	state, _ = indexed.state()
	require.Equal(t, state, container.state)

	indexed.badRef = true
	_, err = bootstrapSnapshotData(indexed)
	require.ErrorContains(t, err, "references journal bodies")
	indexed.badRef, indexed.encodeErr = false, errors.New("capture failed")
	_, err = bootstrapSnapshotData(indexed)
	require.ErrorContains(t, err, "capture failed")
}
