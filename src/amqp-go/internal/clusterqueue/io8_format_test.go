package clusterqueue

import (
	"bytes"
	"encoding/binary"
	"go/parser"
	"go/token"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

const io8UpgradeKind = 24

// io8ForgedRefSnapshot is an empty queue snapshot with the given leading byte. format is the
// header's format entry, or absent when nil.
func io8ForgedRefSnapshot(t *testing.T, first byte, format *uint8) []byte {
	t.Helper()
	hdr := []byte{0x80}
	if format != nil {
		var err error
		hdr, err = (&snapshotHeaderWire{Format: *format}).MarshalMsg(nil)
		require.NoError(t, err)
	}
	out := binary.AppendUvarint([]byte{first}, uint64(len(hdr)))
	return append(out, hdr...)
}

func ptrTo[T any](v T) *T { return &v }

func TestIO8RefSnapshotFormatFive(t *testing.T) {
	eight := uint8(8)
	require.NoError(t, (&Machine{}).RestoreRefs(io8ForgedRefSnapshot(t, 5, &eight), nil, nil), "byte 5 is the ref snapshot")

	for name, blob := range map[string][]byte{
		"byte 4 (the CBOR header)":      io8ForgedRefSnapshot(t, 4, &eight),
		"byte 3 (the old ref snapshot)": io8ForgedRefSnapshot(t, 3, &eight),
		"byte 2 (the old CBOR state)":   io8ForgedRefSnapshot(t, 2, &eight),
		"byte 6":                        io8ForgedRefSnapshot(t, 6, &eight),
		"the JSON snapshot":             []byte(`{"Version":1,"State":{}}`),
	} {
		t.Run(name, func(t *testing.T) {
			m := &Machine{}
			before := mustSnapshot(t, m)
			require.Error(t, m.RestoreRefs(blob, nil, nil))
			require.Error(t, m.Restore(blob))
			require.Equal(t, before, mustSnapshot(t, m), "a refused snapshot changes nothing")
		})
	}
}

func TestIO8OneMachineFormat(t *testing.T) {
	for _, format := range []*uint8{ptrTo(uint8(0)), ptrTo(uint8(1)), ptrTo(uint8(5)), ptrTo(uint8(6)), ptrTo(uint8(7)), ptrTo(uint8(9)), nil} {
		m := &Machine{}
		before := mustSnapshot(t, m)
		require.Error(t, m.RestoreRefs(io8ForgedRefSnapshot(t, 5, format), nil, nil), "format %v", format)
		require.Equal(t, before, mustSnapshot(t, m))
	}
	eight := uint8(8)
	require.NoError(t, (&Machine{}).RestoreRefs(io8ForgedRefSnapshot(t, 5, &eight), nil, nil))
	require.NoError(t, (&Machine{}).Restore(io8ForgedRefSnapshot(t, 5, &eight)), "Restore is RestoreRefs without refs")

	_, err := (&Machine{}).Snapshot()
	require.ErrorIs(t, err, errIndexedStateNeedsRefSnapshot, "a fresh machine holds indexed state")

	// A fresh machine behaves as version 6 did: pipelined dedup and push assignments.
	m := &Machine{}
	declared := apply(t, m, QueueCommand{Kind: DeclareQueue, Queue: queueName})
	require.NoError(t, declared.Err())
	incarnation := declared.Queue.Incarnation
	require.NoError(t, applyTagged(t, m, incarnation, PublishTag{ID: eid(1), Seq: 1, T: 1}, 1).Err())
	pipelined := PublishTag{ID: eid(1), Seq: 3, T: 1, P: 1}
	require.NoError(t, applyTagged(t, m, incarnation, pipelined, 1).Err(), "a tagged publish names its predecessor")
	push := QueueCommand{Kind: OpenQueueSession, Queue: queueName, Incarnation: incarnation,
		Session: 1, Owner: "push", Prefetch: 2, Consumer: true, AutoAssign: true, Deadline: 100}
	require.NoError(t, apply(t, m, push).Err(), "AutoAssign needs no assignments machine")
	require.True(t, m.state.Queues[queueName].Sessions[1].AutoAssign)
	require.NoError(t, apply(t, m, QueueCommand{Kind: SetAssignmentCredit, Queue: queueName, Incarnation: incarnation,
		Session: 1, Owner: "push", Sequence: 1, Prefetch: 5}).Err())
}

func TestIO8NoUpgradeKind(t *testing.T) {
	// What the removed upgrade command put on the wire: kind 24 and the meta map {"v": 1}.
	upgrade, err := appendFrame(frameTag, io8UpgradeKind, 0, []byte{0x81, 0xa1, 'v', 0x01}, 0, 0)
	require.NoError(t, err)
	wires := [][]byte{upgrade}
	list, err := EncodeCommand(QueueCommand{Kind: ListQueues})
	require.NoError(t, err)
	retagged := bytes.Clone(list)
	retagged[1] = io8UpgradeKind
	wires = append(wires, retagged)

	for _, wire := range wires {
		m := &Machine{}
		before := mustSnapshot(t, m)
		require.ErrorIs(t, mustDecode(t, m.Apply(wire)).Err(), ErrInvalidCommand, "kind %d is retired", io8UpgradeKind)
		require.Equal(t, before, mustSnapshot(t, m))
		_, err := DecodeCommand(wire)
		require.Error(t, err)
	}
	require.Equal(t, QueueCommandKind(23), UpdateDeadLetterBatch)
	require.Equal(t, QueueCommandKind(25), MoveDeadLetterRefs, "later kinds keep their numbers")
}

func TestIO8CapturedSnapshotCarriesFormatEight(t *testing.T) {
	require.EqualValues(t, 8, machineFormat)
	require.EqualValues(t, 5, refSnapshotFormat)
	state, _ := capture(t, goldenMachine(t, nil))
	require.Equal(t, refSnapshotFormat, state[0])
	hdrLen, n := binary.Uvarint(state[1:])
	var header snapshotHeaderWire
	rest, err := header.UnmarshalMsg(state[1+n : 1+n+int(hdrLen)])
	require.NoError(t, err)
	require.Empty(t, rest)
	require.Equal(t, machineFormat, header.Format)

	// A snapshot taken from the same state twice is the same bytes.
	again, _ := capture(t, goldenMachine(t, nil))
	require.Equal(t, state, again)
}

// The snapshot header is msgp: no file of the package imports the CBOR library.
func TestIO8NoCBORInClusterQueue(t *testing.T) {
	files, err := filepath.Glob("*.go")
	require.NoError(t, err)
	for _, file := range files {
		parsed, err := parser.ParseFile(token.NewFileSet(), file, nil, parser.ImportsOnly)
		require.NoError(t, err)
		for _, imp := range parsed.Imports {
			require.False(t, strings.Contains(imp.Path.Value, "cbor"), "%s imports %s", file, imp.Path.Value)
		}
	}
}

// A header decodes to a state and encodes back to the same bytes, so a blob has one encoding.
func TestIO8SnapshotHeaderIsCanonical(t *testing.T) {
	var j fakeJournal
	state, refs := capture(t, goldenMachine(t, &j))
	hdrLen, n := binary.Uvarint(state[1:])
	header := state[1+n : 1+n+int(hdrLen)]

	var wire snapshotHeaderWire
	rest, err := wire.UnmarshalMsg(header)
	require.NoError(t, err)
	require.Empty(t, rest)
	require.NotEmpty(t, wire.Queues, "the golden state has queues")
	decoded, err := wire.header()
	require.NoError(t, err)
	again := decoded.wire()
	reencoded, err := again.MarshalMsg(nil)
	require.NoError(t, err)
	require.Equal(t, header, reencoded)

	wide := io8WideHeader(t)
	var back snapshotHeaderWire
	rest, err = back.UnmarshalMsg(wide)
	require.NoError(t, err)
	require.Empty(t, rest)
	wideAgain, err := back.MarshalMsg(nil)
	require.NoError(t, err)
	require.Equal(t, wide, wideAgain)

	padded := slices.Concat([]byte{refSnapshotFormat}, binary.AppendUvarint(nil, hdrLen+1), header, []byte{0xc0}, state[1+n+int(hdrLen):])
	require.ErrorIs(t, (&Machine{}).RestoreRefs(padded, refs, (&fakeJournal{data: j.data}).retain), errInvalidRefSnapshot,
		"bytes after the header")
}
