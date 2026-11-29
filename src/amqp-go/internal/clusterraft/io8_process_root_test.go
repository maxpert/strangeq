package clusterraft

import (
	"encoding/binary"
	"fmt"
	"hash/crc32"
	"os"
	"path/filepath"
	"reflect"
	"runtime"
	"testing"

	"github.com/maxpert/amqp-go/internal/wirebound/wirelint"
	"github.com/stretchr/testify/require"
	"github.com/tinylib/msgp/msgp"
)

// rawProcessRoot encodes a root with msgp primitives, independent of the generated code. Snapshots
// and groups are written in the order given; the keys are the short keys of the wire contract.
func rawProcessRoot(version uint32, boot, epoch string, manifest []byte, end int64, next uint64, snapshots []string, groups map[string]uint64) []byte {
	b := msgp.AppendMapHeader(nil, 8)
	b = msgp.AppendString(b, "v")
	b = msgp.AppendUint32(b, version)
	b = msgp.AppendString(b, "b")
	b = msgp.AppendString(b, boot)
	b = msgp.AppendString(b, "e")
	b = msgp.AppendString(b, epoch)
	b = msgp.AppendString(b, "m")
	b = msgp.AppendBytes(b, manifest)
	b = msgp.AppendString(b, "n")
	b = msgp.AppendInt64(b, end)
	b = msgp.AppendString(b, "x")
	b = msgp.AppendUint64(b, next)
	b = msgp.AppendString(b, "s")
	b = msgp.AppendArrayHeader(b, uint32(len(snapshots)))
	for _, name := range snapshots {
		b = msgp.AppendString(b, name)
	}
	b = msgp.AppendString(b, "g")
	b = msgp.AppendMapHeader(b, uint32(len(groups)))
	for _, name := range snapshots {
		if group, ok := groups[name]; ok {
			b = msgp.AppendString(b, name)
			b = msgp.AppendUint64(b, group)
		}
	}
	return b
}

func withRootCRC(payload []byte) []byte {
	return binary.BigEndian.AppendUint32(append([]byte(nil), payload...), crc32.Checksum(payload, journalChecksum))
}

func realRootManifest(t *testing.T) (dir string, manifest []byte) {
	t.Helper()
	dir = t.TempDir()
	node := openContractProcessNode(t, dir, "kernel-A", true, true)
	require.NoError(t, node.close())
	root, err := readProcessRecoveryRoot(filepath.Join(dir, processPhysicalRoot))
	require.NoError(t, err)
	return dir, root.Manifest
}

func TestIO8ProcessRootRoundTripAndCRC(t *testing.T) {
	dir, manifest := realRootManifest(t)
	names := []string{journalSnapshotPrefix + "b", journalSnapshotPrefix + "a"}
	groups := map[string]uint64{names[0]: 9, names[1]: 4}
	want := processRecoveryRoot{Version: processRecoveryRootVersion, Boot: "kernel-A", Epoch: "epoch-1", Manifest: manifest, End: 4096, Next: 77, Snapshots: names, SnapshotGroups: groups}

	roots := &journalProcessRoots{dir: dir}
	require.NoError(t, roots.writeRoot("io8.root", want, false))
	file, err := os.ReadFile(filepath.Join(dir, "io8.root"))
	require.NoError(t, err)
	payload := file[:len(file)-4]
	require.Equal(t, msgp.MapType, msgp.NextType(payload), "the root is a msgp map, not JSON")
	require.Equal(t, binary.BigEndian.Uint32(file[len(file)-4:]), crc32.Checksum(payload, journalChecksum), "CRC32C trails the msgp payload")

	got, err := readProcessRecoveryRoot(filepath.Join(dir, "io8.root"))
	require.NoError(t, err)
	require.Equal(t, want, got)

	again := &journalProcessRoots{dir: dir}
	require.NoError(t, again.writeRoot("io8.again", got, false))
	file2, err := os.ReadFile(filepath.Join(dir, "io8.again"))
	require.NoError(t, err)
	require.Equal(t, file, file2, "encoding a decoded root reproduces the bytes")

	for name, mutate := range map[string]func([]byte) []byte{
		"flipped payload byte": func(b []byte) []byte { b[3] ^= 1; return b },
		"flipped crc byte":     func(b []byte) []byte { b[len(b)-1] ^= 1; return b },
		"truncated":            func(b []byte) []byte { return b[:len(b)-1] },
		"too short":            func(b []byte) []byte { return b[:3] },
	} {
		t.Run(name, func(t *testing.T) {
			path := filepath.Join(dir, "io8.bad")
			require.NoError(t, os.WriteFile(path, mutate(append([]byte(nil), file...)), 0600))
			_, err := readProcessRecoveryRoot(path)
			require.ErrorIs(t, err, errJournalCorrupt)
		})
	}

	// A valid CRC over a payload that is not exactly one root is still refused.
	trailing := withRootCRC(append(append([]byte(nil), payload...), 0xc0))
	require.NoError(t, os.WriteFile(filepath.Join(dir, "io8.trailing"), trailing, 0600))
	_, err = readProcessRecoveryRoot(filepath.Join(dir, "io8.trailing"))
	require.ErrorIs(t, err, errJournalCorrupt)

	require.NoError(t, os.WriteFile(filepath.Join(dir, "io8.raw"), withRootCRC(rawProcessRoot(2, "kernel-A", "epoch-1", manifest, 4096, 77, names, groups)), 0600))
	got, err = readProcessRecoveryRoot(filepath.Join(dir, "io8.raw"))
	require.NoError(t, err, "the keyed map layout in the wire contract decodes")
	require.Equal(t, want, got)
}

func TestIO8ProcessRootRefusesVersion1(t *testing.T) {
	dir, manifest := realRootManifest(t)
	for name, version := range map[string]uint32{"version 1": 1, "version 0": 0, "version 3": 3} {
		t.Run(name, func(t *testing.T) {
			path := filepath.Join(dir, "io8.v")
			require.NoError(t, os.WriteFile(path, withRootCRC(rawProcessRoot(version, "kernel-A", "epoch-1", manifest, 0, 1, nil, nil)), 0600))
			_, err := readProcessRecoveryRoot(path)
			require.ErrorIs(t, err, errJournalCorrupt)
			require.ErrorContains(t, err, "unsupported process recovery root version")
		})
	}

	// A root written by the JSON build is refused at open, and nothing in the directory changes.
	old := withRootCRC([]byte(`{"version":1,"Boot":"kernel-A","Epoch":"epoch-1","Manifest":"","End":0,"Next":1,"Snapshots":null,"SnapshotGroups":null}`))
	image := copyPrototypeImage(t, dir)
	require.NoError(t, os.WriteFile(filepath.Join(image, processPhysicalRoot), old, 0600))
	before, err := os.ReadFile(filepath.Join(image, processPhysicalRoot))
	require.NoError(t, err)
	_, _, err = processRootServingOptionsForPlatform(image, false, JournalOptions{}, "linux", contractBoot("kernel-A"))
	require.ErrorIs(t, err, errJournalCorrupt)
	after, err := os.ReadFile(filepath.Join(image, processPhysicalRoot))
	require.NoError(t, err)
	require.Equal(t, before, after)
}

func TestIO8ProcessRootEncodingIsDeterministic(t *testing.T) {
	groups := make(map[string]uint64)
	var names nameList
	for i := range 64 {
		name := fmt.Sprintf("%s%02d", journalSnapshotPrefix, i)
		names = append(names, name)
		groups[name] = uint64(i + 1)
	}
	root := processRecoveryRoot{Version: processRecoveryRootVersion, Boot: "b", Epoch: "e", Manifest: []byte{1, 2}, End: 5, Next: 6, Snapshots: names, SnapshotGroups: groups}
	first, err := root.MarshalMsg(nil)
	require.NoError(t, err)
	require.LessOrEqual(t, len(first), root.Msgsize(), "Msgsize is an upper bound")
	for range 100 {
		again, err := root.MarshalMsg(nil)
		require.NoError(t, err)
		require.Equal(t, first, again, "map keys are written in sorted order")
	}
	var decoded processRecoveryRoot
	rest, err := decoded.UnmarshalMsg(first)
	require.NoError(t, err)
	require.Empty(t, rest)
	require.Equal(t, root, decoded)
}

func TestIO8ProcessRootBoundedTypesRefuseHugeCounts(t *testing.T) {
	keyed := func(key string, value []byte) []byte {
		return append(append(msgp.AppendMapHeader(nil, 1), msgp.AppendString(nil, key)...), value...)
	}
	huge := func(prefix byte) []byte { return []byte{prefix, 0xff, 0xff, 0xff, 0xff} }
	cases := map[string][]byte{
		"snapshots array":   keyed("s", huge(0xdd)),
		"groups map":        keyed("g", huge(0xdf)),
		"manifest bin32":    keyed("m", huge(0xc6)),
		"boot str32":        keyed("b", huge(0xdb)),
		"within cap, short": keyed("s", []byte{0xdd, 0, 0, 0xff, 0xff}),
		"groups within cap": keyed("g", []byte{0xdf, 0, 0, 0xff, 0xff}),
	}
	for name, input := range cases {
		t.Run(name, func(t *testing.T) {
			var err error
			prev := runtime.GOMAXPROCS(1)
			defer runtime.GOMAXPROCS(prev)
			runtime.GC()
			var before, after runtime.MemStats
			runtime.ReadMemStats(&before)
			var root processRecoveryRoot
			_, err = root.UnmarshalMsg(input)
			runtime.ReadMemStats(&after)
			require.Error(t, err)
			require.Less(t, after.TotalAlloc-before.TotalAlloc, uint64(64<<10))
		})
	}
}

func TestIO8WireFieldsOnePerLine(t *testing.T) {
	wirelint.OnePerLine(t, "journal_process_root_wire.go")
}

func TestIO8GeneratedDecodersBoundEveryHeader(t *testing.T) {
	wirelint.HeadersBounded(t, "journal_process_root_wire_gen.go", "Snapshots", "SnapshotGroups")
}

func TestIO8WireBoundsEveryRepeatedField(t *testing.T) {
	typ := reflect.TypeOf(processRecoveryRoot{})
	unmarshaler := reflect.TypeOf((*msgp.Unmarshaler)(nil)).Elem()
	for i := range typ.NumField() {
		f := typ.Field(i)
		if f.Type.Kind() != reflect.Slice && f.Type.Kind() != reflect.Map {
			continue
		}
		if f.Type.Kind() == reflect.Slice && f.Type.Elem().Kind() == reflect.Uint8 {
			continue
		}
		require.NotEmpty(t, f.Type.Name(), "%s must be a bounded named type", f.Name)
		require.True(t, reflect.PointerTo(f.Type).Implements(unmarshaler), "%s must decode through its own bounded UnmarshalMsg", f.Name)
	}
}
