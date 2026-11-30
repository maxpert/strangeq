package cluster

import (
	"encoding/base64"
	"net"
	"os"
	"path/filepath"
	"reflect"
	"runtime"
	"strconv"
	"strings"
	"testing"

	"github.com/maxpert/amqp-go/internal/wirebound/wirelint"
	"github.com/stretchr/testify/require"
	"github.com/tinylib/msgp/msgp"
)

func io8View() view {
	return view{
		Cluster: "io8-cluster", Shards: 3, Epoch: 9,
		Nodes: []Peer{{1, "127.0.0.1:7001"}, {2, "127.0.0.1:7002"}, {3, "127.0.0.1:7003"}, {40, "127.0.0.1:7040"}},
		Placements: []placement{
			{Group: 1, Index: 4, Voters: []uint64{1, 2, 3}},
			{Group: 2, Index: 5, Voters: []uint64{1, 2, 40}, Learners: []uint64{3}},
			{Group: 3, Index: 6, Voters: []uint64{2, 3, 40}},
		},
		Catalog:       placement{Group: catalogID, Index: 2, Voters: []uint64{1, 2, 3}},
		CatalogTarget: []uint64{1, 2, 3},
		Nonces:        map[uint64]string{40: "0102030405060708090a0b0c0d0e0f10"},
	}
}

// stableBytes requires encode(decode(B)) == B for B = encode(x), so a decoded value re-encodes to the same bytes.
func stableBytes[T any, P interface {
	*T
	msgp.Marshaler
	msgp.Unmarshaler
}](t *testing.T, x T) T {
	t.Helper()
	first := encodeWire(P(&x))
	var decoded T
	require.NoError(t, decodeWire(first, P(&decoded)))
	require.Equal(t, first, encodeWire(P(&decoded)))
	return decoded
}

func TestIO8CatalogRoundTrip(t *testing.T) {
	v := io8View()
	seed, joiner := Peer{ID: 7, Address: "broker.example:7001"}, Peer{ID: 40, Address: "127.0.0.1:7040"}
	report := placement{Group: 2, Index: 5, Voters: []uint64{1, 2, 40}, Learners: []uint64{3}}

	for _, cmd := range []catalogCommand{
		{Join: &joiner, Nonce: "0102030405060708090a0b0c0d0e0f10"},
		{Report: &report},
		{ActivateSeed: &seed},
		{},
	} {
		require.Equal(t, cmd, stableBytes(t, cmd))
	}
	wire := v.wire()
	for _, reply := range []catalogReply{{View: wire}, {View: wire, Error: "invalid catalog command"}} {
		require.Equal(t, reply, stableBytes(t, reply))
	}
	snap := catalogSnapshot{Version: catalogSnapshotVersion, View: wire}
	require.Equal(t, snap, stableBytes(t, snap))
	require.Equal(t, wire, stableBytes(t, wire))
	decoded, err := decodeView(encodeWire(&wire))
	require.NoError(t, err)
	require.Equal(t, v, decoded)

	// The same trip through the state machine: joins, a snapshot and a restore on a fresh replica.
	seeds := []Peer{{1, "127.0.0.1:7001"}, {2, "127.0.0.1:7002"}, {3, "127.0.0.1:7003"}}
	c, err := newCatalog("io8", 4, seeds)
	require.NoError(t, err)
	for id, nonce := range map[uint64]string{9: "0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a", 5: "0505050505050505050505050505050a"} {
		p := Peer{ID: id, Address: map[uint64]string{9: "127.0.0.1:7009", 5: "127.0.0.1:7005"}[id]}
		reply := applyRaw(t, c, encodeWire(&catalogCommand{Join: &p, Nonce: nonce}))
		require.Empty(t, reply.Error)
	}
	require.Len(t, c.view().Nonces, 2)
	snapshot, err := c.Snapshot()
	require.NoError(t, err)
	follower, err := newCatalog("io8", 4, seeds)
	require.NoError(t, err)
	require.NoError(t, follower.Restore(snapshot))
	require.Equal(t, c.view(), follower.view())
	again, err := follower.Snapshot()
	require.NoError(t, err)
	require.Equal(t, snapshot, again)
}

func TestIO8ViewNoncesSortedAndRefusedUnsorted(t *testing.T) {
	ids := []uint64{40, 3, 17, 999999, 8}
	build := func(order []uint64) view {
		v := io8View()
		v.Nonces = map[uint64]string{}
		for _, id := range order {
			v.Nonces[id] = strings.Repeat("ab", 16)
		}
		return v
	}
	reversed := []uint64{8, 999999, 17, 3, 40}
	first := build(ids).wire()
	want := encodeWire(&first)
	for range 100 {
		for _, order := range [][]uint64{ids, reversed} {
			w := build(order).wire()
			require.Equal(t, want, encodeWire(&w), "equal views must encode to equal bytes")
		}
	}
	require.Equal(t, []uint64{3, 8, 17, 40, 999999}, func() (got []uint64) {
		for _, n := range first.Nonces {
			got = append(got, n.ID)
		}
		return
	}())

	for name, nonces := range map[string]nonceList{
		"unsorted":  {{ID: 9, Nonce: "x"}, {ID: 3, Nonce: "y"}},
		"duplicate": {{ID: 3, Nonce: "x"}, {ID: 3, Nonce: "y"}},
	} {
		t.Run(name, func(t *testing.T) {
			w := io8View().wire()
			w.Nonces = nonces
			raw := encodeWire(&w)
			_, err := decodeView(raw)
			require.ErrorIs(t, err, errUnsortedNonces)

			c, err := newCatalog("io8", 3, []Peer{{1, "127.0.0.1:7001"}, {2, "127.0.0.1:7002"}, {3, "127.0.0.1:7003"}})
			require.NoError(t, err)
			require.Error(t, c.Restore(encodeWire(&catalogSnapshot{Version: catalogSnapshotVersion, View: w})))
		})
	}
}

func TestIO8IdentityAndActivationFilesAreMsgp(t *testing.T) {
	requireMsgpMap := func(t *testing.T, raw []byte) {
		t.Helper()
		require.NotEmpty(t, raw)
		require.NotEqual(t, byte('{'), raw[0], "file is JSON")
		require.Equal(t, msgp.MapType, msgp.NextType(raw))
	}

	t.Run("journal identity", func(t *testing.T) {
		cfg := journalTestNodeConfig(t)
		require.NoError(t, Initialize(cfg))
		raw, err := os.ReadFile(filepath.Join(cfg.Directory, journalIdentityFile))
		require.NoError(t, err)
		requireMsgpMap(t, raw)
		var got identity
		require.NoError(t, decodeWire(raw, &got))
		require.Equal(t, identity{Peer: cfg.Peer, Cluster: cfg.ClusterID, Shards: cfg.Shards, Seeds: cfg.Seeds}, got)
	})

	t.Run("small body identity", func(t *testing.T) {
		cfg := journalTestNodeConfig(t)
		cfg.ExperimentalAssignments = true
		cfg.ExperimentalJournalBodyCompression = true
		cfg.ExperimentalJournalSmallBodyCompression = true
		require.NoError(t, Initialize(cfg))
		raw, err := os.ReadFile(filepath.Join(cfg.Directory, smallBodyJournalIdentityFile))
		require.NoError(t, err)
		requireMsgpMap(t, raw)
		require.NoFileExists(t, filepath.Join(cfg.Directory, journalIdentityFile))
	})

	t.Run("activation and catalog cache", func(t *testing.T) {
		cfg := localTestConfig(t)
		node, err := OpenLocal(cfg)
		require.NoError(t, err)
		t.Cleanup(func() { require.NoError(t, node.Close()) })
		listener, err := net.Listen("tcp", "127.0.0.1:0")
		require.NoError(t, err)
		addr := listener.Addr().String()
		require.NoError(t, listener.Close())
		require.NoError(t, node.ActivatePeers(Config{Peer: Peer{Address: addr},
			Token: base64.RawURLEncoding.EncodeToString(make([]byte, 32)), AllowInsecure: true}))

		raw, err := os.ReadFile(filepath.Join(cfg.Directory, peerActivationFile))
		require.NoError(t, err)
		requireMsgpMap(t, raw)
		var got peerActivation
		require.NoError(t, decodeWire(raw, &got))
		_, id := node.Identity()
		require.Equal(t, peerActivation{Peer: Peer{ID: id, Address: addr}, Listen: addr}, got)

		raw, err = os.ReadFile(filepath.Join(cfg.Directory, catalogCacheFile))
		require.NoError(t, err)
		requireMsgpMap(t, raw)
		cached, err := decodeView(raw)
		require.NoError(t, err)
		require.Equal(t, node.view(), cached)
	})
}

func TestIO8PeerProtocolTracksRaftEpochAndStorageMode(t *testing.T) {
	require.Equal(t, 177, peerProtocolBase)
	for _, tc := range []struct {
		name string
		cfg  Config
		want uint8
	}{
		{"default", Config{}, 177},
		{"ack and claim", Config{ExperimentalAckAndClaim: true}, 178},
		{"assignments", Config{ExperimentalAssignments: true}, 179},
		{"compressed bodies", Config{ExperimentalAssignments: true, ExperimentalJournalBodyCompression: true}, 180},
		{"small compressed bodies", Config{ExperimentalAssignments: true, ExperimentalJournalBodyCompression: true, ExperimentalJournalSmallBodyCompression: true}, 181},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got := peerWireConfig(tc.cfg).ProtocolVersion
			require.Equal(t, tc.want, got)
			// The earlier builds' sums ended at 152-157, so none of them can authenticate.
			require.Greater(t, got, uint8(157))
		})
	}
}

func TestIO8WireFieldsOnePerLine(t *testing.T) {
	wirelint.OnePerLine(t, "wire.go")
}

func TestIO8GeneratedDecodersBoundEveryHeader(t *testing.T) {
	wirelint.HeadersBounded(t, "wire_gen.go", "Nodes", "Placements", "Nonces")
}

// Every slice or map in a wire type is bounded: a bounded named type with its own UnmarshalMsg, or a
// limit= tag whose worst case is at most 8 KiB.
func TestIO8WireBoundsEveryRepeatedField(t *testing.T) {
	unmarshaler := reflect.TypeFor[msgp.Unmarshaler]()
	seen := map[reflect.Type]bool{}
	var walk func(reflect.Type)
	walk = func(typ reflect.Type) {
		for typ.Kind() == reflect.Pointer {
			typ = typ.Elem()
		}
		if typ.Kind() != reflect.Struct || seen[typ] {
			return
		}
		seen[typ] = true
		for i := range typ.NumField() {
			f := typ.Field(i)
			tag := f.Tag.Get("msg")
			if tag == "" || tag == "-" {
				continue
			}
			ft := f.Type
			switch ft.Kind() {
			case reflect.Slice, reflect.Map:
				if reflect.PointerTo(ft).Implements(unmarshaler) {
					continue
				}
				var limit int
				for _, opt := range strings.Split(tag, ",")[1:] {
					if n, ok := strings.CutPrefix(opt, "limit="); ok {
						var err error
						limit, err = strconv.Atoi(n)
						require.NoError(t, err)
					}
				}
				require.NotZero(t, limit, "%s.%s is unbounded", typ.Name(), f.Name)
				require.LessOrEqual(t, uintptr(limit)*ft.Elem().Size(), uintptr(8<<10),
					"%s.%s limit needs a bounded type", typ.Name(), f.Name)
				walk(ft.Elem())
			default:
				walk(ft)
			}
		}
	}
	for _, typ := range []reflect.Type{
		reflect.TypeFor[Peer](), reflect.TypeFor[placement](), reflect.TypeFor[nodeNonce](), reflect.TypeFor[viewWire](),
		reflect.TypeFor[catalogCommand](), reflect.TypeFor[catalogReply](), reflect.TypeFor[catalogSnapshot](),
		reflect.TypeFor[identity](), reflect.TypeFor[peerActivation](),
	} {
		walk(typ)
	}
	require.Greater(t, len(seen), 8)
}

func TestIO8DecodeRefusesTrailingBytesAndOversizedHeaders(t *testing.T) {
	w := io8View().wire()
	raw := encodeWire(&w)
	_, err := decodeView(raw)
	require.NoError(t, err)
	_, err = decodeView(append(raw[:len(raw):len(raw)], 0))
	require.ErrorIs(t, err, errTrailingBytes)

	// A one-key map whose list header claims more entries than the cap, or than the input holds.
	for name, header := range map[string][]byte{
		"count above the cap":  msgp.AppendArrayHeader(nil, 0xffffffff),
		"count above the data": msgp.AppendArrayHeader(nil, maxPeers),
	} {
		for _, key := range []string{"n", "p", "o"} {
			input := msgp.AppendString(msgp.AppendMapHeader(nil, 1), key)
			input = append(input, header...)
			var before, after runtime.MemStats
			runtime.GC()
			runtime.ReadMemStats(&before)
			_, err := decodeView(input)
			runtime.ReadMemStats(&after)
			require.Error(t, err, "%s %s", name, key)
			require.Less(t, after.TotalAlloc-before.TotalAlloc, uint64(64<<10), "%s %s allocated for a refused header", name, key)
		}
	}
}
