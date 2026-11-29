package clusterqueue

import (
	"fmt"
	"reflect"
	"testing"

	"github.com/stretchr/testify/require"
)

// fillNonZero sets every settable leaf under v to a distinct non-zero value, and gives every slice
// and map two elements. Unexported fields are left alone. A new field of the machine state is
// filled without any edit here, so a header that forgets it fails the round trip below.
func fillNonZero(t *testing.T, v reflect.Value, n *uint64) {
	t.Helper()
	next := func() uint64 { *n++; return *n }
	switch v.Kind() {
	case reflect.Bool:
		v.SetBool(true)
	case reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64:
		v.SetUint(next()%200 + 1)
	case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64:
		v.SetInt(int64(next()%100 + 1))
	case reflect.String:
		v.SetString(fmt.Sprintf("s%03d", next()))
	case reflect.Array:
		for i := range v.Len() {
			fillNonZero(t, v.Index(i), n)
		}
	case reflect.Slice:
		v.Set(reflect.MakeSlice(v.Type(), 2, 2))
		for i := range 2 {
			fillNonZero(t, v.Index(i), n)
		}
	case reflect.Map:
		v.Set(reflect.MakeMap(v.Type()))
		for range 2 {
			key := reflect.New(v.Type().Key()).Elem()
			fillNonZero(t, key, n)
			elem := reflect.New(v.Type().Elem()).Elem()
			fillNonZero(t, elem, n)
			v.SetMapIndex(key, elem)
		}
	case reflect.Pointer:
		v.Set(reflect.New(v.Type().Elem()))
		fillNonZero(t, v.Elem(), n)
	case reflect.Struct:
		for i := range v.NumField() {
			if f := v.Field(i); f.CanSet() {
				fillNonZero(t, f, n)
			}
		}
	default:
		t.Fatalf("fillNonZero: unsupported kind %s of %s", v.Kind(), v.Type())
	}
}

var messageTypes = map[reflect.Type]bool{
	reflect.TypeFor[messageState]():               true,
	reflect.TypeFor[[]messageState]():             true,
	reflect.TypeFor[map[AttemptID]messageState](): true,
}

// requireNoZeroLeaf fails on the first exported leaf under v that is zero, except message lists:
// the header leaves those out, because the pages carry them.
func requireNoZeroLeaf(t *testing.T, v reflect.Value, path string) {
	t.Helper()
	if messageTypes[v.Type()] {
		return
	}
	switch v.Kind() {
	case reflect.Struct:
		for i := range v.NumField() {
			if f := v.Field(i); f.CanInterface() {
				requireNoZeroLeaf(t, f, path+"."+v.Type().Field(i).Name)
			}
		}
	case reflect.Pointer:
		require.False(t, v.IsNil(), path)
		requireNoZeroLeaf(t, v.Elem(), path)
	case reflect.Slice, reflect.Array:
		require.NotZero(t, v.Len(), path)
		for i := range v.Len() {
			requireNoZeroLeaf(t, v.Index(i), fmt.Sprintf("%s[%d]", path, i))
		}
	case reflect.Map:
		require.NotZero(t, v.Len(), path)
		for _, k := range v.MapKeys() {
			requireNoZeroLeaf(t, v.MapIndex(k), fmt.Sprintf("%s[%v]", path, k))
		}
	default:
		require.False(t, v.IsZero(), path)
	}
}

func TestRefHeaderRoundTripKeepsEveryField(t *testing.T) {
	var n uint64
	h := refSnapshotHeader{Format: machineFormat}
	fillNonZero(t, reflect.ValueOf(&h.State).Elem(), &n)

	// The counts are filled to match the state: one entry per queue, keyed by its name.
	h.Queues = map[string]refQueueCounts{}
	for name, q := range h.State.Queues {
		q.Ready = nil
		for _, sess := range q.Sessions {
			sess.Flights = nil
		}
		var counts refQueueCounts
		fillNonZero(t, reflect.ValueOf(&counts).Elem(), &n)
		h.Queues[name] = counts
	}
	// A dead letter is keyed by its own ID, and its message stays in the pages.
	dead := map[uint64]pendingDeadLetter{}
	for _, entry := range h.State.DeadLetters {
		entry.Message = messageState{}
		dead[entry.ID] = entry
	}
	h.State.DeadLetters = dead
	h.DeadLetters = uint64(len(dead))
	require.Len(t, dead, 2, "the dead letter IDs must differ")

	requireNoZeroLeaf(t, reflect.ValueOf(h), "header")

	wire := h.wire()
	blob, err := wire.MarshalMsg(nil)
	require.NoError(t, err)
	var decoded snapshotHeaderWire
	rest, err := decoded.UnmarshalMsg(blob)
	require.NoError(t, err)
	require.Empty(t, rest)
	got, err := decoded.header()
	require.NoError(t, err)
	require.Equal(t, h, got)

	// The state a restore builds from the blob is the state that was captured.
	again := got.wire()
	blobAgain, err := again.MarshalMsg(nil)
	require.NoError(t, err)
	require.Equal(t, blob, blobAgain, "one state, one encoding")
}
