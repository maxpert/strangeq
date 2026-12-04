package clusterqueue

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"reflect"
	"strconv"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/tinylib/msgp/msgp"
)

// These tests name the frame helpers, so they do not build on the JSON base.

func TestIO8AppendFrameIsOneExactAllocation(t *testing.T) {
	meta := []byte{0x81, 0xa1, 'q', 0xa1, 'x'}
	for _, owned := range []*ownedFrame{nil, {}} {
		reserved := 0
		if owned != nil {
			reserved = 16
		}
		frame, err := appendFrame(frameTag, byte(PublishMessage), flagPacked, meta, 6, owned)
		require.NoError(t, err)
		require.Equal(t, reserved+framePrefix+len(meta), len(frame))
		require.Equal(t, len(frame)+6, cap(frame), "room for the body and nothing more")
		frame = append(frame, "abcdef"...)
		require.Equal(t, len(frame), cap(frame))
		body := frame[reserved:]
		kind, flags, gotMeta, gotBody, err := parseFrame(body, frameTag)
		require.NoError(t, err)
		require.EqualValues(t, PublishMessage, kind)
		require.EqualValues(t, flagPacked, flags)
		require.Equal(t, meta, gotMeta)
		require.Equal(t, []byte("abcdef"), gotBody)
	}
	frame, err := appendFrame(frameTag, byte(ListQueues), 0, meta, 0, nil)
	require.NoError(t, err)
	_, _, _, body, err := parseFrame(frame, frameTag)
	require.NoError(t, err)
	require.Nil(t, body, "a zero bodyLen has a nil body")

	_, err = appendFrame(frameTag, byte(ListQueues), 0, meta, maxFrame, nil)
	require.ErrorIs(t, err, ErrCapacity)
}

func TestIO8ParseFrameRefusesMalformedFrames(t *testing.T) {
	good, err := appendFrame(frameTag, byte(ExpireSessions), 0, []byte{0x80}, 0, nil)
	require.NoError(t, err)
	_, _, _, _, err = parseFrame(good, frameTag)
	require.NoError(t, err)

	mutate := func(f func([]byte) []byte) []byte { return f(bytes.Clone(good)) }
	for name, data := range map[string][]byte{
		"empty":           nil,
		"short":           good[:framePrefix-1],
		"wrong tag":       mutate(func(b []byte) []byte { b[0] = 0xa7; return b }),
		"flag bit 5":      mutate(func(b []byte) []byte { b[2] = 1 << 5; return b }),
		"flag bit 7":      mutate(func(b []byte) []byte { b[2] = 1 << 7; return b }),
		"trailing byte":   append(bytes.Clone(good), 0),
		"missing meta":    good[:len(good)-1],
		"metaLen too big": mutate(func(b []byte) []byte { binary.BigEndian.PutUint32(b[3:7], 9); return b }),
		"bodyLen only":    mutate(func(b []byte) []byte { binary.BigEndian.PutUint32(b[7:11], 1); return b }),
		"huge bodyLen":    mutate(func(b []byte) []byte { binary.BigEndian.PutUint32(b[7:11], ^uint32(0)); return b }),
		"huge metaLen":    mutate(func(b []byte) []byte { binary.BigEndian.PutUint32(b[3:7], ^uint32(0)); return b }),
	} {
		_, _, _, _, err := parseFrame(data, frameTag)
		require.ErrorIs(t, err, ErrInvalidCommand, name)
	}
	var target QueueCommand
	require.ErrorIs(t, decodeMeta([]byte{0x80, 0x00}, &target), ErrInvalidCommand, "leftover bytes are refused")
	require.ErrorIs(t, decodeMeta([]byte{0x81}, &target), ErrInvalidCommand, "a truncated map is refused")
	require.NoError(t, decodeMeta([]byte{0x80}, &target))
}

// padded is a frame of the given kind whose metadata is one valid command plus an unknown key
// that msgp skips, sized so the metadata is exactly metaLen bytes.
func padded(t *testing.T, kind byte, valid QueueCommand, metaLen int) []byte {
	t.Helper()
	meta, err := valid.MarshalMsg(nil)
	require.NoError(t, err)
	n, rest, err := msgp.ReadMapHeaderBytes(meta)
	require.NoError(t, err)
	require.Less(t, n, uint32(15))
	meta = append([]byte{0x80 | byte(n+1)}, rest...)
	meta = append(meta, 0xa1, 'z', 0xc6)
	pad := metaLen - len(meta) - 4
	require.Positive(t, pad)
	meta = binary.BigEndian.AppendUint32(meta, uint32(pad))
	meta = append(meta, make([]byte, pad)...)
	require.Equal(t, metaLen, len(meta))
	frame := []byte{frameTag, kind, 0}
	frame = binary.BigEndian.AppendUint32(frame, uint32(len(meta)))
	frame = binary.BigEndian.AppendUint32(frame, 0)
	return append(frame, meta...)
}

func TestIO8MetaLenCapPerKind(t *testing.T) {
	updates := []DeadLetterUpdate{{ID: 1, Completed: "a"}}
	valid := map[QueueCommandKind]QueueCommand{
		UpdateDeadLetter:      {Kind: UpdateDeadLetter, DeadLetter: &updates[0]},
		UpdateDeadLetterBatch: {Kind: UpdateDeadLetterBatch, DeadLetterUpdates: &updates},
	}
	for kind := DeclareQueue; kind <= FencePublishes; kind++ {
		c, ok := valid[kind]
		if !ok {
			c = QueueCommand{Kind: kind, Deadline: 5}
		}
		want := metaCapSmall
		if kind == UpdateDeadLetter || kind == UpdateDeadLetterBatch {
			want = metaCapPlan
		}
		require.Equal(t, want, metaCap(byte(kind)), "kind %d", kind)
		if kind != ExpireSessions && kind != UpdateDeadLetter && kind != UpdateDeadLetterBatch {
			continue
		}
		at := padded(t, byte(kind), c, want)
		_, _, _, _, err := parseFrame(at, frameTag)
		require.NoError(t, err, "kind %d at its cap", kind)
		_, err = DecodeCommand(at)
		require.NoError(t, err, "kind %d at its cap decodes, unknown key skipped", kind)
		over := padded(t, byte(kind), c, want+1)
		_, err = DecodeCommand(over)
		require.ErrorIs(t, err, ErrInvalidCommand, "kind %d one byte over its cap", kind)
	}
	require.Equal(t, metaCapReply, metaCap(kindReply))
	require.Equal(t, metaCapPlan, metaCap(kindDeadLetterPage))
	for _, kind := range []byte{kindAssignmentRequest, kindAssignmentPage, kindBorrowedBodyRequest, kindBorrowedBodyReply} {
		require.Equal(t, metaCapSmall, metaCap(kind), "kind %#x", kind)
	}
	require.Equal(t, metaCapRelease, metaCap(kindBorrowReleasePage))
	require.Greater(t, metaCapRelease, metaCapSmall)
	require.Greater(t, metaCapReply, metaCapPlan)
}

func maximalName(n int, fill byte) string { return string(bytes.Repeat([]byte{fill}, n)) }

func TestIO8MetaCapFitsMaximalValid(t *testing.T) {
	// Every kind but the plan carriers: the largest command any validator accepts. A bound on
	// the encoded size is Msgsize, so it is enough that Msgsize fits the cap.
	maximal := QueueCommand{
		Queue: maximalName(1024, 'q'), Incarnation: ^QueueID(0), Session: ^SessionID(0), Owner: maximalName(1024, 'o'),
		Sequence: ^uint64(0), Prefetch: ^uint32(0), Consumer: true, Attempt: ^AttemptID(0), Settlement: 255,
		Attempts: io8Attempts(MaxSettlementBatch), ClaimLimit: ^uint32(0), ClaimBytes: ^uint32(0), Deadline: -1 << 63,
		QueueSpec: QueueSpec{Durable: true, AutoDelete: true, Exclusive: true, Arguments: make([]byte, maxArgumentsBytes),
			DeadLetter: &DeadLetterPolicy{Exchange: maximalName(255, 'e'), RoutingKey: maximalName(255, 'k'), HasRoutingKey: true}},
		IfEmpty: true, IfUnused: true, AssignmentAfter: new(AttemptID), RejectedAt: -1 << 63, DeadLetterMove: ^uint64(0),
		CommandDedup: &CommandDedup{CopySource: ^uint64(0),
			Publisher: PublishTag{ID: EnqueuerID{^uint64(0), ^uint64(0)}, Seq: ^uint64(0), T: -1 << 63, P: ^uint64(0), N: 255}},
	}
	for kind := DeclareQueue; kind <= FencePublishes; kind++ {
		if kind == UpdateDeadLetter || kind == UpdateDeadLetterBatch || kind == io8UpgradeKind {
			continue
		}
		c := maximal
		c.Kind = kind
		require.LessOrEqual(t, c.Msgsize(), metaCap(byte(kind)), "kind %d", kind)
	}

	// The plan carriers: the largest plan EncodeDeadLetterUpdates accepts, 4 MiB of names of 1 KiB.
	names := make([]string, 0, 4096)
	size := uint64(0)
	for i := 0; ; i++ {
		name := fmt.Sprintf("%04d", i) + maximalName(1020, 'n')
		if size+uint64(8+len(name)) > maxDeadLetterPlanBytes {
			break
		}
		names = append(names, name)
		size += uint64(8 + len(name))
	}
	require.Greater(t, len(names), 4000)
	plan := []DeadLetterUpdate{{ID: ^uint64(0), Plan: names}}
	for i := 1; i < MaxDeadLetterUpdateBatch; i++ {
		plan = append(plan, DeadLetterUpdate{ID: ^uint64(0) - uint64(i), Release: maximalName(1, 'r')})
	}
	for name, c := range map[string]QueueCommand{
		"batch":  {Kind: UpdateDeadLetterBatch, DeadLetterUpdates: &plan},
		"single": {Kind: UpdateDeadLetter, DeadLetter: &plan[0]},
	} {
		wire, err := EncodeCommand(c)
		require.NoError(t, err, name)
		require.LessOrEqual(t, int(binary.BigEndian.Uint32(wire[3:7])), metaCap(byte(c.Kind)), name)
		got, err := DecodeCommand(wire)
		require.NoError(t, err, name)
		require.Equal(t, c.Kind, got.Kind)
	}

	// A reply listing the most queues with the most each can carry.
	info := QueueInfo{Name: maximalName(1024, 'n'), Incarnation: ^QueueID(0), Ready: ^uint64(0), Unacknowledged: ^uint64(0),
		Consumers: ^uint64(0), NextSession: ^SessionID(0), DeadLettering: ^uint64(0),
		QueueSpec: QueueSpec{Durable: true, AutoDelete: true, Exclusive: true, Arguments: bytes.Repeat([]byte{0xff}, maxArgumentsBytes),
			DeadLetter: &DeadLetterPolicy{Exchange: maximalName(255, 'e'), RoutingKey: maximalName(255, 'k'), HasRoutingKey: true}}}
	list := make([]QueueInfo, maxQueues)
	for i := range list {
		list[i] = info
	}
	wire, err := encodeQueueReply(QueueResponse{Queues: list})
	require.NoError(t, err)
	require.LessOrEqual(t, int(binary.BigEndian.Uint32(wire[3:7])), metaCapReply)
	reply, err := DecodeResponse(wire)
	require.NoError(t, err)
	require.Len(t, reply.Queues, maxQueues)
}

// metaFrame wraps hand-built msgp metadata in a command-tag frame, with no validation.
func metaFrame(kind, flags byte, meta, body []byte) []byte {
	frame, err := appendFrame(frameTag, kind, flags, meta, len(body), nil)
	if err != nil {
		panic(err)
	}
	return append(frame, body...)
}

// msgpMap encodes alternating string keys and values (string, uint64, int, bool or []byte) as a msgp map.
func msgpMap(pairs ...any) []byte {
	out := msgp.AppendMapHeader(nil, uint32(len(pairs)/2))
	for i := 0; i < len(pairs); i += 2 {
		out = msgp.AppendString(out, pairs[i].(string))
		switch v := pairs[i+1].(type) {
		case string:
			out = msgp.AppendString(out, v)
		case uint64:
			out = msgp.AppendUint64(out, v)
		case int:
			out = msgp.AppendInt(out, v)
		case bool:
			out = msgp.AppendBool(out, v)
		case []byte:
			out = msgp.AppendBytes(out, v)
		default:
			panic("msgpMap: unsupported value")
		}
	}
	return out
}

// encodeCommandFrame is the frame of c around body with no validation, for tests that forge
// frames the validators refuse.
func encodeCommandFrame(c QueueCommand, body []byte) ([]byte, error) {
	flags := c.packedFlags()
	if c.AutoAssign {
		flags |= flagAutoAssign
	}
	frame, err := commandFrame(&c, flags, len(body), nil)
	if err != nil {
		return nil, err
	}
	return append(frame, body...), nil
}

// encodeCommandFrameHeader is encodeCommandFrame up to the body, which the caller appends.
func encodeCommandFrameHeader(c QueueCommand, bodySize int) ([]byte, error) {
	flags := c.packedFlags()
	if c.AutoAssign {
		flags |= flagAutoAssign
	}
	return commandFrame(&c, flags, bodySize, nil)
}

// encodeReplyFrame is the reply frame of r around body, built the way the machine builds it.
func encodeReplyFrame(r QueueResponse, body []byte) ([]byte, error) {
	frame, err := replyFrame(&r, len(body))
	if err != nil {
		return nil, err
	}
	return append(frame, body...), nil
}

// decodeReplyFrame is the metadata and body of a reply frame, with no validation of the response.
func decodeReplyFrame(wire []byte) (QueueResponse, []byte, error) {
	var r QueueResponse
	body, err := decodeReply(wire, &r)
	return r, body, err
}

// withFlags is a copy of wire with its flag byte replaced.
func withFlags(wire []byte, flags byte) []byte {
	out := bytes.Clone(wire)
	out[2] = flags
	return out
}

// mustCommandFrameBody frames c around body with no validation.
func mustCommandFrameBody(t *testing.T, c QueueCommand, body []byte) []byte {
	t.Helper()
	frame, err := encodeCommandFrame(c, body)
	require.NoError(t, err)
	return frame
}

// TestIO8WireBoundsEveryRepeatedField is the reflection side of the generated-code lint. Every
// slice on the wire is a bounded named type or carries a limit= small enough for its elements,
// no byte or string field has a limit=, and there are no maps.
func TestIO8WireBoundsEveryRepeatedField(t *testing.T) {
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
			if tag == "-" {
				continue
			}
			where := typ.Name() + "." + f.Name
			ft := f.Type
			for ft.Kind() == reflect.Pointer {
				ft = ft.Elem()
			}
			limit := 0
			for _, option := range strings.Split(tag, ",") {
				if v, ok := strings.CutPrefix(option, "limit="); ok {
					limit, _ = strconv.Atoi(v)
				}
			}
			switch ft.Kind() {
			case reflect.Map:
				t.Errorf("%s: maps are not on the wire", where)
			case reflect.String:
				require.Zero(t, limit, "%s: limit= on a string allocates before it checks", where)
			case reflect.Slice:
				if ft.Elem().Kind() == reflect.Uint8 {
					require.Zero(t, limit, "%s: limit= on bytes allocates before it checks", where)
					continue
				}
				if ft.Name() != "" {
					require.Zero(t, limit, "%s: a bounded type carries its own bound", where)
					walk(ft.Elem())
					continue
				}
				require.Positive(t, limit, "%s: a repeated field needs a limit", where)
				require.LessOrEqual(t, limit*int(ft.Elem().Size()), 8<<10, "%s: limit= is for small elements only", where)
				walk(ft.Elem())
			case reflect.Struct:
				walk(ft)
			}
		}
	}
	for _, root := range []any{QueueCommand{}, QueueResponse{}, DeadLetterPage{}, AssignmentRequest{}, assignmentPageHeader{},
		borrowedBodyRequest{}, borrowedBodyReply{}, borrowReleasePage{}, snapshotHeaderWire{}} {
		walk(reflect.TypeOf(root))
	}
	require.Greater(t, len(seen), 15, "the walk reached the nested wire types")
}

func TestIO8FailureFrameCarriesTheCode(t *testing.T) {
	wire, err := failureFrame(ErrCapacity)
	require.NoError(t, err)
	reply, err := DecodeResponse(wire)
	require.NoError(t, err)
	require.ErrorIs(t, reply.Err(), ErrCapacity)
	_, err = replyFrame(&QueueResponse{Code: maximalName(metaCapReply, 'x')}, 0)
	require.ErrorIs(t, err, ErrCapacity, "a reply past its metadata cap is refused at the encoder")
}

// The page and request wire types' generated codecs are bounded and round-trip on their own.
func TestIO8PageWireTypesRoundTrip(t *testing.T) {
	transfer := DeadLetterTransfer{ID: 7, Source: "src", Policy: DeadLetterPolicy{Exchange: "dlx", RoutingKey: "k", HasRoutingKey: true},
		Rejected: 99, Remaining: QueueNames{"a", "b"}, Lent: QueueNames{"c"}}
	page := DeadLetterPage{Through: 12, Entries: []DeadLetterPageEntry{
		{DeadLetterTransfer: transfer, Packed: true, Size: 40}, {DeadLetterTransfer: DeadLetterTransfer{ID: 8}, Size: 3}}}
	for name, c := range map[string]struct {
		in, out interface {
			MarshalMsg([]byte) ([]byte, error)
			UnmarshalMsg([]byte) ([]byte, error)
		}
	}{
		"transfer":      {&transfer, &DeadLetterTransfer{}},
		"page":          {&page, &DeadLetterPage{}},
		"request":       {&AssignmentRequest{Queue: "q", Incarnation: 2, Session: 3, Owner: "o", After: 4, Limit: 5, Bytes: 6}, &AssignmentRequest{}},
		"page header":   {&assignmentPageHeader{Through: 9, Count: 2, Code: "empty", Ready: 8, DeadLettering: 1}, &assignmentPageHeader{}},
		"body request":  {&borrowedBodyRequest{Items: []BorrowedBodyItem{{DeadLetter: 1, Queue: "a"}, {DeadLetter: 2, Queue: "b"}}}, &borrowedBodyRequest{}},
		"body reply":    {&borrowedBodyReply{Records: []borrowedBodyRecord{{Found: true, Size: 5}, {}}}, &borrowedBodyReply{}},
		"release page":  {&borrowReleasePage{Releases: []BorrowRelease{{Custodian: 1, DeadLetter: 2, Queue: "q", Bytes: 3}}}, &borrowReleasePage{}},
		"zero transfer": {&DeadLetterTransfer{}, &DeadLetterTransfer{}},
	} {
		wire, err := c.in.MarshalMsg(nil)
		require.NoError(t, err, name)
		rest, err := c.out.UnmarshalMsg(wire)
		require.NoError(t, err, name)
		require.Empty(t, rest, name)
		require.Equal(t, c.in, c.out, name)
		for cut := range len(wire) {
			require.Error(t, func() error { _, err := c.out.UnmarshalMsg(wire[:cut]); return err }(), "%s cut at %d", name, cut)
		}
	}
	over := page
	over.Entries = make([]DeadLetterPageEntry, 33)
	wire, err := over.MarshalMsg(nil)
	require.NoError(t, err)
	_, err = (&DeadLetterPage{}).UnmarshalMsg(wire)
	require.ErrorIs(t, err, msgp.ErrLimitExceeded, "33 entries is one over the page limit")
}
