package clusterqueue

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"testing"

	"github.com/maxpert/amqp-go/internal/clusterpayload"
	"github.com/maxpert/amqp-go/internal/clusterproposal"
	"github.com/maxpert/amqp-go/internal/wirebound/wirelint"
	"github.com/stretchr/testify/require"
	"github.com/tinylib/msgp/msgp"
)

// The tests in this file use only names that exist on the JSON base, so they build there and
// fail by assertion. The wire layout is spelled out here instead of through the constants.
const (
	io8Tag         = 0x05
	io8Prefix      = 11
	io8FlagPacked  = 1
	io8FlagSmall   = 2
	io8FlagAuto    = 4
	io8KindReply   = 0xC0
	io8HeaderDict  = 8
	io8MaxMetaPlan = 4<<20 + 64<<10
)

type io8Fixture struct {
	name  string
	kind  QueueCommandKind
	flags byte
	cmd   *QueueCommand // set when the fixture is a plain command, compared field for field
	wire  []byte
}

func io8Attempts(n int) []AttemptID {
	out := make([]AttemptID, n)
	for i := range out {
		out[i] = AttemptID(100 + i)
	}
	return out
}

func io8PackedRecords(t *testing.T) (packed, small, raw PublishRecord) {
	t.Helper()
	body := bytes.Repeat([]byte("ABCD"), 16<<10)
	header := make([]byte, 21)
	header[0] = clusterpayload.PackedEnvelope
	binary.BigEndian.PutUint32(header[3:7], 14)
	binary.BigEndian.PutUint64(header[11:19], uint64(len(body)))
	packed = PublishRecord{Prefix: header, Body: clusterpayload.Pack(body), Packed: true}
	require.NotEmpty(t, packed.Body)

	smallBody := bytes.Repeat([]byte("ABCD"), 256)
	smallPacked, version := clusterpayload.PackSmall(smallBody)
	require.NotEmpty(t, smallPacked)
	smallHeader := make([]byte, 21)
	smallHeader[0] = version
	binary.BigEndian.PutUint32(smallHeader[3:7], 14)
	binary.BigEndian.PutUint64(smallHeader[11:19], uint64(len(smallBody)))
	small = PublishRecord{Prefix: smallHeader, Body: smallPacked, Packed: true}

	raw = PublishRecord{Prefix: bytes.Clone(smallHeader), Body: smallBody}
	raw.Prefix[0] = clusterpayload.RawEnvelope
	return packed, small, raw
}

func io8Fixtures(t *testing.T) []io8Fixture {
	t.Helper()
	tag := PublishTag{ID: EnqueuerID{0x1122334455667788, 0x99aabbccddeeff00}, Seq: 5000, T: 1_764_000_000_000, P: 4998}
	fence := PublishTag{ID: EnqueuerID{1, 2}, Seq: 7, T: 1_764_000_000_000, N: 2}
	spec := QueueSpec{Durable: true, AutoDelete: true, Exclusive: true, Arguments: []byte("arguments"),
		DeadLetter: &DeadLetterPolicy{Exchange: "dlx", RoutingKey: "dead", HasRoutingKey: true},
		Policy: &QueuePolicySpec{
			MessageTTLMS: 1000, HasMessageTTL: true, QueueExpiresMS: 5000,
			MaxLength: 10, HasMaxLength: true, MaxLengthBytes: 4096, HasMaxLengthBytes: true,
			Overflow: "drop-head", DeadLetterStrategy: "at-least-once",
		}}
	after := AttemptID(41)
	updates := []DeadLetterUpdate{
		{ID: 1, Plan: []string{"a", "b", "c"}}, {ID: 2, Completed: "a"}, {ID: 3, Authorize: "b"},
		{ID: 4, Lend: "c"}, {ID: 5, Release: "d"},
	}
	session := QueueCommand{Queue: queueName, Incarnation: 3, Session: 7, Owner: "consumer-17"}
	with := func(c QueueCommand, f func(*QueueCommand)) QueueCommand {
		out := session
		out.Kind, out.Sequence = c.Kind, 9
		f(&out)
		return out
	}
	commands := []QueueCommand{
		{Kind: DeclareQueue, Queue: queueName, Incarnation: 3, QueueSpec: spec},
		{Kind: DeclareQueue, Queue: queueName},
		{Kind: DescribeQueue, Queue: queueName, Incarnation: 3},
		{Kind: DeleteQueue, Queue: queueName, Incarnation: 3, IfEmpty: true, IfUnused: true},
		{Kind: PurgeQueue, Queue: queueName, Incarnation: 3},
		with(QueueCommand{Kind: OpenQueueSession}, func(c *QueueCommand) { c.Prefetch, c.Consumer, c.Deadline = 10, true, 1_764_000_000_000_000_000 }),
		with(QueueCommand{Kind: OpenQueueSession}, func(c *QueueCommand) { c.Prefetch, c.Consumer, c.AutoAssign = 10, true, true }),
		with(QueueCommand{Kind: RenewQueueSession}, func(c *QueueCommand) { c.Deadline = 1_764_000_000_000_000_000 }),
		with(QueueCommand{Kind: ReleaseQueueSession}, func(*QueueCommand) {}),
		with(QueueCommand{Kind: ReleaseQueueSession}, func(c *QueueCommand) { c.Attempt, c.NowUnixNS = 9, 99 }),
		{Kind: ExpireSessions, Deadline: 1_764_000_000_000_000_000},
		{Kind: PublishMessage, Queue: queueName, Incarnation: 3, Body: []byte("hello")},
		{Kind: PublishMessage, Queue: queueName, Body: []byte("hello"), CommandDedup: &CommandDedup{Publisher: tag}},
		with(QueueCommand{Kind: ClaimMessage}, func(*QueueCommand) {}),
		with(QueueCommand{Kind: AckMessage}, func(c *QueueCommand) { c.Attempt, c.AssignmentAfter = 11, &after }),
		with(QueueCommand{Kind: RequeueMessage}, func(c *QueueCommand) { c.Attempt = 12 }),
		with(QueueCommand{Kind: DropMessage}, func(c *QueueCommand) { c.Attempt, c.RejectedAt = 13, 99 }),
		{Kind: ListQueues},
		with(QueueCommand{Kind: SettleBatch}, func(c *QueueCommand) {
			c.Settlement, c.Attempts, c.AssignmentAfter = AckMessage, io8Attempts(6), &after
		}),
		with(QueueCommand{Kind: SettleBatch}, func(c *QueueCommand) {
			c.Settlement, c.Attempts, c.RejectedAt = DropMessage, io8Attempts(MaxSettlementBatch), 99
		}),
		with(QueueCommand{Kind: ClaimBatch}, func(c *QueueCommand) { c.ClaimLimit, c.ClaimBytes = MaxClaimBatchMessages, MaxClaimBatchBytes }),
		with(QueueCommand{Kind: AckAndClaim}, func(c *QueueCommand) {
			c.Attempts, c.ClaimLimit, c.ClaimBytes = io8Attempts(32), MaxClaimBatchMessages, MaxClaimBatchBytes
		}),
		with(QueueCommand{Kind: StopConsuming}, func(c *QueueCommand) { c.Body = StopConsumingBody(2, "t", io8Attempts(MaxConsumerCredit)) }),
		{Kind: DiscardTransientMessages},
		with(QueueCommand{Kind: ReturnMessage}, func(c *QueueCommand) { c.Attempt, c.NowUnixNS = 7, 99 }),
		{Kind: UpdateDeadLetter, DeadLetter: &updates[0]},
		{Kind: UpdateDeadLetterBatch, DeadLetterUpdates: &updates},
		{Kind: PublishDeadLetter, Queue: queueName, Incarnation: 3, DeadLetterMove: 4, Body: []byte("dead")},
		{Kind: PublishDeadLetter, Queue: queueName, Incarnation: 3, DeadLetterMove: 4, Body: []byte("dead"),
			CommandDedup: &CommandDedup{CopySource: 6}},
		{Kind: FencePublishes, Queue: queueName, CommandDedup: &CommandDedup{Publisher: fence}},
	}
	var out []io8Fixture
	for i := range commands {
		c := commands[i]
		flags := byte(0)
		if c.AutoAssign {
			flags = io8FlagAuto
		}
		out = append(out, io8Fixture{name: fmt.Sprintf("%d/%d", c.Kind, i), kind: c.Kind, flags: flags, cmd: &c, wire: mustEncode(t, c)})
	}

	packed, small, raw := io8PackedRecords(t)
	add := func(name string, kind QueueCommandKind, flags byte, wire []byte, err error) {
		t.Helper()
		require.NoError(t, err, name)
		out = append(out, io8Fixture{name: name, kind: kind, flags: flags, wire: wire})
	}
	records := []PublishRecord{{Body: []byte("one")}, {Body: []byte("two")}}
	wire, err := EncodePublishBatchRecords(queueName, 3, records)
	add("batch", PublishBatch, 0, wire, err)
	wire, err = EncodePublishBatchRecords(queueName, 3, []PublishRecord{
		{Body: []byte("one"), NowUnixNS: 10, ExpiresAtUnixMS: 100},
		{Body: []byte("two")},
	})
	add("ttl batch", PublishBatch, 0, wire, err)
	wire, err = EncodeTaggedPublishBatchRecords(queueName, 3, records, tag)
	add("tagged batch", PublishBatch, 0, wire, err)
	wire, err = EncodePublishCommand(queueName, 3, packed)
	add("packed publish", PublishMessage, io8FlagPacked, wire, err)
	wire, err = EncodeTaggedPublishCommand(queueName, 3, small, tag)
	add("small packed tagged publish", PublishMessage, io8FlagSmall, wire, err)
	wire, err = EncodePublishBatchRecords(queueName, 3, []PublishRecord{raw, small})
	add("small packed batch", PublishBatch, io8FlagSmall, wire, err)
	wire, err = EncodePublishBatchRecords(queueName, 3, []PublishRecord{packed, raw})
	add("packed batch", PublishBatch, io8FlagPacked, wire, err)
	wire, err = EncodeDeadLetterPublishBatch(queueName, 3, []DeadLetterPublishRecord{{Move: 1, Record: raw}, {Move: 2, Record: small}})
	add("dead letter batch", PublishDeadLetterBatch, io8FlagSmall, wire, err)
	wire, err = EncodeDeadLetterCopyBatch(queueName, 3, 9, []uint64{4, 5}, []DeadLetterPublishRecord{{Record: raw}, {Record: raw}})
	add("dead letter copy batch", PublishDeadLetterBatch, 0, wire, err)
	prefixA, prefixB := refPrefix(1, 300, 77, 1), refPrefix(1, 40, 78, 2)
	wire, err = EncodeDeadLetterRefMoves(queueName, 7, []DeadLetterRefRecord{{Move: 5, Skip: 21, Prefix: prefixA}, {Move: 9, Skip: 64, Prefix: prefixB}})
	add("ref moves", MoveDeadLetterRefs, 0, wire, err)
	envelope := borrowedEnvelope(t, queueName, 3, 100, 10)
	wire, err = EncodeBorrowedDeadLetters(queueName, 7, [][]byte{envelope})
	add("borrowed", PublishBorrowedDeadLetters, 0, wire, err)
	wire, err = EncodeClearBorrowReleases([]BorrowRelease{{Custodian: 1, DeadLetter: 2, Queue: queueName}})
	add("clear releases", ClearBorrowReleases, 0, wire, err)
	return out
}

func io8Meta(t *testing.T, wire []byte) []byte {
	t.Helper()
	require.GreaterOrEqual(t, len(wire), io8Prefix)
	metaLen := int(binary.BigEndian.Uint32(wire[3:7]))
	require.LessOrEqual(t, io8Prefix+metaLen, len(wire))
	return wire[io8Prefix : io8Prefix+metaLen]
}

func TestIO8FrameLayoutKindAtByteOne(t *testing.T) {
	for _, f := range io8Fixtures(t) {
		t.Run(f.name, func(t *testing.T) {
			require.EqualValues(t, io8Tag, f.wire[0])
			require.EqualValues(t, f.kind, f.wire[1], "the kind is byte 1")
			require.EqualValues(t, f.flags, f.wire[2])
			metaLen := binary.BigEndian.Uint32(f.wire[3:7])
			bodyLen := binary.BigEndian.Uint32(f.wire[7:11])
			require.Equal(t, len(f.wire), io8Prefix+int(metaLen)+int(bodyLen))
			c, err := DecodeCommand(f.wire)
			require.NoError(t, err)
			require.Equal(t, f.kind, c.Kind)
			require.Equal(t, int(bodyLen), len(c.Body))
		})
	}
}

func TestIO8MetaIsMsgpMap(t *testing.T) {
	for _, f := range io8Fixtures(t) {
		t.Run(f.name, func(t *testing.T) {
			meta := io8Meta(t, f.wire)
			require.NotEmpty(t, meta)
			require.NotEqual(t, byte('{'), meta[0], "no JSON")
			n, rest, err := msgp.ReadMapHeaderBytes(meta)
			require.NoError(t, err, "metadata is a msgp map")
			for range n {
				var key []byte
				key, rest, err = msgp.ReadMapKeyZC(rest)
				require.NoError(t, err)
				require.LessOrEqual(t, len(key), 2, "keys are the short wire keys, got %q", key)
				require.NotEqual(t, "Kind", string(key), "the kind is not in the metadata")
				rest, err = msgp.Skip(rest)
				require.NoError(t, err)
			}
			require.Empty(t, rest)
		})
	}
}

func io8Normalize(c QueueCommand) QueueCommand {
	c.logicalSize = 0
	return c
}

func TestIO8RoundTripEveryCommandKind(t *testing.T) {
	seen := map[QueueCommandKind]bool{}
	for _, f := range io8Fixtures(t) {
		t.Run(f.name, func(t *testing.T) {
			seen[f.kind] = true
			require.EqualValues(t, f.kind, f.wire[1], "the kind is byte 1")
			got, err := DecodeCommand(f.wire)
			require.NoError(t, err)
			require.Equal(t, f.kind, got.Kind)
			if f.cmd != nil {
				require.Equal(t, io8Normalize(*f.cmd), io8Normalize(got))
			}
			again, err := encodeCommand(got, nil)
			require.NoError(t, err)
			require.Equal(t, f.wire, again, "encode(decode(B)) is B")
		})
	}
	for kind := DeclareQueue; kind <= ReturnMessage; kind++ {
		if kind == io8UpgradeKind || kind == retiredSetAssignmentCredit {
			continue
		}
		require.True(t, seen[kind], "no fixture for kind %d", kind)
	}
}

func TestIO8TaggedAndCopyFieldsSurvive(t *testing.T) {
	tag := PublishTag{ID: EnqueuerID{^uint64(0), 7}, Seq: ^uint64(0) - 3, T: -5, P: 9, N: 0}
	wire, err := EncodeTaggedPublishCommand(queueName, 3, PublishRecord{Prefix: []byte("pre"), Body: []byte("body")}, tag)
	require.NoError(t, err)
	got, err := DecodeCommand(wire)
	require.NoError(t, err)
	require.Equal(t, tag, got.PublisherTag())
	require.Equal(t, []byte("prebody"), got.Body)

	untagged, err := EncodePublishCommand(queueName, 3, PublishRecord{Body: []byte("body")})
	require.NoError(t, err)
	got, err = DecodeCommand(untagged)
	require.NoError(t, err)
	require.Nil(t, got.CommandDedup, "an untagged command decodes without a CommandDedup")
	require.Less(t, len(untagged), len(wire))
}

func io8Replies(t *testing.T) map[string]QueueResponse {
	t.Helper()
	after := AttemptID(41)
	info := func(i int) QueueInfo {
		return QueueInfo{Name: fmt.Sprintf("queue-%d", i), Incarnation: QueueID(i + 1), Ready: uint64(i), Unacknowledged: 2, Consumers: 3,
			NextSession: SessionID(i + 9), DeadLettering: 4,
			QueueSpec: QueueSpec{Durable: i%2 == 0, Arguments: []byte("x"), DeadLetter: &DeadLetterPolicy{Exchange: "dlx"}}}
	}
	replies := map[string]QueueResponse{
		"count":    {Count: 3},
		"publish":  {Result: Result{MessageID: 9}, Queue: QueueInfo{Ready: 5, Consumers: 2, DeadLettering: 1}},
		"describe": {Queue: info(3)},
		"delivery": {Result: Result{MessageID: 9, Delivery: Delivery{MessageID: 9, Attempt: 4, Redelivered: true, Body: []byte("hello")}}},
		"claim batch": {Queue: QueueInfo{Ready: 8}, Count: 2, DeliveryBatch: true, Deliveries: []Delivery{
			{MessageID: 1, Attempt: 5, Body: []byte("one")}, {MessageID: 2, Attempt: 6, Redelivered: true, Body: []byte("two")}}},
		"ack claim partial":      {AckClaim: true, Settled: 3, Code: errorsToCode[ErrUnknownAttempt], Queue: QueueInfo{Ready: 1}},
		"ack claim empty refill": {AckClaim: true, Settled: 2, ClaimCode: errorsToCode[ErrEmpty], Queue: QueueInfo{Ready: 0}},
		"ack claim refill": {AckClaim: true, Settled: 2, Count: 1, DeliveryBatch: true, Queue: QueueInfo{Ready: 3},
			Deliveries: []Delivery{{MessageID: 1, Attempt: 5, Body: []byte("one")}}},
		"fence stored":         {Stored: 0b10110},
		"dead letter applied":  {DeadLetterApplied: 0b11, Count: 2},
		"list queues":          {Queues: []QueueInfo{info(1), info(2), info(3)}},
		"list queues empty":    {},
		"assignment page":      {AssignmentAfter: &after, AssignmentPage: []byte("page-bytes")},
		"settle with page too": {AssignmentAfter: &after, AssignmentPage: bytes.Repeat([]byte{7}, 300), Count: 0},
	}
	for code := range errorCodes {
		replies["error "+code] = failure(errorCodes[code])
	}
	return replies
}

func io8ReplyWire(t *testing.T, r QueueResponse) []byte {
	t.Helper()
	if r.AssignmentAfter != nil {
		page := r.AssignmentPage
		r.assignmentPageEncode = func() ([]byte, error) { return page, nil }
	}
	wire, err := encodeQueueReply(r)
	require.NoError(t, err)
	return wire
}

func io8NormalizeReply(r QueueResponse) QueueResponse {
	r.stats, r.assignmentPageEncode, r.assignmentPageBytes = nil, nil, 0
	if len(r.Queues) == 0 {
		r.Queues = nil
	}
	return r
}

func TestIO8RoundTripEveryReplyShape(t *testing.T) {
	for name, want := range io8Replies(t) {
		t.Run(name, func(t *testing.T) {
			wire := io8ReplyWire(t, want)
			require.EqualValues(t, io8Tag, wire[0])
			require.EqualValues(t, io8KindReply, wire[1], "replies carry the reply kind at byte 1")
			require.Zero(t, wire[2])
			meta := io8Meta(t, wire)
			_, rest, err := msgp.ReadMapHeaderBytes(meta)
			require.NoError(t, err)
			require.NotNil(t, rest)

			got, err := DecodeResponse(wire)
			require.NoError(t, err)
			if want.DeliveryBatch {
				for i := range got.Deliveries {
					require.Equal(t, want.Deliveries[i].Body, got.Deliveries[i].Body)
				}
			}
			require.Equal(t, io8NormalizeReply(want).Result.Delivery.Body, got.Result.Delivery.Body)
			want.Deliveries, got.Deliveries = nil, nil
			require.Equal(t, io8NormalizeReply(want), io8NormalizeReply(got))
		})
	}
}

func io8WithFlags(t *testing.T, wire []byte, flags byte) []byte {
	t.Helper()
	out := bytes.Clone(wire)
	out[2] = flags
	return out
}

func TestIO8FlagRules(t *testing.T) {
	packed, small, raw := io8PackedRecords(t)
	single, err := EncodePublishCommand(queueName, 3, packed)
	require.NoError(t, err)
	smallSingle, err := EncodePublishCommand(queueName, 3, small)
	require.NoError(t, err)
	rawSingle, err := EncodePublishCommand(queueName, 3, raw)
	require.NoError(t, err)
	settle := mustEncode(t, QueueCommand{Kind: SettleBatch, Queue: queueName, Incarnation: 3, Session: 7, Owner: "o", Sequence: 9,
		Settlement: AckMessage, Attempts: io8Attempts(3)})
	open := mustEncode(t, QueueCommand{Kind: OpenQueueSession, Queue: queueName, Incarnation: 3, Session: 7, Owner: "o", Sequence: 1,
		Prefetch: 2, Consumer: true})
	stop := mustEncode(t, QueueCommand{Kind: StopConsuming, Queue: queueName, Incarnation: 3, Session: 7, Owner: "o", Sequence: 9,
		Body: StopConsumingBody(0, "", io8Attempts(3))})
	// A frame that decodes as a plain session command under any other kind.
	retired := mustEncode(t, QueueCommand{Kind: ClaimMessage, Queue: queueName, Incarnation: 3, Session: 7, Owner: "o", Sequence: 9})
	retired[1] = byte(retiredSetAssignmentCredit)

	decodes := func(wire []byte) error { _, err := DecodeCommand(wire); return err }
	require.NoError(t, decodes(io8WithFlags(t, single, io8FlagPacked)))
	require.NoError(t, decodes(io8WithFlags(t, smallSingle, io8FlagSmall)))
	require.NoError(t, decodes(io8WithFlags(t, open, io8FlagAuto)), "auto-assign sets AutoAssign on kind 5")
	c, err := DecodeCommand(io8WithFlags(t, open, io8FlagAuto))
	require.NoError(t, err)
	require.True(t, c.AutoAssign)
	require.NoError(t, decodes(stop), "kind 30 needs no flag")
	require.ErrorIs(t, decodes(retired), ErrInvalidCommand, "kind 19 is retired")

	for name, wire := range map[string][]byte{
		"packed and small":                 io8WithFlags(t, single, io8FlagPacked|io8FlagSmall),
		"packed bit on a raw publish":      io8WithFlags(t, rawSingle, io8FlagPacked),
		"plain packed on a small envelope": io8WithFlags(t, smallSingle, io8FlagPacked),
		"packed bit on a settle":           io8WithFlags(t, settle, io8FlagPacked),
		"auto-assign on a settle":          io8WithFlags(t, settle, io8FlagAuto),
		"auto-assign on a publish":         io8WithFlags(t, rawSingle, io8FlagAuto),
		"auto-assign on kind 30":           io8WithFlags(t, stop, io8FlagAuto),
		"dictionary bit on a settle":       io8WithFlags(t, settle, io8HeaderDict),
		"dictionary and packed":            io8WithFlags(t, single, io8HeaderDict|io8FlagPacked),
		"bit 4":                            io8WithFlags(t, settle, 1<<4),
		"bit 7":                            io8WithFlags(t, open, 1<<7|io8FlagAuto),
	} {
		require.ErrorIs(t, decodes(wire), ErrInvalidCommand, name)
	}
	require.NoError(t, decodes(settle))
}

func io8Frame(kind, flags byte, bodyLen uint32) []byte {
	out := []byte{io8Tag, kind, flags, 0, 0, 0, 1}
	out = binary.BigEndian.AppendUint32(out, bodyLen)
	out = append(out, 0x80)
	return append(out, make([]byte, bodyLen)...)
}

func TestIO8SniffersUseKindByte(t *testing.T) {
	require.True(t, IsSettlementCommand(io8Frame(byte(AckMessage), 0, 0)))
	require.True(t, IsSettlementCommand(io8Frame(byte(SettleBatch), 0, 0)))
	require.False(t, IsSettlementCommand(io8Frame(byte(AckMessage), 0, 1)), "a body means it is not the bodyless settlement")
	require.False(t, IsSettlementCommand(io8Frame(byte(ClaimMessage), 0, 0)))
	require.False(t, IsSettlementCommand(io8Frame(byte(AckAndClaim), 0, 0)))
	frame := io8Frame(byte(ClaimMessage), 0, 0)
	frame = append(frame[:io8Prefix:io8Prefix], []byte(`{"Kind":11,`)...)
	require.False(t, IsSettlementCommand(frame), "JSON text after the prefix means nothing")
	wrongTag := io8Frame(byte(AckMessage), 0, 0)
	wrongTag[0] = 0xa7
	require.False(t, IsSettlementCommand(wrongTag))
	require.False(t, IsSettlementCommand(io8Frame(byte(AckMessage), 0, 0)[:io8Prefix-1]))
	require.False(t, IsSettlementCommand(nil))

	require.True(t, IsPackedPublish(io8Frame(byte(PublishMessage), io8FlagPacked, 0)))
	require.True(t, IsPackedPublish(io8Frame(byte(PublishBatch), io8FlagSmall, 0)), "both packed encodings are packed")
	require.False(t, IsPackedPublish(io8Frame(byte(PublishMessage), 0, 0)))
	require.False(t, IsPackedPublish(io8Frame(byte(PublishMessage), io8FlagAuto, 0)))
	require.True(t, IsSmallPackedPublish(io8Frame(byte(PublishMessage), io8FlagSmall, 0)))
	require.False(t, IsSmallPackedPublish(io8Frame(byte(PublishMessage), io8FlagPacked, 0)))
	require.False(t, IsSmallPackedPublish(nil))

	// Body-adding kinds are refused with no decode: a frame whose metadata is garbage still gets
	// the same answer a decode would give.
	for _, kind := range []QueueCommandKind{PublishMessage, PublishBatch, PublishDeadLetter, PublishDeadLetterBatch,
		MoveDeadLetterRefs, PublishBorrowedDeadLetters, FencePublishes} {
		require.False(t, IsSpaceFreeingCommand(io8Frame(byte(kind), 0, 0)), "kind %d", kind)
	}
	for _, kind := range []QueueCommandKind{MoveDeadLetterRefs, PublishBorrowedDeadLetters, FencePublishes, UpdateDeadLetterBatch} {
		require.False(t, IsBoundedUnderPressure(io8Frame(byte(kind), 0, 0)), "kind %d with garbage metadata does not decode", kind)
	}
	for _, f := range io8Fixtures(t) {
		bounded := f.kind == MoveDeadLetterRefs || f.kind == PublishBorrowedDeadLetters || f.kind == FencePublishes
		if f.kind == UpdateDeadLetterBatch {
			continue
		}
		require.Equal(t, bounded, IsBoundedUnderPressure(f.wire), f.name)
		adds := bounded || f.kind == PublishMessage || f.kind == PublishBatch || f.kind == PublishDeadLetter || f.kind == PublishDeadLetterBatch
		require.Equal(t, !adds, IsSpaceFreeingCommand(f.wire), f.name)
	}
	fenceOnly := mustEncode(t, QueueCommand{Kind: UpdateDeadLetterBatch, DeadLetterUpdates: &[]DeadLetterUpdate{{ID: 1, Authorize: "a"}}})
	require.True(t, IsBoundedUnderPressure(fenceOnly))
	require.False(t, IsSpaceFreeingCommand(fenceOnly))
	freeing := mustEncode(t, QueueCommand{Kind: UpdateDeadLetterBatch, DeadLetterUpdates: &[]DeadLetterUpdate{{ID: 1, Completed: "a"}}})
	require.False(t, IsBoundedUnderPressure(freeing))
	require.True(t, IsSpaceFreeingCommand(freeing))
}

// The hot kinds build their frame with one allocation: metadata is marshalled on the stack.
func TestIO8EncodeHotKindsAllocateOnce(t *testing.T) {
	long := string(bytes.Repeat([]byte("q"), 255))
	longOwner := string(bytes.Repeat([]byte("o"), 128))
	session := QueueCommand{Queue: queueName, Incarnation: 3, Session: 7, Owner: "consumer-17", Sequence: 4242}
	settle := func(n int) QueueCommand {
		c := session
		c.Kind, c.Settlement, c.Attempts = SettleBatch, AckMessage, io8Attempts(n)
		return c
	}
	ackClaim := session
	ackClaim.Kind, ackClaim.Attempts, ackClaim.ClaimLimit, ackClaim.ClaimBytes = AckAndClaim, io8Attempts(32), MaxClaimBatchMessages, MaxClaimBatchBytes
	claim := session
	claim.Kind, claim.ClaimLimit, claim.ClaimBytes = ClaimBatch, MaxClaimBatchMessages, MaxClaimBatchBytes
	widest := settle(MaxSettlementBatch)
	widest.Queue, widest.Owner = long, longOwner
	for name, c := range map[string]QueueCommand{"Settle6": settle(6), "AckClaim32": ackClaim, "ClaimBatch": claim, "Settle64 with long names": widest} {
		allocs := testing.AllocsPerRun(100, func() {
			if _, err := EncodeCommand(c); err != nil {
				t.Fatal(err)
			}
		})
		require.EqualValues(t, 1, allocs, name)
	}
	records := []PublishRecord{{Body: bytes.Repeat([]byte{0x5a}, 1<<10)}, {Body: bytes.Repeat([]byte{0xa5}, 1<<10)}}
	tag := PublishTag{ID: EnqueuerID{0x1122334455667788, 0x99aabbccddeeff00}, Seq: 5000, T: 1_764_000_000_000, P: 4998}
	allocs := testing.AllocsPerRun(100, func() {
		if _, err := EncodeTaggedPublishBatchRecords("io8-bench-queue", 3, records, tag); err != nil {
			t.Fatal(err)
		}
	})
	require.EqualValues(t, 1, allocs, "tagged publish batch")
}

func TestIO8OwnedFramesAreExactSize(t *testing.T) {
	tag := PublishTag{ID: EnqueuerID{1, 2}, Seq: 5, T: 9}
	record := PublishRecord{Prefix: []byte("pre"), Body: bytes.Repeat([]byte("x"), 300)}
	records := []PublishRecord{record, {Body: []byte("second")}}
	for name, build := range map[string]func() (*clusterproposal.Owned, error){
		"publish": func() (*clusterproposal.Owned, error) { return EncodeOwnedPublishCommand(queueName, 3, record) },
		"tagged publish": func() (*clusterproposal.Owned, error) {
			return EncodeOwnedTaggedPublishCommand(queueName, 3, record, tag)
		},
		"batch": func() (*clusterproposal.Owned, error) { return EncodeOwnedPublishBatchRecords(queueName, 3, records) },
		"tagged batch": func() (*clusterproposal.Owned, error) {
			return EncodeOwnedTaggedPublishBatchRecords(queueName, 3, records, tag)
		},
	} {
		owned, err := build()
		require.NoError(t, err, name+": Adopt needs len == cap")
		require.NotNil(t, owned, name)
		frame := owned.Command()
		require.Equal(t, len(frame), cap(frame), name)
		c, err := DecodeCommand(frame)
		require.NoError(t, err, name)
		require.True(t, c.Kind == PublishMessage || c.Kind == PublishBatch, name)
	}
}

func TestIO8DecodeTargetsStartZero(t *testing.T) {
	full := QueueCommand{Kind: SettleBatch, Queue: queueName, Incarnation: 3, Session: 7, Owner: "consumer-17", Sequence: 9,
		Settlement: AckMessage, Attempts: io8Attempts(8), AssignmentAfter: new(AttemptID)}
	minimal := QueueCommand{Kind: ExpireSessions, Deadline: 77}
	var m Machine
	got, err := m.decodeCommand(mustEncode(t, full))
	require.NoError(t, err)
	require.Equal(t, full.Attempts, got.Attempts)
	got, err = m.decodeCommand(mustEncode(t, minimal))
	require.NoError(t, err)
	require.Equal(t, minimal, got, "nothing from the previous decode survives")
	require.True(t, isZeroCommand(m.decoded))

	tagged := mustEncode(t, QueueCommand{Kind: PublishMessage, Queue: queueName, Body: []byte("x"),
		CommandDedup: &CommandDedup{Publisher: PublishTag{ID: EnqueuerID{1, 2}, Seq: 3, T: 4}}})
	polluted := QueueCommand{Kind: PublishBatch, Queue: "old", Owner: "old", Attempts: io8Attempts(3), CommandDedup: &CommandDedup{CopySource: 9},
		DeadLetter: &DeadLetterUpdate{ID: 1}, Body: []byte("old"), AutoAssign: true}
	require.NoError(t, decodeCommandInto(tagged, &polluted))
	require.Equal(t, PublishMessage, polluted.Kind)
	require.Empty(t, polluted.Owner)
	require.Empty(t, polluted.Attempts)
	require.Nil(t, polluted.DeadLetter)
	require.False(t, polluted.AutoAssign)
	require.Zero(t, polluted.copySource())
	require.Equal(t, []byte("x"), polluted.Body)

	var again QueueCommand
	again, err = DecodeCommand(mustEncode(t, minimal))
	require.NoError(t, err)
	require.Equal(t, minimal, again)
}

func isZeroCommand(c QueueCommand) bool {
	return c.Kind == 0 && c.Queue == "" && c.Owner == "" && len(c.Attempts) == 0 && c.CommandDedup == nil && c.Body == nil &&
		c.DeadLetter == nil && c.DeadLetterUpdates == nil && c.AssignmentAfter == nil && !c.AutoAssign && !c.Exclusive && c.packedFlags() == 0
}

func TestIO8EncodingIsDeterministic(t *testing.T) {
	first := map[string][]byte{}
	for _, f := range io8Fixtures(t) {
		if f.cmd == nil {
			continue
		}
		first[f.name] = f.wire
	}
	for range 100 {
		for _, f := range io8Fixtures(t) {
			if f.cmd == nil {
				continue
			}
			require.Equal(t, first[f.name], f.wire, f.name)
		}
	}
	replies := io8Replies(t)
	for name, r := range replies {
		want := io8ReplyWire(t, r)
		for range 100 {
			require.Equal(t, want, io8ReplyWire(t, r), name)
		}
	}
}

func TestIO8WireFieldsOnePerLine(t *testing.T) {
	wirelint.OnePerLine(t, "wire.go")
	wirelint.OnePerLine(t, "snapshot_header_wire.go")
}

func TestIO8GeneratedDecodersBoundEveryHeader(t *testing.T) {
	wirelint.HeadersBounded(t, "wire_gen.go", "Plan", "Remaining", "Lent", "Queues")
	wirelint.HeadersBounded(t, "snapshot_header_wire_gen.go", "Queues", "Sessions", "Flights", "DeadLetters",
		"BorrowReleases", "Enqueuers", "CopyKeys")
}
