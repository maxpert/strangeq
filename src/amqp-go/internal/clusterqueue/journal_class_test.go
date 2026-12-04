package clusterqueue

import (
	"bytes"
	"encoding/binary"
	"testing"

	"github.com/maxpert/amqp-go/internal/clusterpayload"
	"github.com/maxpert/amqp-go/internal/clusterproposal"
	"github.com/stretchr/testify/require"
)

func TestJournalClassifier(t *testing.T) {
	body := []byte("payload")
	record := PublishRecord{Body: body}
	plan := []DeadLetterUpdate{{ID: 1, Completed: "dlx"}}
	kinds := map[QueueCommandKind]QueueCommand{
		DeclareQueue:          {Kind: DeclareQueue, Queue: queueName},
		DescribeQueue:         {Kind: DescribeQueue, Queue: queueName},
		DeleteQueue:           {Kind: DeleteQueue, Queue: queueName},
		PurgeQueue:            {Kind: PurgeQueue, Queue: queueName},
		OpenQueueSession:      {Kind: OpenQueueSession, Queue: queueName, Session: 1, Owner: "o"},
		RenewQueueSession:     {Kind: RenewQueueSession, Queue: queueName, Session: 1, Owner: "o"},
		ReleaseQueueSession:   {Kind: ReleaseQueueSession, Queue: queueName, Session: 1, Owner: "o"},
		ExpireSessions:        {Kind: ExpireSessions, Deadline: 5},
		ClaimMessage:          {Kind: ClaimMessage, Queue: queueName, Session: 1, Sequence: 1, Owner: "o"},
		AckMessage:            {Kind: AckMessage, Queue: queueName, Incarnation: 1, Session: 1, Sequence: 1, Owner: "o", Attempt: 1},
		RequeueMessage:        {Kind: RequeueMessage, Queue: queueName, Incarnation: 1, Session: 1, Sequence: 1, Owner: "o", Attempt: 1},
		DropMessage:           {Kind: DropMessage, Queue: queueName, Incarnation: 1, Session: 1, Sequence: 1, Owner: "o", Attempt: 1},
		ListQueues:            {Kind: ListQueues},
		SettleBatch:           {Kind: SettleBatch, Queue: queueName, Incarnation: 1, Session: 1, Sequence: 1, Owner: "o", Settlement: AckMessage, Attempts: []AttemptID{1, 2}},
		ClaimBatch:            {Kind: ClaimBatch, Queue: queueName, Incarnation: 1, Session: 1, Sequence: 1, Owner: "o", ClaimLimit: 1, ClaimBytes: 1},
		AckAndClaim:           {Kind: AckAndClaim, Queue: queueName, Incarnation: 1, Session: 1, Sequence: 1, Owner: "o", Attempts: []AttemptID{1}, ClaimLimit: 1, ClaimBytes: 1},
		StopConsuming:         {Kind: StopConsuming, Queue: queueName, Incarnation: 1, Session: 1, Sequence: 1, Owner: "o", Body: StopConsumingBody(0, "", []AttemptID{1})},
		UpdateDeadLetter:      {Kind: UpdateDeadLetter, DeadLetter: &plan[0]},
		UpdateDeadLetterBatch: {Kind: UpdateDeadLetterBatch, DeadLetterUpdates: &plan},
	}
	clearRelease, err := EncodeClearBorrowReleases([]BorrowRelease{{Custodian: 1, DeadLetter: 1, Queue: queueName}})
	require.NoError(t, err)
	freeing := map[QueueCommandKind]bool{}
	for kind, command := range kinds {
		data, err := EncodeCommand(command)
		require.NoError(t, err, "kind %d", kind)
		require.True(t, isFree(data), "kind %d frees space", kind)
		require.False(t, isBounded(data), "kind %d is not bounded by prefix", kind)
		freeing[kind] = true
	}
	require.True(t, isFree(clearRelease), "kind 27 only shrinks the outbox")
	require.False(t, isBounded(clearRelease))
	freeing[ClearBorrowReleases] = true

	publish, err := EncodePublishCommand(queueName, 1, record)
	require.NoError(t, err)
	batch, err := EncodePublishBatchRecords(queueName, 1, []PublishRecord{record, record})
	require.NoError(t, err)
	deadLetter, err := EncodeDeadLetterPublish(queueName, 1, 0, record)
	require.NoError(t, err)
	deadLetterBatch, err := EncodeDeadLetterPublishBatch(queueName, 1, []DeadLetterPublishRecord{{Move: 1, Record: record}, {Move: 2, Record: record}})
	require.NoError(t, err)
	refMove, err := EncodeDeadLetterRefMoves(queueName, 1, []DeadLetterRefRecord{{Move: 1, Skip: 21, Prefix: refPrefix(1, 40, 1, 1)}})
	require.NoError(t, err)
	borrowed, err := EncodeBorrowedDeadLetters(queueName, 1, [][]byte{borrowedEnvelope(t, queueName, 1, 100, 20)})
	require.NoError(t, err)
	tag := PublishTag{ID: EnqueuerID{1, 2}, Seq: 1, T: 5}
	taggedPublish, err := EncodeTaggedPublishCommand(queueName, 1, record, tag)
	require.NoError(t, err)
	taggedBatch, err := EncodeTaggedPublishBatchRecords(queueName, 1, []PublishRecord{record, record}, tag)
	require.NoError(t, err)
	fenceTag := tag
	fenceTag.N = 2
	fence, err := EncodeFencePublishes(queueName, fenceTag)
	require.NoError(t, err)
	bodyAdding := map[QueueCommandKind][]byte{
		PublishMessage: publish, PublishBatch: batch, PublishDeadLetter: deadLetter, PublishDeadLetterBatch: deadLetterBatch,
		MoveDeadLetterRefs: refMove, PublishBorrowedDeadLetters: borrowed, FencePublishes: fence,
	}
	for kind, data := range bodyAdding {
		decoded, err := DecodeCommand(data)
		require.NoError(t, err)
		require.Equal(t, kind, decoded.Kind)
		require.False(t, isFree(data), "kind %d adds a body or frees nothing", kind)
		require.Equal(t, kind == MoveDeadLetterRefs || kind == PublishBorrowedDeadLetters || kind == FencePublishes, isBounded(data),
			"only kinds 25, 26 and 28 are admitted by bound")
		freeing[kind] = false
	}
	for _, data := range [][]byte{taggedPublish, taggedBatch} {
		require.False(t, isFree(data), "a tagged publish still adds a body")
		require.False(t, isBounded(data), "a tagged publish is refused under pressure, not bounded")
	}
	for kind := DeclareQueue; kind <= FencePublishes; kind++ {
		if kind == retiredSetAssignmentCredit || kind == io8UpgradeKind {
			continue
		}
		_, covered := freeing[kind]
		require.True(t, covered, "kind %d has no explicit assertion", kind)
	}
	require.Len(t, freeing, 27)

	owned, err := EncodeOwnedPublishCommand(queueName, 1, record)
	require.NoError(t, err)
	require.False(t, isFree(owned.Command()))
	ownedBatch, err := EncodeOwnedPublishBatchRecords(queueName, 1, []PublishRecord{record, record})
	require.NoError(t, err)
	require.False(t, isFree(ownedBatch.Command()))
}

func TestJournalClassifierRefusesPackedPublishes(t *testing.T) {
	text := bytes.Repeat([]byte("ABCD"), 16<<10)
	header := make([]byte, 21)
	header[0] = clusterpayload.PackedEnvelope
	binary.BigEndian.PutUint32(header[3:7], 14)
	binary.BigEndian.PutUint64(header[11:19], uint64(len(text)))
	packed := PublishRecord{Prefix: header, Body: clusterpayload.Pack(text), Packed: true}
	raw := PublishRecord{Prefix: bytes.Clone(header), Body: text}
	raw.Prefix[0] = clusterpayload.RawEnvelope

	single, err := EncodePublishCommand(queueName, 1, packed)
	require.NoError(t, err)
	require.True(t, IsPackedPublish(single))
	command, err := DecodeCommand(single)
	require.NoError(t, err)
	require.Equal(t, PublishMessage, command.Kind)
	require.False(t, isFree(single))

	batch, err := EncodePublishBatchRecords(queueName, 1, []PublishRecord{packed, raw})
	require.NoError(t, err)
	require.True(t, IsPackedPublish(batch))
	require.False(t, isFree(batch))

	ownedPacked, err := EncodeOwnedPublishCommand(queueName, 1, packed)
	require.NoError(t, err)
	require.False(t, isFree(ownedPacked.Command()))

	deadLetter, err := EncodeDeadLetterPublish(queueName, 1, 0, packed)
	require.NoError(t, err)
	require.True(t, IsPackedPublish(deadLetter))
	require.False(t, isFree(deadLetter))
	deadLetterBatch, err := EncodeDeadLetterPublishBatch(queueName, 1, []DeadLetterPublishRecord{{Move: 1, Record: packed}, {Move: 2, Record: raw}})
	require.NoError(t, err)
	require.True(t, IsPackedPublish(deadLetterBatch))
	require.False(t, isFree(deadLetterBatch))
}

func TestJournalClassifierUndecodableInput(t *testing.T) {
	ack, err := EncodeCommand(QueueCommand{Kind: AckMessage, Queue: queueName, Incarnation: 1, Session: 1, Sequence: 1, Owner: "o", Attempt: 1})
	require.NoError(t, err)
	for name, data := range map[string][]byte{
		"nil":       nil,
		"empty":     {},
		"garbage":   []byte("not a command at all"),
		"truncated": ack[:len(ack)-3],
		"bad kind":  mustFrame(t, 99),
		"kind zero": mustFrame(t, 0),
		"too large": make([]byte, maxCommandBytes+1),
	} {
		require.False(t, isFree(data), name)
	}
}

// mustFrame is a frame of the given kind byte with empty metadata.
func mustFrame(t *testing.T, kind QueueCommandKind) []byte {
	t.Helper()
	return metaFrame(byte(kind), 0, []byte{0x80}, nil)
}

func TestJournalClassifierAuthorizeOnlyRounds(t *testing.T) {
	encode := func(updates ...DeadLetterUpdate) []byte {
		data, err := EncodeDeadLetterUpdates(updates)
		require.NoError(t, err)
		return data
	}
	auth := DeadLetterUpdate{ID: 1, Authorize: "dlx"}
	auth2 := DeadLetterUpdate{ID: 2, Authorize: "dlx2"}
	done := DeadLetterUpdate{ID: 3, Completed: "dlx"}
	plan := DeadLetterUpdate{ID: 4, Plan: []string{"a"}}
	lend := DeadLetterUpdate{ID: 5, Lend: "dlx"}
	lend2 := DeadLetterUpdate{ID: 6, Lend: "dlx2"}
	release := DeadLetterUpdate{ID: 7, Release: "dlx"}
	for name, tc := range map[string]struct {
		data    []byte
		bounded bool
	}{
		"one authorize":        {encode(auth), true},
		"many authorizes":      {encode(auth, auth2), true},
		"completion":           {encode(done), false},
		"authorize+completion": {encode(auth, done), false},
		"completion+authorize": {encode(done, auth), false},
		"plan":                 {encode(plan), false},
		"authorize+plan":       {encode(auth, plan), false},
		"one lend":             {encode(lend), true},
		"many lends":           {encode(lend, lend2), true},
		"authorize+lend":       {encode(auth, lend), true},
		"lend+authorize":       {encode(lend, auth), true},
		"release":              {encode(release), false},
		"lend+release":         {encode(lend, release), false},
		"release+lend":         {encode(release, lend), false},
		"lend+completion":      {encode(lend, done), false},
		"completion+lend":      {encode(done, lend), false},
		"lend+plan":            {encode(lend, plan), false},
		"authorize+release":    {encode(auth, release), false},
	} {
		require.Equal(t, tc.bounded, isBounded(tc.data), name)
		require.Equal(t, !tc.bounded, isFree(tc.data), name)
	}

	good := encode(auth)
	for name, data := range map[string][]byte{
		"truncated":  good[:len(good)-3],
		"garbage":    []byte("not a command at all"),
		"no updates": mustFrame(t, UpdateDeadLetterBatch),
	} {
		require.False(t, isBounded(data), name)
		require.False(t, isFree(data), name)
	}
}

func TestFenceOnlyRejectsMixedUpdatesEvenWhenUndecodable(t *testing.T) {
	round := func(updates ...DeadLetterUpdate) QueueCommand {
		return QueueCommand{Kind: UpdateDeadLetterBatch, DeadLetterUpdates: &updates}
	}
	require.True(t, fenceOnly(round(DeadLetterUpdate{ID: 1, Lend: "a"}, DeadLetterUpdate{ID: 2, Authorize: "b"})))
	require.False(t, fenceOnly(QueueCommand{Kind: UpdateDeadLetterBatch}))
	require.False(t, fenceOnly(round()))
	// The codec admits one action per update, so fenceOnly never sees these
	// in a decoded command. It still must not call them fences.
	for name, update := range map[string]DeadLetterUpdate{
		"lend+release":   {ID: 1, Lend: "a", Release: "a"},
		"fence+complete": {ID: 1, Authorize: "a", Completed: "a"},
		"lend+plan":      {ID: 1, Lend: "a", Plan: []string{"a"}},
		"release only":   {ID: 1, Release: "a"},
		"empty":          {ID: 1},
	} {
		require.False(t, fenceOnly(round(update)), name)
	}
}

func TestJournalClassifierBorrowedPublish(t *testing.T) {
	env := borrowedEnvelope(t, queueName, 1, 100, 20)
	good, err := EncodeBorrowedDeadLetters(queueName, 1, [][]byte{env})
	require.NoError(t, err)
	require.True(t, isBounded(good), "kind 26 adds journal bytes and frees none")
	require.False(t, isFree(good))

	record := append(binary.BigEndian.AppendUint32(nil, uint32(len(env))), env...)
	frame := func(command QueueCommand, body []byte) []byte {
		out, err := encodeCommandFrameHeader(command, len(body))
		require.NoError(t, err)
		return append(out, body...)
	}
	for name, data := range map[string][]byte{
		"nil":              nil,
		"garbage":          []byte("not a command at all"),
		"truncated":        good[:len(good)-2],
		"short":            good[:framePrefix+3],
		"auto-assign flag": withFlags(good, flagAutoAssign),
		"packed flag":      withFlags(good, flagPacked),
		"no records":       frame(QueueCommand{Kind: PublishBorrowedDeadLetters, Queue: queueName}, nil),
		"bad record":       frame(QueueCommand{Kind: PublishBorrowedDeadLetters, Queue: queueName}, record[:len(record)-1]),
		"foreign queue":    frame(QueueCommand{Kind: PublishBorrowedDeadLetters, Queue: "/other"}, record),
		"no queue":         frame(QueueCommand{Kind: PublishBorrowedDeadLetters}, record),
		"kind 26 no body":  frame(QueueCommand{Kind: PublishBorrowedDeadLetters}, nil),
		"wrong tag":        append([]byte{assignmentRequestTag}, good[1:]...),
		"garbage meta":     metaFrame(byte(PublishBorrowedDeadLetters), 0, []byte{0xc1}, record),
	} {
		require.False(t, isBounded(data), name)
		require.False(t, isFree(data), "%s: a body-adding kind must never look space freeing", name)
	}
}

func TestJournalClassifierFencePublishes(t *testing.T) {
	tag := PublishTag{ID: EnqueuerID{1, 2}, Seq: 1, T: 5, N: 1}
	good, err := EncodeFencePublishes(queueName, tag)
	require.NoError(t, err)
	require.True(t, isBounded(good), "kind 28 adds journal bytes and frees none")
	require.False(t, isFree(good))
	for name, data := range map[string][]byte{
		"nil":          nil,
		"truncated":    good[:len(good)-2],
		"short":        good[:framePrefix+3],
		"no tag":       mustFrameCommand(t, QueueCommand{Kind: FencePublishes, Queue: queueName}),
		"not a prefix": mustFrame(t, FencePublishes),
		"with a body":  mustCommandFrameBody(t, QueueCommand{Kind: FencePublishes, Queue: queueName, CommandDedup: &CommandDedup{Publisher: tag}}, []byte("x")),
		"kind 9 tag":   mustCommandFrameBody(t, QueueCommand{Kind: PublishMessage, Queue: queueName, CommandDedup: &CommandDedup{Publisher: tag}}, []byte("x")),
	} {
		require.False(t, isBounded(data), name)
		require.False(t, isFree(data), name)
	}
}

func isFree(data []byte) bool    { return JournalClass(data) == clusterproposal.Free }
func isBounded(data []byte) bool { return JournalClass(data) == clusterproposal.Bounded }

// journalClassRows is the class of every command kind. UpdateDeadLetterBatch
// is Free unless every update only fences, which
// TestJournalClassifierAuthorizeOnlyRounds covers.
var journalClassRows = map[QueueCommandKind]clusterproposal.Class{
	DeclareQueue: clusterproposal.Free, DescribeQueue: clusterproposal.Free, DeleteQueue: clusterproposal.Free,
	PurgeQueue: clusterproposal.Free, OpenQueueSession: clusterproposal.Free, RenewQueueSession: clusterproposal.Free,
	ReleaseQueueSession: clusterproposal.Free, ExpireSessions: clusterproposal.Free,
	PublishMessage: clusterproposal.AddsBody, ClaimMessage: clusterproposal.Free, AckMessage: clusterproposal.Free,
	RequeueMessage: clusterproposal.Free, DropMessage: clusterproposal.Free, ListQueues: clusterproposal.Free,
	SettleBatch: clusterproposal.Free, PublishBatch: clusterproposal.AddsBody, ClaimBatch: clusterproposal.Free,
	AckAndClaim: clusterproposal.Free, retiredSetAssignmentCredit: clusterproposal.AddsBody,
	UpdateDeadLetter: clusterproposal.Free, PublishDeadLetter: clusterproposal.AddsBody,
	PublishDeadLetterBatch: clusterproposal.AddsBody, UpdateDeadLetterBatch: clusterproposal.Free,
	io8UpgradeKind: clusterproposal.AddsBody, MoveDeadLetterRefs: clusterproposal.Bounded,
	PublishBorrowedDeadLetters: clusterproposal.Bounded, ClearBorrowReleases: clusterproposal.Free,
	FencePublishes: clusterproposal.Bounded, DiscardTransientMessages: clusterproposal.Free,
	StopConsuming: clusterproposal.Free, ReturnMessage: clusterproposal.Free, ExpireMessages: clusterproposal.Free,
}

// TestJournalClassTable checks the classifier against a row for every command
// kind, and fails on a kind that has no row.
func TestJournalClassTable(t *testing.T) {
	for kind := QueueCommandKind(1); kind <= ReturnMessage; kind++ {
		_, ok := journalClassRows[kind]
		require.True(t, ok, "kind %d has no journal class row", kind)
	}
	seen := map[QueueCommandKind]bool{}
	for _, f := range io8Fixtures(t) {
		want, ok := journalClassRows[f.kind]
		require.True(t, ok, "kind %d (%s) has no journal class row", f.kind, f.name)
		seen[f.kind] = true
		if f.kind == UpdateDeadLetterBatch {
			continue
		}
		require.Equal(t, want, JournalClass(f.wire), "%s (kind %d)", f.name, f.kind)
	}
	for kind, want := range journalClassRows {
		if kind == retiredSetAssignmentCredit || kind == io8UpgradeKind {
			require.Equal(t, want, JournalClass(mustFrame(t, kind)), "retired kind %d", kind)
			continue
		}
		require.True(t, seen[kind], "kind %d has a row but no fixture", kind)
	}
	require.Equal(t, clusterproposal.AddsBody, JournalClass(mustFrame(t, ReturnMessage+1)), "an unknown kind is refused first")
}
