package clusterqueue

import (
	"encoding/binary"
	"encoding/json"
	"strings"
	"testing"

	"github.com/maxpert/amqp-go/internal/clusterpayload"
	"github.com/stretchr/testify/require"
)

// refPrefix is an n byte envelope header (21 <= n <= 531) of the given kind
// whose content header advertises a payload of size bytes.
func refPrefix(kind byte, n int, size, seed uint64) []byte {
	out := pattern(n, seed)
	exLen := min(n-21, 255)
	rkLen := n - 21 - exLen
	out[0], out[1], out[2] = kind, byte(exLen), byte(rkLen)
	binary.BigEndian.PutUint32(out[3:7], 14)
	props := 7 + exLen + rkLen
	binary.BigEndian.PutUint64(out[props+4:props+12], size)
	return out
}

// bigPrefix is a valid raw header of n >= 21 bytes with no exchange or key.
func bigPrefix(n int) []byte {
	out := make([]byte, n)
	out[0] = clusterpayload.RawEnvelope
	binary.BigEndian.PutUint32(out[3:7], uint32(n-7))
	binary.BigEndian.PutUint64(out[11:19], 1)
	return out
}

func refRecordBytes(move uint64, skip uint32, prefix []byte) []byte {
	out := binary.BigEndian.AppendUint64(nil, move)
	out = binary.BigEndian.AppendUint32(out, skip)
	out = binary.BigEndian.AppendUint32(out, uint32(len(prefix)))
	return append(out, prefix...)
}

// refFrame forges a kind 25 command without the encoder's checks.
func refFrame(t *testing.T, queue string, incarnation QueueID, body []byte, mutate func(*QueueCommand)) []byte {
	t.Helper()
	command := QueueCommand{Kind: MoveDeadLetterRefs, Queue: queue, Incarnation: incarnation}
	if mutate != nil {
		mutate(&command)
	}
	frame, err := encodeFrameHeader(command, len(body))
	require.NoError(t, err)
	return append(frame, body...)
}

func (f *spliceFix) applyJournaled(wire []byte) []byte {
	f.t.Helper()
	source, command := f.source(wire)
	reply, err := f.m.ApplyJournaled(command, true, source)
	require.NoError(f.t, err)
	return reply
}

func (f *spliceFix) moveRefs(target string, records ...DeadLetterRefRecord) QueueResponse {
	f.t.Helper()
	wire, err := EncodeDeadLetterRefMoves(target, f.inc[target], records)
	require.NoError(f.t, err)
	return mustDecode(f.t, f.applyJournaled(wire))
}

// refSetup holds n raw 4 KiB messages dead-lettered from queueName and planned for spliceDLQ.
func refSetup(t *testing.T, opts spliceOpts, n int) (*spliceFix, []PublishRecord, []uint64) {
	t.Helper()
	f := newSpliceFix(t, opts)
	f.declare(spliceDLQ, false)
	records := make([]PublishRecord, n)
	for i := range records {
		records[i] = rawRecord(4<<10, uint64(100+i))
		f.publish(records[i])
	}
	ids := f.reject(queueName, n)
	for _, id := range ids {
		f.plan(id, spliceDLQ)
	}
	return f, records, ids
}

func TestEncodeDeadLetterRefMovesRoundTrip(t *testing.T) {
	prefixA, prefixB := refPrefix(1, 300, 77, 1), refPrefix(1, 40, 78, 2)
	records := []DeadLetterRefRecord{{Move: 5, Skip: 21, Prefix: prefixA}, {Move: 9, Skip: 64, Prefix: prefixB}}
	wire, err := EncodeDeadLetterRefMoves("/q", 7, records)
	require.NoError(t, err)
	require.EqualValues(t, 316, records[0].WireBytes())
	require.Equal(t, byte(frameVersion), wire[0])
	headerLen := int(binary.BigEndian.Uint32(wire[1:5]))
	require.Equal(t, `{"Kind":25,"Queue":"/q","Incarnation":7}`, string(wire[framePrefix:framePrefix+headerLen]))
	command, err := DecodeCommand(wire)
	require.NoError(t, err)
	require.Equal(t, MoveDeadLetterRefs, command.Kind)
	require.Equal(t, "/q", command.Queue)
	require.EqualValues(t, 7, command.Incarnation)
	require.Equal(t, concat(refRecordBytes(5, 21, prefixA), refRecordBytes(9, 64, prefixB)), command.Body)
}

func TestEncodeDeadLetterRefMovesRejects(t *testing.T) {
	ok := DeadLetterRefRecord{Move: 1, Skip: 21, Prefix: refPrefix(1, 40, 3, 3)}
	with := func(edit func(*DeadLetterRefRecord)) []DeadLetterRefRecord {
		r := ok
		r.Prefix = append([]byte(nil), ok.Prefix...)
		edit(&r)
		return []DeadLetterRefRecord{r}
	}
	many := make([]DeadLetterRefRecord, MaxDeadLetterRefBatchMessages+1)
	for i := range many {
		many[i] = ok
	}
	for name, c := range map[string]struct {
		queue   string
		records []DeadLetterRefRecord
		want    error
	}{
		"no records":      {"/q", nil, ErrInvalidCommand},
		"too many":        {"/q", many, ErrInvalidCommand},
		"empty queue":     {"", []DeadLetterRefRecord{ok}, ErrInvalidCommand},
		"zero move":       {"/q", with(func(r *DeadLetterRefRecord) { r.Move = 0 }), ErrInvalidCommand},
		"skip below 7":    {"/q", with(func(r *DeadLetterRefRecord) { r.Skip = 6 }), ErrInvalidCommand},
		"short prefix":    {"/q", with(func(r *DeadLetterRefRecord) { r.Prefix = r.Prefix[:6] }), ErrInvalidCommand},
		"kind zero":       {"/q", with(func(r *DeadLetterRefRecord) { r.Prefix[0] = 0 }), ErrInvalidCommand},
		"kind four":       {"/q", with(func(r *DeadLetterRefRecord) { r.Prefix[0] = 4 }), ErrInvalidCommand},
		"length mismatch": {"/q", with(func(r *DeadLetterRefRecord) { r.Prefix[1]++ }), ErrInvalidCommand},
		"hdr below 14": {"/q", with(func(r *DeadLetterRefRecord) {
			binary.BigEndian.PutUint32(r.Prefix[3:7], 13)
			r.Prefix = r.Prefix[:len(r.Prefix)-1]
		}), ErrInvalidCommand},
		"prefix over message cap": {"/q", with(func(r *DeadLetterRefRecord) { r.Prefix = bigPrefix(maxMessageBytes + 1) }), ErrInvalidCommand},
		"one byte over 64 KiB":    {"/q", []DeadLetterRefRecord{{Move: 1, Skip: 21, Prefix: bigPrefix(MaxDeadLetterRefBatchBytes - 15)}}, ErrCapacity},
		"two records over 64 KiB": {"/q", []DeadLetterRefRecord{
			{Move: 1, Skip: 21, Prefix: bigPrefix(40 << 10)}, {Move: 2, Skip: 21, Prefix: bigPrefix(40 << 10)}}, ErrCapacity},
	} {
		_, err := EncodeDeadLetterRefMoves(c.queue, 1, c.records)
		require.ErrorIs(t, err, c.want, name)
	}
	wire, err := EncodeDeadLetterRefMoves("/q", 1, []DeadLetterRefRecord{{Move: 1, Skip: 21, Prefix: bigPrefix(MaxDeadLetterRefBatchBytes - 16)}})
	require.NoError(t, err, "exactly 64 KiB of records fits")
	require.Len(t, wire, framePrefix+len(`{"Kind":25,"Queue":"/q","Incarnation":1}`)+MaxDeadLetterRefBatchBytes)
	_, err = DecodeCommand(wire)
	require.NoError(t, err)
}

func TestDeadLetterRefMoveRejectsInvalidFrames(t *testing.T) {
	good := refPrefix(1, 40, 3, 4)
	record := refRecordBytes(1, 21, good)
	var thirtyThree []byte
	for range MaxDeadLetterRefBatchMessages + 1 {
		thirtyThree = append(thirtyThree, record...)
	}
	badLength := refRecordBytes(1, 21, good)
	binary.BigEndian.PutUint32(badLength[12:16], uint32(len(good)+1))
	hdrBelow := bytesClone(good[:len(good)-1])
	binary.BigEndian.PutUint32(hdrBelow[3:7], 13)
	for name, frame := range map[string][]byte{
		"empty body":      refFrame(t, "/q", 1, nil, nil),
		"33 records":      refFrame(t, "/q", 1, thirtyThree, nil),
		"truncated head":  refFrame(t, "/q", 1, record[:15], nil),
		"prefix past end": refFrame(t, "/q", 1, badLength, nil),
		"trailing byte":   refFrame(t, "/q", 1, append(bytesClone(record), 0), nil),
		"zero move":       refFrame(t, "/q", 1, refRecordBytes(0, 21, good), nil),
		"skip 6":          refFrame(t, "/q", 1, refRecordBytes(1, 6, good), nil),
		"short prefix":    refFrame(t, "/q", 1, refRecordBytes(1, 21, good[:6]), nil),
		"kind 0":          refFrame(t, "/q", 1, refRecordBytes(1, 21, append([]byte{0}, good[1:]...)), nil),
		"kind 4":          refFrame(t, "/q", 1, refRecordBytes(1, 21, append([]byte{4}, good[1:]...)), nil),
		"hdr below 14":    refFrame(t, "/q", 1, refRecordBytes(1, 21, hdrBelow), nil),
		"over 64 KiB":     refFrame(t, "/q", 1, refRecordBytes(1, 21, bigPrefix(MaxDeadLetterRefBatchBytes)), nil),
		"empty queue":     refFrame(t, "", 1, record, nil),
		"move set":        refFrame(t, "/q", 1, record, func(c *QueueCommand) { c.DeadLetterMove = 1 }),
		"session":         refFrame(t, "/q", 1, record, func(c *QueueCommand) { c.Session = 1 }),
		"owner":           refFrame(t, "/q", 1, record, func(c *QueueCommand) { c.Owner = "o" }),
		"updates":         refFrame(t, "/q", 1, record, func(c *QueueCommand) { c.DeadLetterUpdates = &[]DeadLetterUpdate{} }),
		"version":         refFrame(t, "/q", 1, record, func(c *QueueCommand) { c.MachineVersion = 2 }),
		"spec":            refFrame(t, "/q", 1, record, func(c *QueueCommand) { c.QueueSpec.Durable = true }),
	} {
		_, err := DecodeCommand(frame)
		require.ErrorIs(t, err, ErrInvalidCommand, name)
		m := &Machine{}
		m.state.Version = MachineVersionRefMove
		require.ErrorIs(t, mustDecode(t, m.Apply(frame)).Err(), ErrInvalidCommand, name)
	}
	// A packed frame version is never valid for this kind.
	frame := refFrame(t, "/q", 1, record, nil)
	for _, version := range []byte{assignmentCommandVersion, packedPublishVersion, smallPackedPublishVersion} {
		forged := bytesClone(frame)
		forged[0] = version
		_, err := DecodeCommand(forged)
		require.ErrorIs(t, err, ErrInvalidCommand, "frame version %d", version)
	}
	_, err := DecodeCommand(frame)
	require.NoError(t, err)
}

// setRefSize rewrites the content header's body-size field of a prefix.
func setRefSize(prefix []byte, size uint64) {
	props := 7 + int(prefix[1]) + int(prefix[2])
	binary.BigEndian.PutUint64(prefix[props+4:props+12], size)
}

func bytesClone(b []byte) []byte { return append([]byte(nil), b...) }

func TestDeadLetterRefMoveVersionGate(t *testing.T) {
	for _, version := range []uint8{0, MachineVersionIndexed} {
		f, records, ids := refSetup(t, spliceOpts{version0: true}, 2)
		f.m.state.Version = version
		moves := []DeadLetterRefRecord{{Move: ids[0], Skip: 21, Prefix: validPrefix(records[0], 60, 1)}}
		wire, err := EncodeDeadLetterRefMoves(spliceDLQ, f.inc[spliceDLQ], moves)
		require.NoError(t, err)
		v3 := stateImage(t, f.m)
		var v2 []byte
		if version == 0 {
			v2 = mustSnapshot(t, f.m)
		}
		reply := mustDecode(t, f.applyJournaled(wire))
		require.ErrorIs(t, reply.Err(), ErrInvalidCommand, "version %d", version)
		require.Zero(t, reply.Count)
		require.Empty(t, f.ready(spliceDLQ))
		require.Len(t, f.m.state.DeadLetters, 2, "both stay pending")
		if version == 0 {
			require.Equal(t, v2, mustSnapshot(t, f.m), "v2 bytes unchanged")
		}
		require.Equal(t, v3, stateImage(t, f.m), "v3 bytes unchanged")
		require.Zero(t, f.m.state.splicedBytes)
	}

	for _, from := range []uint8{0, MachineVersionIndexed} {
		m := &Machine{}
		m.state.Version = from
		upgrade, err := EncodeUpgradeMachine(MachineVersionRefMove)
		require.NoError(t, err)
		require.NoError(t, mustDecode(t, m.Apply(upgrade)).Err())
		require.EqualValues(t, MachineVersionRefMove, m.MachineVersion(), "from %d", from)
	}
	_, err := EncodeUpgradeMachine(MachineVersionPushAssignments + 1)
	require.ErrorIs(t, err, ErrInvalidCommand)
	forged, err := encodeFrame(struct {
		Kind           QueueCommandKind
		MachineVersion uint8
	}{UpgradeMachine, MachineVersionPushAssignments + 1}, nil)
	require.NoError(t, err)
	m := &Machine{}
	require.ErrorIs(t, mustDecode(t, m.Apply(forged)).Err(), ErrInvalidCommand)
	require.Zero(t, m.MachineVersion())

	for _, version := range []uint8{MachineVersionIndexed, MachineVersionRefMove} {
		f, _, _ := refSetup(t, spliceOpts{version0: true}, 1)
		f.m.state.Version = version
		encode, _, _ := f.m.CaptureDeadLetterPage(0, 0)
		wire, err := encode()
		require.NoError(t, err)
		page, err := DecodeDeadLetterPage(wire)
		require.NoError(t, err)
		require.Equal(t, version == MachineVersionRefMove, page.RefMoves, "version %d", version)
		var header map[string]any
		_, err = decodeFrame(wire, &header)
		require.NoError(t, err)
		_, present := header["RefMoves"]
		require.Equal(t, version == MachineVersionRefMove, present, "the flag is omitted unless set")
	}
}

func TestDeadLetterRefMoveValidation(t *testing.T) {
	rec := func(i int) PublishRecord { return rawRecord(4<<10, uint64(200+i)) }
	stored := func() int { return len(rec(0).stored()) }

	t.Run("a bad record stays pending and later records still apply", func(t *testing.T) {
		good := func(records []PublishRecord, i int) DeadLetterRefRecord {
			return DeadLetterRefRecord{Move: uint64(i + 1), Skip: 21, Prefix: validPrefix(records[i], 80, uint64(i))}
		}
		for name, bad := range map[string]func(r *DeadLetterRefRecord){
			"skip past the body":   func(r *DeadLetterRefRecord) { r.Skip = uint32(stored() + 1) },
			"wrong kind byte":      func(r *DeadLetterRefRecord) { r.Prefix[0] = clusterpayload.PackedEnvelope },
			"small kind on raw":    func(r *DeadLetterRefRecord) { r.Prefix[0] = clusterpayload.SmallPackedEnvelope },
			"body size too big":    func(r *DeadLetterRefRecord) { setRefSize(r.Prefix, 4<<10+1) },
			"body size too small":  func(r *DeadLetterRefRecord) { setRefSize(r.Prefix, 4<<10-1) },
			"skip changes payload": func(r *DeadLetterRefRecord) { r.Skip = 22 },
		} {
			f, records, ids := refSetup(t, spliceOpts{}, 2)
			first := good(records, 0)
			first.Move = ids[0]
			bad(&first)
			second := good(records, 1)
			second.Move = ids[1]
			before := stateImage(t, f.m)
			reply := f.moveRefs(spliceDLQ, first, second)
			require.ErrorIs(t, reply.Err(), ErrInvalidCommand, name)
			require.EqualValues(t, 1, reply.Count, name)
			require.EqualValues(t, 0b10, reply.DeadLetterApplied, name)
			require.Len(t, f.ready(spliceDLQ), 1, name)
			require.Contains(t, f.m.state.DeadLetters, ids[0], "%s: the bad record stays pending", name)
			require.NotContains(t, f.m.state.DeadLetters, ids[1], name)
			require.NotEqual(t, before, stateImage(t, f.m))
			// Once the record is corrected it applies.
			fixed := good(records, 0)
			fixed.Move = ids[0]
			require.NoError(t, f.moveRefs(spliceDLQ, fixed).Err(), name)
			require.Empty(t, f.m.state.DeadLetters, name)
		}
	})

	t.Run("a packed source checks the class from the logical size", func(t *testing.T) {
		for _, shape := range refShapes()[3:] {
			for _, kind := range []byte{clusterpayload.RawEnvelope, clusterpayload.PackedEnvelope, clusterpayload.SmallPackedEnvelope} {
				f := newSpliceFix(t, spliceOpts{})
				f.declare(spliceDLQ, false)
				record := shape.record(0)
				f.publish(record)
				id := f.reject(queueName, 1)[0]
				f.plan(id, spliceDLQ)
				prefix := refHeader(kind, "dlx", "dead", pattern(40, 9), uint64(len(shape.payload)))
				reply := f.moveRefs(spliceDLQ, DeadLetterRefRecord{Move: id, Skip: uint32(len(record.Prefix)), Prefix: prefix})
				if kind == shape.kind {
					require.NoError(t, reply.Err(), "%s kind %d", shape.name, kind)
					require.EqualValues(t, refLogical(record)-len(record.Prefix)+len(prefix), f.ready(spliceDLQ)[0].LogicalSize)
				} else {
					require.ErrorIs(t, reply.Err(), ErrInvalidCommand, "%s kind %d", shape.name, kind)
					require.Contains(t, f.m.state.DeadLetters, id)
				}
			}
		}
	})

	t.Run("a missing entry and an unplanned target are applied no-ops", func(t *testing.T) {
		f, records, ids := refSetup(t, spliceOpts{}, 1)
		f.declare(spliceDLQ2, false)
		before := stateImage(t, f.m)
		prefix := validPrefix(records[0], 80, 1)
		reply := f.moveRefs(spliceDLQ, DeadLetterRefRecord{Move: ids[0] + 50, Skip: 21, Prefix: prefix})
		require.NoError(t, reply.Err())
		require.EqualValues(t, 1, reply.Count)
		require.EqualValues(t, 1, reply.DeadLetterApplied)
		reply = f.moveRefs(spliceDLQ2, DeadLetterRefRecord{Move: ids[0], Skip: 21, Prefix: prefix})
		require.NoError(t, reply.Err(), "the entry is not waiting for this target")
		require.EqualValues(t, 1, reply.DeadLetterApplied)
		require.Equal(t, before, stateImage(t, f.m))
		// A replay after completion is the same no-op.
		require.NoError(t, f.moveRefs(spliceDLQ, DeadLetterRefRecord{Move: ids[0], Skip: 21, Prefix: prefix}).Err())
		after := stateImage(t, f.m)
		replay := f.moveRefs(spliceDLQ, DeadLetterRefRecord{Move: ids[0], Skip: 21, Prefix: prefix})
		require.EqualValues(t, 1, replay.DeadLetterApplied)
		require.Equal(t, after, stateImage(t, f.m))
		require.Len(t, f.ready(spliceDLQ), 1)
	})

	t.Run("targets", func(t *testing.T) {
		f := newSpliceFix(t, spliceOpts{})
		f.declare(spliceDLQ, false)
		require.NoError(t, apply(t, f.m, QueueCommand{Kind: DeclareQueue, Queue: "/transient"}).Err())
		record := rawRecord(4<<10, 250)
		f.publish(record)
		id := f.reject(queueName, 1)[0]
		f.plan(id, spliceDLQ, "/transient")
		move := DeadLetterRefRecord{Move: id, Skip: 21, Prefix: validPrefix(record, 80, 1)}
		before := stateImage(t, f.m)
		wire, err := EncodeDeadLetterRefMoves("/transient", 0, []DeadLetterRefRecord{move})
		require.NoError(t, err)
		require.ErrorIs(t, mustDecode(t, f.applyJournaled(wire)).Err(), ErrInvalidCommand, "a non-durable target")
		wire, err = EncodeDeadLetterRefMoves("/missing", 0, []DeadLetterRefRecord{move})
		require.NoError(t, err)
		require.ErrorIs(t, mustDecode(t, f.applyJournaled(wire)).Err(), ErrQueueNotFound)
		wire, err = EncodeDeadLetterRefMoves(spliceDLQ, f.inc[spliceDLQ]+9, []DeadLetterRefRecord{move})
		require.NoError(t, err)
		require.ErrorIs(t, mustDecode(t, f.applyJournaled(wire)).Err(), ErrQueueIncarnation, "a named stale incarnation")
		require.Equal(t, before, stateImage(t, f.m))
		wire, err = EncodeDeadLetterRefMoves(spliceDLQ, 0, []DeadLetterRefRecord{move})
		require.NoError(t, err)
		require.NoError(t, mustDecode(t, f.applyJournaled(wire)).Err(), "incarnation 0 selects the current queue")
		require.Len(t, f.ready(spliceDLQ), 1)
	})

	t.Run("capacity", func(t *testing.T) {
		f, records, ids := refSetup(t, spliceOpts{}, 2)
		move := func(i int) DeadLetterRefRecord {
			return DeadLetterRefRecord{Move: ids[i], Skip: 21, Prefix: validPrefix(records[i], 80, 1)}
		}
		liveRefs := func() (n int) {
			for _, l := range f.m.state.spanLeases {
				n += l.refs
			}
			return n
		}
		before, refs := stateImage(t, f.m), liveRefs()

		f.m.state.splicedBytes = maxSplicedBytes - 79
		reply := f.moveRefs(spliceDLQ, move(0))
		require.ErrorIs(t, reply.Err(), ErrCapacity, "the replicated 8 MiB cap")
		require.Zero(t, reply.Count)
		f.m.state.splicedBytes = 0
		require.Equal(t, before, stateImage(t, f.m), "a refusal changes nothing")
		require.Equal(t, refs, liveRefs(), "a refusal takes no lease reference")

		f.m.state.splicedBytes = maxSplicedBytes - 80
		require.NoError(t, f.moveRefs(spliceDLQ, move(0)).Err(), "exactly at the cap is accepted")
		require.EqualValues(t, maxSplicedBytes, f.m.state.splicedBytes)
		require.ErrorIs(t, f.moveRefs(spliceDLQ, move(1)).Err(), ErrCapacity)
		f.m.state.splicedBytes = 80

		q := f.m.state.Queues[spliceDLQ]
		last := q.LastMessage
		q.LastMessage = ^MessageID(0)
		require.ErrorIs(t, f.moveRefs(spliceDLQ, move(1)).Err(), ErrIDsExhausted)
		q.LastMessage = last
		require.NoError(t, f.moveRefs(spliceDLQ, move(1)).Err())
	})

	t.Run("message size", func(t *testing.T) {
		f := newSpliceFix(t, spliceOpts{})
		long := "/" + strings.Repeat("t", 200)
		f.declare(long, true)
		f.declare(spliceDLQ, false)
		// A heap message as large as the source's reserve allows.
		size := maxMessageBytes - int(policyReserve(queueName)) - 21
		wire, err := EncodePublishCommand(queueName, f.inc[queueName], rawRecord(size, 300))
		require.NoError(t, err)
		_, err = f.m.ApplyCommitted(wire, false)
		require.NoError(t, err)
		id := f.reject(queueName, 1)[0]
		f.plan(id, spliceDLQ, long)
		before := stateImage(t, f.m)

		// The stored result alone is past the cap.
		wire, err = EncodeDeadLetterRefMoves(spliceDLQ, 0, []DeadLetterRefRecord{{Move: id, Skip: 21, Prefix: bigPrefixSized(60<<10, size)}})
		require.NoError(t, err)
		require.ErrorIs(t, mustDecode(t, f.applyJournaled(wire)).Err(), ErrCapacity)
		// The result fits, but not beside the target's larger policy reserve.
		wire, err = EncodeDeadLetterRefMoves(long, 0, []DeadLetterRefRecord{{Move: id, Skip: 21, Prefix: refPrefix(1, 21, uint64(size), 2)}})
		require.NoError(t, err)
		require.ErrorIs(t, mustDecode(t, f.applyJournaled(wire)).Err(), ErrCapacity)
		require.Equal(t, before, stateImage(t, f.m))
	})
}

// policyReserve is the reserve of a queue declared with spliceFix.declare's policy.
func policyReserve(queue string) uint16 {
	return (&DeadLetterPolicy{Exchange: "dlx-" + queue}).reserve(queue)
}

// bigPrefixSized is a raw header of n bytes advertising a payload of size.
func bigPrefixSized(n, size int) []byte {
	out := bigPrefix(n)
	binary.BigEndian.PutUint64(out[11:19], uint64(size))
	return out
}

// publishRefBatch publishes n raw 4 KiB messages as one batch and dead-letters them all.
func publishRefBatch(f *spliceFix, n int) ([]PublishRecord, []uint64, *spanLease) {
	records := make([]PublishRecord, n)
	bodies := make([][]byte, n)
	for i := range records {
		records[i] = rawRecord(4<<10, uint64(400+i))
		bodies[i] = records[i].stored()
	}
	f.publishBatch(bodies)
	require.Equal(f.t, 1, f.j.retained, "one Retain for the batch")
	ids := f.reject(queueName, n)
	var lease *spanLease
	for _, l := range f.m.state.spanLeases {
		lease = l
	}
	require.EqualValues(f.t, n, lease.refs, "the pending dead letters hold the span")
	return records, ids, lease
}

func (f *spliceFix) moveAllRefs(target string, records []PublishRecord, ids []uint64) {
	f.t.Helper()
	for lo := 0; lo < len(ids); lo += MaxDeadLetterRefBatchMessages {
		var batch []DeadLetterRefRecord
		for i := lo; i < min(lo+MaxDeadLetterRefBatchMessages, len(ids)); i++ {
			batch = append(batch, DeadLetterRefRecord{Move: ids[i], Skip: 21, Prefix: validPrefix(records[i], 100, uint64(i))})
		}
		require.NoError(f.t, f.moveRefs(target, batch...).Err())
	}
}

func TestDeadLetterRefMoveLeaseAccounting(t *testing.T) {
	const n = 64
	for _, hot := range []bool{false, true} {
		for _, release := range []string{"purge", "delete", "ack"} {
			name := map[bool]string{false: "cold", true: "hot"}[hot] + "/" + release
			t.Run(name+"/single", func(t *testing.T) {
				f := newSpliceFix(t, spliceOpts{hot: hot})
				f.declare(spliceDLQ, false)
				records, ids, lease := publishRefBatch(f, n)
				for _, id := range ids {
					f.plan(id, spliceDLQ)
				}
				// Each move shares the span, then the completed source gives its share back.
				f.moveAllRefs(spliceDLQ, records, ids)
				require.EqualValues(t, n, lease.refs)
				require.Zero(t, f.j.released)
				require.Empty(t, f.m.state.DeadLetters)
				require.EqualValues(t, n*100, f.m.state.splicedBytes)
				f.releaseAll(release, spliceDLQ, n)
				require.Equal(t, 1, f.j.released, "exactly one release at the end")
				require.Empty(t, f.m.state.spanLeases)
				require.Zero(t, f.m.state.splicedBytes)
				if hot {
					require.Zero(t, f.cache.bytes)
				}
			})
			t.Run(name+"/fanout", func(t *testing.T) {
				f := newSpliceFix(t, spliceOpts{hot: hot})
				f.declare(spliceDLQ, false)
				f.declare(spliceDLQ2, false)
				records, ids, lease := publishRefBatch(f, n)
				for _, id := range ids {
					f.plan(id, spliceDLQ, spliceDLQ2)
				}
				f.moveAllRefs(spliceDLQ, records, ids)
				require.EqualValues(t, 2*n, lease.refs, "sources stay pending, each target holds its own share")
				require.Len(t, f.m.state.DeadLetters, n)
				f.moveAllRefs(spliceDLQ2, records, ids)
				require.EqualValues(t, 2*n, lease.refs, "each source gives its share back inside its last record")
				require.Empty(t, f.m.state.DeadLetters)
				require.Zero(t, f.j.released)
				f.releaseAll(release, spliceDLQ, n)
				require.EqualValues(t, n, lease.refs)
				require.Zero(t, f.j.released)
				f.releaseAll(release, spliceDLQ2, n)
				require.Equal(t, 1, f.j.released, "exactly one release after the last body")
				require.Empty(t, f.m.state.spanLeases)
				require.Zero(t, f.m.state.splicedBytes)
				require.Zero(t, f.m.state.messages)
				require.Zero(t, f.m.state.coldBytes)
				if hot {
					require.Zero(t, f.cache.bytes)
				}
			})
		}
	}
}

// releaseAll removes the n messages of a queue by purge, delete or one ACK each.
func (f *spliceFix) releaseAll(how, queue string, n int) {
	f.t.Helper()
	switch how {
	case "purge":
		f.purge(queue)
	case "delete":
		require.NoError(f.t, apply(f.t, f.m, QueueCommand{Kind: DeleteQueue, Queue: queue, Incarnation: f.inc[queue]}).Err())
	case "ack":
		session := f.sessions[queue]
		for range n {
			session.Kind, session.Sequence, session.Attempt = ClaimMessage, session.Sequence+1, 0
			claimed := apply(f.t, f.m, session)
			require.NoError(f.t, claimed.Err())
			session.Kind, session.Sequence, session.Attempt = AckMessage, session.Sequence+1, claimed.Result.Delivery.Attempt
			require.NoError(f.t, apply(f.t, f.m, session).Err())
		}
		f.sessions[queue] = session
	}
}

func TestDeadLetterRefCommandBytesBoundedByPrefixes(t *testing.T) {
	f, records, ids := refSetup(t, spliceOpts{}, 8)
	var refs []DeadLetterRefRecord
	var copies []DeadLetterPublishRecord
	sum, bodies := 0, 0
	for i, id := range ids {
		prefix := validPrefix(records[i], 100+i*40, uint64(i))
		refs = append(refs, DeadLetterRefRecord{Move: id, Skip: 21, Prefix: prefix})
		copies = append(copies, DeadLetterPublishRecord{Move: id, Record: PublishRecord{Prefix: prefix, Body: records[i].Body}})
		sum += 16 + len(prefix)
		bodies += len(records[i].Body)
	}
	wire, err := EncodeDeadLetterRefMoves(spliceDLQ, f.inc[spliceDLQ], refs)
	require.NoError(t, err)
	metadata := int(binary.BigEndian.Uint32(wire[1:5]))
	require.LessOrEqual(t, metadata, 64+len(spliceDLQ)+20)
	require.LessOrEqual(t, len(wire), sum+9+metadata)
	require.Equal(t, sum+9+metadata, len(wire), "the body is exactly the records")
	copyWire, err := EncodeDeadLetterPublishBatch(spliceDLQ, f.inc[spliceDLQ], copies)
	require.NoError(t, err)
	require.GreaterOrEqual(t, len(copyWire), bodies)
	require.Less(t, len(wire)*8, len(copyWire), "a by-reference move writes a small fraction of a copy")
	var meta map[string]any
	require.NoError(t, json.Unmarshal(wire[framePrefix:framePrefix+metadata], &meta))
	require.Len(t, meta, 3)
}

func TestSpaceFreeingClassifierRefMoves(t *testing.T) {
	prefix := refPrefix(1, 60, 3, 1)
	move, err := EncodeDeadLetterRefMoves(queueName, 1, []DeadLetterRefRecord{{Move: 1, Skip: 21, Prefix: prefix}})
	require.NoError(t, err)
	require.False(t, IsSpaceFreeingCommand(move), "kind 25 adds journal bytes, so it is not space freeing")
	require.True(t, IsBoundedUnderPressure(move))
	for name, data := range map[string][]byte{
		"nil":           nil,
		"garbage":       []byte("not a command at all"),
		"truncated":     move[:len(move)-2],
		"short":         move[:framePrefix+3],
		"wrong version": append([]byte{assignmentCommandVersion}, move[1:]...),
		"bad frame":     refFrame(t, queueName, 1, nil, nil),
		"bad record":    refFrame(t, queueName, 1, refRecordBytes(0, 21, prefix), nil),
		"other kind":    mustFrame(t, struct{ Kind QueueCommandKind }{MoveDeadLetterRefs + 1}),
	} {
		require.False(t, IsBoundedUnderPressure(data), name)
	}
	record := PublishRecord{Body: []byte("payload")}
	publish, err := EncodePublishCommand(queueName, 1, record)
	require.NoError(t, err)
	ack, err := EncodeCommand(QueueCommand{Kind: AckMessage, Queue: queueName, Incarnation: 1, Session: 1, Sequence: 1, Owner: "o", Attempt: 1})
	require.NoError(t, err)
	copyMove, err := EncodeDeadLetterPublishBatch(queueName, 1, []DeadLetterPublishRecord{{Move: 1, Record: record}})
	require.NoError(t, err)
	update, err := EncodeDeadLetterUpdates([]DeadLetterUpdate{{ID: 1, Completed: "x"}})
	require.NoError(t, err)
	upgrade, err := EncodeUpgradeMachine(MachineVersionRefMove)
	require.NoError(t, err)
	for name, data := range map[string][]byte{"publish": publish, "ack": ack, "copy": copyMove, "update": update, "upgrade": upgrade} {
		require.False(t, IsBoundedUnderPressure(data), name)
	}
	// The prefix test must stop before any decode.
	require.Zero(t, testing.AllocsPerRun(100, func() {
		_ = IsBoundedUnderPressure(copyMove)
		_ = IsBoundedUnderPressure(publish)
	}))
}

func BenchmarkIsBoundedUnderPressureOtherKind(b *testing.B) {
	for name, data := range map[string][]byte{
		"packed publish": func() []byte {
			text := make([]byte, 100<<10)
			for i := range text {
				text[i] = byte(i % 7)
			}
			header := make([]byte, 21)
			header[0] = clusterpayload.PackedEnvelope
			binary.BigEndian.PutUint32(header[3:7], 14)
			binary.BigEndian.PutUint64(header[11:19], uint64(len(text)))
			wire, err := EncodePublishCommand(queueName, 1, PublishRecord{Prefix: header, Body: clusterpayload.Pack(text), Packed: true})
			if err != nil {
				b.Fatal(err)
			}
			return wire
		}(),
		"ack": func() []byte {
			wire, err := EncodeCommand(QueueCommand{Kind: AckMessage, Queue: queueName, Incarnation: 1, Session: 1, Sequence: 1, Owner: "o", Attempt: 1})
			if err != nil {
				b.Fatal(err)
			}
			return wire
		}(),
	} {
		b.Run(name, func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				if IsBoundedUnderPressure(data) {
					b.Fatal("not a move")
				}
			}
		})
	}
}

func BenchmarkIsBoundedUnderPressureRefMove(b *testing.B) {
	wire, err := EncodeDeadLetterRefMoves(queueName, 1, []DeadLetterRefRecord{{Move: 1, Skip: 21, Prefix: refPrefix(1, 500, 3, 1)}})
	if err != nil {
		b.Fatal(err)
	}
	b.ReportAllocs()
	for b.Loop() {
		if !IsBoundedUnderPressure(wire) {
			b.Fatal("a move")
		}
	}
}

// The 8 MiB cap counts what a move adds net of what its completion gives
// back: the last destination of a spliced source releases the source's own
// prefix, so a second-generation move that does not grow the total is not
// capacity-bound.
func TestDeadLetterRefMoveSplicedCapCountsNetChange(t *testing.T) {
	const first, second, third = "/net-1", "/net-2", "/net-3"
	setup := func(t *testing.T) (*spliceFix, PublishRecord, uint64) {
		f := newSpliceFix(t, spliceOpts{})
		f.declare(first, true)
		f.declare(second, false)
		f.declare(third, false)
		record := rawRecord(4<<10, 77)
		f.publish(record)
		id := f.reject(queueName, 1)[0]
		f.plan(id, first)
		require.NoError(t, f.moveRefs(first, DeadLetterRefRecord{Move: id, Skip: 21, Prefix: validPrefix(record, 80, 1)}).Err())
		require.EqualValues(t, 80, f.m.state.splicedBytes)
		return f, record, f.reject(first, 1)[0]
	}
	spliced := func(m *Machine) (sum uint64) {
		for _, q := range m.state.Queues {
			for _, message := range q.Ready {
				sum += uint64(message.Spliced)
			}
		}
		for _, entry := range m.state.DeadLetters {
			sum += uint64(entry.Message.Spliced)
		}
		return sum
	}

	t.Run("a last-destination move that does not grow the total is accepted at the cap", func(t *testing.T) {
		for name, prefix := range map[string]int{"equal": 80, "shrinking": 21, "growing within the release": 79} {
			f, record, id := setup(t)
			f.plan(id, second)
			// Skipping the whole 80 byte first-generation header leaves a payload of the original size.
			pad := maxSplicedBytes - f.m.state.splicedBytes
			f.m.state.splicedBytes += pad
			reply := f.moveRefs(second, DeadLetterRefRecord{Move: id, Skip: 80, Prefix: validPrefix(record, prefix, 2)})
			require.NoError(t, reply.Err(), name)
			require.EqualValues(t, 1, reply.Count, name)
			f.m.state.splicedBytes -= pad
			require.EqualValues(t, prefix, f.m.state.splicedBytes, name)
			require.Equal(t, spliced(f.m), f.m.state.splicedBytes, name)
			restored, _ := restoreFrom(t, f)
			require.Equal(t, f.m.state.splicedBytes, restored.state.splicedBytes, name)
			require.Equal(t, deliveredAll(t, f.m), deliveredAll(t, restored), name)
		}
	})

	t.Run("a move that would grow the total past the cap is refused", func(t *testing.T) {
		f, record, id := setup(t)
		f.plan(id, second)
		pad := maxSplicedBytes - f.m.state.splicedBytes
		f.m.state.splicedBytes += pad
		before := stateImage(t, f.m)
		// 81 added, 80 released: net +1 over the cap.
		reply := f.moveRefs(second, DeadLetterRefRecord{Move: id, Skip: 80, Prefix: validPrefix(record, 81, 2)})
		require.ErrorIs(t, reply.Err(), ErrCapacity)
		require.Equal(t, before, stateImage(t, f.m))
	})

	t.Run("a move that leaves the source pending for another destination gets no credit", func(t *testing.T) {
		f, record, id := setup(t)
		f.plan(id, second, third)
		pad := maxSplicedBytes - f.m.state.splicedBytes
		f.m.state.splicedBytes += pad
		reply := f.moveRefs(second, DeadLetterRefRecord{Move: id, Skip: 80, Prefix: validPrefix(record, 21, 2)})
		require.ErrorIs(t, reply.Err(), ErrCapacity)
	})

	t.Run("a first-generation move at the cap is refused", func(t *testing.T) {
		f, records, ids := refSetup(t, spliceOpts{}, 1)
		f.m.state.splicedBytes = maxSplicedBytes
		reply := f.moveRefs(spliceDLQ, DeadLetterRefRecord{Move: ids[0], Skip: 21, Prefix: validPrefix(records[0], 21, 1)})
		require.ErrorIs(t, reply.Err(), ErrCapacity)
	})
}
