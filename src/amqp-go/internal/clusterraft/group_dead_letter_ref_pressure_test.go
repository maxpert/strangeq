package clusterraft

import (
	"bytes"
	"context"
	"encoding/binary"
	"fmt"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/maxpert/amqp-go/internal/clusterqueue"
	"github.com/stretchr/testify/require"
)

const (
	refPressureEnvelope = 64 << 10
	refPressureHeader   = 21 // kind, exLen, rkLen, hdrLen[4], 14 byte content header
	// The pressure thresholds for the two quotas below, from
	// TestBoundedCeilingThresholds, so no assertion reads them from the code
	// under test.
	refPressureCeiling1GiB, refPressureRefusal1GiB     = 912 << 20, 928 << 20
	refPressureCeiling128MiB, refPressureRefusal128MiB = 64 << 20, 80 << 20
	refPressureBatch                                   = 15 // 16 x 64 KiB would exceed MaxPublishBatchBytes with the length words
	refPressureMaxFills                                = 1300
)

// refPressureMachine is the queue machine with the two hooks the server's
// ClusterMachine provides: the space-freeing deny-list and the bounded
// classifier.
type refPressureMachine struct{ *clusterqueue.Machine }

func (refPressureMachine) AddsNoBody(data []byte) bool {
	return clusterqueue.IsSpaceFreeingCommand(data)
}

func (refPressureMachine) BoundedUnderPressure(data []byte) bool {
	return clusterqueue.IsBoundedUnderPressure(data)
}

// refPressureEnvelopeFor is message i as the broker stores it: a raw cluster
// envelope of size bytes with no exchange or routing key and a bare content
// header.
func refPressureEnvelopeFor(i uint64, size int) []byte {
	out := make([]byte, size)
	out[0] = 1
	binary.BigEndian.PutUint32(out[3:7], 14)
	binary.BigEndian.PutUint16(out[7:9], 60)
	binary.BigEndian.PutUint64(out[11:19], uint64(size-refPressureHeader))
	payload := out[refPressureHeader:]
	binary.BigEndian.PutUint64(payload, i)
	for j := 8; j < len(payload); j++ {
		payload[j] = byte('a' + i%26)
	}
	return out
}

// refPressurePrefix is the dead-letter header for message i: a 120 byte
// exchange and a 150 byte routing key, about what x-death properties cost.
func refPressurePrefix(i uint64, size int) []byte {
	const exLen, rkLen = 120, 150
	out := make([]byte, 0, 7+exLen+rkLen+14)
	out = append(out, 1, exLen, rkLen, 0, 0, 0, 14)
	out = append(out, strings.Repeat("x", exLen)...)
	out = append(out, fmt.Sprintf("%0*d", rkLen, i)...)
	out = binary.BigEndian.AppendUint16(out, 60)
	out = binary.BigEndian.AppendUint16(out, 0)
	out = binary.BigEndian.AppendUint64(out, uint64(size-refPressureHeader))
	return binary.BigEndian.AppendUint16(out, 0)
}

func (r *boundedRecorder) countGrants() int {
	var n int
	for _, e := range r.snapshot() {
		if e.kind == 'g' {
			n++
		}
	}
	return n
}

func proposeWire(t *testing.T, ctx context.Context, group *Group, data []byte) clusterqueue.QueueResponse {
	t.Helper()
	body, err := group.Propose(ctx, data)
	require.NoError(t, err)
	reply, err := clusterqueue.DecodeResponse(body)
	require.NoError(t, err)
	return reply
}

// refPressureRig is a queue machine on one group with a source queue that
// dead-letters into dlq, both with one consumer session.
type refPressureRig struct {
	t                *testing.T
	ctx              context.Context
	group            *Group
	src, dlq         clusterqueue.QueueID
	srcSess, dlqSess clusterqueue.QueueCommand
	srcSeq, dlqSeq   uint64
	published        uint64
	size             int
}

func newRefPressureRig(t *testing.T, ctx context.Context, group *Group, size int) *refPressureRig {
	r := &refPressureRig{t: t, ctx: ctx, group: group, size: size}
	r.propose(clusterqueue.QueueCommand{Kind: clusterqueue.UpgradeMachine, MachineVersion: clusterqueue.MachineVersionRefMove})
	spec := clusterqueue.QueueSpec{Durable: true}
	r.dlq = r.propose(clusterqueue.QueueCommand{Kind: clusterqueue.DeclareQueue, Queue: "dlq", QueueSpec: spec}).Queue.Incarnation
	spec.DeadLetter = &clusterqueue.DeadLetterPolicy{Exchange: "dlx"}
	r.src = r.propose(clusterqueue.QueueCommand{Kind: clusterqueue.DeclareQueue, Queue: "src", QueueSpec: spec}).Queue.Incarnation
	open := func(queue string, inc clusterqueue.QueueID) clusterqueue.QueueCommand {
		c := clusterqueue.QueueCommand{Queue: queue, Incarnation: inc, Session: 1, Owner: "c"}
		o := c
		o.Kind, o.Prefetch, o.Consumer, o.Deadline = clusterqueue.OpenQueueSession, 64, true, time.Now().Add(time.Hour).UnixNano()
		r.propose(o)
		return c
	}
	r.srcSess, r.dlqSess = open("src", r.src), open("dlq", r.dlq)
	return r
}

func (r *refPressureRig) propose(c clusterqueue.QueueCommand) clusterqueue.QueueResponse {
	r.t.Helper()
	data, err := clusterqueue.EncodeCommand(c)
	require.NoError(r.t, err)
	return proposeWire(r.t, r.ctx, r.group, data)
}

// publish adds one batch of n envelopes to src.
func (r *refPressureRig) publish(n int) {
	r.t.Helper()
	bodies := make([][]byte, n)
	for i := range bodies {
		r.published++
		bodies[i] = refPressureEnvelopeFor(r.published, r.size)
	}
	wire, err := clusterqueue.EncodePublishBatch("src", r.src, bodies)
	require.NoError(r.t, err)
	require.NoError(r.t, proposeWire(r.t, r.ctx, r.group, wire).Err())
}

func (r *refPressureRig) claim(sess clusterqueue.QueueCommand, seq *uint64) clusterqueue.QueueResponse {
	r.t.Helper()
	*seq++
	sess.Kind, sess.Sequence, sess.ClaimLimit, sess.ClaimBytes = clusterqueue.ClaimBatch, *seq, clusterqueue.MaxClaimBatchMessages, clusterqueue.MaxClaimBatchBytes
	reply := r.propose(sess)
	require.NotZero(r.t, reply.Count, "claim on %s: code %q", sess.Queue, reply.Code)
	return reply
}

func (r *refPressureRig) settle(sess clusterqueue.QueueCommand, seq *uint64, kind clusterqueue.QueueCommandKind, claimed clusterqueue.QueueResponse) {
	r.t.Helper()
	*seq++
	sess.Kind, sess.Sequence, sess.Settlement = clusterqueue.SettleBatch, *seq, kind
	if kind == clusterqueue.DropMessage {
		sess.RejectedAt = time.Now().UnixNano()
	}
	for _, d := range claimed.Deliveries {
		sess.Attempts = append(sess.Attempts, d.Attempt)
	}
	reply := r.propose(sess)
	require.NoError(r.t, reply.Err())
	require.EqualValues(r.t, len(sess.Attempts), reply.Count)
}

// deadLetterAll rejects everything in src, then plans each pending dead
// letter for dlq. All of it is space-freeing, so a journal under pressure
// still takes it. Dead letter IDs follow publish order.
func (r *refPressureRig) deadLetterAll() {
	r.t.Helper()
	for dropped := uint64(0); dropped < r.published; {
		reply := r.claim(r.srcSess, &r.srcSeq)
		r.settle(r.srcSess, &r.srcSeq, clusterqueue.DropMessage, reply)
		dropped += reply.Count
	}
	for lo := uint64(1); lo <= r.published; lo += clusterqueue.MaxDeadLetterUpdateBatch {
		var updates []clusterqueue.DeadLetterUpdate
		for id := lo; id < lo+clusterqueue.MaxDeadLetterUpdateBatch && id <= r.published; id++ {
			updates = append(updates, clusterqueue.DeadLetterUpdate{ID: id, Plan: []string{"dlq"}})
		}
		wire, err := clusterqueue.EncodeDeadLetterUpdates(updates)
		require.NoError(r.t, err)
		require.Equal(r.t, ^uint64(0)>>(64-len(updates)), proposeWire(r.t, r.ctx, r.group, wire).DeadLetterApplied)
	}
}

// moveWire is the by-reference move of pending dead letters [lo, hi] and the
// bytes of its records.
func (r *refPressureRig) moveWire(lo, hi uint64) ([]byte, int64) {
	r.t.Helper()
	var records []clusterqueue.DeadLetterRefRecord
	var budget int64
	for id := lo; id <= hi; id++ {
		record := clusterqueue.DeadLetterRefRecord{Move: id, Skip: refPressureHeader, Prefix: refPressurePrefix(id, r.size)}
		records = append(records, record)
		budget += int64(record.WireBytes())
	}
	wire, err := clusterqueue.EncodeDeadLetterRefMoves("dlq", r.dlq, records)
	require.NoError(r.t, err)
	return wire, budget
}

// At the serving extent size and a 1 GiB quota, by-reference moves are the
// only way pending dead letters can leave a journal under pressure. They are
// admitted against the bounded ceiling C, never take the journal to the
// follower refusal line F, and once the DLQ is acked the extents come back.
func TestDeadLetterRefMovesReclaimUnderPressure(t *testing.T) {
	env := newLivenessEnv(t, false)
	group := env.open(31, refPressureMachine{&clusterqueue.Machine{}}, true)
	q := env.store.quota
	ceiling, f := int64(refPressureCeiling1GiB), int64(refPressureRefusal1GiB)
	require.Equal(t, ceiling, boundedCeiling(q))
	require.Equal(t, f, q.limit-journalFrameHeadroom(q)-journalQuotaReserve(q.limit)/2)
	_, clear := journalAlarmThresholds(q.limit, q.streams)

	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Minute)
	defer cancel()
	rig := newRefPressureRig(t, ctx, group, refPressureEnvelope)

	// Fill src until the journal is under pressure.
	for fills := 0; !q.underPressure(); fills++ {
		require.Less(t, fills, refPressureMaxFills, "no pressure: %s", env.diagnostics())
		rig.publish(refPressureBatch)
	}
	published := rig.published
	atPressure, extentsAtPressure := env.used(), env.extentCount()
	require.NoError(t, waitTestLocalWrites(ctx, group))
	rig.deadLetterAll()
	require.NoError(t, waitTestLocalWrites(ctx, group))
	require.True(t, q.underPressure(), "the drops must not have ended the pressure: %s", env.diagnostics())
	atMoves := env.used()

	// A copying move needs body bytes and is refused.
	var copies []clusterqueue.DeadLetterPublishRecord
	for i := range 16 {
		copies = append(copies, clusterqueue.DeadLetterPublishRecord{Move: uint64(i + 1),
			Record: clusterqueue.PublishRecord{Body: refPressureEnvelopeFor(uint64(i+1), refPressureEnvelope)}})
	}
	copyWire, err := clusterqueue.EncodeDeadLetterPublishBatch("dlq", rig.dlq, copies)
	require.NoError(t, err)
	_, err = group.Propose(ctx, copyWire)
	require.ErrorIs(t, err, ErrQuotaPressure)
	require.ErrorIs(t, err, ErrBusy)

	// Move every pending dead letter by reference, 32 at a time.
	var rec boundedRecorder
	q.boundedTrace = rec.record
	maxUsed, moves, moveBytes, maxGrowth := env.used(), 0, int64(0), int64(0)
	for lo := uint64(1); lo <= published; lo += clusterqueue.MaxDeadLetterRefBatchMessages {
		hi := min(lo+clusterqueue.MaxDeadLetterRefBatchMessages-1, published)
		wire, budget := rig.moveWire(lo, hi)
		before := journalEnd(group)
		reply := proposeWire(t, ctx, group, wire)
		require.NoError(t, reply.Err())
		require.EqualValues(t, hi-lo+1, reply.Count)
		require.Equal(t, ^uint64(0)>>(64-(hi-lo+1)), reply.DeadLetterApplied)
		growth := journalEnd(group) - before
		require.LessOrEqual(t, growth, budget+4<<10, "move %d grew the journal by more than its prefixes", moves)
		maxGrowth, moveBytes, moves = max(maxGrowth, growth), moveBytes+growth, moves+1
		used := env.used()
		maxUsed = max(maxUsed, used)
		require.LessOrEqual(t, used, ceiling+4*mib, "used after move %d", moves)
		require.Less(t, used, f, "the journal reached the follower refusal line")
	}
	q.boundedTrace = nil
	require.Equal(t, moves, rec.countGrants(), "every move was charged against C")
	for _, e := range rec.snapshot() {
		require.NotEqual(t, byte('x'), e.kind, "a move was refused at used %d", e.used)
		if e.kind == 'g' {
			require.LessOrEqual(t, e.used+e.bounded+e.size, ceiling, "a grant went past C")
		}
	}
	require.NoError(t, waitTestLocalWrites(ctx, group))

	// The DLQ messages are the sources' bytes under the new headers.
	var acked uint64
	for acked < published {
		reply := rig.claim(rig.dlqSess, &rig.dlqSeq)
		for i, d := range reply.Deliveries {
			id := acked + uint64(i) + 1
			want := append(refPressurePrefix(id, refPressureEnvelope), refPressureEnvelopeFor(id, refPressureEnvelope)[refPressureHeader:]...)
			require.True(t, bytes.Equal(want, d.Body), "dlq message %d differs from prefix + payload", id)
		}
		rig.settle(rig.dlqSess, &rig.dlqSeq, clusterqueue.AckMessage, reply)
		acked += reply.Count
	}
	require.Equal(t, published, acked)
	afterAcks := env.used()

	// Nothing but ticks and renewals now. The acks must free the extents.
	renew := rig.dlqSess
	renew.Kind = clusterqueue.RenewQueueSession
	var step int
	env.driveUntil(2*time.Minute, func() {
		livenessTick(t, group)
		step++
		renew.Deadline = time.Now().Add(time.Hour + time.Duration(step)*time.Second).UnixNano()
		rig.propose(renew)
	}, func() bool { return !q.underPressure() && env.used() < clear && env.extentCount() < extentsAtPressure })
	extentsAfter := env.extentCount()
	require.Less(t, extentsAfter, extentsAtPressure, "extents were reclaimed")
	rig.publish(2)

	t.Logf("%d messages, %d moves; C %d MiB, F %d MiB, clear %d MiB", published, moves, ceiling>>20, f>>20, clear>>20)
	t.Logf("used: at pressure %d MiB, before moves %d MiB, max during moves %d MiB, after acks %d MiB, final %d MiB",
		atPressure>>20, atMoves>>20, maxUsed>>20, afterAcks>>20, env.used()>>20)
	t.Logf("moves grew the journal by %d bytes in total, at most %d per command", moveBytes, maxGrowth)
	t.Logf("extents: %d at pressure, %d after reclaim", extentsAtPressure, extentsAfter)
}

// The moves above need a few MiB, far short of C. Here the quota's room above
// the pressure line is spent first, so the journal has to refuse moves at C and
// never go past it, while commands that free space still commit.
func TestDeadLetterRefMovesStopAtCeiling(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 120*time.Second)
	defer cancel()
	dir := t.TempDir()
	node, err := openSegmentedGroupNode(dir, true, false, 4<<20, 128*mib, nil, journalSegmentHooks{})
	require.NoError(t, err)
	t.Cleanup(func() { _ = node.close() })
	group := openRefGroup(t, node, Config{
		ID: 1, GroupID: 11, Dir: filepath.Join(dir, "group"), Peers: []uint64{1}, Machine: refPressureMachine{&clusterqueue.Machine{}},
		TickInterval: -1, SnapshotEntries: 1 << 40, SnapshotBytes: 1 << 40,
	})
	q := group.groupQuota()
	ceiling, f := int64(refPressureCeiling128MiB), int64(refPressureRefusal128MiB)
	require.Equal(t, ceiling, boundedCeiling(q))
	require.Equal(t, f, q.limit-journalFrameHeadroom(q)-journalQuotaReserve(q.limit)/2)

	rig := newRefPressureRig(t, ctx, group, 4<<10)
	for range 30 {
		rig.publish(64)
	}
	rig.deadLetterAll()
	// A reservation raises used without bytes any maintenance could give back.
	require.NoError(t, q.reserve(ceiling-30<<10-q.usedBytes()))
	require.True(t, q.underPressure())

	var rec boundedRecorder
	q.boundedTrace = rec.record
	startUsed, startEnd := q.usedBytes(), journalEnd(group)
	var admitted int
	var refusal error
	for lo := uint64(1); lo <= rig.published; lo += clusterqueue.MaxDeadLetterRefBatchMessages {
		wire, _ := rig.moveWire(lo, min(lo+clusterqueue.MaxDeadLetterRefBatchMessages-1, rig.published))
		if _, refusal = group.Propose(ctx, wire); refusal != nil {
			break
		}
		admitted++
		require.LessOrEqual(t, startUsed+journalEnd(group)-startEnd, ceiling, "an admitted move took the journal past C")
		require.LessOrEqual(t, q.usedBytes(), ceiling+4*mib)
	}
	q.boundedTrace = nil
	require.ErrorIs(t, refusal, ErrQuotaPressure, "moves stop at C, after %d admitted", admitted)
	require.NotZero(t, admitted)
	require.Zero(t, q.boundedBytes())
	events := rec.snapshot()
	require.Equal(t, byte('x'), events[len(events)-1].kind)
	for _, e := range events {
		switch e.kind {
		case 'g':
			require.LessOrEqual(t, e.used+e.bounded+e.size, ceiling)
		case 'x':
			require.Greater(t, e.used+e.bounded+e.size, ceiling)
		}
	}
	require.Less(t, q.usedBytes(), f)

	claimed := rig.claim(rig.dlqSess, &rig.dlqSeq)
	rig.settle(rig.dlqSess, &rig.dlqSeq, clusterqueue.AckMessage, claimed)
	t.Logf("%d moves admitted, then refused; used is %d bytes above C (index files)", admitted, q.usedBytes()-ceiling)
}
