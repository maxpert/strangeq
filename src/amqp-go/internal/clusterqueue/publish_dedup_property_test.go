package clusterqueue

import (
	"bytes"
	"fmt"
	"math/bits"
	"math/rand/v2"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

// The property test drives a model of the gateway (one enqueuer per channel,
// fresh sequences per attempt, a fence after every uncertain attempt) against
// two replicas of one shard machine. Faults come per attempt: applied and
// lost, lost before apply and replayed late, busy, a capacity refusal at record
// k. Fences are lost and retried too. Between them the model ticks
// ExpireSessions with clocks that jump either way, steps gateway clocks back
// and forth (so T is not monotone per channel), restores snapshots, upgrades
// 3 to 4 mid-stream, floods the enqueuer table to its cap, and sends keyed
// dead-letter copies and lends with resends.
//
// Invariants, checked as they can be observed:
//
//	I1 every record the gateway acked is stored exactly once
//	I2 no record is stored twice
//	I3 a sequence a fence reported not stored is never stored later
//	I4 a fence answers unknown only after the cap, the horizon (at the fence for
//	   an absent record, at the record's creation for a present one) or
//	   version < 4 (an unresolved nack also follows a spent resolve budget or
//	   three fences)
//	I5 the replicas stay byte-identical after every step and cycle
//	I6 a dead letter is held at most once per key while its key is kept
//	I7 no record expires within 36 ticks of its last use
//
// A late copy of a command lands within dedupLateTicks ticks of being sent: the
// peer auth window, the handler bound and clock skew add up to about 38 s, and
// ticks come at most every 5 s from each of at most four voters, so 32 ticks fit
// in that time. Wall clocks never decide anything, so the deadline of
// ExpireSessions is random.
const (
	dedupLateTicks  = 32
	dedupFenceTicks = 40
	dedupFenceTries = 5
	dedupMaxFences  = 3
	dedupDLQ        = borrowDLQ
	dedupSources    = 2
	dedupIDs        = 12
)

// dedupPropStats counts what the runs exercised. Every field must end nonzero,
// so a generator that stops reaching a path fails instead of passing vacuously.
type dedupPropStats struct {
	attempts, singles, batches                int
	pass, busy, capacity, loseReply, loseOnly int
	fences, fencesLost, lateFences            int
	fenceStoredAll, fenceStoredPrefix         int
	fenceStoredNone, resubmits                int
	acked, ackedAfterFence                    int
	unresolvedBudget, unresolvedFences        int
	unresolvedHorizon, unresolvedCap          int
	unresolvedVersion, expiredThenFenced      int
	unresolvedRecord, recordHorizonSaves      int
	probeUpgradeCopy, probeUpgradeFence       int
	probeCapFence, probeOpen                  int
	lateCopies, lateBlocked, lateReplays      int
	lateReplayDeduped, lateStoredUnresolved   int
	sweeps, droppedRecords, horizonRaised     int
	pressuredSweeps, backwardClocks           int
	gatewaySteps, gatewayStepsBack            int
	forwardJumps, untrackedAtCap, floods      int
	delayedFences                             int
	upgrades, taggedBeforeUpgrade             int
	cycles, cyclesFresh, cyclesWithRecords    int
	cyclesWithCopyKeys, healthChecks          int
	copies, copiesDeduped, copyHeldByLoan     int
	copyRestoredAfterExpiry, copyRefusedV3    int
	lends, lendsStored, lendsReleased         int
	lendsDeduped, clears, keysExpired         int
}

func (s *dedupPropStats) requireAllNonzero(t *testing.T) {
	t.Helper()
	v := reflect.ValueOf(*s)
	for i := range v.NumField() {
		require.NotZero(t, v.Field(i).Int(), "stat %s never fired", v.Type().Field(i).Name)
	}
}

type dedupChannel struct {
	id   EnqueuerID
	next uint64
	skew int64
	call *dedupCall
}

type dedupAttempt struct {
	applied    bool
	tag        PublishTag
	msgs       []int
	bodies     []string
	unresolved bool
}

type dedupCall struct {
	ch          *dedupChannel
	todo        []int
	resolutions int
	pending     *dedupAttempt
	tries       int
	since       uint64
}

type lateKind uint8

const (
	lateCopy lateKind = iota
	lateFence
	lateReplay
)

type lateOp struct {
	kind lateKind
	att  *dedupAttempt
	wire []byte
	by   uint64
}

type dedupOutcome uint8

const (
	outAcked dedupOutcome = iota + 1
	outUnresolved
)

type dedupCopyKey struct{ source, id uint64 }

type dedupKeyStamp struct {
	key  dedupCopyKey
	tick uint64
}

// dedupCopies mirrors the destination's copy keys, loans and outbox.
type dedupCopies struct {
	keys          []dedupKeyStamp
	live, waiting map[dedupCopyKey]bool
	gens          map[dedupCopyKey]int
}

func (c *dedupCopies) kept(k dedupCopyKey) bool {
	return slices.ContainsFunc(c.keys, func(s dedupKeyStamp) bool { return s.key == k })
}

func (c *dedupCopies) has(k dedupCopyKey) bool { return c.kept(k) || c.live[k] || c.waiting[k] }

type dedupRun struct {
	t       *testing.T
	seed    uint64
	rng     *rand.Rand
	st      *dedupPropStats
	step    int
	ref     *Machine
	cyc     *Machine
	inc     QueueID
	dlqInc  QueueID
	now     int64
	clock   int64
	tick    uint64
	chans   []*dedupChannel
	late    []lateOp
	hot     int
	flooded bool
	fills   uint64
	delays  int
	forced  [2]int // the next attempt and fence roll, or -1
	keep    bool   // a lost attempt always leaves a late copy

	nextMsg     int
	tries       map[int]int
	byBody      map[string]int
	byMsg       map[int]int
	storedTotal int
	seen        int
	notStored   map[string]bool
	outcomes    map[int]dedupOutcome
	lastUse     map[EnqueuerID]uint64
	expired     map[EnqueuerID]bool
	born        map[EnqueuerID]int64
	copies      dedupCopies
}

func newDedupRun(t *testing.T, seed uint64, start uint8, st *dedupPropStats) *dedupRun {
	t.Helper()
	r := &dedupRun{t: t, seed: seed, rng: rand.New(rand.NewPCG(seed, seed*13+5)), st: st, now: 1_000_000, clock: 1_000,
		tries: map[int]int{}, byBody: map[string]int{}, byMsg: map[int]int{}, notStored: map[string]bool{},
		outcomes: map[int]dedupOutcome{}, lastUse: map[EnqueuerID]uint64{}, expired: map[EnqueuerID]bool{},
		born: map[EnqueuerID]int64{}, ref: &Machine{}, cyc: &Machine{}, forced: [2]int{-1, -1}}
	r.copies = dedupCopies{live: map[dedupCopyKey]bool{}, waiting: map[dedupCopyKey]bool{},
		gens: map[dedupCopyKey]int{}}
	for i, m := range []*Machine{r.ref, r.cyc} {
		inc := apply(t, m, QueueCommand{Kind: DeclareQueue, Queue: queueName}).Queue.Incarnation
		dlq := apply(t, m, QueueCommand{Kind: DeclareQueue, Queue: dedupDLQ, QueueSpec: QueueSpec{Durable: true}}).Queue.Incarnation
		toVersion(t, m, start)
		if i == 0 {
			r.inc, r.dlqInc = inc, dlq
		}
		require.Equal(t, r.inc, inc)
		require.Equal(t, r.dlqInc, dlq)
	}
	return r
}

func (r *dedupRun) version() uint8 { return r.ref.state.Version }

// send applies wire to both replicas and requires the same reply bytes.
func (r *dedupRun) send(wire []byte) QueueResponse {
	r.t.Helper()
	want := r.ref.Apply(wire)
	got := r.cyc.Apply(wire)
	if !bytes.Equal(want, got) {
		require.Equal(r.t, want, got, "replicas answered differently at step %d", r.step)
	}
	r.scan()
	return mustDecode(r.t, want)
}

// sendCapped is send with room for only k more messages on both replicas, so a
// publish refuses its record k with ErrCapacity.
func (r *dedupRun) sendCapped(wire []byte, k int) QueueResponse {
	r.t.Helper()
	var replies [2][]byte
	for i, m := range []*Machine{r.ref, r.cyc} {
		real, limit := m.state.messages, m.state.messageCap()-uint64(k)
		m.state.messages = limit
		replies[i] = m.Apply(wire)
		m.state.messages = real + (m.state.messages - limit)
	}
	require.Equal(r.t, replies[0], replies[1], "replicas answered differently at step %d", r.step)
	r.scan()
	return mustDecode(r.t, replies[0])
}

func dedupMsgOf(body string) int {
	id, _, _ := strings.Cut(body[1:], "/")
	n, err := strconv.Atoi(id)
	if err != nil {
		panic(err)
	}
	return n
}

// scan reads the messages the reference stored since the last call and checks I2 and I3.
func (r *dedupRun) scan() {
	q := r.ref.state.Queues[queueName]
	for ; r.seen < len(q.Ready); r.seen++ {
		body := string(q.Ready[r.seen].Body)
		id := dedupMsgOf(body)
		r.byBody[body]++
		r.byMsg[id]++
		r.storedTotal++
		if r.byBody[body] != 1 || r.byMsg[id] != 1 {
			r.t.Fatalf("I2: %s stored %d times, message %d stored %d times (seed %d, step %d)",
				body, r.byBody[body], id, r.byMsg[id], r.seed, r.step)
		}
		if r.notStored[body] {
			r.t.Fatalf("I3: %s was reported not stored by a fence and then stored (seed %d, step %d)", body, r.seed, r.step)
		}
	}
}

func (r *dedupRun) gwTime(ch *dedupChannel) int64 { return r.now + ch.skew }

func (r *dedupRun) newChannel() *dedupChannel {
	ch := &dedupChannel{id: EnqueuerID{r.rng.Uint64() | 1, r.rng.Uint64()}}
	switch r.rng.IntN(8) {
	case 0:
		ch.skew = int64(r.rng.IntN(5000))
	case 1:
		ch.skew = -int64(r.rng.IntN(500_000))
	default:
		ch.skew = int64(r.rng.IntN(20)) - 10
	}
	r.chans = append(r.chans, ch)
	return ch
}

// sendAs is send for a command of enqueuer id. When the command creates the
// enqueuer's record, the model notes the horizon it was created at.
func (r *dedupRun) sendAs(id EnqueuerID, wire []byte, capAt int) QueueResponse {
	r.t.Helper()
	_, present := r.ref.state.enqueuers[id]
	horizon := r.ref.state.DedupHorizon
	var resp QueueResponse
	if capAt >= 0 {
		resp = r.sendCapped(wire, capAt)
	} else {
		resp = r.send(wire)
	}
	if _, now := r.ref.state.enqueuers[id]; now && !present {
		r.born[id] = horizon
	}
	return resp
}

// touch records the use of an enqueuer by a command that stored or accepted
// something, for I7.
func (r *dedupRun) touch(id EnqueuerID, used bool) {
	if !used || r.version() < MachineVersionPublishDedup {
		return
	}
	if _, ok := r.ref.state.enqueuers[id]; ok {
		r.lastUse[id] = r.tick
		delete(r.expired, id)
	}
}

func (r *dedupRun) startCall(ch *dedupChannel) {
	n := 1
	if r.rng.IntN(100) >= 35 {
		n = 2 + r.rng.IntN(MaxPublishBatchMessages-1)
	}
	c := &dedupCall{ch: ch}
	for range n {
		r.nextMsg++
		c.todo = append(c.todo, r.nextMsg)
	}
	ch.call = c
	r.advance(c)
}

func (r *dedupRun) advance(c *dedupCall) {
	if c.pending != nil {
		r.fenceTry(c)
	} else {
		r.attempt(c)
	}
	if len(c.todo) == 0 && c.pending == nil {
		c.ch.call = nil
	}
}

func (r *dedupRun) ack(c *dedupCall, ids []int, afterFence bool) {
	for _, id := range ids {
		if r.byMsg[id] != 1 {
			r.t.Fatalf("I1: message %d acked but stored %d times (seed %d, step %d)", id, r.byMsg[id], r.seed, r.step)
		}
		r.outcomes[id] = outAcked
		r.st.acked++
		if afterFence {
			r.st.ackedAfterFence++
		}
	}
	c.todo = c.todo[len(ids):]
}

// unresolve nacks what is left of the call without a fence answer. The messages
// may or may not be stored, but they are never resubmitted.
func (r *dedupRun) unresolve(c *dedupCall) {
	for _, id := range c.todo {
		r.outcomes[id] = outUnresolved
	}
	c.pending.unresolved = true
	c.todo, c.pending = nil, nil
}

func (r *dedupRun) attempt(c *dedupCall) {
	ch, n := c.ch, len(c.todo)
	r.st.attempts++
	tag := PublishTag{ID: ch.id, Seq: ch.next + 1, T: r.gwTime(ch)}
	ch.next += uint64(n)
	att := &dedupAttempt{tag: tag, msgs: slices.Clone(c.todo)}
	records := make([]PublishRecord, n)
	for i, id := range att.msgs {
		r.tries[id]++
		body := fmt.Sprintf("m%d/a%d", id, r.tries[id])
		att.bodies = append(att.bodies, body)
		records[i].Body = []byte(body)
	}
	var wire []byte
	var err error
	if n == 1 {
		r.st.singles++
		wire, err = EncodeTaggedPublishCommand(queueName, r.inc, records[0], tag)
	} else {
		r.st.batches++
		wire, err = EncodeTaggedPublishBatchRecords(queueName, r.inc, records, tag)
	}
	require.NoError(r.t, err)
	if r.version() < MachineVersionPublishDedup {
		r.st.taggedBeforeUpgrade++
	}
	if _, known := r.ref.state.enqueuers[ch.id]; !known && r.version() >= MachineVersionPublishDedup &&
		len(r.ref.state.enqueuers) >= maxEnqueuers {
		r.st.untrackedAtCap++
	}

	capAt := -1
	if r.rng.IntN(100) < 12 {
		capAt = r.rng.IntN(n)
	}
	var resp QueueResponse
	run := func() {
		before := r.storedTotal
		resp = r.sendAs(ch.id, wire, capAt)
		if capAt >= 0 && r.storedTotal-before != capAt {
			r.t.Fatalf("a capacity refusal at record %d stored %d (seed %d, step %d)", capAt, r.storedTotal-before, r.seed, r.step)
		}
		att.applied = r.storedTotal > before
		r.touch(ch.id, att.applied || resp.Count > 0 || n == 1 && resp.Code == "")
	}
	stored := func() int {
		switch resp.Code {
		case "":
			require.True(r.t, n == 1 || resp.Count == uint64(n), "a full batch counts every record")
			return n
		case errorsToCode[ErrCapacity]:
			if n == 1 {
				return 0
			}
			return int(resp.Count)
		}
		r.t.Fatalf("a fresh sequence was refused with %q (seed %d, step %d)", resp.Code, r.seed, r.step)
		return 0
	}

	roll := r.rng.IntN(100)
	if r.hot > 0 && r.rng.IntN(100) < 50 {
		roll = 55 + r.rng.IntN(45)
	}
	if r.forced[0] >= 0 {
		roll, r.forced[0] = r.forced[0], -1
	}
	switch {
	case roll < 45:
		r.st.pass++
		if capAt >= 0 {
			r.st.capacity++
		}
		run()
		k := stored()
		r.ack(c, c.todo[:k], false)
		if len(c.todo) != 0 {
			r.st.resubmits++
		}
	case roll < 55:
		r.st.busy++
	case roll < 77:
		r.st.loseReply++
		run()
		_, tracked := r.ref.state.enqueuers[ch.id]
		tracked = tracked && r.version() >= MachineVersionPublishDedup
		if tracked && r.rng.IntN(100) < 60 {
			r.late = append(r.late, lateOp{kind: lateReplay, att: att, wire: wire, by: r.tick + dedupLateTicks})
		}
		r.uncertain(c, att)
	default:
		r.st.loseOnly++
		if r.keep || r.rng.IntN(100) < 85 {
			r.late = append(r.late, lateOp{kind: lateCopy, att: att, wire: wire, by: r.tick + dedupLateTicks})
		}
		r.uncertain(c, att)
	}
}

// uncertain starts the resolution of an attempt whose outcome the gateway lost.
func (r *dedupRun) uncertain(c *dedupCall, att *dedupAttempt) {
	c.pending, c.tries, c.since = att, 0, r.tick
	if c.resolutions >= dedupMaxFences {
		r.st.unresolvedFences++
		r.unresolve(c)
	}
}

func (r *dedupRun) fenceTry(c *dedupCall) {
	att := c.pending
	if c.tries >= dedupFenceTries || r.tick-c.since > dedupFenceTicks {
		r.st.unresolvedBudget++
		r.unresolve(c)
		return
	}
	c.tries++
	tag := att.tag
	tag.N = uint8(len(att.msgs))
	wire, err := EncodeFencePublishes(queueName, tag)
	require.NoError(r.t, err)
	roll := r.rng.IntN(100)
	if r.forced[1] >= 0 {
		roll, r.forced[1] = r.forced[1], -1
	}
	switch {
	case roll < 55:
		r.st.fences++
		r.resolve(c, r.applyFence(att, wire, true))
	case roll < 75:
		r.st.fencesLost++
		r.applyFence(att, wire, true)
	default:
		r.st.fencesLost++
		r.late = append(r.late, lateOp{kind: lateFence, att: att, wire: wire, by: r.tick + dedupLateTicks})
	}
}

// applyFence sends one fence and checks everything the machine says about it.
// A stale answer is only legal for the reasons of I4.
func (r *dedupRun) applyFence(att *dedupAttempt, wire []byte, immediate bool) QueueResponse {
	r.t.Helper()
	s := &r.ref.state
	version := s.Version
	_, present := s.enqueuers[att.tag.ID]
	horizon, records := s.DedupHorizon, len(s.enqueuers)
	resp := r.sendAs(att.tag.ID, wire, -1)
	switch {
	case version < MachineVersionPublishDedup:
		require.Equal(r.t, errorsToCode[ErrInvalidCommand], resp.Code, "a fence below version 4 is invalid")
		return resp
	case resp.Code == errorsToCode[ErrStaleSequence]:
		if !present {
			if immediate && att.tag.T > horizon && records < maxEnqueuers+fenceSlack {
				r.t.Fatalf("I4: fence answered unknown (T %d, horizon %d, records %d; seed %d, step %d)",
					att.tag.T, horizon, records, r.seed, r.step)
			}
			return resp
		}
		if immediate && att.tag.T > r.born[att.tag.ID] {
			r.t.Fatalf("I4: fence answered unknown with a record (T %d, record horizon %d; seed %d, step %d)",
				att.tag.T, r.born[att.tag.ID], r.seed, r.step)
		}
		// The unknown answers this rule exists for: the record would have
		// called a stored record new or open.
		e := s.enqueuers[att.tag.ID]
		for i, body := range att.bodies {
			if class := e.classify(att.tag.Seq+uint64(i), dedupWindowFor(s.Version)); r.byBody[body] != 0 && (class == seqNew || class == seqOpen) {
				r.st.recordHorizonSaves++
				break
			}
		}
		return resp
	case resp.Code != "":
		r.t.Fatalf("a fence was refused with %q (seed %d, step %d)", resp.Code, r.seed, r.step)
	}
	var want uint64
	for i, body := range att.bodies {
		if r.byBody[body] != 0 {
			want |= 1 << i
		}
	}
	if resp.Stored != want {
		e := s.enqueuers[att.tag.ID]
		r.t.Logf("version %d present %v horizon %d tag %+v record %+v bodies %v tick %d immediate %v", version, present, horizon, att.tag, e, att.bodies, r.tick, immediate)
		r.t.Fatalf("a fence reported %b stored, the machine holds %b (seed %d, step %d)", resp.Stored, want, r.seed, r.step)
	}
	for i, body := range att.bodies {
		if resp.Stored&(1<<i) == 0 {
			r.notStored[body] = true
		}
	}
	r.touch(att.tag.ID, true)
	return resp
}

// resolve acts on a fence answer the gateway saw.
func (r *dedupRun) resolve(c *dedupCall, resp QueueResponse) {
	att, n := c.pending, len(c.pending.msgs)
	switch resp.Code {
	case errorsToCode[ErrInvalidCommand]:
		r.st.unresolvedVersion++
		r.unresolve(c)
		return
	case errorsToCode[ErrStaleSequence]:
		s := &r.ref.state
		_, present := s.enqueuers[att.tag.ID]
		switch {
		case present:
			r.st.unresolvedRecord++
		case len(s.enqueuers) >= maxEnqueuers+fenceSlack:
			r.st.unresolvedCap++
		default:
			r.st.unresolvedHorizon++
		}
		if r.expired[att.tag.ID] {
			r.st.expiredThenFenced++
		}
		r.unresolve(c)
		return
	}
	require.Zero(r.t, resp.Stored&(resp.Stored+1), "a stored mask is a prefix of ones")
	k := bits.OnesCount64(resp.Stored)
	switch k {
	case n:
		r.st.fenceStoredAll++
	case 0:
		r.st.fenceStoredNone++
	default:
		r.st.fenceStoredPrefix++
	}
	c.pending = nil
	c.resolutions++
	r.ack(c, c.todo[:k], true)
	if len(c.todo) != 0 {
		r.st.resubmits++
	}
}

// lateOp delivers one late command, or drops it when it was never going to arrive.
func (r *dedupRun) deliver(i int, force bool) {
	op := r.late[i]
	r.late = slices.Delete(r.late, i, i+1)
	if op.kind == lateCopy && r.rng.IntN(100) < 20 || op.kind == lateFence && force && r.rng.IntN(100) < 20 {
		return
	}
	r.land(op)
}

func (r *dedupRun) land(op lateOp) {
	if op.kind == lateFence {
		r.st.lateFences++
		r.applyFence(op.att, op.wire, false)
		return
	}
	before := r.storedTotal
	resp := r.sendAs(op.att.tag.ID, op.wire, -1)
	delta := r.storedTotal - before
	r.touch(op.att.tag.ID, delta > 0 || resp.Count > 0 || len(op.att.msgs) == 1 && resp.Code == "")
	switch {
	case op.kind == lateReplay:
		r.st.lateReplays++
		if delta == 0 {
			r.st.lateReplayDeduped++
		}
	case delta == 0 && resp.Code == errorsToCode[ErrStaleSequence]:
		r.st.lateCopies++
		r.st.lateBlocked++
	default:
		r.st.lateCopies++
		if op.att.unresolved && delta > 0 {
			r.st.lateStoredUnresolved++
		}
	}
}

// flushLate lands every late command whose window closes with the next tick.
func (r *dedupRun) flushLate() {
	for i := 0; i < len(r.late); {
		if r.late[i].by <= r.tick {
			r.deliver(i, true)
			continue
		}
		i++
	}
}

// tickOnce applies one ExpireSessions with a random deadline: forward, back,
// or a jump of hours. Only the tick count may matter.
func (r *dedupRun) tickOnce() {
	r.t.Helper()
	r.flushLate()
	switch r.rng.IntN(10) {
	case 0:
		r.clock += int64(r.rng.IntN(3_600_000))
		r.st.forwardJumps++
	case 1, 2:
		r.clock = max(1, r.clock-int64(r.rng.IntN(3_600_000)))
		r.st.backwardClocks++
	default:
		r.clock += int64(r.rng.IntN(50))
	}
	wire, err := EncodeCommand(QueueCommand{Kind: ExpireSessions, Deadline: r.clock})
	require.NoError(r.t, err)
	s := &r.ref.state
	v4 := s.Version >= MachineVersionPublishDedup
	was := make(map[EnqueuerID]bool, len(r.lastUse))
	for id := range r.lastUse {
		_, was[id] = s.enqueuers[id]
	}
	before, horizon, pressured := len(s.enqueuers), s.DedupHorizon, len(s.enqueuers) >= pressuredEnqueuers
	require.NoError(r.t, r.send(wire).Err())
	r.tick = s.DedupTick
	if !v4 {
		return
	}
	r.st.sweeps++
	if pressured {
		r.st.pressuredSweeps++
	}
	r.st.droppedRecords += before - len(s.enqueuers)
	if s.DedupHorizon > horizon {
		r.st.horizonRaised++
	}
	for id, last := range r.lastUse {
		_, now := s.enqueuers[id]
		if was[id] && !now && r.tick-last < 36 {
			r.t.Fatalf("I7: a record expired %d ticks after its last use (seed %d, step %d)", r.tick-last, r.seed, r.step)
		}
		r.st.healthChecks++
		if !now {
			delete(r.lastUse, id)
			r.expired[id] = true
		}
	}
	r.sweepCopies()
}

func (r *dedupRun) sweep() {
	n := 1
	switch roll := r.rng.IntN(100); {
	case roll < 8:
		n = 2 + r.rng.IntN(3)
	case roll < 13:
		n = 16 + r.rng.IntN(7)
	case roll < 17:
		n = 24 + r.rng.IntN(110)
	}
	for range n {
		r.tickOnce()
	}
}

func (r *dedupRun) sweepCopies() {
	c := &r.copies
	for len(c.keys) != 0 && r.tick-c.keys[0].tick >= copyKeyTTLTicks {
		c.keys = c.keys[1:]
		r.st.keysExpired++
	}
	require.Len(r.t, r.ref.state.CopyKeys, len(c.keys), "copy keys after a tick (seed %d, step %d)", r.seed, r.step)
}

// compare is I5: counters every step, snapshot bytes when the state is small or
// full is set.
func (r *dedupRun) compare(full bool) {
	r.t.Helper()
	a, b := &r.ref.state, &r.cyc.state
	require.Equal(r.t, []any{len(a.enqueuers), len(a.CopyKeys), a.DedupHorizon, a.DedupTick, a.messages, a.Version},
		[]any{len(b.enqueuers), len(b.CopyKeys), b.DedupHorizon, b.DedupTick, b.messages, b.Version}, "step %d", r.step)
	if !full && len(a.enqueuers) > 256 {
		return
	}
	want, wantRefs, _ := capture(r.t, r.ref)
	got, gotRefs, _ := capture(r.t, r.cyc)
	require.Equal(r.t, want, got, "snapshot bytes differ at step %d", r.step)
	require.Equal(r.t, wantRefs, gotRefs)
}

func (r *dedupRun) cycle() {
	r.t.Helper()
	state, refs, _ := capture(r.t, r.cyc)
	target := r.cyc
	if r.rng.IntN(3) == 0 {
		target = &Machine{}
		r.st.cyclesFresh++
	}
	require.NoError(r.t, target.RestoreRefs(state, refs, nil), "restore at step %d", r.step)
	r.cyc = target
	r.st.cycles++
	if len(r.ref.state.enqueuers) != 0 {
		r.st.cyclesWithRecords++
	}
	if len(r.ref.state.CopyKeys) != 0 {
		r.st.cyclesWithCopyKeys++
	}
	r.compare(true)
	requireCopyState(r.t, r.cyc)
	requireBorrowState(r.t, r.cyc)
}

func (r *dedupRun) upgrade(version uint8) {
	r.t.Helper()
	for _, m := range []*Machine{r.ref, r.cyc} {
		toVersion(r.t, m, version)
	}
	r.st.upgrades++
}

// flood fills the enqueuer table with fences from unseen enqueuers, up to a
// level that is pressured, at the cap or at the fence slack.
func (r *dedupRun) flood(level int) {
	r.t.Helper()
	r.flooded = true
	r.st.floods++
	r.fill([]int{pressuredEnqueuers + 1 + r.rng.IntN(500), maxEnqueuers, maxEnqueuers + fenceSlack}[level])
	r.hot = 120
	if level == 1 {
		for range 2 {
			r.probeRecordAfterUntracked(true, nil)
		}
	}
	if level == 2 {
		// A fresh enqueuer whose publish applied untracked, and whose fence
		// finds the table full.
		for range 3 {
			ch := r.newChannel()
			r.forced = [2]int{60, 0}
			r.startCall(ch)
		}
	}
}

func (r *dedupRun) fill(target int) {
	r.t.Helper()
	at := max(r.now, r.ref.state.DedupHorizon) + 1 + int64(r.rng.IntN(200))
	for len(r.ref.state.enqueuers) < target {
		r.fills++
		tag := PublishTag{ID: EnqueuerID{1<<62 | r.fills, r.seed}, Seq: 1, T: at, N: 1}
		wire, err := EncodeFencePublishes(queueName, tag)
		require.NoError(r.t, err)
		require.NoError(r.t, r.send(wire).Err())
	}
}

// delayedFence holds a pending fence back for the pressured TTL while the table
// is pressured, which is the shortest delay that drops the call's record. The
// fence then meets the horizon and not the bits.
func (r *dedupRun) delayedFence() {
	r.t.Helper()
	if r.version() < MachineVersionPublishDedup || r.delays >= 1 {
		return
	}
	for _, ch := range r.chans {
		c := ch.call
		if c == nil || c.pending == nil || !c.pending.applied || r.tick-c.since+enqueuerTTLTicksPressured > dedupFenceTicks {
			continue
		}
		if _, ok := r.ref.state.enqueuers[ch.id]; !ok {
			continue
		}
		r.st.delayedFences++
		r.delays++
		if len(r.ref.state.enqueuers) < pressuredEnqueuers {
			r.fill(pressuredEnqueuers + r.rng.IntN(50))
		}
		for range enqueuerTTLTicksPressured {
			r.tickOnce()
		}
		r.advance(c)
		return
	}
}

// probeRecordAfterUntracked runs the gateway through the one order in which a
// record is created after a publish of its enqueuer applied untracked, below
// version 4 (between runs at the upgrade) or at the cap. Call 1 is lost before
// apply and every fence of it is lost, so it ends unresolved and leaves no
// record. Call 2, after a backward clock step, applies untracked and loses its
// reply. A late copy or a late fence of call 1 then creates the record, and the
// fence of call 2 must not call its stored records new. Half the time a first
// fence of call 2 is lost and lands only after call 3 stored above it, where
// the stored records of call 2 are open inside the window.
func (r *dedupRun) probeRecordAfterUntracked(viaFence bool, between func()) {
	r.t.Helper()
	atCap, open := between == nil, r.rng.IntN(2) == 0
	defer func() {
		if between != nil {
			between()
		}
	}()
	ch := r.newChannel()
	ch.skew = r.ref.state.DedupHorizon - r.now + 1000 + int64(r.rng.IntN(1000))
	r.keep, r.forced = true, [2]int{90, -1}
	r.startCall(ch)
	r.keep = false
	first := ch.call.pending
	for ch.call != nil {
		c := ch.call
		switch {
		case c.tries >= dedupFenceTries:
		case r.version() < MachineVersionPublishDedup && c.tries > 0:
			r.forced[1] = 0
		default:
			r.forced[1] = 90
		}
		r.advance(c)
		r.forced[1] = -1
	}
	ch.skew -= 1 + int64(r.rng.IntN(900))
	r.st.gatewayStepsBack++
	r.forced[0] = 60
	r.startCall(ch)
	c := ch.call
	if c == nil || c.pending == nil || !c.pending.applied {
		return
	}
	if _, tracked := r.ref.state.enqueuers[ch.id]; tracked && r.version() >= MachineVersionPublishDedup {
		return
	}
	if between != nil {
		between()
		between = nil
	}
	kind := lateCopy
	if viaFence {
		kind = lateFence
	}
	i := slices.IndexFunc(r.late, func(op lateOp) bool { return op.att == first && op.kind == kind })
	if i < 0 {
		return
	}
	op := r.late[i]
	r.late = slices.Delete(r.late, i, i+1)
	r.land(op)
	if _, ok := r.ref.state.enqueuers[ch.id]; !ok {
		return
	}
	second := c.pending
	if open {
		r.forced[1] = 90
		r.advance(c)
	}
	saves := r.st.recordHorizonSaves
	r.forced[1] = 0
	r.advance(c)
	r.forced[1] = -1
	if r.st.recordHorizonSaves == saves {
		return
	}
	switch {
	case atCap:
		r.st.probeCapFence++
	case viaFence:
		r.st.probeUpgradeFence++
	default:
		r.st.probeUpgradeCopy++
	}
	if !open || ch.call != nil {
		return
	}
	r.forced[0] = 0
	r.startCall(ch)
	i = slices.IndexFunc(r.late, func(op lateOp) bool { return op.att == second && op.kind == lateFence })
	e, ok := r.ref.state.enqueuers[ch.id]
	if i < 0 || !ok || e.classify(second.tag.Seq, dedupWindowFor(r.ref.state.Version)) != seqOpen {
		return
	}
	op = r.late[i]
	r.late = slices.Delete(r.late, i, i+1)
	saves = r.st.recordHorizonSaves
	r.land(op)
	if r.st.recordHorizonSaves > saves {
		r.st.probeOpen++
	}
}

func (r *dedupRun) channelOp() {
	var ch *dedupChannel
	if len(r.chans) == 0 || r.rng.IntN(100) < 15 || r.hot > 0 && r.rng.IntN(100) < 70 {
		ch = r.newChannel()
	} else {
		ch = r.chans[r.rng.IntN(len(r.chans))]
	}
	// The gateway clock steps either way, so T is not monotone per channel.
	switch roll := r.rng.IntN(100); {
	case roll < 6:
		ch.skew += int64(r.rng.IntN(200))
		r.st.gatewaySteps++
	case roll < 10:
		ch.skew -= int64(r.rng.IntN(2000))
		r.st.gatewayStepsBack++
	case roll < 11:
		ch.skew -= int64(r.rng.IntN(600_000))
		r.st.gatewayStepsBack++
	}
	if ch.call != nil {
		r.advance(ch.call)
		return
	}
	r.startCall(ch)
}

func (r *dedupRun) lateOp() {
	if len(r.late) != 0 {
		r.deliver(r.rng.IntN(len(r.late)), false)
	}
}

// copyOp sends keyed dead-letter copies, lends and clears to the destination
// queue and checks I6: a key that is held stores nothing new.
func (r *dedupRun) copyOp() {
	r.t.Helper()
	c := &r.copies
	q := r.ref.state.Queues[dedupDLQ]
	v4 := r.version() >= MachineVersionPublishDedup
	depth, waiting := len(q.Ready), len(outbox(r.ref))
	pick := func() dedupCopyKey {
		return dedupCopyKey{source: uint64(borrowCustodian + r.rng.IntN(dedupSources)), id: uint64(1 + r.rng.IntN(dedupIDs))}
	}
	body := func(k dedupCopyKey) PublishRecord {
		return PublishRecord{Body: fmt.Appendf(nil, "copy-%d-%d", k.source, k.id)}
	}
	store := func(k dedupCopyKey) {
		c.gens[k]++
		if c.gens[k] > 1 {
			r.st.copyRestoredAfterExpiry++
		}
		if v4 {
			c.keys = append(c.keys, dedupKeyStamp{k, r.tick})
		}
	}
	// copy applies one keyed copy to the model and returns whether it stores.
	copyOne := func(k dedupCopyKey) int {
		r.st.copies++
		if c.has(k) {
			r.st.copiesDeduped++
			if !c.kept(k) {
				r.st.copyHeldByLoan++
			}
			return 0
		}
		store(k)
		return 1
	}
	switch op := r.rng.IntN(10); {
	case op < 3:
		k := pick()
		wire, err := EncodeDeadLetterCopy(dedupDLQ, r.dlqInc, k.source, k.id, body(k))
		require.NoError(r.t, err)
		resp := r.send(wire)
		if !v4 {
			require.ErrorIs(r.t, resp.Err(), ErrInvalidCommand, "a keyed copy below version 4")
			r.st.copyRefusedV3++
			break
		}
		require.NoError(r.t, resp.Err())
		stored := copyOne(k)
		require.Equal(r.t, depth+stored, len(r.ref.state.Queues[dedupDLQ].Ready), "copy %v at step %d", k, r.step)
	case op < 5:
		keys := make([]dedupCopyKey, 1+r.rng.IntN(4))
		ids := make([]uint64, len(keys))
		records := make([]DeadLetterPublishRecord, len(keys))
		source := uint64(borrowCustodian + r.rng.IntN(dedupSources))
		for i := range keys {
			keys[i] = dedupCopyKey{source, uint64(1 + r.rng.IntN(dedupIDs))}
			ids[i], records[i].Record = keys[i].id, body(keys[i])
		}
		wire, err := EncodeDeadLetterCopyBatch(dedupDLQ, r.dlqInc, source, ids, records)
		require.NoError(r.t, err)
		resp := r.send(wire)
		if !v4 {
			require.ErrorIs(r.t, resp.Err(), ErrInvalidCommand)
			r.st.copyRefusedV3++
			break
		}
		require.NoError(r.t, resp.Err())
		stored := 0
		for _, k := range keys {
			stored += copyOne(k)
		}
		require.EqualValues(r.t, len(keys), resp.Count, "a batch counts every record, stored or held")
		require.Equal(r.t, depth+stored, len(r.ref.state.Queues[dedupDLQ].Ready), "copy batch at step %d", r.step)
	case op < 8:
		envs := make([][]byte, 1+r.rng.IntN(3))
		ks := make([]dedupCopyKey, len(envs))
		for i := range envs {
			ks[i] = dedupCopyKey{borrowCustodian, uint64(1 + r.rng.IntN(dedupIDs))}
			envs[i] = borrowedEnvelope(r.t, dedupDLQ, ks[i].id, 200, 40)
		}
		wire, err := EncodeBorrowedDeadLetters(dedupDLQ, r.dlqInc, envs)
		require.NoError(r.t, err)
		require.NoError(r.t, r.send(wire).Err())
		stored, released := 0, 0
		for _, k := range ks {
			r.st.lends++
			switch {
			case c.live[k] || c.waiting[k]:
				r.st.lendsDeduped++
			case v4 && c.kept(k):
				c.waiting[k] = true
				released++
				r.st.lendsReleased++
			default:
				c.live[k] = true
				stored++
				r.st.lendsStored++
				store(k)
			}
		}
		require.Equal(r.t, depth+stored, len(r.ref.state.Queues[dedupDLQ].Ready), "lend at step %d", r.step)
		require.Equal(r.t, waiting+released, len(outbox(r.ref)), "lend outbox at step %d", r.step)
	default:
		entries := outbox(r.ref)
		if len(entries) == 0 {
			return
		}
		var drop []BorrowRelease
		for range 1 + r.rng.IntN(3) {
			e := entries[r.rng.IntN(len(entries))]
			drop = append(drop, e)
			delete(c.waiting, dedupCopyKey{e.Custodian, e.DeadLetter})
		}
		wire, err := EncodeClearBorrowReleases(drop)
		require.NoError(r.t, err)
		require.NoError(r.t, r.send(wire).Err())
		r.st.clears++
		require.Len(r.t, outbox(r.ref), len(c.waiting), "outbox after a clear at step %d", r.step)
	}
	require.Len(r.t, r.ref.state.CopyKeys, len(c.keys), "copy keys at step %d", r.step)
}

// auditCopies is I6: each key was stored once per generation, so a key whose
// copy key never expired holds one message.
func (r *dedupRun) auditCopies() {
	r.t.Helper()
	held := map[dedupCopyKey]int{}
	for _, m := range r.ref.state.Queues[dedupDLQ].Ready {
		if m.Borrowed {
			k := keyOf(r.t, m.Body)
			held[dedupCopyKey{k.custodian, k.deadLetter}]++
			continue
		}
		var k dedupCopyKey
		_, err := fmt.Sscanf(string(m.Body), "copy-%d-%d", &k.source, &k.id)
		require.NoError(r.t, err)
		held[k]++
	}
	for k, n := range held {
		require.Equal(r.t, r.copies.gens[k], n, "dead letter %v is held %d times, stored %d times", k, n, r.copies.gens[k])
	}
	for k, gens := range r.copies.gens {
		require.Equal(r.t, gens, held[k], "dead letter %v", k)
	}
}

// finish resolves every call, lands the late commands and checks I1 on all of it.
func (r *dedupRun) finish() {
	r.t.Helper()
	for guard := 0; ; guard++ {
		require.Less(r.t, guard, 100_000, "calls never finish")
		active := false
		for _, ch := range r.chans {
			if ch.call != nil {
				active = true
				r.advance(ch.call)
			}
		}
		if !active {
			break
		}
	}
	for len(r.late) != 0 {
		r.deliver(0, false)
	}
	for id, outcome := range r.outcomes {
		if outcome == outAcked {
			require.Equal(r.t, 1, r.byMsg[id], "I1: acked message %d", id)
		}
	}
	require.Len(r.t, r.outcomes, r.nextMsg, "every message got an outcome")
	r.compare(true)
	r.auditCopies()
	requireCopyState(r.t, r.ref)
	requireBorrowState(r.t, r.ref)
	r.cycle()
}

type dedupSchedule struct {
	start     uint8
	upgradeAt int   // step of the upgrade to the target, -1 for none
	target    uint8 // the version the upgrade reaches
}

func dedupSchedules(steps int) []dedupSchedule {
	return []dedupSchedule{{MachineVersionPublishDedup, -1, 0}, {MachineVersionCrossLend, steps / 3, MachineVersionPublishDedup},
		{MachineVersionCrossLend, 2 * steps / 3, MachineVersionPublishDedup}}
}

// pipelinesSchedules run the same model on version 5 shards: from the start,
// after a 4 to 5 upgrade with records in flight, and straight from version 3.
func pipelinesSchedules(steps int) []dedupSchedule {
	return []dedupSchedule{{MachineVersionPipelines, -1, 0}, {MachineVersionPublishDedup, steps / 3, MachineVersionPipelines},
		{MachineVersionPublishDedup, 2 * steps / 3, MachineVersionPipelines}, {MachineVersionCrossLend, steps / 2, MachineVersionPipelines}}
}

func runPublishDedupProperty(t *testing.T, seed uint64, s dedupSchedule, steps int, floodLevel int, st *dedupPropStats) {
	t.Helper()
	r := newDedupRun(t, seed, s.start, st)
	t.Cleanup(func() {
		if t.Failed() {
			t.Logf("reproduce with seed %d, start version %d, upgrade at %d, failed at step %d", seed, s.start, s.upgradeAt, r.step)
		}
	})
	floodAt := steps / 4
	if s.upgradeAt >= 0 {
		floodAt = s.upgradeAt + steps/6
	}
	for r.step = 0; r.step < steps; r.step++ {
		if r.step == s.upgradeAt {
			r.probeRecordAfterUntracked(r.rng.IntN(2) == 0, func() { r.upgrade(s.target) })
		}
		if floodLevel >= 0 && !r.flooded && r.step >= floodAt && r.version() >= MachineVersionPublishDedup {
			r.flood(floodLevel)
		}
		r.now += int64(1 + r.rng.IntN(30))
		r.hot = max(0, r.hot-1)
		switch x := r.rng.IntN(100); {
		case x < 45:
			r.channelOp()
		case x < 48:
			r.delayedFence()
		case x < 59:
			r.lateOp()
		case x < 66:
			r.sweep()
		case x < 71:
			r.cycle()
		default:
			r.copyOp()
		}
		r.compare(false)
	}
	r.finish()
}

func TestPublishDedupProperty(t *testing.T) {
	seeds, steps := 24, 500
	if testing.Short() {
		seeds, steps = 8, 500
	}
	var st dedupPropStats
	for seed := uint64(1); seed <= uint64(seeds); seed++ {
		for n, schedule := range slices.Concat(dedupSchedules(steps), pipelinesSchedules(steps)) {
			t.Run(fmt.Sprintf("seed%d-schedule%d", seed, n), func(t *testing.T) {
				floodLevel := -1
				if seed%4 == 1 {
					floodLevel = 2 - n%3
				}
				runPublishDedupProperty(t, seed, schedule, steps, floodLevel, &st)
			})
		}
	}
	t.Logf("%+v", st)
	st.requireAllNonzero(t)
}

// fillEnqueuers fences one sequence of each of n unseen enqueuers at T.
func fillEnqueuers(t *testing.T, m *Machine, n int, ms int64) {
	t.Helper()
	for i := range uint64(n) {
		require.NoError(t, fenceOf(t, m, fenceTag(1000+i, 1, ms, 1)).Err())
	}
}

// TestFenceAfterUntrackedPublishThenRecord covers every way an enqueuer gets a
// record after one of its publishes was stored without one: below version 4, at
// the enqueuer cap, or in a record that expired. The horizon covers that publish,
// so the record is created knowing that sequences it never marked may be stored,
// and a fence for one of them with T at or below that horizon says unknown.
func TestFenceAfterUntrackedPublishThenRecord(t *testing.T) {
	lateCopy := func(t *testing.T, m *Machine, inc QueueID) {
		require.NoError(t, applyTagged(t, m, inc, tagOf(1, 1, 100), 1).Err())
	}
	olderFence := func(t *testing.T, m *Machine, _ QueueID) {
		require.NoError(t, fenceOf(t, m, fenceTag(1, 1, 300, 1)).Err())
	}
	// Each setup stores sequence 2 (T 200) of enqueuer 1 so that no record shows it.
	belowV4 := func(t *testing.T) (*Machine, QueueID) {
		m, inc := dedupMachine(t, MachineVersionCrossLend)
		require.NoError(t, applyTagged(t, m, inc, tagOf(1, 2, 200), 1).Err())
		toVersion(t, m, MachineVersionPublishDedup)
		return m, inc
	}
	atCap := func(t *testing.T) (*Machine, QueueID) {
		m, inc := dedupMachine(t, MachineVersionPublishDedup)
		fillEnqueuers(t, m, maxEnqueuers, 50)
		require.NoError(t, applyTagged(t, m, inc, tagOf(1, 2, 200), 1).Err())
		require.NotContains(t, m.state.enqueuers, eid(1), "the publish applied untracked")
		return m, inc
	}
	capCleared := func(t *testing.T) (*Machine, QueueID) {
		m, inc := atCap(t)
		for range enqueuerTTLTicks {
			expireTick(t, m, 1)
		}
		require.Empty(t, m.state.enqueuers, "the table drained")
		return m, inc
	}
	expired := func(t *testing.T) (*Machine, QueueID) {
		m, inc := dedupMachine(t, MachineVersionPublishDedup)
		require.NoError(t, applyTagged(t, m, inc, tagOf(1, 2, 200), 1).Err())
		for range enqueuerTTLTicks {
			expireTick(t, m, 1)
		}
		require.Empty(t, m.state.enqueuers, "the record that held sequence 2 expired")
		return m, inc
	}
	for _, tc := range []struct {
		name    string
		setup   func(t *testing.T) (*Machine, QueueID)
		arrives func(t *testing.T, m *Machine, inc QueueID)
		fence   PublishTag
	}{
		{"below v4, late copy of an older attempt", belowV4, lateCopy, fenceTag(1, 2, 200, 1)},
		{"below v4, fence of an older attempt after a backward clock step", belowV4, olderFence, fenceTag(1, 2, 200, 1)},
		{"below v4, open inside the window", belowV4, func(t *testing.T, m *Machine, inc QueueID) {
			lateCopy(t, m, inc)
			require.NoError(t, fenceOf(t, m, fenceTag(1, 3, 300, 1)).Err())
			require.Equal(t, seqOpen, classifyAt(m, 1, 2))
		}, fenceTag(1, 2, 200, 1)},
		{"at the cap, fence slack creates the record", atCap, olderFence, fenceTag(1, 2, 200, 1)},
		{"at the cap, late copy after the table drains", capCleared, lateCopy, fenceTag(1, 2, 200, 1)},
		{"at the cap, fence after the table drains", capCleared, olderFence, fenceTag(1, 2, 200, 1)},
		{"expiry, then a late copy re-creates the record", expired, lateCopy, fenceTag(1, 2, 200, 1)},
		{"expiry, then a fence re-creates the record", expired, olderFence, fenceTag(1, 2, 200, 1)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			m, inc := tc.setup(t)
			// The enqueuer's record is created by an older sequence.
			tc.arrives(t, m, inc)
			require.Contains(t, m.state.enqueuers, eid(1))
			before := stateImage(t, m)
			reply := fenceOf(t, m, tc.fence)
			require.ErrorIs(t, reply.Err(), ErrStaleSequence,
				"a stored publish must not be reported not stored: mask %b", reply.Stored)
			require.Equal(t, before, stateImage(t, m), "an unknown answer changes nothing")
			require.Contains(t, bodies(m), "m2")
		})
	}
}
