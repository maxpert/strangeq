package clusterqueue

// Replica and oracle tests for the ready tail: a log replica against a replica restored from it,
// and the journaled machine against an inline twin.

import (
	"crypto/sha256"
	"encoding/binary"
	"fmt"
	"io"
	"maps"
	"math/rand/v2"
	"slices"
	"testing"
	"time"

	"github.com/maxpert/amqp-go/internal/clusterproposal"
	"github.com/stretchr/testify/require"
)

// revPair is a log replica a and, once restored, a replica b that restored a's snapshot
// mid-stream. Both then apply the same commands.
type revPair struct {
	t       *testing.T
	a, b    *Machine
	node    *nodeJournal
	inc     QueueID
	seq     map[SessionID]uint64
	flights map[SessionID][]AttemptID
}

const revOwner = coldOwner

func newRevPair(t *testing.T, spec QueueSpec, prefetch uint32, sessions int) *revPair {
	t.Helper()
	p := &revPair{t: t, a: &Machine{}, node: &nodeJournal{}, seq: map[SessionID]uint64{}, flights: map[SessionID][]AttemptID{}}
	p.node.pad(777)
	declared := apply(t, p.a, QueueCommand{Kind: DeclareQueue, Queue: queueName, QueueSpec: spec})
	require.NoError(t, declared.Err())
	p.inc = declared.Queue.Incarnation
	for s := 1; s <= sessions; s++ {
		require.NoError(t, apply(t, p.a, QueueCommand{Kind: OpenQueueSession, Queue: queueName, Incarnation: p.inc,
			Session: SessionID(s), Owner: revOwner, Prefetch: prefetch, Consumer: true, Deadline: 10}).Err())
	}
	p.a.state.inlineBytes = maxInlineBodyBytes
	return p
}

func revSnapshot(t *testing.T, m *Machine) ([]byte, string) {
	t.Helper()
	state, refs, err := m.CaptureRefSnapshot()()
	require.NoError(t, err)
	return state, fmt.Sprint(refs)
}

// restore makes b a fresh machine restored from a's snapshot.
func (p *revPair) restore() {
	p.t.Helper()
	state, refs, err := p.a.CaptureRefSnapshot()()
	require.NoError(p.t, err)
	b := &Machine{}
	require.NoError(p.t, b.RestoreRefs(state, refs, p.node.spanHolds()))
	b.state.inlineBytes = maxInlineBodyBytes
	if p.b != nil {
		p.b.ReleaseJournalSources()
	}
	p.b = b
}

func revRun(m *Machine, cmd []byte, src io.ReaderAt) ([]byte, error) {
	inline, encode, err := m.ApplyJournaledReply(cmd, true, src)
	if err != nil {
		return nil, err
	}
	if encode != nil {
		return encode()
	}
	return inline, nil
}

// both applies cmd to a and b and requires the same reply bytes.
func (p *revPair) both(cmd []byte, span *rangeSpanSource, what string) QueueResponse {
	p.t.Helper()
	var sa, sb io.ReaderAt
	if span != nil {
		sa, sb = span, &rangeSpanSource{node: span.node, start: span.start, end: span.end}
	}
	ra, err := revRun(p.a, cmd, sa)
	appliedSource(sa)
	require.NoError(p.t, err, "log replica: %s", what)
	if p.b != nil {
		rb, err := revRun(p.b, cmd, sb)
		appliedSource(sb)
		require.NoError(p.t, err, "restored replica: %s", what)
		require.Equal(p.t, ra, rb, "reply bytes differ between log and restored replica: %s", what)
	}
	resp, err := DecodeResponse(ra)
	require.NoError(p.t, err)
	return resp
}

func (p *revPair) cmd(s SessionID, c QueueCommand) []byte {
	p.t.Helper()
	p.seq[s]++
	c.Queue, c.Incarnation, c.Session, c.Owner, c.Sequence = queueName, p.inc, s, revOwner, p.seq[s]
	data, err := EncodeCommand(c)
	require.NoError(p.t, err)
	return data
}

func (p *revPair) publish(records []PublishRecord, what string) {
	p.t.Helper()
	wire, err := EncodePublishBatchRecords(queueName, p.inc, records)
	require.NoError(p.t, err)
	p.both(wire, p.node.append(wire, 3), what)
}

func (p *revPair) claim(s SessionID, limit uint32, now int64, what string) {
	p.t.Helper()
	resp := p.both(p.cmd(s, QueueCommand{Kind: ClaimBatch, ClaimLimit: limit, ClaimBytes: MaxClaimBatchBytes, NowUnixNS: now}), nil, what)
	for _, d := range resp.Deliveries {
		p.flights[s] = append(p.flights[s], d.Attempt)
	}
}

// settle settles attempts of session s with kind, as one batch or one command.
func (p *revPair) settle(s SessionID, kind QueueCommandKind, attempts []AttemptID, what string) {
	p.t.Helper()
	if len(attempts) == 0 {
		return
	}
	c := QueueCommand{Kind: SettleBatch, Settlement: kind, Attempts: attempts}
	if len(attempts) == 1 {
		c = QueueCommand{Kind: kind, Attempt: attempts[0]}
	}
	resp := p.both(p.cmd(s, c), nil, what)
	require.NoError(p.t, resp.Err(), what)
}

// expiries is every ready and in-flight message's expiry by ID, as a snapshot carries it: the
// expirations map, else a packed record's run base.
func expiries(q *queueState) map[MessageID]int64 {
	out := map[MessageID]int64{}
	add := func(m messageState, base int64) error {
		if exp := q.expirations[m.ID]; exp != 0 {
			out[m.ID] = exp
		} else if base != 0 {
			out[m.ID] = base
		}
		return nil
	}
	for _, m := range q.Ready {
		_ = add(m, 0)
	}
	_ = q.tail.eachBase(add)
	for _, sess := range q.Sessions {
		for _, m := range sess.Flights {
			_ = add(m, 0)
		}
	}
	return out
}

// revDump is the replicated content of the test queue: every ready message in order with what a
// snapshot carries for it, every flight, and the counters. It also checks I1 and I3. The content is
// hashed in a fixed-width binary form, unambiguous field by field: text formatting of each message
// was most of a comparison's cost under -race.
func revDump(t *testing.T, m *Machine, who string) [sha256.Size]byte {
	t.Helper()
	h := sha256.New()
	q := m.state.Queues[queueName]
	if q == nil {
		return sha256.Sum256(nil)
	}
	require.False(t, len(q.Ready) == 0 && q.tail.n != 0, "%s: I3", who)
	var prev MessageID
	exps := expiries(q)
	var buf []byte
	u64 := func(v uint64) { buf = binary.BigEndian.AppendUint64(buf, v) }
	flag := func(v bool) {
		if v {
			buf = append(buf, 1)
		} else {
			buf = append(buf, 0)
		}
	}
	ref := func(r clusterproposal.BodyRef) {
		u64(uint64(r.SpanStart))
		u64(uint64(r.SpanEnd))
		u64(uint64(r.Offset))
		u64(uint64(r.Size))
		u64(uint64(r.CRC))
	}
	one := func(tag byte, session SessionID, attempt AttemptID, msg *messageState) {
		buf = append(buf[:0], tag)
		u64(uint64(session))
		u64(uint64(attempt))
		u64(uint64(msg.ID))
		flag(msg.Redelivered)
		flag(msg.DeadLetterCopyUsed)
		u64(uint64(msg.LogicalSize))
		u64(uint64(msg.Head))
		u64(uint64(msg.DeadLetterReserve))
		u64(uint64(msg.Spliced))
		flag(msg.Borrowed)
		u64(uint64(exps[msg.ID]))
		switch cold := msg.cold; {
		case cold != nil:
			buf = append(buf, 'c')
			ref(cold.ref)
			u64(uint64(cold.size))
			flag(cold.head != nil)
			if cold.head != nil {
				ref(cold.head.ref())
			}
		default:
			buf = append(buf, 'b')
			u64(uint64(len(msg.Body)))
			buf = append(buf, msg.Body...)
		}
		h.Write(buf)
	}
	ready := func(msg *messageState) {
		if msg.ID <= prev {
			require.Failf(t, "I1", "%s: I1, ready IDs strictly increase: %d after %d", who, msg.ID, prev)
		}
		prev = msg.ID
		one('r', 0, 0, msg)
	}
	for i := range q.Ready {
		ready(&q.Ready[i])
	}
	_ = q.tail.each(func(msg messageState) error {
		ready(&msg)
		return nil
	})
	for _, id := range slices.Sorted(maps.Keys(q.Sessions)) {
		sess := q.Sessions[id]
		for _, attempt := range slices.Sorted(maps.Keys(sess.Flights)) {
			msg := sess.Flights[attempt]
			one('f', id, attempt, &msg)
		}
	}
	s := &m.state
	buf = append(buf[:0], 'q')
	for _, v := range []uint64{uint64(q.readyLen()), q.readyBytes, q.unacked, uint64(q.LastMessage), uint64(q.LastAttempt),
		uint64(len(exps)), s.bodies, s.messages, s.headed, s.packingSavings,
		s.coldBytes + s.inlineBytes - maxInlineBodyBytes, uint64(len(s.DeadLetters))} {
		u64(v)
	}
	h.Write(buf)
	return [sha256.Size]byte(h.Sum(nil))
}

func (p *revPair) compare(what string, bytes bool) {
	p.t.Helper()
	if p.b == nil {
		return
	}
	require.Equal(p.t, revDump(p.t, p.a, "log"), revDump(p.t, p.b, "restored"), "replicated content differs: %s", what)
	if bytes {
		sa, ra := revSnapshot(p.t, p.a)
		sb, rb := revSnapshot(p.t, p.b)
		require.True(p.t, slices.Equal(sa, sb), "snapshot bytes differ: %s", what)
		require.Equal(p.t, ra, rb, "snapshot refs differ: %s", what)
	}
}

// TestTailRestoredReplicaTracksLogReplica: attack 1, 4. Random publishes (plain, dictionary, TTL),
// claims, acks, requeues, drops, purges and drains on a log replica and on a replica restored from
// it mid-stream. Replies, replicated content and snapshot bytes must match.
func TestTailRestoredReplicaTracksLogReplica(t *testing.T) {
	restoredReplicaTracksLogReplica(t, []revConfig{
		{name: "plain", prefetch: 1000, bytes: true},
		{name: "dict", prefetch: 1000, dict: true},
		{name: "ttl", prefetch: 1000, ttl: true, bytes: true, spec: QueueSpec{Policy: &QueuePolicySpec{MessageTTLMS: 120, HasMessageTTL: true}}},
	})
}

// TestTailRestoredReplicaTracksLogReplicaBounded is TestTailRestoredReplicaTracksLogReplica on
// queues bounded by length, which drop or dead-letter their head.
func TestTailRestoredReplicaTracksLogReplicaBounded(t *testing.T) {
	const maxLength = tailRouteDepth + 2*tailChunkRecords
	restoredReplicaTracksLogReplica(t, []revConfig{
		{name: "maxlen-dlx", prefetch: 1000, bytes: true, spec: QueueSpec{Durable: true, DeadLetter: &DeadLetterPolicy{Exchange: "dlx"},
			Policy: &QueuePolicySpec{MaxLength: maxLength, HasMaxLength: true}}},
		{name: "maxlen-ttl-dict", prefetch: 1000, dict: true, ttl: true, spec: QueueSpec{
			Policy: &QueuePolicySpec{MaxLength: maxLength, HasMaxLength: true, MessageTTLMS: 150, HasMessageTTL: true}}},
	})
}

//nolint:gocyclo // a model test's op table and its checks read as one unit; split, a seed's draws hide
func restoredReplicaTracksLogReplica(t *testing.T, configs []revConfig) {
	const steps = 200 // one restore, one re-restore and four content comparisons per config
	for _, cfg := range configs {
		t.Run(cfg.name, func(t *testing.T) {
			rng := rand.New(rand.NewPCG(7, 0x52))
			p := newRevPair(t, cfg.spec, cfg.prefetch, 2)
			now := int64(1_000_000_000_000)
			header := dictHeader("ex", 40)
			publish := func() {
				n := 2 + rng.IntN(MaxPublishBatchMessages-1)
				records := make([]PublishRecord, n)
				for i := range records {
					records[i] = PublishRecord{Body: pattern(1+rng.IntN(300), rng.Uint64())}
					if cfg.dict && rng.IntN(4) != 0 {
						records[i] = PublishRecord{Prefix: header, Body: pattern(40, rng.Uint64())}
					}
					if cfg.ttl {
						records[i].NowUnixNS = now
						if rng.IntN(3) == 0 {
							records[i].ExpiresAtUnixMS = now/1_000_000 + int64(rng.IntN(80))
						}
					}
				}
				p.publish(records, "publish")
			}
			var sawTailA, sawTailB bool
			started := time.Now()
			defer func() {
				t.Logf("%s: %d steps in %s, journal %d MiB", cfg.name, steps, time.Since(started).Round(time.Millisecond), len(p.node.data)>>20)
			}()
			for i := 0; i < 2000 && p.a.state.Queues[queueName].readyLen() < tailRouteDepth+2*tailChunkRecords-100; i++ {
				publish()
			}
			p.restore()
			for step := range steps {
				now += int64(rng.IntN(300_000)) // up to 0.3 ms
				s := SessionID(1 + rng.IntN(2))
				what := fmt.Sprintf("%s step %d", cfg.name, step)
				claimNow := int64(0)
				if cfg.ttl {
					claimNow = now
				}
				switch op := rng.IntN(1000); {
				case op < 300:
					publish()
				case op < 550:
					p.claim(s, uint32(1+rng.IntN(MaxClaimBatchMessages)), claimNow, what)
				case op < 750:
					if n := len(p.flights[s]); n != 0 {
						i := rng.IntN(n)
						attempt := p.flights[s][i]
						p.flights[s] = slices.Delete(p.flights[s], i, i+1)
						kind := AckMessage
						c := QueueCommand{Attempt: attempt}
						switch r := rng.IntN(10); {
						case r < 4:
							kind = RequeueMessage
						case r < 5:
							kind = ReturnMessage
						case r < 6:
							kind = DropMessage
							if cfg.spec.DeadLetter != nil {
								c.RejectedAt = now
							}
						}
						c.Kind = kind
						resp := p.both(p.cmd(s, c), nil, what)
						require.NoError(t, resp.Err(), what)
					}
				case op < 800:
					// Requeue a whole session's flights in batches.
					for len(p.flights[s]) != 0 {
						n := min(len(p.flights[s]), MaxSettlementBatch)
						batch := slices.Clone(p.flights[s][:n])
						p.flights[s] = p.flights[s][n:]
						p.settle(s, RequeueMessage, batch, what)
					}
				case op < 960:
					// Drain through at least one refill.
					for range 3 * tailChunkRecords / MaxClaimBatchMessages / 2 {
						before := len(p.flights[s])
						p.claim(s, MaxClaimBatchMessages, claimNow, what)
						got := slices.Clone(p.flights[s][before:])
						p.flights[s] = p.flights[s][:before]
						if len(got) == 0 {
							break
						}
						p.settle(s, AckMessage, got, what)
					}
				case op < 963:
					purge, err := EncodeCommand(QueueCommand{Kind: PurgeQueue, Queue: queueName, Incarnation: p.inc})
					require.NoError(t, err)
					p.both(purge, nil, what)
				default:
					for range 40 {
						publish()
					}
				}
				sawTailA = sawTailA || p.a.state.Queues[queueName].tail.n != 0
				sawTailB = sawTailB || p.b.state.Queues[queueName].tail.n != 0
				if step%50 == 0 {
					p.compare(what, cfg.bytes && step%100 == 0)
				}
				if step%200 == 199 {
					p.compare(what+" before restore", cfg.bytes)
					p.restore()
					p.compare(what+" after restore", cfg.bytes)
				}
			}
			p.compare("end", cfg.bytes)
			require.True(t, sawTailA && sawTailB, "both replicas used the tail")
			// Both replicas release everything when the queue is deleted.
			del, err := EncodeCommand(QueueCommand{Kind: DeleteQueue, Queue: queueName, Incarnation: p.inc})
			require.NoError(t, err)
			p.both(del, nil, "delete")
			for who, m := range map[string]*Machine{"log": p.a, "restored": p.b} {
				for id := range m.state.DeadLetters {
					t.Logf("%s: dead letter %d still pending after delete", who, id)
					break
				}
				if len(m.state.DeadLetters) == 0 {
					require.Empty(t, journalHolds(m), "%s: every span lease is released", who)
					require.Zero(t, m.state.messages, who)
					require.Zero(t, m.state.bodies, who)
					require.Zero(t, m.state.coldBytes, who)
					require.Zero(t, m.state.headed, who)
				}
			}
		})
	}
}

// TestTailCaptureSurvivesLaterMutation: attack 3. A capture taken with a partly filled last
// chunk must encode the same bytes whatever the live machine does before the encoder runs:
// appends into the shared chunk (packed, general, logical column, heads), refills, purge.
func TestTailCaptureSurvivesLaterMutation(t *testing.T) {
	for _, mutate := range []string{"append", "drain", "purge", "requeue-and-append"} {
		t.Run(mutate, func(t *testing.T) {
			rng := rand.New(rand.NewPCG(11, 0x77))
			p := newRevPair(t, QueueSpec{}, 4000, 1)
			header := dictHeader("ex", 40)
			publish := func(dict bool) {
				n := 2 + rng.IntN(MaxPublishBatchMessages-1)
				records := make([]PublishRecord, n)
				for i := range records {
					records[i] = PublishRecord{Body: pattern(1+rng.IntN(100), rng.Uint64())}
					if dict && rng.IntN(2) == 0 {
						records[i] = PublishRecord{Prefix: header, Body: pattern(40, rng.Uint64())}
					}
				}
				p.publish(records, "publish")
			}
			q := p.a.state.Queues[queueName]
			for q.readyLen() < tailRouteDepth+tailChunkRecords+tailChunkRecords/2 {
				publish(false) // no heads, no general records before the capture
			}
			require.NotZero(t, q.tail.n%tailChunkRecords, "the last chunk is partly filled")
			want, wantRefs := revSnapshot(t, p.a)
			encode := p.a.CaptureRefSnapshot()
			switch mutate {
			case "append":
				for range 200 {
					publish(true)
				}
			case "drain":
				for q.readyLen() != 0 {
					before := len(p.flights[1])
					p.claim(1, MaxClaimBatchMessages, 0, "drain")
					got := slices.Clone(p.flights[1][before:])
					p.flights[1] = p.flights[1][:before]
					p.settle(1, AckMessage, got, "ack")
				}
				for range 400 {
					publish(true)
				}
			case "purge":
				purge, err := EncodeCommand(QueueCommand{Kind: PurgeQueue, Queue: queueName, Incarnation: p.inc})
				require.NoError(t, err)
				p.both(purge, nil, "purge")
				for range 700 {
					publish(true)
				}
			case "requeue-and-append":
				p.claim(1, MaxClaimBatchMessages, 0, "claim")
				p.settle(1, RequeueMessage, p.flights[1], "requeue")
				// A non-compactable publish lands as a general record in the shared chunk.
				wire := publishWire(t, []byte("general"))
				_, err := p.a.ApplyJournaled(wire, false, nil)
				require.NoError(t, err)
				for range 200 {
					publish(true)
				}
			}
			got, refs, err := encode()
			require.NoError(t, err)
			require.True(t, slices.Equal(want, got), "the capture's bytes changed after the live machine moved on")
			require.Equal(t, wantRefs, fmt.Sprint(refs))
		})
	}
}

// TestTailExpiryThroughTheTail: attack 4. Every message of a deep TTL queue expires through
// refills; the expirations map empties with the queue and a mid-way restore keeps tail expiries.
func TestTailExpiryThroughTheTail(t *testing.T) {
	p := newRevPair(t, QueueSpec{Policy: &QueuePolicySpec{MessageTTLMS: 1000, HasMessageTTL: true}}, 1000, 1)
	now := int64(5_000_000_000_000)
	const total = tailRouteDepth + 3*tailChunkRecords
	for i := 0; i < total; i += 4 {
		records := make([]PublishRecord, 4)
		for j := range records {
			records[j] = PublishRecord{Body: pattern(20, uint64(i+j)), NowUnixNS: now}
		}
		p.publish(records, "publish")
		now += 100_000 // 0.1 ms per batch: the whole fill takes 0.72 s, under the 1 s TTL
	}
	q := p.a.state.Queues[queueName]
	require.Equal(t, total, q.readyLen())
	require.Len(t, expiries(q), total, "every ready message, head or tail, has an expiration")
	p.restore()
	require.Len(t, expiries(p.b.state.Queues[queueName]), total)
	p.compare("after restore", true)
	// Half the queue is past its TTL.
	half := now - int64(total/4/4)*100_000 + 1_000_000_000 // three quarters of the batches are past their TTL
	describe := func(at int64) QueueResponse {
		c, err := EncodeCommand(QueueCommand{Kind: DescribeQueue, Queue: queueName, Incarnation: p.inc, NowUnixNS: at})
		require.NoError(t, err)
		return p.both(c, nil, "describe")
	}
	mid := describe(half)
	t.Logf("ready after three quarters of the TTLs passed: %d of %d; expirations=%d", mid.Queue.Ready, total, len(expiries(q)))
	require.Less(t, mid.Queue.Ready, uint64(total-tailRouteDepth), "expiry went past the first head into the tail")
	require.Equal(t, int(mid.Queue.Ready), len(expiries(q)))
	p.compare("half expired", true)
	end := describe(now + 5_000_000_000)
	require.Zero(t, end.Queue.Ready)
	for who, m := range map[string]*Machine{"log": p.a, "restored": p.b} {
		mq := m.state.Queues[queueName]
		require.Empty(t, mq.expirations, who)
		require.Zero(t, mq.readyBytes, who)
		require.Zero(t, m.state.messages, who)
		require.Zero(t, m.state.bodies, who)
		require.Empty(t, journalHolds(m), who)
	}
}

// revIDs is the ready IDs of the test queue in order, head then tail, with the redelivered flag.
func revIDs(m *Machine) []string {
	q := m.state.Queues[queueName]
	var out []string
	add := func(msg messageState) error {
		out = append(out, fmt.Sprintf("%d/%v", msg.ID, msg.Redelivered))
		return nil
	}
	for _, msg := range q.Ready {
		_ = add(msg)
	}
	_ = q.tail.each(add)
	return out
}

// TestTailDiscardTransientWithTail: attack 4/5. The standalone restart discard on a deep queue
// (head and tail, flights released first) must keep exactly what an inline twin keeps.
func TestTailDiscardTransientWithTail(t *testing.T) {
	for _, allTransientHead := range []bool{false, true} {
		t.Run(fmt.Sprintf("allTransientHead=%v", allTransientHead), func(t *testing.T) {
			rng := rand.New(rand.NewPCG(3, 9))
			f := newColdFix(t)
			const total = tailRouteDepth + 3*tailChunkRecords + 77
			for n := 0; n < total; {
				bodies := make([][]byte, min(MaxPublishBatchMessages, total-n))
				for i := range bodies {
					mode := byte(1 + rng.IntN(2))
					if allTransientHead && n+i < tailRouteDepth {
						mode = 1
					}
					bodies[i] = recoveryEnvelope(t, mode)
				}
				f.publishBatch(bodies, rng.IntN(5))
				n += len(bodies)
			}
			q := f.m.state.Queues[queueName]
			require.Equal(t, total, q.readyLen())
			require.Positive(t, q.tail.n)
			for range 20 {
				f.mustRun(f.claim(MaxClaimBatchMessages))
			}
			recovery, err := EncodeCommand(QueueCommand{Kind: DiscardTransientMessages})
			require.NoError(t, err)
			got, err := f.m.ApplyJournaled(recovery, true, nil)
			require.NoError(t, err)
			want := f.twin.Apply(recovery)
			require.Equal(t, want, got, "discard reply")
			resp, err := DecodeResponse(got)
			require.NoError(t, err)
			tq := f.twin.state.Queues[queueName]
			t.Logf("discarded=%d kept=%d (head=%d tail=%d)", resp.Count, q.readyLen(), len(q.Ready), q.tail.n)
			require.False(t, len(q.Ready) == 0 && q.tail.n != 0, "I3")
			require.Equal(t, revIDs(f.twin), revIDs(f.m), "kept messages, in order")
			require.Equal(t, tq.readyBytes, q.readyBytes)
			require.Equal(t, f.twin.state.messages, f.m.state.messages)
			require.Equal(t, f.twin.state.bodies, f.m.state.bodies)
			// The kept queue still serves, restores and empties.
			restored := restoreTailFix(t, f)
			require.Equal(t, revIDs(f.twin), revIDs(restored))
			purge, err := EncodeCommand(QueueCommand{Kind: PurgeQueue, Queue: queueName, Incarnation: f.inc})
			require.NoError(t, err)
			_, err = restored.ApplyCommitted(purge, true)
			require.NoError(t, err)
			require.Zero(t, restored.state.messages)
			require.Zero(t, restored.state.coldBytes)
			require.Empty(t, journalHolds(restored))
		})
	}
}

// TestTailEmptyPayloadSnapshotBytes: attack 6. A dictionary record whose stored part is empty
// (a zero-length payload) is not a journal reference: its envelope is inline in the state and in
// the snapshot. The test measures snapshot bytes per such message and scales to the caps.
func TestTailEmptyPayloadSnapshotBytes(t *testing.T) {
	p := newRevPair(t, QueueSpec{}, 10, 1)
	header := dictHeader("amq.topic", 0)
	const n = 64000
	for i := 0; i < n; i += MaxPublishBatchMessages {
		records := make([]PublishRecord, MaxPublishBatchMessages)
		for j := range records {
			records[j] = PublishRecord{Prefix: header}
		}
		p.publish(records, "publish")
	}
	q := p.a.state.Queues[queueName]
	require.Equal(t, n, q.readyLen())
	inline := 0
	count := func(msg messageState) error {
		if msg.cold == nil {
			inline++
		}
		return nil
	}
	for _, msg := range q.Ready {
		_ = count(msg)
	}
	_ = q.tail.each(count)
	base, _ := revSnapshot(t, newRevPair(t, QueueSpec{}, 10, 1).a)
	state, _ := revSnapshot(t, p.a)
	per := float64(len(state)-len(base)) / n
	t.Logf("header=%d B; inline (no journal ref) messages: %d of %d; tail=%d records; snapshot %.1f B/message",
		len(header), inline, n, q.tail.n, per)
	t.Logf("at the old cap 2M: %.0f MiB; at the new cap 8M: %.0f MiB; limit maxSnapshotBytes=%d MiB",
		per*2e6/(1<<20), per*8e6/(1<<20), maxSnapshotBytes>>20)
	require.LessOrEqual(t, per*maxIndexedMessages, float64(maxSnapshotBytes), "a full shard of these messages must still snapshot")
}

// TestTailTwinOracle: attacks 2 and 4 against an oracle. The journaled machine (deep, with a
// tail, restored mid-stream) must give the replies and the counts of an inline twin that has no
// tail, under drop-head (count and bytes), dead-lettering and TTL.
func TestTailTwinOracle(t *testing.T) {
	tailTwinOracle(t, map[string]twinPolicy{
		"maxlen":     {policy: QueuePolicySpec{MaxLength: twinMaxLength, HasMaxLength: true}},
		"maxlen-dlx": {policy: QueuePolicySpec{MaxLength: twinMaxLength, HasMaxLength: true}, dlx: true},
	})
}

// TestTailTwinOracleBytesAndReject is TestTailTwinOracle bounded by bytes, and by length with
// publishes refused instead of the head dropped.
func TestTailTwinOracleBytesAndReject(t *testing.T) {
	tailTwinOracle(t, map[string]twinPolicy{
		"maxlen-bytes": {policy: QueuePolicySpec{MaxLengthBytes: twinMaxLength * 100, HasMaxLengthBytes: true}},
		"reject":       {policy: QueuePolicySpec{MaxLength: twinMaxLength, HasMaxLength: true, Overflow: "reject-publish"}},
	})
}

// TestTailTwinOracleTTL is TestTailTwinOracle under a queue TTL.
func TestTailTwinOracleTTL(t *testing.T) {
	tailTwinOracle(t, map[string]twinPolicy{
		"ttl": {policy: QueuePolicySpec{MessageTTLMS: 150, HasMessageTTL: true}, ttl: true},
	})
}

// TestTailTwinOracleTTLDeadLetter is TestTailTwinOracle under a queue TTL that dead-letters.
func TestTailTwinOracleTTLDeadLetter(t *testing.T) {
	tailTwinOracle(t, map[string]twinPolicy{
		"ttl-dlx": {policy: QueuePolicySpec{MessageTTLMS: 150, HasMessageTTL: true}, ttl: true, dlx: true},
	})
}

// TestTailTwinOracleMessageTTL is TestTailTwinOracle with per-message expiries only: records with
// and without one share spans, so tail runs mix them.
func TestTailTwinOracleMessageTTL(t *testing.T) {
	tailTwinOracle(t, map[string]twinPolicy{"msg-ttl": {ttl: true}})
}

const twinMaxLength = tailRouteDepth + 2*tailChunkRecords

type twinPolicy struct {
	policy QueuePolicySpec
	dlx    bool
	ttl    bool
}

//nolint:gocyclo // a model test's op table and its checks read as one unit; split, a seed's draws hide
func tailTwinOracle(t *testing.T, policies map[string]twinPolicy) {
	const steps = 300 // a restore (step 150), evictions, expiries and refusals
	for name, policy := range policies {
		t.Run(name, func(t *testing.T) {
			rng := rand.New(rand.NewPCG(5, 0x0c))
			f := newColdFix(t)
			for _, m := range []*Machine{f.m, f.twin} {
				spec := &m.state.Queues[queueName].Spec
				pol := policy.policy
				spec.Policy = &pol
				if policy.dlx {
					spec.DeadLetter = &DeadLetterPolicy{Exchange: "dlx"}
				}
			}
			now := int64(9_000_000_000_000)
			var flights []AttemptID
			var evicted, expired, refused, general int
			publish := func() {
				records := make([]PublishRecord, 2+rng.IntN(MaxPublishBatchMessages-1))
				for i := range records {
					records[i] = PublishRecord{Body: pattern(60+rng.IntN(80), rng.Uint64())}
					if policy.ttl {
						records[i].NowUnixNS = now
						if rng.IntN(3) == 0 {
							records[i].ExpiresAtUnixMS = now/1_000_000 + int64(rng.IntN(200))
						}
					}
				}
				wire, err := EncodePublishBatchRecords(queueName, f.inc, records)
				require.NoError(t, err)
				before := f.twin.state.Queues[queueName]
				was, wasDL := len(before.Ready), f.twin.state.LastDeadLetter
				got, err := f.m.ApplyJournaled(wire, true, f.node.append(wire, rng.IntN(9)))
				require.NoError(t, err)
				want, err := f.twin.ApplyCommitted(wire, true)
				require.NoError(t, err)
				require.Equal(t, want, got, "publish reply")
				resp, err := DecodeResponse(got)
				require.NoError(t, err)
				if lost := was + int(resp.Count) - len(before.Ready); lost > 0 {
					if policy.ttl {
						expired += lost
					} else {
						evicted += lost
					}
				}
				refused += len(records) - int(resp.Count)
				_ = wasDL
			}
			check := func(step int) {
				q, tq := f.m.state.Queues[queueName], f.twin.state.Queues[queueName]
				require.Zero(t, tq.tail.n, "the twin has no tail")
				require.False(t, len(q.Ready) == 0 && q.tail.n != 0, "I3 (step %d)", step)
				require.Equal(t, len(tq.Ready), q.readyLen(), "depth (step %d)", step)
				require.Equal(t, tq.readyBytes, q.readyBytes, "ready bytes (step %d)", step)
				if step%64 == 0 || step == steps-1 {
					// Every expiry, by ID; replies (claims after expiry) are compared every step.
					require.Equal(t, expiries(tq), expiries(q), "expirations (step %d)", step)
				}
				require.Equal(t, f.twin.state.bodies, f.m.state.bodies, "bodies (step %d)", step)
				require.Equal(t, f.twin.state.messages, f.m.state.messages, "messages (step %d)", step)
				require.Equal(t, f.twin.state.LastDeadLetter, f.m.state.LastDeadLetter, "dead letters staged (step %d)", step)
				require.Equal(t, len(f.twin.state.DeadLetters), len(f.m.state.DeadLetters), "dead letters (step %d)", step)
				require.Equal(t, f.twin.state.deadLetterCopyBytes, f.m.state.deadLetterCopyBytes, "copy credit (step %d)", step)
				require.Equal(t, tq.LastMessage, q.LastMessage, "last message (step %d)", step)
			}
			var sawTail bool
			for i := 0; i < 1100; i++ {
				publish()
			}
			check(-1)
			for step := range steps {
				now += int64(rng.IntN(400_000))
				claimNow := int64(0)
				if policy.ttl {
					claimNow = now
				}
				switch op := rng.IntN(100); {
				case op < 42:
					publish()
				case op < 45:
					// A publish with no journal source is not compactable: a general record when the tail is not empty.
					wire := publishWire(t, pattern(70, rng.Uint64()))
					got, err := f.m.ApplyJournaled(wire, true, nil)
					require.NoError(t, err)
					require.Equal(t, f.twin.Apply(wire), got, "plain publish reply")
					general++
				case op < 65:
					r := f.mustRun(f.cmd(QueueCommand{Kind: ClaimBatch, ClaimLimit: uint32(1 + rng.IntN(MaxClaimBatchMessages)), ClaimBytes: MaxClaimBatchBytes, NowUnixNS: claimNow}))
					resp, err := DecodeResponse(r.got)
					require.NoError(t, err)
					for _, d := range resp.Deliveries {
						flights = append(flights, d.Attempt)
					}
				case op < 90:
					if len(flights) != 0 {
						i := rng.IntN(len(flights))
						c := QueueCommand{Kind: AckMessage, Attempt: flights[i]}
						switch r := rng.IntN(10); {
						case r < 4:
							c.Kind = RequeueMessage
						case r < 6:
							c.Kind = DropMessage
							if policy.dlx {
								c.RejectedAt = now
							}
						}
						flights = slices.Delete(flights, i, i+1)
						f.mustRun(f.cmd(c))
					}
				case op < 93:
					// Drain two chunks through the head.
					for range 2 * tailChunkRecords / MaxClaimBatchMessages {
						r := f.mustRun(f.cmd(QueueCommand{Kind: ClaimBatch, ClaimLimit: MaxClaimBatchMessages, ClaimBytes: MaxClaimBatchBytes, NowUnixNS: claimNow}))
						resp, err := DecodeResponse(r.got)
						require.NoError(t, err)
						for _, d := range resp.Deliveries {
							f.mustRun(f.cmd(QueueCommand{Kind: AckMessage, Attempt: d.Attempt}))
						}
					}
				default:
					for range 30 {
						publish()
					}
				}
				if step%300 == 150 {
					f.m = restoreTailFix(t, f)
				}
				sawTail = sawTail || f.m.state.Queues[queueName].tail.n != 0
				check(step)
			}
			t.Logf("%s: ready=%d tail=%d evicted=%d expired=%d refused=%d deadLetters=%d sourceless publishes=%d", name,
				f.m.state.Queues[queueName].readyLen(), f.m.state.Queues[queueName].tail.n, evicted, expired, refused, f.m.state.LastDeadLetter, general)
			require.True(t, sawTail)
			// Each arm reached the regime it names.
			pol := policy.policy
			require.Equal(t, (pol.HasMaxLength || pol.HasMaxLengthBytes) && pol.Overflow != "reject-publish", evicted > 0, "evictions")
			if pol.HasMessageTTL {
				require.Positive(t, expired, "expiries")
			} else if !policy.ttl {
				require.Zero(t, expired, "expiries")
			}
			require.Equal(t, pol.Overflow == "reject-publish", refused > 0, "refusals")
		})
	}
}

// TestTailConcurrentEncode: attack 3 under the race detector. The encoder of a capture runs on
// another goroutine, as the checkpoint does, while apply keeps appending to the shared chunks,
// refilling, requeueing and purging.
func TestTailConcurrentEncode(t *testing.T) {
	rng := rand.New(rand.NewPCG(13, 0x41))
	p := newRevPair(t, QueueSpec{}, 4000, 1)
	header := dictHeader("ex", 40)
	publish := func() {
		records := make([]PublishRecord, 2+rng.IntN(MaxPublishBatchMessages-1))
		for i := range records {
			records[i] = PublishRecord{Body: pattern(1+rng.IntN(100), rng.Uint64())}
			if rng.IntN(2) == 0 {
				records[i] = PublishRecord{Prefix: header, Body: pattern(40, rng.Uint64())}
			}
		}
		p.publish(records, "publish")
	}
	q := p.a.state.Queues[queueName]
	for q.readyLen() < tailRouteDepth+2*tailChunkRecords+tailChunkRecords/2 {
		publish()
	}
	for round := range 6 {
		want, wantRefs := revSnapshot(t, p.a)
		encode := p.a.CaptureRefSnapshot()
		type result struct {
			state []byte
			refs  string
			err   error
		}
		done := make(chan result, 1)
		go func() {
			state, refs, err := encode()
			done <- result{state, fmt.Sprint(refs), err}
		}()
		for range 60 {
			publish()
		}
		wire := publishWire(t, []byte("general"))
		_, err := p.a.ApplyJournaled(wire, false, nil)
		require.NoError(t, err)
		for range 150 {
			before := len(p.flights[1])
			p.claim(1, MaxClaimBatchMessages, 0, "drain")
			got := slices.Clone(p.flights[1][before:])
			p.flights[1] = p.flights[1][:before]
			if round%2 == 0 {
				p.settle(1, RequeueMessage, got[:len(got)/2], "requeue")
				p.settle(1, AckMessage, got[len(got)/2:], "ack")
			} else {
				p.settle(1, AckMessage, got, "ack")
			}
		}
		if round == 4 {
			purge, err := EncodeCommand(QueueCommand{Kind: PurgeQueue, Queue: queueName, Incarnation: p.inc})
			require.NoError(t, err)
			p.both(purge, nil, "purge")
		}
		for q.readyLen() < tailRouteDepth+2*tailChunkRecords+tailChunkRecords/2 {
			publish()
		}
		r := <-done
		require.NoError(t, r.err)
		require.True(t, slices.Equal(want, r.state), "round %d: the capture's bytes changed while apply ran", round)
		require.Equal(t, wantRefs, r.refs)
	}
}

// settleAll settles attempts in batches of at most MaxSettlementBatch.
func (p *revPair) settleAll(s SessionID, kind QueueCommandKind, attempts []AttemptID, what string) {
	p.t.Helper()
	for len(attempts) != 0 {
		n := min(len(attempts), MaxSettlementBatch)
		p.settle(s, kind, attempts[:n], what)
		attempts = attempts[n:]
	}
}

// TestTailDeepRequeuesAfterRestore (s2-review round 2): two sessions hold interleaved flights;
// one session's flights are returned, deepening the log replica's head, and then a replica
// restores, splitting by count, so its tail starts far below the other session's newest flights.
// Requeuing the newest makes one requeue move several tail chunks into the head, with their expiry
// bases. Both replicas must keep the same order, effective expiries, content and snapshot bytes.
func TestTailDeepRequeuesAfterRestore(t *testing.T) { tailDeepRequeuesAfterRestore(t, false) }

// TestTailDeepRequeuesAfterRestoreWithTTL is TestTailDeepRequeuesAfterRestore
// with per-message expiries, so the moved chunks carry expiry bases.
func TestTailDeepRequeuesAfterRestoreWithTTL(t *testing.T) { tailDeepRequeuesAfterRestore(t, true) }

func tailDeepRequeuesAfterRestore(t *testing.T, ttl bool) {
	const span, taken = 64, 2 * (tailRouteDepth + 2*tailChunkRecords)
	const depth = taken + tailChunkRecords
	p := newRevPair(t, QueueSpec{}, 1<<20, 2)
	for n := 0; n < depth; n += span {
		records := make([]PublishRecord, span)
		for i := range records {
			records[i] = PublishRecord{Body: pattern(16, uint64(n+i))}
			if ttl {
				records[i].NowUnixNS, records[i].ExpiresAtUnixMS = 1_000_000_000_000, 1<<50+int64(n/1024)
			}
		}
		p.publish(records, "publish")
	}
	// Session 1 takes three batches for each of session 2's, so their IDs interleave and
	// session 1's deliveries are more than a restored head holds.
	for b := 0; len(p.flights[1])+len(p.flights[2]) < taken; b++ {
		s := SessionID(1)
		if b%4 == 3 {
			s = 2
		}
		p.claim(s, MaxClaimBatchMessages, 0, "claim")
	}
	// Session 1's deliveries are returned (not redelivered, so the restored tail packs them
	// with their expiry bases), newest first, so each lands at the front of the log head.
	slices.Reverse(p.flights[1])
	p.settleAll(1, ReturnMessage, p.flights[1], "session 1 back")
	p.flights[1] = nil
	p.restore()
	same := func(what string) {
		t.Helper()
		qa, qb := p.a.state.Queues[queueName], p.b.state.Queues[queueName]
		require.Equal(t, revIDs(p.a), revIDs(p.b), "ready order: %s", what)
		require.Equal(t, expiries(qa), expiries(qb), "effective expiries: %s", what)
		p.compare(what, true)
	}
	same("restored")
	// Session 2's newest flight goes back first: it lies behind several restored tail chunks.
	newest := slices.Clone(p.flights[2])
	slices.Reverse(newest)
	qb := p.b.state.Queues[queueName]
	before := qb.tail.n
	p.settle(2, RequeueMessage, newest[:1], "newest back")
	moved := before - qb.tail.n
	t.Logf("one requeue moved %d tail records (%d chunks) into the restored replica's head", moved, moved/tailChunkRecords)
	same("newest back")
	require.GreaterOrEqual(t, moved, 2*tailChunkRecords, "one requeue moved several chunks")
	p.settleAll(2, AckMessage, newest[1:], "the rest acked")
	p.flights[2] = nil
	same("the rest acked")
	for p.a.state.Queues[queueName].readyLen() != 0 {
		p.claim(1, MaxClaimBatchMessages, 0, "drain")
	}
	same("drained")
}

// TestTailDiscardRefillKeepsExpiries (s2-review round 2): the restart discard drops the whole
// head (all transient), so the head is refilled from the tail inside the discard. The refilled
// records' expiries, held as run bases, must reach the expirations map as the twin has them.
func TestTailDiscardRefillKeepsExpiries(t *testing.T) {
	f := newColdFix(t)
	const total = tailRouteDepth + 3*tailChunkRecords
	for n := 0; n < total; n += MaxPublishBatchMessages {
		records := make([]PublishRecord, MaxPublishBatchMessages)
		for i := range records {
			mode := byte(2)
			if n+i < tailRouteDepth {
				mode = 1 // the head is transient
			}
			records[i] = PublishRecord{Body: recoveryEnvelope(t, mode), ExpiresAtUnixMS: 1<<50 + int64(n/1024)}
		}
		wire, err := EncodePublishBatchRecords(queueName, f.inc, records)
		require.NoError(t, err)
		f.publishWire(wire, f.node.append(wire, 1))
	}
	q, tq := f.m.state.Queues[queueName], f.twin.state.Queues[queueName]
	require.Equal(t, total-tailRouteDepth, q.tail.n)
	require.Len(t, q.expirations, tailRouteDepth, "only the head's expiries are in the map")
	discard, err := EncodeCommand(QueueCommand{Kind: DiscardTransientMessages})
	require.NoError(t, err)
	got, err := f.m.ApplyJournaled(discard, true, nil)
	require.NoError(t, err)
	require.Equal(t, f.twin.Apply(discard), got, "discard reply")
	require.Equal(t, tailChunkRecords, len(q.Ready), "the head was refilled inside the discard")
	require.Equal(t, revIDs(f.twin), revIDs(f.m))
	require.Equal(t, expiries(tq), expiries(q), "effective expiries after the discard")
	for _, m := range q.Ready {
		require.NotZero(t, q.expirations[m.ID], "head message %d has its expiry in the map, where the expiry sweep reads it", m.ID)
	}
}
