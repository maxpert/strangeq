package clusterqueue

import (
	"bytes"
	"encoding/binary"
	"hash/crc32"
	"testing"

	"github.com/maxpert/amqp-go/internal/clusterpayload"
	"github.com/stretchr/testify/require"
)

const (
	refPull = "/ref-pull"
	refPush = "/ref-push"
	refDLQ2 = "/ref-dlq2"
	refN    = 3
)

// refShape is one body class of the stored cluster envelope.
type refShape struct {
	name    string
	kind    byte
	payload []byte
}

func refShapes() []refShape {
	text := func(n int, seed uint64) []byte {
		return bytes.Repeat(pattern(48, seed), n/48+1)[:n]
	}
	return []refShape{
		{"raw-100B", clusterpayload.RawEnvelope, pattern(100, 1)},
		{"raw-1KiB", clusterpayload.RawEnvelope, pattern(1<<10, 2)},
		{"raw-40KiB", clusterpayload.RawEnvelope, pattern(40<<10, 3)},
		{"packed-100KiB", clusterpayload.PackedEnvelope, text(100<<10, 4)},
		{"small-packed-2KiB", clusterpayload.SmallPackedEnvelope, text(2<<10, 5)},
	}
}

// refHeader builds a cluster envelope header: kind, lengths, exchange, routing
// key and an AMQP content header whose body-size field is size.
func refHeader(kind byte, exchange, key string, props []byte, size uint64) []byte {
	content := make([]byte, 14, 14+len(props))
	binary.BigEndian.PutUint16(content[0:2], 60)
	binary.BigEndian.PutUint64(content[4:12], size)
	content = append(content, props...)
	header := []byte{kind, byte(len(exchange)), byte(len(key)), 0, 0, 0, 0}
	binary.BigEndian.PutUint32(header[3:7], uint32(len(content)))
	header = append(header, exchange...)
	header = append(header, key...)
	return append(header, content...)
}

// record is the i-th message of the shape, as the broker stores it.
func (s refShape) record(i int) PublishRecord {
	payload := bytes.Clone(s.payload)
	payload[0] ^= byte(i + 1)
	payload[len(payload)/2] ^= byte(i)
	header := refHeader(s.kind, "orig-ex", "orig.key", pattern(24, uint64(i)), uint64(len(payload)))
	switch s.kind {
	case clusterpayload.RawEnvelope:
		return PublishRecord{Prefix: header, Body: payload}
	case clusterpayload.PackedEnvelope:
		if packed := clusterpayload.Pack(payload); len(packed) != 0 {
			return PublishRecord{Prefix: header, Body: packed, Packed: true}
		}
	default:
		if packed, kind := clusterpayload.PackSmall(payload); len(packed) != 0 && kind == s.kind {
			return PublishRecord{Prefix: header, Body: packed, Packed: true}
		}
	}
	panic("shape did not pack: " + s.name)
}

// refLogical is the unpacked envelope size of a stored record.
func refLogical(r PublishRecord) int {
	props := 7 + int(r.Prefix[1]) + int(r.Prefix[2])
	return len(r.Prefix) + int(binary.BigEndian.Uint64(r.Prefix[props+4:props+12]))
}

type refFlavour struct {
	name       string
	opts       spliceOpts
	inlineFull bool
}

func refFlavours() []refFlavour {
	return []refFlavour{
		{"plain", spliceOpts{}, false},
		{"inline-budget-full", spliceOpts{}, true},
		{"hot", spliceOpts{hot: true}, false},
		{"assign", spliceOpts{assign: true}, false},
		{"hot-assign", spliceOpts{hot: true, assign: true}, false},
	}
}

// refPair feeds one command stream to two machines. cp moves dead letters by
// the copy command (kind 22), rf by reference (kind 25).
type refPair struct {
	t      *testing.T
	cp, rf *spliceFix
	shape  refShape
	fl     refFlavour
	ids    []uint64
	push   AssignmentRequest
	cur    [][]byte // the stored envelope of message i as the next move sees it
	skip   []int    // its header length
}

func newRefPair(t *testing.T, fl refFlavour, shape refShape, pushPrefetch uint32) *refPair {
	t.Helper()
	p := &refPair{t: t, shape: shape, fl: fl}
	for _, f := range []**spliceFix{&p.cp, &p.rf} {
		*f = newSpliceFix(t, fl.opts)
		g := *f
		g.declare(refPull, true)
		g.declare(refDLQ2, false)
		targets := []string{refPull}
		if fl.opts.assign {
			g.declare(refPush, false)
			p.push = g.consume(refPush, pushPrefetch)
			targets = append(targets, refPush)
		}
		for i := range refN {
			g.publish(shape.record(i))
		}
		ids := g.reject(queueName, refN)
		for _, id := range ids {
			g.plan(id, targets...)
		}
		if fl.inlineFull {
			g.m.state.inlineBytes = maxInlineBodyBytes
		}
		p.ids = ids
	}
	for i := range refN {
		record := shape.record(i)
		p.cur = append(p.cur, record.stored())
		p.skip = append(p.skip, len(record.Prefix))
	}
	return p
}

func (p *refPair) targets() []string {
	if p.fl.opts.assign {
		return []string{refPull, refPush}
	}
	return []string{refPull}
}

// header is the new envelope header of message i in generation gen.
func (p *refPair) header(gen, i int) []byte {
	size := uint64(len(p.shape.payload))
	if gen == 1 {
		return refHeader(p.shape.kind, "dlx-"+queueName, "dead", pattern(180, uint64(10+i)), size)
	}
	return refHeader(p.shape.kind, "dlx-"+refPull, "dead-2", pattern(30, uint64(20+i)), size)
}

func (p *refPair) headers(gen int) [][]byte {
	out := make([][]byte, refN)
	for i := range out {
		out[i] = p.header(gen, i)
	}
	return out
}

// moveAll moves the pending dead letters ids to target, once by copy on cp and
// once by reference on rf, and requires identical replies.
func (p *refPair) moveAll(target string, ids []uint64, headers [][]byte) {
	p.t.Helper()
	var copies []DeadLetterPublishRecord
	var refs []DeadLetterRefRecord
	for i, id := range ids {
		copies = append(copies, DeadLetterPublishRecord{Move: id, Record: PublishRecord{
			Prefix: headers[i], Body: p.cur[i][p.skip[i]:], Packed: p.shape.kind != clusterpayload.RawEnvelope}})
		refs = append(refs, DeadLetterRefRecord{Move: id, Skip: uint32(p.skip[i]), Prefix: headers[i]})
	}
	copyWire, err := EncodeDeadLetterPublishBatch(target, p.cp.inc[target], copies)
	require.NoError(p.t, err)
	refWire, err := EncodeDeadLetterRefMoves(target, p.rf.inc[target], refs)
	require.NoError(p.t, err)
	want, got := p.cp.applyJournaled(copyWire), p.rf.applyJournaled(refWire)
	require.Equal(p.t, want, got, "the reply must not depend on how the move is stored")
	reply := mustDecode(p.t, got)
	require.NoError(p.t, reply.Err())
	require.EqualValues(p.t, len(ids), reply.Count)
	require.EqualValues(p.t, 1<<len(ids)-1, reply.DeadLetterApplied)
}

// advance records that every message now stores headers in place of its old header.
func (p *refPair) advance(headers [][]byte) {
	for i := range p.cur {
		p.cur[i] = concat(headers[i], p.cur[i][p.skip[i]:])
		p.skip[i] = len(headers[i])
	}
}

// firstGeneration moves every message to every target.
func (p *refPair) firstGeneration() {
	p.t.Helper()
	headers := p.headers(1)
	for _, target := range p.targets() {
		p.moveAll(target, p.ids, headers)
	}
	p.advance(headers)
	require.Zero(p.t, p.cp.m.state.splicedBytes, "the copy path splices nothing")
	require.NotZero(p.t, p.rf.m.state.splicedBytes, "the reference path shares the source record")
}

// secondGeneration rejects the messages in refPull and moves them to refDLQ2.
func (p *refPair) secondGeneration() []uint64 {
	p.t.Helper()
	var ids [2][]uint64
	for i, f := range []*spliceFix{p.cp, p.rf} {
		ids[i] = f.reject(refPull, refN)
		for _, id := range ids[i] {
			f.plan(id, refDLQ2)
		}
	}
	require.Equal(p.t, ids[0], ids[1])
	headers := p.headers(2)
	p.moveAll(refDLQ2, ids[0], headers)
	p.advance(headers)
	return ids[0]
}

func (p *refPair) both(what string, get func(f *spliceFix) []byte) []byte {
	p.t.Helper()
	want, got := get(p.cp), get(p.rf)
	require.Equal(p.t, want, got, what)
	return got
}

type refCounters struct {
	bodies, messages, copyBytes, copySlots, planBytes, savings uint64
	lastDeadLetter                                             uint64
}

func countersOf(m *Machine) refCounters {
	s := &m.state
	return refCounters{s.bodies, s.messages, s.deadLetterCopyBytes, s.deadLetterCopySlots, s.deadLetterPlanBytes,
		s.packingSavings, s.LastDeadLetter}
}

// sameState compares everything replicated except splicedBytes, plus every delivered byte.
func (p *refPair) sameState() {
	p.t.Helper()
	require.Equal(p.t, countersOf(p.cp.m), countersOf(p.rf.m))
	require.Equal(p.t, deliveredAll(p.t, p.cp.m), deliveredAll(p.t, p.rf.m))
	for _, name := range []string{queueName, refPull, refPush, refDLQ2} {
		if p.cp.inc[name] == 0 {
			continue
		}
		p.both("describe "+name, func(f *spliceFix) []byte {
			reply := apply(p.t, f.m, QueueCommand{Kind: DescribeQueue, Queue: name})
			return mustEncodeReply(p.t, reply)
		})
	}
	require.Equal(p.t, p.cp.m.state.Version, p.rf.m.state.Version)
}

func mustEncodeReply(t *testing.T, r QueueResponse) []byte {
	t.Helper()
	out, err := encodeQueueReply(r)
	require.NoError(t, err)
	return out
}

func (f *spliceFix) send(c QueueCommand) []byte {
	f.t.Helper()
	wire, err := EncodeCommand(c)
	require.NoError(f.t, err)
	reply, err := f.m.ApplyCommitted(wire, true)
	require.NoError(f.t, err)
	return reply
}

// step sends a command in the queue's first session and advances its sequence.
func (f *spliceFix) step(queue string, kind QueueCommandKind, mutate func(*QueueCommand)) []byte {
	f.t.Helper()
	c := f.sessions[queue]
	c.Kind, c.Sequence, c.Attempt, c.RejectedAt = kind, c.Sequence+1, 0, 0
	if mutate != nil {
		mutate(&c)
	}
	reply := f.send(c)
	f.sessions[queue] = c
	return reply
}

func (f *spliceFix) openSecond(queue string, prefetch uint32) QueueCommand {
	f.t.Helper()
	open := QueueCommand{Kind: OpenQueueSession, Queue: queue, Incarnation: f.inc[queue], Session: 2, Owner: "second",
		Prefetch: prefetch, Deadline: deadLetterTestTime}
	require.NoError(f.t, apply(f.t, f.m, open).Err())
	return QueueCommand{Queue: queue, Incarnation: f.inc[queue], Session: 2, Owner: "second"}
}

// expected is what a client must receive for message i after gen moves.
func (p *refPair) expected() [][]byte { return p.cur }

// evictHot drops every hot copy so reads take the checked journal path.
func evictHot(f *spliceFix) {
	if f.cache == nil {
		return
	}
	seen := map[*hotPayloadEntry]bool{}
	visit := func(m messageState) {
		if m.cold == nil || m.cold.hotPayload == nil || seen[m.cold.hotPayload] {
			return
		}
		seen[m.cold.hotPayload] = true
		f.cache.mu.Lock()
		f.cache.removeLocked(m.cold.hotPayload)
		f.cache.mu.Unlock()
	}
	for _, entry := range f.m.state.DeadLetters {
		visit(entry.Message)
	}
	for _, q := range f.m.state.Queues {
		for _, m := range q.Ready {
			visit(m)
		}
		for _, s := range q.Sessions {
			for _, m := range s.Flights {
				visit(m)
			}
		}
	}
}

// restoreLike replaces f's machine with one restored from its own snapshot.
func restoreLike(t *testing.T, f *spliceFix) {
	t.Helper()
	state, refs, legacy := capture(t, f.m)
	require.False(t, legacy)
	rj := &fakeJournal{data: f.j.data}
	var m Machine
	switch {
	case f.opts.hot && f.opts.assign:
		f.cache = NewHotPayloadCache()
		m = NewHotPayloadAssignmentMachine(f.cache)
	case f.opts.hot:
		f.cache = NewHotPayloadCache()
		m = NewHotPayloadMachine(f.cache)
	case f.opts.assign:
		m = NewAssignmentMachine()
	}
	require.NoError(t, m.RestoreRefs(state, refs, rj.retain))
	require.Equal(t, f.m.state.splicedBytes, m.state.splicedBytes, "restore rebuilds splicedBytes")
	again, _, _ := capture(t, &m)
	require.Equal(t, state, again, "the v3 snapshot round-trips byte for byte")
	f.m, f.j = &m, rj
}

type refPath struct {
	name     string
	assign   bool
	prefetch uint32
	run      func(p *refPair)
}

func refPaths() []refPath {
	return []refPath{
		{name: "claim and ack", run: func(p *refPair) {
			for i := range refN {
				reply := p.both("claim", func(f *spliceFix) []byte { return f.step(refPull, ClaimMessage, nil) })
				claimed := mustDecode(p.t, reply)
				require.Equal(p.t, p.expected()[i], claimed.Result.Delivery.Body)
				p.both("ack", func(f *spliceFix) []byte {
					return f.step(refPull, AckMessage, func(c *QueueCommand) { c.Attempt = claimed.Result.Delivery.Attempt })
				})
			}
			p.sameState()
		}},
		{name: "claim batch", run: func(p *refPair) {
			sessions := [2]QueueCommand{p.cp.openSecond(refPull, 8), p.rf.openSecond(refPull, 8)}
			var replies [2][]byte
			for i, f := range []*spliceFix{p.cp, p.rf} {
				c := sessions[i]
				c.Kind, c.Sequence, c.ClaimLimit, c.ClaimBytes = ClaimBatch, 1, 8, MaxClaimBatchBytes
				replies[i] = f.send(c)
			}
			require.Equal(p.t, replies[0], replies[1])
			batch := mustDecode(p.t, replies[1])
			require.Len(p.t, batch.Deliveries, refN)
			for i, d := range batch.Deliveries {
				require.Equal(p.t, p.expected()[i], d.Body)
			}
			p.sameState()
		}},
		{name: "ack and claim", run: func(p *refPair) {
			sessions := [2]QueueCommand{p.cp.openSecond(refPull, 2), p.rf.openSecond(refPull, 2)}
			var replies [2][]byte
			for i, f := range []*spliceFix{p.cp, p.rf} {
				c := sessions[i]
				c.Kind, c.Sequence, c.ClaimLimit, c.ClaimBytes = ClaimBatch, 1, 2, MaxClaimBatchBytes
				replies[i] = f.send(c)
			}
			require.Equal(p.t, replies[0], replies[1])
			first := mustDecode(p.t, replies[1])
			require.Len(p.t, first.Deliveries, 2)
			for i, f := range []*spliceFix{p.cp, p.rf} {
				c := sessions[i]
				c.Kind, c.Sequence, c.Attempts = AckAndClaim, 2, []AttemptID{first.Deliveries[0].Attempt}
				c.ClaimLimit, c.ClaimBytes = 2, MaxClaimBatchBytes
				replies[i] = f.send(c)
			}
			require.Equal(p.t, replies[0], replies[1])
			refill := mustDecode(p.t, replies[1])
			require.Len(p.t, refill.Deliveries, 1)
			require.Equal(p.t, p.expected()[2], refill.Deliveries[0].Body)
			p.sameState()
		}},
		{name: "settlement page", assign: true, prefetch: 1, run: func(p *refPair) {
			for i := range refN - 1 {
				after := AttemptID(i + 1)
				p.both("ack with page", func(f *spliceFix) []byte {
					return f.send(QueueCommand{Kind: AckMessage, Queue: refPush, Incarnation: f.inc[refPush], Session: 2,
						Owner: "pusher", Sequence: uint64(i + 1), Attempt: after, AssignmentAfter: &after})
				})
			}
			p.sameState()
		}},
		{name: "assignment page", assign: true, prefetch: refN, run: func(p *refPair) {
			frame := p.both("page", func(f *spliceFix) []byte {
				encode, _, err := f.m.CaptureAssignmentPage(p.push)
				require.NoError(p.t, err)
				page, err := encode()
				require.NoError(p.t, err)
				return page
			})
			deliveries, _, err := DecodeAssignmentPage(frame, p.push)
			require.NoError(p.t, err)
			require.Len(p.t, deliveries, refN)
			for i, d := range deliveries {
				require.Equal(p.t, p.expected()[i], d.Body)
			}
			p.sameState()
		}},
		{name: "local page", assign: true, prefetch: refN, run: func(p *refPair) {
			for _, borrow := range []bool{true, false} {
				var bodies [2][][]byte
				for i, f := range []*spliceFix{p.cp, p.rf} {
					encode, _, err := f.m.CaptureLocalAssignmentPage(p.push, borrow)
					require.NoError(p.t, err)
					page, err := encode()
					require.NoError(p.t, err)
					for _, item := range page.Items {
						bodies[i] = append(bodies[i], bytes.Clone(item.Body))
					}
					page.Release()
				}
				require.Equal(p.t, bodies[0], bodies[1], "borrow=%v", borrow)
				require.Equal(p.t, p.expected(), bodies[1])
			}
			p.sameState()
		}},
		{name: "replica page", assign: true, prefetch: refN, run: func(p *refPair) {
			coverage := AssignmentCoverage{Term: 1, First: 1, Last: 1}
			var bodies [2][][]byte
			for i, f := range []*spliceFix{p.cp, p.rf} {
				encode, _, err := f.m.CaptureAssignmentReplica(p.push, coverage)
				require.NoError(p.t, err)
				frame, err := encode()
				require.NoError(p.t, err)
				var deliveries []Delivery
				if IsAssignmentReplica(frame) {
					page, err := DecodeAssignmentReplicaPage(frame, p.push, coverage)
					require.NoError(p.t, err)
					deliveries, _, err = page.Materialize(func(n int, dst []byte) error {
						ref := page.References()[n]
						for _, wire := range f.wires {
							if int(ref.Offset+ref.Length) <= len(wire) &&
								crc32.Checksum(wire[ref.Offset:ref.Offset+ref.Length], journalBodyChecksum) == ref.CRC {
								copy(dst, wire[ref.Offset:ref.Offset+ref.Length])
								return nil
							}
						}
						require.Fail(p.t, "no journal entry holds the referenced body")
						return nil
					})
					require.NoError(p.t, err)
				} else {
					var err error
					deliveries, _, err = DecodeAssignmentPage(frame, p.push)
					require.NoError(p.t, err)
				}
				for _, d := range deliveries {
					bodies[i] = append(bodies[i], bytes.Clone(d.Body))
				}
			}
			require.Equal(p.t, bodies[0], bodies[1])
			require.Equal(p.t, p.expected(), bodies[1])
			p.sameState()
		}},
		{name: "dead letter page after a second rejection", run: func(p *refPair) {
			for _, f := range []*spliceFix{p.cp, p.rf} {
				f.reject(refPull, refN)
			}
			frame := p.both("page", func(f *spliceFix) []byte {
				encode, _, _ := f.m.CaptureDeadLetterPage(0, f.m.state.LastDeadLetter)
				page, err := encode()
				require.NoError(p.t, err)
				return page
			})
			page, err := DecodeDeadLetterPage(frame)
			require.NoError(p.t, err)
			require.Len(p.t, page.Entries, refN)
			for i, entry := range page.Entries {
				require.Equal(p.t, p.expected()[i], entry.Body)
			}
			p.sameState()
		}},
		{name: "second generation", run: func(p *refPair) {
			p.secondGeneration()
			for i := range refN {
				reply := p.both("claim", func(f *spliceFix) []byte { return f.step(refDLQ2, ClaimMessage, nil) })
				claimed := mustDecode(p.t, reply)
				require.Equal(p.t, p.expected()[i], claimed.Result.Delivery.Body)
				p.both("ack", func(f *spliceFix) []byte {
					return f.step(refDLQ2, AckMessage, func(c *QueueCommand) { c.Attempt = claimed.Result.Delivery.Attempt })
				})
			}
			p.sameState()
			require.Empty(p.t, p.rf.m.state.DeadLetters)
		}},
	}
}

func TestDeadLetterRefMoveMatchesCopyOnEveryPath(t *testing.T) {
	for _, fl := range refFlavours() {
		for _, shape := range refShapes() {
			if fl.inlineFull && shape.payload != nil && len(shape.payload) > 4<<10 {
				continue
			}
			for _, stage := range []string{"fresh", "evicted", "restored"} {
				if stage == "evicted" && !fl.opts.hot {
					continue
				}
				for _, path := range refPaths() {
					if path.assign && !fl.opts.assign {
						continue
					}
					t.Run(fl.name+"/"+shape.name+"/"+stage+"/"+path.name, func(t *testing.T) {
						prefetch := path.prefetch
						if prefetch == 0 {
							prefetch = refN
						}
						p := newRefPair(t, fl, shape, prefetch)
						p.firstGeneration()
						p.sameState()
						switch stage {
						case "evicted":
							evictHot(p.cp)
							evictHot(p.rf)
						case "restored":
							restoreLike(t, p.cp)
							restoreLike(t, p.rf)
						}
						p.sameState()
						path.run(p)
					})
				}
			}
		}
	}
}

// A second move by reference of a message that was itself moved: the new
// prefix replaces the old one and the lease count never changes.
func TestDeadLetterRefMoveRepresentationIndependent(t *testing.T) {
	record := rawRecord(8<<10, 500)
	const firstPrefix = 100
	for name, c := range map[string]struct{ skip, prefix int }{
		"skip<Spliced": {40, 400}, "skip<Spliced,short": {40, 30}, "skip==Spliced": {firstPrefix, 77},
		"skip>Spliced": {250, 500}, "skip>Spliced,short": {250, 30},
	} {
		t.Run(name, func(t *testing.T) {
			replicas := map[string]*spliceFix{}
			for _, kind := range []string{"span", "heap"} {
				f := newSpliceFix(t, spliceOpts{})
				f.declare(spliceDLQ, true)
				f.declare(spliceDLQ2, false)
				if kind == "span" {
					f.publish(record)
				} else {
					wire, err := EncodePublishCommand(queueName, f.inc[queueName], record)
					require.NoError(t, err)
					_, err = f.m.ApplyCommitted(wire, false)
					require.NoError(t, err)
				}
				replicas[kind] = f
			}
			stored := record.stored()
			prefix1 := validPrefix(record, firstPrefix, 1)
			gen1 := concat(prefix1, stored[21:])
			prefix2 := refPrefix(1, c.prefix, uint64(len(gen1)-c.skip), 2)
			expected := concat(prefix2, gen1[c.skip:])
			var replies [2][]byte
			var delivered [2][][]byte
			for i, kind := range []string{"span", "heap"} {
				f := replicas[kind]
				send := func(target string, moves ...DeadLetterRefRecord) []byte {
					wire, err := EncodeDeadLetterRefMoves(target, f.inc[target], moves)
					require.NoError(t, err)
					if kind == "span" {
						return f.applyJournaled(wire)
					}
					reply, err := f.m.ApplyCommitted(wire, true)
					require.NoError(t, err)
					return reply
				}
				id := f.reject(queueName, 1)[0]
				f.plan(id, spliceDLQ)
				first := send(spliceDLQ, DeadLetterRefRecord{Move: id, Skip: 21, Prefix: prefix1})
				id2 := f.reject(spliceDLQ, 1)[0]
				f.plan(id2, spliceDLQ2)
				replies[i] = append(first, send(spliceDLQ2, DeadLetterRefRecord{Move: id2, Skip: uint32(c.skip), Prefix: prefix2})...)
				require.NoError(t, mustDecode(t, replies[i][len(first):]).Err())
				delivered[i] = deliveredAll(t, f.m)
				require.Equal(t, expected, delivered[i][len(delivered[i])-1], "the last queue holds the final envelope")
				moved := f.ready(spliceDLQ2)[0]
				require.EqualValues(t, len(prefix2)+max(0, firstPrefix-c.skip), moved.Spliced)
				if kind == "span" {
					require.Len(t, f.m.state.spanLeases, 1)
					for _, l := range f.m.state.spanLeases {
						require.Equal(t, 1, l.refs, "one live message: the second move gave back the first generation's share")
					}
				}
				restoreLike(t, f)
				require.Equal(t, delivered[i], deliveredAll(t, f.m), "restore keeps every byte")
			}
			require.Equal(t, replies[0], replies[1])
			require.Equal(t, delivered[0], delivered[1])
			require.Equal(t, countersOf(replicas["span"].m), countersOf(replicas["heap"].m))
			require.Equal(t, replicas["span"].m.state.splicedBytes, replicas["heap"].m.state.splicedBytes,
				"splicedBytes is replicated and must not depend on the local representation")
		})
	}
}
