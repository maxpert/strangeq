package clusterqueue

import (
	"bytes"
	"encoding/binary"
	"hash/crc32"
	"testing"

	"github.com/maxpert/amqp-go/internal/clusterpayload"
	"github.com/stretchr/testify/require"
)

const borrowMid = "/borrow-mid"

// storedHeaderLen is the length of a stored envelope's header.
func storedHeaderLen(stored []byte) int {
	return 7 + int(stored[1]) + int(stored[2]) + int(binary.BigEndian.Uint32(stored[3:7]))
}

// borrowPair feeds one set of dead letters to two destination shards. cp gets
// the bodies by copy (what the worker does without pressure), bw gets borrowed
// envelopes whose bodies stay in the custodian s. Every delivery of bw, once
// resolved against s, must equal the same delivery of cp.
type borrowPair struct {
	t       *testing.T
	s       *spliceFix
	cp, bw  *spliceFix
	fl      refFlavour
	shape   refShape
	spliced bool
	targets []string
	ids     []uint64
	stored  [][]byte
	want    [][]byte
	push    AssignmentRequest
}

func (p *borrowPair) header(i int) []byte {
	return refHeader(p.shape.kind, "dlx-"+queueName, "dead", pattern(180, uint64(10+i)), uint64(len(p.shape.payload)))
}

func newBorrowPair(t *testing.T, fl refFlavour, shape refShape, spliced bool, pushPrefetch uint32) *borrowPair {
	t.Helper()
	p := &borrowPair{t: t, fl: fl, shape: shape, spliced: spliced, targets: []string{refPull}}
	if fl.opts.assign {
		p.targets = append(p.targets, refPush)
	}

	p.s = newSpliceFix(t, spliceOpts{})
	p.s.m.state.Version = MachineVersionCrossLend
	for i := range refN {
		p.s.publish(shape.record(i))
	}
	ids := p.s.reject(queueName, refN)
	if spliced {
		// The custodian's own body is a second generation: a by-reference move
		// already replaced its header, so the lend spans a spliced record.
		p.s.declare(borrowMid, true)
		for i, id := range ids {
			p.s.plan(id, borrowMid)
			mid := refHeader(shape.kind, "mid-ex", "mid.key", pattern(60+i, uint64(40+i)), uint64(len(shape.payload)))
			p.s.move(id, borrowMid, len(shape.record(i).Prefix), mid)
		}
		ids = p.s.reject(borrowMid, refN)
	}
	p.ids = ids
	var lends []DeadLetterUpdate
	for _, id := range ids {
		p.s.plan(id, p.targets...)
		for _, target := range p.targets {
			lends = append(lends, DeadLetterUpdate{ID: id, Lend: target})
		}
	}
	data, err := EncodeDeadLetterUpdates(lends)
	require.NoError(t, err)
	require.EqualValues(t, 1<<len(lends)-1, mustDecode(t, p.s.m.Apply(data)).DeadLetterApplied)
	for i, id := range ids {
		stored := p.s.pending(id)
		p.stored = append(p.stored, stored)
		p.want = append(p.want, concat(p.header(i), stored[storedHeaderLen(stored):]))
	}

	for _, f := range []**spliceFix{&p.cp, &p.bw} {
		*f = newSpliceFix(t, fl.opts)
		g := *f
		g.m.state.Version = MachineVersionCrossLend
		g.declare(refPull, true)
		g.declare(refDLQ2, false)
		if fl.opts.assign {
			g.declare(refPush, false)
			p.push = g.consume(refPush, pushPrefetch)
		}
	}
	for _, target := range p.targets {
		var copies []DeadLetterPublishRecord
		var envs [][]byte
		for i, stored := range p.stored {
			skip := storedHeaderLen(stored)
			copies = append(copies, DeadLetterPublishRecord{Record: PublishRecord{
				Prefix: p.header(i), Body: stored[skip:], Packed: shape.kind != clusterpayload.RawEnvelope}})
			env, err := clusterpayload.AppendBorrowedEnvelope(nil, p.header(i), clusterpayload.BorrowRef{
				Custodian: borrowCustodian, DeadLetter: ids[i], Skip: uint32(skip), StoredSize: uint32(len(stored)),
				StoredCRC: crc32.Checksum(stored[skip:], journalBodyChecksum), StoredKind: stored[0], Queue: target,
			}, maxMessageBytes)
			require.NoError(t, err)
			envs = append(envs, env)
		}
		copyWire, err := EncodeDeadLetterPublishBatch(target, p.cp.inc[target], copies)
		require.NoError(t, err)
		reply := mustDecode(t, p.cp.applyJournaled(copyWire))
		require.NoError(t, reply.Err())
		require.EqualValues(t, 1<<refN-1, reply.DeadLetterApplied)
		borrowWire, err := EncodeBorrowedDeadLetters(target, p.bw.inc[target], envs)
		require.NoError(t, err)
		reply = mustDecode(t, p.bw.applyJournaled(borrowWire))
		require.NoError(t, reply.Err())
		require.EqualValues(t, 1<<refN-1, reply.DeadLetterApplied)
	}
	require.Len(t, p.bw.m.state.borrows, refN*len(p.targets))
	return p
}

// resolve reads the lent body through the custodian's borrowed-body read and
// rebuilds the envelope that the copy path would have stored.
func (p *borrowPair) resolve(env []byte) ([]byte, bool) {
	p.t.Helper()
	require.EqualValues(p.t, clusterpayload.BorrowedEnvelope, env[0], "a borrower delivers the borrowed envelope")
	_, ref, err := clusterpayload.ParseBorrowedEnvelope(env, maxMessageBytes)
	require.NoError(p.t, err)
	got := captureBorrowed(p.t, p.s.m, BorrowedBodyItem{DeadLetter: ref.DeadLetter, Queue: ref.Queue})
	require.Len(p.t, got, 1)
	require.True(p.t, got[0].Found)
	resolved, packed, err := clusterpayload.ResolveBorrowed(env, got[0].Body, maxMessageBytes)
	require.NoError(p.t, err)
	return resolved, packed
}

func (p *borrowPair) requireSame(i int, borrowed []byte, packed bool) {
	p.t.Helper()
	resolved, resolvedPacked := p.resolve(borrowed)
	require.Equal(p.t, p.want[i], resolved, "message %d", i)
	require.Equal(p.t, packed, resolvedPacked, "message %d packed flag", i)
}

func (p *borrowPair) bothDeliveries(kind QueueCommandKind, mutate func(f *spliceFix, c *QueueCommand)) (cp, bw QueueResponse) {
	p.t.Helper()
	var out [2]QueueResponse
	for i, f := range []*spliceFix{p.cp, p.bw} {
		out[i] = mustDecode(p.t, f.step(refPull, kind, func(c *QueueCommand) {
			if mutate != nil {
				mutate(f, c)
			}
		}))
	}
	return out[0], out[1]
}

type borrowPath struct {
	name     string
	assign   bool
	prefetch uint32
	run      func(p *borrowPair)
}

func borrowPaths() []borrowPath {
	return []borrowPath{
		{name: "claim and ack", run: func(p *borrowPair) {
			for i := range refN {
				cp, bw := p.bothDeliveries(ClaimMessage, nil)
				require.Equal(p.t, p.want[i], cp.Result.Delivery.Body, "the copy path is the reference")
				p.requireSame(i, bw.Result.Delivery.Body, cp.Result.Delivery.Packed)
				p.bothDeliveries(AckMessage, func(f *spliceFix, c *QueueCommand) {
					if f == p.cp {
						c.Attempt = cp.Result.Delivery.Attempt
					} else {
						c.Attempt = bw.Result.Delivery.Attempt
					}
				})
			}
			require.Len(p.t, outbox(p.bw.m), refN, "every ack queued a release")
		}},
		{name: "claim batch", run: func(p *borrowPair) {
			var replies [2]QueueResponse
			for i, f := range []*spliceFix{p.cp, p.bw} {
				c := f.openSecond(refPull, 8)
				c.Kind, c.Sequence, c.ClaimLimit, c.ClaimBytes = ClaimBatch, 1, 8, MaxClaimBatchBytes
				replies[i] = mustDecode(p.t, f.send(c))
			}
			require.Len(p.t, replies[0].Deliveries, refN)
			require.Len(p.t, replies[1].Deliveries, refN)
			for i := range refN {
				require.Equal(p.t, p.want[i], replies[0].Deliveries[i].Body)
				p.requireSame(i, replies[1].Deliveries[i].Body, replies[0].Deliveries[i].Packed)
			}
		}},
		{name: "ack and claim", run: func(p *borrowPair) {
			var first, refill [2]QueueResponse
			sessions := [2]QueueCommand{p.cp.openSecond(refPull, 2), p.bw.openSecond(refPull, 2)}
			for i, f := range []*spliceFix{p.cp, p.bw} {
				c := sessions[i]
				c.Kind, c.Sequence, c.ClaimLimit, c.ClaimBytes = ClaimBatch, 1, 2, MaxClaimBatchBytes
				first[i] = mustDecode(p.t, f.send(c))
				require.Len(p.t, first[i].Deliveries, 2)
			}
			for i, f := range []*spliceFix{p.cp, p.bw} {
				c := sessions[i]
				c.Kind, c.Sequence, c.Attempts = AckAndClaim, 2, []AttemptID{first[i].Deliveries[0].Attempt}
				c.ClaimLimit, c.ClaimBytes = 2, MaxClaimBatchBytes
				refill[i] = mustDecode(p.t, f.send(c))
				require.Len(p.t, refill[i].Deliveries, 1)
			}
			require.Equal(p.t, p.want[2], refill[0].Deliveries[0].Body)
			p.requireSame(2, refill[1].Deliveries[0].Body, refill[0].Deliveries[0].Packed)
			require.Len(p.t, outbox(p.bw.m), 1)
		}},
		{name: "settlement page", assign: true, prefetch: 1, run: func(p *borrowPair) {
			for i := range refN - 1 {
				after := AttemptID(i + 1)
				reply := mustDecode(p.t, p.bw.send(QueueCommand{Kind: AckMessage, Queue: refPush, Incarnation: p.bw.inc[refPush],
					Session: 2, Owner: "pusher", Sequence: uint64(i + 1), Attempt: after, AssignmentAfter: &after}))
				require.NoError(p.t, reply.Err())
				if reply.AssignmentAfter == nil {
					// The page is only attached while messages are still ready.
					require.Equal(p.t, refN-2, i, "a heap body rides the settlement page")
					continue
				}
				request := p.push
				request.After, request.Limit = after, refN
				deliveries, _, err := DecodeAssignmentPage(reply.AssignmentPage, request)
				require.NoError(p.t, err)
				require.Len(p.t, deliveries, 1)
				p.requireSame(i+1, deliveries[0].Body, p.shape.kind != clusterpayload.RawEnvelope)
			}
		}},
		{name: "assignment page", assign: true, prefetch: refN, run: func(p *borrowPair) {
			encode, _, err := p.bw.m.CaptureAssignmentPage(p.push)
			require.NoError(p.t, err)
			frame, err := encode()
			require.NoError(p.t, err)
			deliveries, _, err := DecodeAssignmentPage(frame, p.push)
			require.NoError(p.t, err)
			require.Len(p.t, deliveries, refN)
			for i, d := range deliveries {
				p.requireSame(i, d.Body, p.shape.kind != clusterpayload.RawEnvelope)
			}
		}},
		{name: "local page", assign: true, prefetch: refN, run: func(p *borrowPair) {
			for _, borrow := range []bool{true, false} {
				encode, _, err := p.bw.m.CaptureLocalAssignmentPage(p.push, borrow)
				require.NoError(p.t, err)
				page, err := encode()
				require.NoError(p.t, err)
				require.Len(p.t, page.Items, refN)
				for i, item := range page.Items {
					p.requireSame(i, bytes.Clone(item.Body), p.shape.kind != clusterpayload.RawEnvelope)
				}
				page.Release()
			}
		}},
		{name: "replica page", assign: true, prefetch: refN, run: func(p *borrowPair) {
			coverage := AssignmentCoverage{Term: 1, First: 1, Last: 1}
			encode, _, err := p.bw.m.CaptureAssignmentReplica(p.push, coverage)
			require.NoError(p.t, err)
			frame, err := encode()
			require.NoError(p.t, err)
			var deliveries []Delivery
			if IsAssignmentReplica(frame) {
				page, err := DecodeAssignmentReplicaPage(frame, p.push, coverage)
				require.NoError(p.t, err)
				require.Empty(p.t, page.References(), "a borrowed envelope has no journal reference")
				deliveries, _, err = page.Materialize(func(int, []byte) error {
					require.Fail(p.t, "nothing to materialize")
					return nil
				})
				require.NoError(p.t, err)
			} else {
				deliveries, _, err = DecodeAssignmentPage(frame, p.push)
				require.NoError(p.t, err)
			}
			require.Len(p.t, deliveries, refN)
			for i, d := range deliveries {
				p.requireSame(i, d.Body, p.shape.kind != clusterpayload.RawEnvelope)
			}
		}},
		{name: "dead letter page after a second rejection", run: func(p *borrowPair) {
			for _, f := range []*spliceFix{p.cp, p.bw} {
				f.reject(refPull, refN)
			}
			var pages [2]DeadLetterPage
			for i, f := range []*spliceFix{p.cp, p.bw} {
				encode, _, _ := f.m.CaptureDeadLetterPage(0, f.m.state.LastDeadLetter)
				frame, err := encode()
				require.NoError(p.t, err)
				pages[i], err = DecodeDeadLetterPage(frame)
				require.NoError(p.t, err)
				require.Len(p.t, pages[i].Entries, refN)
			}
			for i := range refN {
				require.Equal(p.t, p.want[i], pages[0].Entries[i].Body)
				p.requireSame(i, pages[1].Entries[i].Body, pages[0].Entries[i].Packed)
			}
		}},
	}
}

func TestBorrowedDeliveryMatchesCopyOnEveryPath(t *testing.T) {
	flavours := []refFlavour{}
	for _, fl := range refFlavours() {
		if !fl.inlineFull {
			flavours = append(flavours, fl)
		}
	}
	for _, fl := range flavours {
		for _, shape := range refShapes() {
			for _, spliced := range []bool{false, true} {
				for _, stage := range []string{"fresh", "evicted", "restored"} {
					if stage == "evicted" && !fl.opts.hot {
						continue
					}
					for _, path := range borrowPaths() {
						if path.assign && !fl.opts.assign {
							continue
						}
						name := fl.name + "/" + shape.name + "/" + stage + "/" + path.name
						if spliced {
							name = fl.name + "/" + shape.name + "/spliced/" + stage + "/" + path.name
						}
						t.Run(name, func(t *testing.T) {
							prefetch := path.prefetch
							if prefetch == 0 {
								prefetch = refN
							}
							p := newBorrowPair(t, fl, shape, spliced, prefetch)
							switch stage {
							case "evicted":
								evictHot(p.cp)
								evictHot(p.bw)
							case "restored":
								restoreLike(t, p.cp)
								restoreLike(t, p.bw)
								requireBorrowState(t, p.bw.m)
							}
							path.run(p)
							requireBorrowState(t, p.bw.m)
						})
					}
				}
			}
		}
	}
}
