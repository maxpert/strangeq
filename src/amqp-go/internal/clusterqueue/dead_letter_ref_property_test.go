package clusterqueue

import (
	"bytes"
	"fmt"
	"maps"
	"math/rand/v2"
	"slices"
	"sync"
	"testing"

	"github.com/maxpert/amqp-go/internal/clusterpayload"
	"github.com/stretchr/testify/require"
)

const (
	propDLQ1 = "/prop-a"
	propDLQ2 = "/prop-b"
)

type propEntry struct {
	shape refShape
	plan  []string
}

func propText(n int, seed uint64) []byte {
	return bytes.Repeat(pattern(48, seed), n/48+1)[:n]
}

// propEntries are the pending dead letters every input starts from. The last
// source message is moved once before the run, so it is a second generation
// entry that already carries a spliced header.
var propEntries = []propEntry{
	{refShape{"raw-100B", clusterpayload.RawEnvelope, pattern(100, 11)}, []string{propDLQ1}},
	{refShape{"raw-4KiB", clusterpayload.RawEnvelope, pattern(4<<10, 12)}, []string{propDLQ2}},
	{refShape{"raw-40KiB", clusterpayload.RawEnvelope, pattern(40<<10, 13)}, []string{propDLQ1, propDLQ2}},
	{refShape{"packed-120KiB", clusterpayload.PackedEnvelope, propText(120<<10, 14)}, []string{propDLQ1}},
	{refShape{"small-packed-8KiB", clusterpayload.SmallPackedEnvelope, propText(8<<10, 15)}, []string{propDLQ2}},
}

var propSecondGeneration = refShape{"raw-4KiB", clusterpayload.RawEnvelope, pattern(4<<10, 16)}

// propRecords are the publishes of every input, built once: packing a 120 KiB
// payload for each input would dominate the loop.
var propRecords = sync.OnceValue(func() (out []PublishRecord) {
	for i, e := range propEntries {
		out = append(out, e.shape.record(i))
	}
	return append(out, propSecondGeneration.record(len(propEntries)))
})

// propReplica applies commands to one machine. A heap replica never sees a
// journal source, so every body it holds is a heap copy.
type propReplica struct {
	f       *spliceFix
	heap    bool
	buffers [][]byte
}

func (r *propReplica) apply(wire []byte) ([]byte, error) {
	command := bytes.Clone(wire)
	if r.heap {
		r.buffers = append(r.buffers, command)
		return r.f.m.ApplyCommitted(command, true)
	}
	source, command := r.f.source(command)
	r.buffers = append(r.buffers, command)
	return r.f.m.ApplyJournaled(command, true, source)
}

func (r *propReplica) publish(t *testing.T, wire []byte) {
	t.Helper()
	command := bytes.Clone(wire)
	if r.heap {
		_, err := r.f.m.ApplyCommitted(command, false)
		require.NoError(t, err)
		return
	}
	r.f.publishWire(command, nil)
}

type propRun struct {
	t        *testing.T
	span     *propReplica
	heap     *propReplica
	pending  []uint64
	skips    map[uint64]int
	scribble [][]byte
}

func splicedTotal(m *Machine) (sum uint64) {
	for _, q := range m.state.Queues {
		for _, message := range q.Ready {
			sum += uint64(message.Spliced)
		}
		for _, session := range q.Sessions {
			for _, message := range session.Flights {
				sum += uint64(message.Spliced)
			}
		}
	}
	for _, entry := range m.state.DeadLetters {
		sum += uint64(entry.Message.Spliced)
	}
	return sum
}

func newPropRun(t *testing.T, hotSpan, hotHeap bool) *propRun {
	t.Helper()
	r := &propRun{t: t, skips: map[uint64]int{}}
	r.span = &propReplica{f: newSpliceFix(t, spliceOpts{hot: hotSpan})}
	r.heap = &propReplica{f: newSpliceFix(t, spliceOpts{hot: hotHeap}), heap: true}
	records := propRecords()
	var ids [2][]uint64
	for n, rep := range []*propReplica{r.span, r.heap} {
		rep.f.declare(propDLQ1, true)
		rep.f.declare(propDLQ2, false)
		for _, record := range records {
			wire, err := EncodePublishCommand(queueName, rep.f.inc[queueName], record)
			require.NoError(t, err)
			rep.publish(t, wire)
		}
		ids[n] = rep.f.reject(queueName, len(records))
		for i, e := range propEntries {
			rep.f.plan(ids[n][i], e.plan...)
		}
		last := ids[n][len(propEntries)]
		rep.f.plan(last, propDLQ1)
		first := refPrefix(clusterpayload.RawEnvelope, 80, uint64(len(propSecondGeneration.payload)), 9)
		wire, err := EncodeDeadLetterRefMoves(propDLQ1, rep.f.inc[propDLQ1], []DeadLetterRefRecord{
			{Move: last, Skip: uint32(len(records[len(propEntries)].Prefix)), Prefix: first}})
		require.NoError(t, err)
		reply, err := rep.apply(wire)
		require.NoError(t, err)
		require.NoError(t, mustDecode(t, reply).Err())
		second := rep.f.reject(propDLQ1, 1)[0]
		rep.f.plan(second, propDLQ2)
		ids[n] = append(ids[n][:len(propEntries)], second)
	}
	require.Equal(t, ids[0], ids[1])
	r.pending = ids[0]
	for i := range propEntries {
		r.skips[r.pending[i]] = len(records[i].Prefix)
	}
	r.skips[r.pending[len(propEntries)]] = 80
	r.scribble = nil
	r.span.buffers, r.heap.buffers = nil, nil
	return r
}

type propBytes struct {
	b []byte
	i int
}

func (p *propBytes) next() byte {
	if p.i >= len(p.b) {
		return 0
	}
	v := p.b[p.i]
	p.i++
	return v
}

func (p *propBytes) u32() uint32 {
	return uint32(p.next()) | uint32(p.next())<<8 | uint32(p.next())<<16 | uint32(p.next())<<24
}

// record decodes one move record from the input. Ids are real, missing or
// bogus; the skip is correct, anywhere in range or arbitrary; the prefix has
// the right or a wrong kind byte and body-size field.
func (r *propRun) record(in *propBytes) DeadLetterRefRecord {
	var move uint64
	switch sel := in.next() % 9; {
	case sel < 6:
		move = r.pending[int(sel)%len(r.pending)]
	case sel < 8:
		move = 1000 + uint64(in.next())
	default:
		move = uint64(in.u32())<<32 | uint64(in.u32()) | 1<<63
	}
	entry, real := r.span.f.m.state.DeadLetters[move]
	var stored, logical int
	if real {
		stored, logical = entry.Message.bodySize(), entry.Message.LogicalSize
	}

	var skip uint32
	switch in.next() % 3 {
	case 0:
		skip = uint32(r.skips[move])
	case 1:
		skip = uint32(int(in.u32()) % (stored + 1))
	default:
		skip = in.u32()
	}

	kind, size := byte(clusterpayload.RawEnvelope), uint64(in.u32())
	if real && int(skip) <= max(stored, logical) {
		payload := stored - int(skip)
		kind = clusterpayload.RawEnvelope
		if logical != 0 {
			payload = logical - int(skip)
			kind = clusterpayload.PackedEnvelope
			if payload < minPackedPayload {
				kind = clusterpayload.SmallPackedEnvelope
			}
		}
		if payload >= 0 {
			size = uint64(payload)
		}
	}
	flags := in.next()
	if flags&1 != 0 {
		kind += 1 + flags>>1&1
	}
	if flags&4 != 0 || !real {
		size = uint64(in.u32())
	}
	n := 21 + int(in.next())%511
	return DeadLetterRefRecord{Move: move, Skip: skip, Prefix: refPrefix(kind, n, size, uint64(in.next()))}
}

func (r *propRun) command(in *propBytes) []byte {
	target := []string{propDLQ1, propDLQ2}[in.next()%2]
	incarnation := r.span.f.inc[target]
	switch in.next() % 4 {
	case 0:
		incarnation = 0
	case 3:
		incarnation += 9
	}
	var body []byte
	for range 1 + int(in.next())%4 {
		rec := r.record(in)
		body = append(body, refRecordBytes(rec.Move, rec.Skip, rec.Prefix)...)
	}
	return refFrame(r.t, target, incarnation, body, nil)
}

func (r *propRun) check(step int) {
	t := r.t
	t.Helper()
	span, heap := r.span.f.m, r.heap.f.m
	require.Equal(t, countersOf(span), countersOf(heap), "step %d counters", step)
	require.Equal(t, span.state.splicedBytes, heap.state.splicedBytes, "step %d splicedBytes", step)
	require.Equal(t, splicedTotal(span), span.state.splicedBytes, "step %d span replica splicedBytes is the sum", step)
	require.Equal(t, splicedTotal(heap), heap.state.splicedBytes, "step %d heap replica splicedBytes is the sum", step)
	require.LessOrEqual(t, span.state.splicedBytes, uint64(maxSplicedBytes), "step %d", step)
	delivered := deliveredAll(t, span)
	require.Equal(t, delivered, deliveredAll(t, heap), "step %d delivered bytes", step)

	for name, rep := range map[string]*propReplica{"span": r.span, "heap": r.heap} {
		live := rep.f.m
		image := mustSnapshot(t, live)
		restored, _ := restoreFrom(t, rep.f)
		require.Equal(t, countersOf(live), countersOf(restored), "step %d %s restored counters", step, name)
		require.Equal(t, live.state.splicedBytes, restored.state.splicedBytes, "step %d %s restored splicedBytes", step, name)
		require.Equal(t, delivered, deliveredAll(t, restored), "step %d %s restored delivered bytes", step, name)
		require.Equal(t, image, mustSnapshot(t, restored), "step %d %s restored snapshot", step, name)

		// The command buffers may be reused by the caller once Apply returns.
		for _, buffer := range rep.buffers {
			for i := range buffer {
				buffer[i] ^= 0xa5
			}
		}
		rep.buffers = nil
		require.Equal(t, delivered, deliveredAll(t, live), "step %d %s: scribbling the command buffers changed a delivered body", step, name)
		require.Equal(t, image, mustSnapshot(t, live), "step %d %s: scribbling the command buffers changed the state", step, name)
	}
}

func (r *propRun) drain() {
	t := r.t
	t.Helper()
	for _, rep := range []*propReplica{r.span, r.heap} {
		m := rep.f.m
		for _, name := range slices.Sorted(maps.Keys(m.state.Queues)) {
			require.NoError(t, apply(t, m, QueueCommand{Kind: DeleteQueue, Queue: name, Incarnation: m.state.Queues[name].ID}).Err())
		}
		require.Zero(t, m.state.messages)
		require.Zero(t, m.state.bodies)
		require.Zero(t, m.state.splicedBytes)
		require.Empty(t, journalHolds(m))
		require.Empty(t, m.state.DeadLetters)
		require.Zero(t, rep.f.j.live(), "every journal lease is released")
		if rep.f.cache != nil {
			rep.f.cache.mu.Lock()
			require.Zero(t, rep.f.cache.bytes, "the hot cache is empty")
			rep.f.cache.mu.Unlock()
		}
	}
}

// checkRefMoveApply feeds the same kind 25 stream to a span-backed and a heap
// replica and requires that nothing observable depends on which they are.
func checkRefMoveApply(t *testing.T, data []byte) { runRefMoveApply(t, data) }

// runRefMoveApply returns how many records were applied and how many were refused.
func runRefMoveApply(t *testing.T, data []byte) (applied, refused int) {
	t.Helper()
	in := &propBytes{b: data}
	flags := in.next()
	r := newPropRun(t, flags&1 != 0, flags&2 != 0)
	for step := range 1 + int(in.next())%3 {
		wire := r.command(in)
		want, wantErr := r.span.apply(wire)
		got, gotErr := r.heap.apply(wire)
		require.Equal(t, fmt.Sprint(wantErr), fmt.Sprint(gotErr), "step %d error", step)
		require.Equal(t, want, got, "step %d reply", step)
		if wantErr == nil {
			reply := mustDecode(t, want)
			applied += int(reply.Count)
			if reply.Err() != nil {
				refused++
			}
		}
		r.check(step)
	}
	r.drain()
	return applied, refused
}

func FuzzRefMoveApply(f *testing.F) {
	f.Add([]byte{})
	f.Add([]byte{1, 2, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0})
	f.Add([]byte{3, 0, 0, 1, 3, 5, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0})
	f.Add([]byte{0, 1, 1, 0, 4, 2, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0})
	f.Add(bytes.Repeat([]byte{0, 3, 1, 2, 7, 5}, 20))
	f.Fuzz(checkRefMoveApply)
}

// The property runs 1000 inputs of one stream, a quarter per test so each stays
// inside the per-test budget.
func TestRefMoveApplyProperty(t *testing.T)          { refMoveApplyProperty(t, 0, 250) }
func TestRefMoveApplyPropertyInputs250(t *testing.T) { refMoveApplyProperty(t, 250, 500) }
func TestRefMoveApplyPropertyInputs500(t *testing.T) { refMoveApplyProperty(t, 500, 750) }
func TestRefMoveApplyPropertyInputs750(t *testing.T) { refMoveApplyProperty(t, 750, 1000) }

// refMoveApplyProperty runs inputs [from, to) of the stream.
func refMoveApplyProperty(t *testing.T, from, to int) {
	rng := rand.New(rand.NewPCG(25, 0x6b5f))
	var applied, refused int
	for i := range to {
		data := make([]byte, 4+rng.IntN(100))
		for j := range data {
			data[j] = byte(rng.Uint32())
		}
		if i < from {
			continue
		}
		if !t.Run(fmt.Sprintf("input%d", i), func(t *testing.T) {
			a, r := runRefMoveApply(t, data)
			applied, refused = applied+a, refused+r
		}) {
			t.Logf("input: %#v", data)
			return
		}
	}
	inputs := to - from
	t.Logf("inputs %d, records applied %d, commands with a refused record %d", inputs, applied, refused)
	require.Greater(t, applied, inputs/2, "the generator must reach accepted moves")
	require.Greater(t, refused, inputs/4, "the generator must reach refused records")
}
