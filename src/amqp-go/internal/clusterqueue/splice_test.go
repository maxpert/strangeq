package clusterqueue

import (
	"bytes"
	"encoding/binary"
	"errors"
	"io"
	"math/rand/v2"
	"testing"
	"unsafe"

	"github.com/maxpert/amqp-go/internal/clusterpayload"
	"github.com/stretchr/testify/require"
)

const (
	spliceDLQ  = "/splice-dlq"
	spliceDLQ2 = "/splice-dlq-2"
)

// spliceSource is a journal source that also carries the immutable command
// backing and journal entry that production sources expose.
type spliceSource struct {
	journalSource
	prefix, capacity int
	size             int64
}

func (s spliceSource) ImmutableJournalCommandBacking() (int, int) { return s.prefix, s.capacity }
func (s spliceSource) AssignmentJournalEntry() (uint64, uint64, int64) {
	return 1, 1, s.size
}

// retainOnlySource has Retain but no JournalSpan: its bodies are cold without a ref.
type retainOnlySource struct {
	*bytes.Reader
	retained, released *int
}

func (s retainOnlySource) Retain() (io.ReaderAt, func(), error) {
	*s.retained++
	return s.Reader, func() { *s.released++ }, nil
}

type failingReaderAt struct{}

func (failingReaderAt) ReadAt([]byte, int64) (int, error) {
	return 0, errors.New("injected read failure")
}

type spliceOpts struct{ hot, assign, version0 bool }

type spliceFix struct {
	t        *testing.T
	m        *Machine
	cache    *HotPayloadCache
	j        *fakeJournal
	opts     spliceOpts
	inc      map[string]QueueID
	sessions map[string]QueueCommand
	wires    [][]byte
}

func newSpliceFix(t *testing.T, o spliceOpts) *spliceFix {
	t.Helper()
	f := &spliceFix{t: t, j: &fakeJournal{}, opts: o, inc: map[string]QueueID{}, sessions: map[string]QueueCommand{}}
	var m Machine
	switch {
	case o.hot && o.assign:
		f.cache = NewHotPayloadCache()
		m = NewHotPayloadAssignmentMachine(f.cache)
	case o.hot:
		f.cache = NewHotPayloadCache()
		m = NewHotPayloadMachine(f.cache)
	case o.assign:
		m = NewAssignmentMachine()
	}
	f.m = &m
	if !o.version0 {
		f.m.state.Version = MachineVersionRefMove
	}
	f.declare(queueName, true)
	return f
}

// declare creates a durable queue and a pull session 1 on it.
func (f *spliceFix) declare(name string, deadLetter bool) {
	f.t.Helper()
	spec := QueueSpec{Durable: true}
	if deadLetter {
		spec.DeadLetter = &DeadLetterPolicy{Exchange: "dlx-" + name}
	}
	declared := apply(f.t, f.m, QueueCommand{Kind: DeclareQueue, Queue: name, QueueSpec: spec})
	require.NoError(f.t, declared.Err())
	f.inc[name] = declared.Queue.Incarnation
	session := QueueCommand{Queue: name, Incarnation: declared.Queue.Incarnation, Session: 1, Owner: "puller"}
	open := session
	open.Kind, open.Prefetch, open.Deadline = OpenQueueSession, 1, deadLetterTestTime
	require.NoError(f.t, apply(f.t, f.m, open).Err())
	f.sessions[name] = session
}

// consume opens an auto-assigned push consumer as session 2.
func (f *spliceFix) consume(name string, prefetch uint32) AssignmentRequest {
	f.t.Helper()
	open := QueueCommand{Kind: OpenQueueSession, Queue: name, Incarnation: f.inc[name], Session: 2, Owner: "pusher",
		Consumer: true, AutoAssign: true, Prefetch: prefetch, Deadline: deadLetterTestTime}
	require.NoError(f.t, apply(f.t, f.m, open).Err())
	return AssignmentRequest{Queue: name, Incarnation: f.inc[name], Session: 2, Owner: "pusher",
		Limit: prefetch, Bytes: MaxClaimBatchBytes}
}

// source returns the journal source and the command buffer to apply. The
// journal keeps its own copy, which tests may damage through f.wires.
func (f *spliceFix) source(wire []byte) (io.ReaderAt, []byte) {
	command := wire
	var prefix, capacity int
	if f.opts.hot {
		backing := make([]byte, 16+len(wire))
		copy(backing[16:], wire)
		command, prefix, capacity = backing[16:], 16, cap(backing)
	}
	stored := bytes.Clone(command)
	f.wires = append(f.wires, stored)
	return spliceSource{journalSource: f.j.source(stored), prefix: prefix, capacity: capacity, size: int64(len(stored))}, command
}

func (f *spliceFix) publishWire(wire []byte, source io.ReaderAt) {
	f.t.Helper()
	command := wire
	if source == nil {
		source, command = f.source(wire)
	} else {
		f.wires = append(f.wires, wire)
	}
	_, err := f.m.ApplyJournaled(command, false, source)
	require.NoError(f.t, err)
}

func (f *spliceFix) publishTo(queue string, record PublishRecord) {
	f.t.Helper()
	wire, err := EncodePublishCommand(queue, f.inc[queue], record)
	require.NoError(f.t, err)
	f.publishWire(wire, nil)
}

func (f *spliceFix) publish(record PublishRecord) { f.publishTo(queueName, record) }

func (f *spliceFix) publishBatch(bodies [][]byte) {
	f.t.Helper()
	wire, err := EncodePublishBatch(queueName, f.inc[queueName], bodies)
	require.NoError(f.t, err)
	f.publishWire(wire, nil)
}

// reject claims n messages from queue and dead-letters them, returning the pending IDs.
func (f *spliceFix) reject(queue string, n int) []uint64 {
	f.t.Helper()
	var ids []uint64
	for range n {
		session := f.sessions[queue]
		session.Kind, session.Sequence = ClaimMessage, session.Sequence+1
		session.Attempt, session.RejectedAt = 0, 0
		claimed := apply(f.t, f.m, session)
		require.NoError(f.t, claimed.Err())
		session.Kind, session.Sequence = DropMessage, session.Sequence+1
		session.Attempt, session.RejectedAt = claimed.Result.Delivery.Attempt, deadLetterTestTime
		require.NoError(f.t, apply(f.t, f.m, session).Err())
		f.sessions[queue] = session
		ids = append(ids, f.m.state.LastDeadLetter)
	}
	return ids
}

func (f *spliceFix) plan(id uint64, targets ...string) {
	f.t.Helper()
	deadLetterUpdate(f.t, f.m, DeadLetterUpdate{ID: id, Plan: targets})
}

func (f *spliceFix) move(id uint64, target string, skip int, prefix []byte) {
	f.t.Helper()
	moveForTest(f.t, f.m, id, target, skip, prefix)
}

func (f *spliceFix) purge(queue string) {
	f.t.Helper()
	require.NoError(f.t, apply(f.t, f.m, QueueCommand{Kind: PurgeQueue, Queue: queue, Incarnation: f.inc[queue]}).Err())
}

func (f *spliceFix) ready(queue string) []messageState { return f.m.state.Queues[queue].Ready }

// pending returns the stored envelope of a pending dead letter.
func (f *spliceFix) pending(id uint64) []byte {
	f.t.Helper()
	got, err := deliveredBytes(f.m.state.DeadLetters[id].Message)
	require.NoError(f.t, err)
	return got
}

func deliveredBytes(m messageState) ([]byte, error) {
	d := m.delivery(1)
	return d.appendBody(make([]byte, 0, d.bodySize()))
}

// moveForTest stands in for the by-reference dead-letter command: it builds the
// moved message from the pending entry and commits it exactly as a copy would.
func moveForTest(t *testing.T, m *Machine, id uint64, target string, skip int, prefix []byte) {
	t.Helper()
	q := m.state.Queues[target]
	entry, ok := m.state.DeadLetters[id]
	require.True(t, ok, "pending dead letter %d", id)
	src := entry.Message
	stored := src.bodySize() - skip + len(prefix)
	logical := 0
	if src.LogicalSize != 0 {
		logical = src.LogicalSize - skip + len(prefix)
	}
	copyBytes, copySlots := src.deadLetterCopyCredit()
	credit := deadLetterPublishCredit{copyBytes: copyBytes, copySlots: copySlots}
	if len(entry.Remaining) == 1 {
		credit.bodyBytes = uint64(src.logicalBodySize()) + uint64(src.DeadLetterReserve)
		credit.bodySlots = 1
	}
	admission, err := m.publishAdmission(q, max(logical, stored), credit)
	require.NoError(t, err)
	moved := src.spliced(q.LastMessage+1, skip, prefix, &m.state)
	m.appendReady(q, moved, admission, logical, stored)
	if len(entry.Remaining) > 1 && copySlots != 0 {
		m.releaseDeadLetterCopyCredit(src)
		entry.Message.DeadLetterCopyUsed = true
		m.state.DeadLetters[id] = entry
	}
	m.updateDeadLetter(DeadLetterUpdate{ID: id, Completed: target})
}

func concat(parts ...[]byte) []byte { return bytes.Join(parts, nil) }

// pattern is deterministic, incompressible filler.
func pattern(n int, seed uint64) []byte {
	rng := rand.New(rand.NewPCG(seed, seed^0x9e3779b97f4a7c15))
	out := make([]byte, n)
	for i := range out {
		out[i] = byte(rng.Uint32())
	}
	return out
}

func rawRecord(size int, seed uint64) PublishRecord {
	header := make([]byte, 21)
	header[0] = clusterpayload.RawEnvelope
	binary.BigEndian.PutUint32(header[3:7], 14)
	binary.BigEndian.PutUint64(header[11:19], uint64(size))
	return PublishRecord{Prefix: header, Body: pattern(size, seed)}
}

// packedSpliceRecord stores about 40 KiB for a 120 KiB payload.
func packedSpliceRecord(seed uint64) PublishRecord {
	block := pattern(40<<10, seed)
	payload := concat(block, block, block)
	header := make([]byte, 21)
	header[0] = clusterpayload.PackedEnvelope
	binary.BigEndian.PutUint32(header[3:7], 14)
	binary.BigEndian.PutUint64(header[11:19], uint64(len(payload)))
	packed := clusterpayload.Pack(payload)
	if len(packed) == 0 {
		panic("payload did not pack")
	}
	return PublishRecord{Prefix: header, Body: packed, Packed: true}
}

// validPrefix is an n byte envelope header (21 <= n <= 531) of the same kind
// and payload size as record, so a reply carrying it still decodes.
func validPrefix(record PublishRecord, n int, seed uint64) []byte {
	out := pattern(n, seed)
	exLen := min(n-21, 255)
	out[0], out[1], out[2] = record.Prefix[0], byte(exLen), byte(n-21-exLen)
	binary.BigEndian.PutUint32(out[3:7], 14)
	props := 7 + exLen + n - 21 - exLen
	binary.BigEndian.PutUint64(out[props+4:props+12], binary.BigEndian.Uint64(record.Prefix[11:19]))
	return out
}

func (r PublishRecord) stored() []byte { return concat(r.Prefix, r.Body) }

func TestSplicedReadMatchesConcatenation(t *testing.T) {
	type shape struct{ skip, prefix int }
	first := map[string]shape{"p>k": {64, 300}, "p==k": {64, 64}, "p<k": {64, 24}}
	// The second move runs on an already spliced body whose prefix has 100 bytes.
	const firstPrefix = 100
	second := map[string]shape{
		"skip<Spliced,p>": {40, 400}, "skip<Spliced,p<": {40, 30}, "skip==Spliced": {firstPrefix, 77},
		"skip>Spliced,p>": {250, 500}, "skip>Spliced,p<": {250, 30}, "skip>Spliced,p==rawSkip": {250, 214},
	}
	for _, packed := range []bool{false, true} {
		record := rawRecord(48<<10, 1)
		if packed {
			record = packedSpliceRecord(2)
		}
		want := record.stored()
		for name, c := range first {
			t.Run(map[bool]string{false: "raw/", true: "packed/"}[packed]+name, func(t *testing.T) {
				f := newSpliceFix(t, spliceOpts{})
				f.declare(spliceDLQ, false)
				f.publish(record)
				id := f.reject(queueName, 1)[0]
				f.plan(id, spliceDLQ)
				require.Equal(t, want, f.pending(id))
				prefix := validPrefix(record, c.prefix, 3)
				f.move(id, spliceDLQ, c.skip, prefix)
				moved := f.ready(spliceDLQ)[0]
				expected := concat(prefix, want[c.skip:])
				require.Equal(t, len(expected), moved.bodySize())
				got, err := deliveredBytes(moved)
				require.NoError(t, err)
				require.Equal(t, expected, got)
				require.EqualValues(t, c.prefix, moved.Spliced)
				if packed {
					require.EqualValues(t, logicalOf(record)-c.skip+c.prefix, moved.LogicalSize)
				}
				// A flipped byte in the skipped part or the tail fails the one CRC over the raw record.
				offset := int(moved.cold.offset)
				for _, at := range []int{0, c.skip - 1, c.skip, len(want) - 1} {
					f.wires[0][offset+at] ^= 1
					_, err = deliveredBytes(moved)
					require.ErrorContains(t, err, "checksum", "flip at %d", at)
					f.wires[0][offset+at] ^= 1
				}
				got, err = deliveredBytes(moved)
				require.NoError(t, err)
				require.Equal(t, expected, got)
				moved.cold.source = failingReaderAt{}
				_, err = deliveredBytes(moved)
				require.ErrorContains(t, err, "injected read failure")
			})
		}
		firstSkip := 64
		cases := second
		if packed {
			// A packed envelope stays decodable only when each move skips exactly its header.
			firstSkip, cases = 21, map[string]shape{"skip==Spliced": second["skip==Spliced"]}
		}
		for name, c := range cases {
			t.Run(map[bool]string{false: "raw/gen2/", true: "packed/gen2/"}[packed]+name, func(t *testing.T) {
				f := newSpliceFix(t, spliceOpts{})
				f.declare(spliceDLQ, true)
				f.declare(spliceDLQ2, false)
				f.publish(record)
				id := f.reject(queueName, 1)[0]
				f.plan(id, spliceDLQ)
				prefix1 := validPrefix(record, firstPrefix, 4)
				f.move(id, spliceDLQ, firstSkip, prefix1)
				stored1 := concat(prefix1, want[firstSkip:])

				id2 := f.reject(spliceDLQ, 1)[0]
				f.plan(id2, spliceDLQ2)
				require.Equal(t, stored1, f.pending(id2))
				prefix2 := validPrefix(record, c.prefix, 5)
				f.move(id2, spliceDLQ2, c.skip, prefix2)
				moved := f.ready(spliceDLQ2)[0]
				got, err := deliveredBytes(moved)
				require.NoError(t, err)
				require.Equal(t, concat(prefix2, stored1[c.skip:]), got)
				require.EqualValues(t, len(prefix2)+max(0, firstPrefix-c.skip), moved.Spliced)
				offset := int(moved.cold.offset)
				for _, at := range []int{0, firstSkip, len(want) - 1} {
					f.wires[0][offset+at] ^= 1
					_, err = deliveredBytes(moved)
					require.ErrorContains(t, err, "checksum", "flip at %d", at)
					f.wires[0][offset+at] ^= 1
				}
				require.EqualValues(t, 1, len(f.m.state.spanLeases))
				require.Equal(t, 1, f.j.live(), "two generations share one lease")
			})
		}
	}
}

// logicalOf is the unpacked envelope size of a packed record.
func logicalOf(r PublishRecord) int {
	return len(r.Prefix) + int(binary.BigEndian.Uint64(r.Prefix[11:19]))
}

func TestSplicedHotCopyMatchesJournalRead(t *testing.T) {
	record := rawRecord(64<<10, 6)
	want := record.stored()
	for _, c := range [][2]int{{64, 300}, {64, 64}, {64, 20}} {
		skip, plen := c[0], c[1]
		prefix := pattern(plen, 7)
		g := newSpliceFix(t, spliceOpts{hot: true})
		g.declare(spliceDLQ, false)
		g.publish(record)
		gid := g.reject(queueName, 1)[0]
		g.plan(gid, spliceDLQ)
		g.move(gid, spliceDLQ, skip, prefix)
		moved := g.ready(spliceDLQ)[0]
		require.NotNil(t, moved.cold.hotPayload, "the move shares the source's hot entry")
		expected := concat(prefix, want[skip:])

		// Warm: the hot copy serves the read even if the journal bytes are damaged.
		g.wires[0][int(moved.cold.offset)] ^= 1
		warm, err := deliveredBytes(moved)
		require.NoError(t, err)
		require.Equal(t, expected, warm)
		g.wires[0][int(moved.cold.offset)] ^= 1

		// Evicted: the checked journal read yields the same bytes.
		g.cache.mu.Lock()
		g.cache.removeLocked(moved.cold.hotPayload)
		g.cache.mu.Unlock()
		cold, err := deliveredBytes(moved)
		require.NoError(t, err)
		require.Equal(t, expected, cold)
		require.Equal(t, warm, cold)
	}
}

func TestShareSplicedLeaseAndHotAccounting(t *testing.T) {
	bodies := [][]byte{pattern(64<<10, 10), pattern(64<<10, 11), pattern(64<<10, 12)}
	for _, hot := range []bool{false, true} {
		t.Run(map[bool]string{false: "cold", true: "hot"}[hot], func(t *testing.T) {
			f := newSpliceFix(t, spliceOpts{hot: hot})
			f.declare(spliceDLQ, false)
			f.declare(spliceDLQ2, false)
			f.publishBatch(bodies)
			require.Equal(t, 1, f.j.retained, "one Retain for the whole span")
			var lease *spanLease
			for _, l := range f.m.state.spanLeases {
				lease = l
			}
			require.EqualValues(t, 3, lease.refs)
			ids := f.reject(queueName, 3)
			for _, id := range ids {
				f.plan(id, spliceDLQ, spliceDLQ2)
			}
			var entry *hotPayloadEntry
			if hot {
				entry = f.m.state.DeadLetters[ids[0]].Message.cold.hotPayload
				require.Equal(t, 3, entry.bodies)
			}
			charge := 0
			if hot {
				charge = f.cache.bytes
				require.NotZero(t, charge)
			}
			prefix := pattern(256, 13)
			for i, id := range ids {
				f.move(id, spliceDLQ, 20, prefix)
				require.EqualValues(t, 3+i+1, lease.refs, "the first target adds a reference; sources stay pending")
				require.EqualValues(t, (i+1)*len(prefix), f.m.state.splicedBytes)
				require.Zero(t, f.j.released)
			}
			for _, id := range ids {
				f.move(id, spliceDLQ2, 20, prefix)
			}
			require.EqualValues(t, 6, lease.refs, "the completed sources give their reference back")
			require.Zero(t, f.j.released)
			require.EqualValues(t, 6*len(prefix), f.m.state.splicedBytes)
			if hot {
				require.Equal(t, 6, entry.bodies)
				require.Equal(t, charge, f.cache.bytes)
			}
			f.purge(spliceDLQ)
			require.EqualValues(t, 3, lease.refs)
			require.Zero(t, f.j.released)
			f.purge(spliceDLQ2)
			require.Equal(t, 1, f.j.released, "exactly one release after the last body")
			require.Empty(t, f.m.state.spanLeases)
			require.Zero(t, f.m.state.splicedBytes)
			require.Zero(t, f.m.state.messages)
			require.Zero(t, f.m.state.coldBytes)
			if hot {
				require.Zero(t, f.cache.bytes)
				require.Nil(t, entry.data)
			}
		})
	}
}

func TestShareSplicedWithoutASpan(t *testing.T) {
	record := rawRecord(48<<10, 14)
	want := record.stored()
	t.Run("retain only", func(t *testing.T) {
		f := newSpliceFix(t, spliceOpts{version0: true})
		f.declare(spliceDLQ, false)
		wire, err := EncodePublishCommand(queueName, f.inc[queueName], record)
		require.NoError(t, err)
		var retained, released int
		f.publishWire(wire, retainOnlySource{Reader: bytes.NewReader(wire), retained: &retained, released: &released})
		id := f.reject(queueName, 1)[0]
		f.plan(id, spliceDLQ)
		f.m.state.Version = MachineVersionRefMove
		prefix := pattern(90, 15)
		f.move(id, spliceDLQ, 30, prefix)
		got, err := deliveredBytes(f.ready(spliceDLQ)[0])
		require.NoError(t, err)
		require.Equal(t, concat(prefix, want[30:]), got)
		require.Equal(t, 1, retained)
		require.Zero(t, released, "the source's completion hands its reference to the moved body")
		f.purge(spliceDLQ)
		require.Equal(t, 1, released, "one release after both bodies are gone")
		require.Empty(t, f.m.state.spanLeases)
		require.Zero(t, f.m.state.unrefBytes)
	})
	t.Run("no lease", func(t *testing.T) {
		f := newSpliceFix(t, spliceOpts{version0: true})
		f.declare(spliceDLQ, false)
		wire, err := EncodePublishCommand(queueName, f.inc[queueName], record)
		require.NoError(t, err)
		f.publishWire(wire, plainSource{bytes.NewReader(wire)})
		id := f.reject(queueName, 1)[0]
		f.plan(id, spliceDLQ)
		f.m.state.Version = MachineVersionRefMove
		prefix := pattern(90, 16)
		f.move(id, spliceDLQ, 30, prefix)
		moved := f.ready(spliceDLQ)[0]
		require.Nil(t, moved.cold.lease)
		got, err := deliveredBytes(moved)
		require.NoError(t, err)
		require.Equal(t, concat(prefix, want[30:]), got)
		f.purge(spliceDLQ)
		require.Zero(t, f.m.state.messages)
		require.Zero(t, f.m.state.bodies)
	})
}

func TestSplicedInlineSourceOverBudget(t *testing.T) {
	record := rawRecord(4<<10, 17)
	want := record.stored()
	prefix := pattern(200, 18)
	t.Run("over budget", func(t *testing.T) {
		f := newSpliceFix(t, spliceOpts{})
		f.declare(spliceDLQ, false)
		f.publish(record)
		id := f.reject(queueName, 1)[0]
		f.plan(id, spliceDLQ)
		source := f.m.state.DeadLetters[id].Message
		require.True(t, source.inline, "a small spanned body keeps an inline cache")
		f.m.state.inlineBytes = maxInlineBodyBytes
		f.move(id, spliceDLQ, 40, prefix)
		moved := f.ready(spliceDLQ)[0]
		require.False(t, moved.inline)
		require.Nil(t, moved.Body, "the moved message must not inherit the source's old envelope")
		got, err := deliveredBytes(moved)
		require.NoError(t, err)
		require.Equal(t, concat(prefix, want[40:]), got)
		require.EqualValues(t, maxInlineBodyBytes-len(want), f.m.state.inlineBytes, "only the source's cache is released")
		f.purge(spliceDLQ)
		require.EqualValues(t, maxInlineBodyBytes-len(want), f.m.state.inlineBytes, "nothing was added, so nothing is subtracted")
		require.Zero(t, f.m.state.coldBytes)
	})
	t.Run("within budget", func(t *testing.T) {
		f := newSpliceFix(t, spliceOpts{})
		f.declare(spliceDLQ, false)
		f.publish(record)
		id := f.reject(queueName, 1)[0]
		f.plan(id, spliceDLQ)
		f.move(id, spliceDLQ, 40, prefix)
		moved := f.ready(spliceDLQ)[0]
		expected := concat(prefix, want[40:])
		require.True(t, moved.inline)
		require.Equal(t, expected, moved.Body)
		require.EqualValues(t, len(expected), f.m.state.inlineBytes)
		// The cache is a copy: it never aliases the prefix the caller (a borrowed command buffer) holds.
		prefix[0] ^= 1
		require.Equal(t, expected, moved.Body)
		prefix[0] ^= 1
		got, err := deliveredBytes(moved)
		require.NoError(t, err)
		require.Equal(t, expected, got)
		f.purge(spliceDLQ)
		require.Zero(t, f.m.state.inlineBytes)
		require.Zero(t, f.m.state.coldBytes)
		require.Empty(t, f.m.state.spanLeases)
	})
}

func TestSplicedHeapSourceAndAccounting(t *testing.T) {
	for _, packed := range []bool{false, true} {
		record := rawRecord(2<<10, 19)
		if packed {
			record = packedSpliceRecord(20)
		}
		want := record.stored()
		f := newSpliceFix(t, spliceOpts{})
		f.declare(spliceDLQ, false)
		wire, err := EncodePublishCommand(queueName, f.inc[queueName], record)
		require.NoError(t, err)
		_, err = f.m.ApplyCommitted(wire, false)
		require.NoError(t, err)
		id := f.reject(queueName, 1)[0]
		f.plan(id, spliceDLQ)
		bodiesBefore := f.m.state.bodies
		sourceMessage := f.m.state.DeadLetters[id].Message
		prefix := pattern(50, 21)
		f.move(id, spliceDLQ, 21, prefix)
		moved := f.ready(spliceDLQ)[0]
		require.Nil(t, moved.cold)
		require.Equal(t, concat(prefix, want[21:]), moved.Body)
		require.EqualValues(t, 50, moved.Spliced)
		require.EqualValues(t, 50, f.m.state.splicedBytes)
		require.Equal(t, packed, moved.LogicalSize != 0)
		if packed {
			require.EqualValues(t, logicalOf(record)-21+len(prefix), moved.LogicalSize)
		}
		sourceBytes := uint64(sourceMessage.logicalBodySize()) + uint64(sourceMessage.DeadLetterReserve)
		require.Equal(t, bodiesBefore-sourceBytes+uint64(moved.logicalBodySize()), f.m.state.bodies)
		f.purge(spliceDLQ)
		require.Zero(t, f.m.state.splicedBytes)
		require.Zero(t, f.m.state.bodies)
		require.Zero(t, f.m.state.packingSavings)
		require.Zero(t, f.m.state.unrefBytes)
	}
}

func TestBorrowedPageFallsBackForSplicedBodies(t *testing.T) {
	record := rawRecord(64<<10, 22)
	want := record.stored()
	direct := rawRecord(64<<10, 23)

	t.Run("control borrows", func(t *testing.T) {
		f := newSpliceFix(t, spliceOpts{hot: true, assign: true})
		f.declare(spliceDLQ, false)
		request := f.consume(spliceDLQ, 4)
		f.publishTo(spliceDLQ, direct)
		encode, _, err := f.m.CaptureLocalAssignmentPage(request, true)
		require.NoError(t, err)
		page, err := encode()
		require.NoError(t, err)
		require.Len(t, page.Items, 1)
		require.NotNil(t, page.Items[0].BodyLease, "an unspliced hot body is lent")
		require.Equal(t, direct.stored(), page.Items[0].Body)
		page.Release()
	})
	t.Run("spliced falls back", func(t *testing.T) {
		f := newSpliceFix(t, spliceOpts{hot: true, assign: true})
		f.declare(spliceDLQ, false)
		request := f.consume(spliceDLQ, 4)
		f.publishTo(spliceDLQ, direct)
		f.publish(record)
		id := f.reject(queueName, 1)[0]
		f.plan(id, spliceDLQ)
		prefix := pattern(300, 24)
		f.move(id, spliceDLQ, 64, prefix)
		expected := [][]byte{direct.stored(), concat(prefix, want[64:])}

		for _, allowBorrow := range []bool{true, false} {
			encode, copyBytes, err := f.m.CaptureLocalAssignmentPage(request, allowBorrow)
			require.NoError(t, err)
			require.NotZero(t, copyBytes, "the whole page takes the copy fallback (borrow=%v)", allowBorrow)
			page, err := encode()
			require.NoError(t, err)
			require.Len(t, page.Items, 2)
			for i, item := range page.Items {
				require.Nil(t, item.BodyLease, "item %d is a private copy", i)
				require.Equal(t, expected[i], item.Body)
			}
			page.Release()
		}
	})
}

func TestAssignmentReplicaInlinesSplicedBodies(t *testing.T) {
	record := rawRecord(64<<10, 25)
	direct := rawRecord(64<<10, 26)
	f := newSpliceFix(t, spliceOpts{assign: true})
	f.declare(spliceDLQ, false)
	request := f.consume(spliceDLQ, 4)
	f.publishTo(spliceDLQ, direct)
	f.publish(record)
	id := f.reject(queueName, 1)[0]
	f.plan(id, spliceDLQ)
	// Shorter than the skipped header, so a stale digest would still pass the bounds check.
	prefix := pattern(24, 27)
	f.move(id, spliceDLQ, 64, prefix)
	expected := [][]byte{direct.stored(), concat(prefix, record.stored()[64:])}

	coverage := AssignmentCoverage{Term: 1, First: 1, Last: 1}
	encode, size, err := f.m.CaptureAssignmentReplica(request, coverage)
	require.NoError(t, err)
	frame, err := encode()
	require.NoError(t, err)
	require.NotZero(t, size)
	page, err := DecodeAssignmentReplicaPage(frame, request, coverage)
	require.NoError(t, err)
	require.Len(t, page.References(), 1, "only the unspliced body travels as a reference")
	deliveries, _, err := page.Materialize(func(i int, dst []byte) error {
		ref := page.References()[i]
		copy(dst, f.wires[0][ref.Offset:ref.Offset+ref.Length])
		return nil
	})
	require.NoError(t, err)
	require.Len(t, deliveries, 2)
	for i, d := range deliveries {
		require.Equal(t, expected[i], d.Body, "delivery %d", i)
	}
}

func TestSplicedSizesStayInSizeClass(t *testing.T) {
	require.LessOrEqual(t, unsafe.Sizeof(journalBody{}), uintptr(136), "journalBody must not grow a size class")
	require.Equal(t, uintptr(64), unsafe.Sizeof(messageState{}))
}

func TestSplicedDeliveryThroughQueueReplies(t *testing.T) {
	record := rawRecord(64<<10, 28)
	f := newSpliceFix(t, spliceOpts{})
	f.declare(spliceDLQ, false)
	f.publish(record)
	id := f.reject(queueName, 1)[0]
	f.plan(id, spliceDLQ)
	prefix := pattern(100, 29)
	f.move(id, spliceDLQ, 64, prefix)
	expected := concat(prefix, record.stored()[64:])

	session := f.sessions[spliceDLQ]
	session.Sequence++
	session.Kind = ClaimMessage
	wire, err := EncodeCommand(session)
	require.NoError(t, err)
	reply, err := f.m.ApplyCommitted(wire, true)
	require.NoError(t, err)
	claimed := mustDecode(t, reply)
	require.NoError(t, claimed.Err())
	require.Equal(t, expected, claimed.Result.Delivery.Body)
}
