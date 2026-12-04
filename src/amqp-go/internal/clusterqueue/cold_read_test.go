package clusterqueue

import (
	"bytes"
	"cmp"
	"errors"
	"fmt"
	"io"
	"slices"
	"sort"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/maxpert/amqp-go/internal/clusterproposal"
	"github.com/stretchr/testify/require"
)

const coldOwner = "cold-reader"

// nodeJournal is one node's flat journal. Every ReadAt is counted, and reads
// longer than failOver bytes fail when failOver is set.
//
// It is also the strict, counting journal of invariants I1 and I2: held counts
// the live holds on every span, a retained reader or the range reader that reads
// a range not inside a held span fails and records the read in unheld, and a
// release of a span that is not held is recorded in overReleased.
type nodeJournal struct {
	data     []byte
	calls    atomic.Int64
	bytes    atomic.Int64
	failOver int

	mu   sync.Mutex
	held map[[2]int64]int
	// spans is held's keys in start order, so a read finds its span by binary search.
	// overlapped is set once two held spans overlapped: lookups then scan held.
	spans        [][2]int64
	overlapped   bool
	retains      int // retain calls so far
	failRetainAt int // when nonzero, the retain call with this number fails
	adapter      *retainHolds
	unheld       []string
	overReleased []string
}

// ReadAt is the node's range reader: both ends of every read must lie in held
// spans. The bytes between two held spans of one coalesced read are other
// commands' and may be gone, so they read as zeros, as a reclaimed range would.
func (n *nodeJournal) ReadAt(p []byte, off int64) (int, error) {
	if len(p) != 0 && (!n.isHeld(off) || !n.isHeld(off+int64(len(p))-1)) {
		return 0, n.unheldRead("range", off, len(p))
	}
	read, err := n.read(p, off)
	covered := make([]bool, read)
	cover := func(span [2]int64) {
		for at := max(span[0], off); at < min(span[1], off+int64(read)); at++ {
			covered[at-off] = true
		}
	}
	n.mu.Lock()
	if n.overlapped {
		for span, count := range n.held {
			if count > 0 {
				cover(span)
			}
		}
	} else {
		// Disjoint spans sorted by start are sorted by end too.
		i, _ := slices.BinarySearchFunc(n.spans, off+1, func(span [2]int64, end int64) int { return cmp.Compare(span[1], end) })
		for ; i < len(n.spans) && n.spans[i][0] < off+int64(read); i++ {
			cover(n.spans[i])
		}
	}
	n.mu.Unlock()
	for i, held := range covered {
		if !held {
			p[i] = 0
		}
	}
	return read, err
}

// read reads the journal with no ownership check, as a command source does
// while its command is applied.
func (n *nodeJournal) read(p []byte, off int64) (int, error) {
	n.calls.Add(1)
	n.bytes.Add(int64(len(p)))
	if n.failOver > 0 && len(p) > n.failOver {
		return 0, errors.New("injected ranged read failure")
	}
	if off < 0 || off >= int64(len(n.data)) {
		return 0, io.EOF
	}
	read := copy(p, n.data[off:])
	if read < len(p) {
		return read, io.EOF
	}
	return read, nil
}

func (n *nodeJournal) isHeld(at int64) bool {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.isHeldLocked(at)
}

func (n *nodeJournal) isHeldLocked(at int64) bool {
	if n.overlapped {
		for span, count := range n.held {
			if count > 0 && span[0] <= at && at < span[1] {
				return true
			}
		}
		return false
	}
	// The last span starting at or before at is the only one that can hold it.
	i := sort.Search(len(n.spans), func(i int) bool { return n.spans[i][0] > at })
	return i > 0 && at < n.spans[i-1][1]
}

// addSpan and dropSpan keep spans in step with held's keys.
func (n *nodeJournal) addSpan(span [2]int64) {
	i, _ := slices.BinarySearchFunc(n.spans, span, compareSpans)
	if (i > 0 && n.spans[i-1][1] > span[0]) || (i < len(n.spans) && n.spans[i][0] < span[1]) {
		n.overlapped = true
	}
	n.spans = slices.Insert(n.spans, i, span)
}

func (n *nodeJournal) dropSpan(span [2]int64) {
	if i, found := slices.BinarySearchFunc(n.spans, span, compareSpans); found {
		n.spans = slices.Delete(n.spans, i, i+1)
	}
}

func compareSpans(a, b [2]int64) int {
	if c := cmp.Compare(a[0], b[0]); c != 0 {
		return c
	}
	return cmp.Compare(a[1], b[1])
}

func (n *nodeJournal) unheldRead(what string, off int64, size int) error {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.unheld = append(n.unheld, fmt.Sprintf("%s read [%d,%d)", what, off, off+int64(size)))
	return errors.New("read of an unheld journal range")
}

// retain takes one hold on span and returns its reader, whose offset 0 is the
// span start, and the release of that hold.
func (n *nodeJournal) retain(start, end int64) (io.ReaderAt, func(), error) {
	span := [2]int64{start, end}
	n.mu.Lock()
	n.retains++
	if n.retains == n.failRetainAt {
		n.mu.Unlock()
		return nil, nil, errors.New("retain refused")
	}
	if n.held == nil {
		n.held = make(map[[2]int64]int)
	}
	n.held[span]++
	if n.held[span] == 1 {
		n.addSpan(span)
	}
	n.mu.Unlock()
	released := false
	return &heldSpanReader{node: n, span: span}, func() {
		n.mu.Lock()
		defer n.mu.Unlock()
		if released || n.held[span] == 0 {
			n.overReleased = append(n.overReleased, fmt.Sprintf("span [%d,%d)", start, end))
			return
		}
		released = true
		n.held[span]--
		if n.held[span] == 0 {
			delete(n.held, span)
			n.dropSpan(span)
		}
	}, nil
}

// heldSpans is a copy of the live holds on each span.
func (n *nodeJournal) heldSpans() map[[2]int64]int {
	n.mu.Lock()
	defer n.mu.Unlock()
	held := map[[2]int64]int{}
	for span, count := range n.held {
		if count != 0 {
			held[span] = count
		}
	}
	return held
}

// spanHolds is the node's one SpanHolds: every machine reading the node holds its spans through it.
func (n *nodeJournal) spanHolds() *retainHolds {
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.adapter == nil {
		n.adapter = holdsFrom(n.retain)
	}
	return n.adapter
}

// holds is the number of live holds over every span.
func (n *nodeJournal) holds() int {
	n.mu.Lock()
	defer n.mu.Unlock()
	total := 0
	for _, count := range n.held {
		total += count
	}
	return total
}

// requireSound fails t if any read touched an unheld range or any release had no hold (I1).
func (n *nodeJournal) requireSound(t testing.TB, what string) {
	t.Helper()
	n.mu.Lock()
	defer n.mu.Unlock()
	require.Empty(t, n.unheld, "I1: every journal read lies in a held span (%s)", what)
	require.Empty(t, n.overReleased, "I1: every release ends a hold it took (%s)", what)
}

// heldSpanReader is a retained reader: ReadAt(p, x) is journal[start+x], and only while its span is held.
type heldSpanReader struct {
	node *nodeJournal
	span [2]int64
}

func (r *heldSpanReader) ReadAt(p []byte, x int64) (int, error) {
	r.node.mu.Lock()
	held := r.node.held[r.span] > 0
	r.node.mu.Unlock()
	if !held {
		return 0, r.node.unheldRead("retained", r.span[0]+x, len(p))
	}
	return r.node.read(p, r.span[0]+x)
}

// pad appends junk so the next command starts at least size bytes into the journal.
func (n *nodeJournal) pad(size int) {
	if missing := size - len(n.data); missing > 0 {
		n.data = append(n.data, bytes.Repeat([]byte{0xee}, missing)...)
	}
}

// append stores wire after gap junk bytes and returns its source.
func (n *nodeJournal) append(wire []byte, gap int) *rangeSpanSource {
	n.data = append(n.data, bytes.Repeat([]byte{0xee}, gap)...)
	start := int64(len(n.data))
	n.data = append(n.data, wire...)
	return &rangeSpanSource{node: n, start: start, end: int64(len(n.data))}
}

// rangeSpanSource is one command's journal source: ReadAt(p, x) is journal[start+x]. Retain takes
// a hold on the node. Once applied is set, the command is no longer borrowed and its reads must lie
// in a held span.
type rangeSpanSource struct {
	node       *nodeJournal
	start, end int64
	applied    bool
}

func (s *rangeSpanSource) ReadAt(p []byte, x int64) (int, error) {
	if s.applied && len(p) != 0 && (!s.node.isHeld(s.start+x) || !s.node.isHeld(s.start+x+int64(len(p))-1)) {
		return 0, s.node.unheldRead("command", s.start+x, len(p))
	}
	return s.node.read(p, s.start+x)
}
func (s *rangeSpanSource) JournalSpan() (spanStart, spanEnd, base int64) {
	return s.start, s.end, s.start
}
func (s *rangeSpanSource) SpanHolds() clusterproposal.SpanHolds { return s.node.spanHolds() }
func (s *rangeSpanSource) JournalRangeReader() io.ReaderAt      { return s.node }

// appliedSource ends the borrow of a command source once its command is applied.
func appliedSource(source io.ReaderAt) {
	switch s := source.(type) {
	case *rangeSpanSource:
		s.applied = true
	case noRangeSource:
		s.inner.applied = true
	}
}

// noRangeSource has a span but no range reader.
type noRangeSource struct{ inner *rangeSpanSource }

func (s noRangeSource) ReadAt(p []byte, x int64) (int, error) { return s.inner.ReadAt(p, x) }
func (s noRangeSource) JournalSpan() (int64, int64, int64)    { return s.inner.JournalSpan() }
func (s noRangeSource) SpanHolds() clusterproposal.SpanHolds  { return s.inner.SpanHolds() }

// coldFix runs the same commands on a journaled machine, whose bodies are cold,
// and on a plain twin that gives the expected reply bytes.
type coldFix struct {
	t       *testing.T
	m, twin *Machine
	node    *nodeJournal
	inc     QueueID
	seq     uint64
}

func newColdFix(t *testing.T) *coldFix {
	t.Helper()
	f := &coldFix{t: t, m: &Machine{}, twin: &Machine{}, node: &nodeJournal{}}
	f.node.pad(777)
	for _, m := range []*Machine{f.m, f.twin} {
		declared := apply(t, m, QueueCommand{Kind: DeclareQueue, Queue: queueName})
		require.NoError(t, declared.Err())
		f.inc = declared.Queue.Incarnation
		open := QueueCommand{Kind: OpenQueueSession, Queue: queueName, Incarnation: f.inc, Session: 1,
			Owner: coldOwner, Prefetch: 1000, Consumer: true, Deadline: 10}
		require.NoError(t, apply(t, m, open).Err())
	}
	f.m.state.inlineBytes = maxInlineBodyBytes
	return f
}

func (f *coldFix) publishBatch(bodies [][]byte, gap int) {
	f.t.Helper()
	wire, err := EncodePublishBatch(queueName, f.inc, bodies)
	require.NoError(f.t, err)
	f.publishWire(wire, f.node.append(wire, gap))
}

func (f *coldFix) publishOne(body []byte, gap int) {
	f.t.Helper()
	wire := publishWire(f.t, body)
	f.publishWire(wire, f.node.append(wire, gap))
}

func (f *coldFix) publishWire(wire []byte, source io.ReaderAt) {
	f.t.Helper()
	_, err := f.m.ApplyJournaled(wire, false, source)
	require.NoError(f.t, err)
	appliedSource(source)
	_, err = f.twin.ApplyCommitted(wire, false)
	require.NoError(f.t, err)
}

func (f *coldFix) cmd(c QueueCommand) []byte {
	f.t.Helper()
	f.seq++
	c.Queue, c.Incarnation, c.Session, c.Owner, c.Sequence = queueName, f.inc, 1, coldOwner, f.seq
	data, err := EncodeCommand(c)
	require.NoError(f.t, err)
	return data
}

func (f *coldFix) claim(limit uint32) []byte {
	return f.cmd(QueueCommand{Kind: ClaimBatch, ClaimLimit: limit, ClaimBytes: MaxClaimBatchBytes})
}

type coldRun struct {
	got, want               []byte
	captured                bool
	applyReads, encodeReads int64
	err                     error
}

func (f *coldFix) run(cmd []byte) coldRun {
	f.t.Helper()
	before := f.node.calls.Load()
	inline, encode, err := f.m.ApplyJournaledReply(cmd, true, nil)
	require.NoError(f.t, err)
	mid := f.node.calls.Load()
	r := coldRun{got: inline, captured: encode != nil, applyReads: mid - before}
	if encode != nil {
		r.got, r.err = encode()
	}
	r.encodeReads = f.node.calls.Load() - mid
	r.want = f.twin.Apply(cmd)
	return r
}

func (f *coldFix) mustRun(cmd []byte) coldRun {
	f.t.Helper()
	r := f.run(cmd)
	require.NoError(f.t, r.err)
	require.Equal(f.t, r.want, r.got, "reply must be byte-identical to the non-journaled twin")
	return r
}

func coldBodies(n, size int) [][]byte {
	bodies := make([][]byte, n)
	for i := range bodies {
		bodies[i] = pattern(size, uint64(i+1))
	}
	return bodies
}

func TestSmallColdClaimReplyIsCaptured(t *testing.T) {
	t.Run("ClaimBatch", func(t *testing.T) {
		f := newColdFix(t)
		f.publishBatch(coldBodies(4, 1<<10), 0)
		r := f.mustRun(f.claim(4))
		require.True(t, r.captured, "a reply that reads the journal must not encode under the group lock")
		require.Zero(t, r.applyReads)
		require.NotZero(t, r.encodeReads)
	})
	t.Run("AckAndClaim", func(t *testing.T) {
		f := newColdFix(t)
		f.publishBatch(coldBodies(8, 1<<10), 0)
		f.mustRun(f.claim(4))
		r := f.mustRun(f.cmd(QueueCommand{Kind: AckAndClaim, Attempts: []AttemptID{1, 2, 3, 4}, ClaimLimit: 4, ClaimBytes: MaxClaimBatchBytes}))
		require.True(t, r.captured)
		require.Zero(t, r.applyReads)
		require.NotZero(t, r.encodeReads)
	})
	t.Run("ClaimMessage", func(t *testing.T) {
		f := newColdFix(t)
		f.publishBatch(coldBodies(2, 1<<10), 0)
		r := f.mustRun(f.cmd(QueueCommand{Kind: ClaimMessage}))
		require.True(t, r.captured)
		require.Zero(t, r.applyReads)
		require.EqualValues(t, 1, r.encodeReads)
	})
}

func TestInlineOnlyClaimReplyStaysInline(t *testing.T) {
	f := newColdFix(t)
	f.m.state.inlineBytes = 0
	f.publishBatch(coldBodies(4, 1<<10), 0)
	r := f.mustRun(f.claim(4))
	require.False(t, r.captured, "an inline-only reply under 32 KiB keeps the inline path")
	require.Zero(t, r.applyReads+r.encodeReads)
}

func TestFollowerApplyNeverCapturesOrReads(t *testing.T) {
	f := newColdFix(t)
	f.publishBatch(coldBodies(4, 1<<10), 0)
	before := f.node.calls.Load()
	inline, encode, err := f.m.ApplyJournaledReply(f.claim(4), false, nil)
	require.NoError(t, err)
	require.Nil(t, inline)
	require.Nil(t, encode)
	require.Equal(t, before, f.node.calls.Load())
}

func TestColdClaimBatchCoalescesAdjacentBodies(t *testing.T) {
	f := newColdFix(t)
	bodies := coldBodies(32, 1<<10)
	f.publishBatch(bodies, 0)
	r := f.mustRun(f.claim(32))
	require.EqualValues(t, 1, r.encodeReads, "32 adjacent cold bodies are one ranged read")
	for _, body := range bodies {
		require.True(t, bytes.Contains(r.got, body))
	}
}

func TestColdClaimBatchCoalescesAcrossCommands(t *testing.T) {
	t.Run("small gaps join", func(t *testing.T) {
		f := newColdFix(t)
		bodies := coldBodies(32, 1<<10)
		for i := 0; i < 32; i += 8 {
			f.publishBatch(bodies[i:i+8], 600)
		}
		require.EqualValues(t, 1, f.mustRun(f.claim(32)).encodeReads)
	})
	t.Run("one gap over 16 KiB splits", func(t *testing.T) {
		f := newColdFix(t)
		bodies := coldBodies(32, 1<<10)
		f.publishBatch(bodies[:16], 0)
		f.publishBatch(bodies[16:], 20<<10)
		require.EqualValues(t, 2, f.mustRun(f.claim(32)).encodeReads)
	})
	t.Run("total slack over 64 KiB splits", func(t *testing.T) {
		f := newColdFix(t)
		bodies := coldBodies(10, 1<<10)
		for _, body := range bodies {
			f.publishOne(body, 10<<10)
		}
		// Six 10 KiB gaps fit in 64 KiB slack, the seventh does not.
		require.EqualValues(t, 2, f.mustRun(f.claim(10)).encodeReads)
	})
	t.Run("run bytes are capped at 256 KiB", func(t *testing.T) {
		f := newColdFix(t)
		f.publishBatch(coldBodies(32, 31<<10), 0)
		// 8 bodies of 31 KiB plus length prefixes fit in 256 KiB, the ninth does not.
		require.EqualValues(t, 4, f.mustRun(f.claim(32)).encodeReads)
	})
}

func TestColdClaimBatchOutOfOrderBreaksRuns(t *testing.T) {
	f := newColdFix(t)
	f.publishBatch(coldBodies(8, 1<<10), 0)
	f.mustRun(f.claim(4))
	for _, attempt := range []AttemptID{1, 3} {
		cmd := f.cmd(QueueCommand{Kind: RequeueMessage, Attempt: attempt})
		reply, err := f.m.ApplyCommitted(cmd, true)
		require.NoError(t, err)
		require.Equal(t, f.twin.Apply(cmd), reply)
	}
	// Requeues go back to their places, so Ready is 1, 3, 5..8 and its
	// offsets ascend. Offsets still go backwards when a queue holds records
	// shared from older journal positions (dead-letter refs), so put the
	// redelivered pair behind the rest, on both replicas: offsets go
	// backwards once.
	for _, m := range []*Machine{f.m, f.twin} {
		for _, q := range m.state.Queues {
			q.Ready = append(q.Ready[2:], q.Ready[:2]...)
			q.readyBuf, q.readyFront = nil, 0
		}
	}
	r := f.mustRun(f.claim(6))
	require.EqualValues(t, 2, r.encodeReads)
}

func TestColdRunCorruptionFallsBackAndFails(t *testing.T) {
	f := newColdFix(t)
	bodies := coldBodies(8, 1<<10)
	f.publishBatch(bodies, 0)
	claim := f.claim(8)

	prefix := bytes.Index(f.node.data, bodies[1]) - 1
	require.Greater(t, prefix, 0)
	f.node.data[prefix] ^= 0xff
	r := f.run(claim)
	require.NoError(t, r.err, "bytes between bodies are not part of any body")
	require.Equal(t, r.want, r.got)
	require.EqualValues(t, 1, r.encodeReads)
	f.node.data[prefix] ^= 0xff

	f2 := newColdFix(t)
	f2.publishBatch(bodies, 0)
	body := bytes.Index(f2.node.data, bodies[3]) + 17
	f2.node.data[body] ^= 1
	r = f2.run(f2.claim(8))
	require.ErrorContains(t, r.err, "checksum")
	require.Nil(t, r.got)
	require.EqualValues(t, 2, r.encodeReads, "the failing member is re-read alone")
}

func TestColdRunReadErrorFallsBackPerBody(t *testing.T) {
	f := newColdFix(t)
	f.publishBatch(coldBodies(32, 1<<10), 0)
	f.node.failOver = 2 << 10
	r := f.mustRun(f.claim(32))
	require.EqualValues(t, 1+32, r.encodeReads, "one failed ranged read, then each body alone")
}

func TestColdRunSkipsSplicedAndSpanlessBodies(t *testing.T) {
	t.Run("spliced", func(t *testing.T) {
		build := func(cold bool) (*spliceFix, *nodeJournal, [][]byte) {
			f := newSpliceFix(t, spliceOpts{})
			node := &nodeJournal{}
			node.pad(777)
			if cold {
				f.m.state.inlineBytes = maxInlineBodyBytes
			}
			f.declare(spliceDLQ, false)
			publish := func(queue string, record PublishRecord) {
				wire, err := EncodePublishCommand(queue, f.inc[queue], record)
				require.NoError(t, err)
				f.publishWire(wire, node.append(wire, 0))
			}
			var records []PublishRecord
			for i := range 2 {
				publish(spliceDLQ, rawRecord(4<<10, uint64(10+i)))
			}
			for i := range 2 {
				records = append(records, rawRecord(4<<10, uint64(20+i)))
				publish(queueName, records[i])
			}
			var want [][]byte
			for i, id := range f.reject(queueName, 2) {
				f.plan(id, spliceDLQ)
				prefix := validPrefix(records[i], 40, uint64(30+i))
				f.move(id, spliceDLQ, 21, prefix)
				want = append(want, concat(prefix, records[i].stored()[21:]))
			}
			open := QueueCommand{Kind: OpenQueueSession, Queue: spliceDLQ, Incarnation: f.inc[spliceDLQ], Session: 2,
				Owner: coldOwner, Prefetch: 100, Consumer: true, Deadline: deadLetterTestTime}
			require.NoError(t, apply(t, f.m, open).Err())
			return f, node, want
		}
		claim := func(f *spliceFix) []byte {
			data, err := EncodeCommand(QueueCommand{Kind: ClaimBatch, Queue: spliceDLQ, Incarnation: f.inc[spliceDLQ],
				Session: 2, Owner: coldOwner, Sequence: 1, ClaimLimit: 4, ClaimBytes: MaxClaimBatchBytes})
			require.NoError(t, err)
			return data
		}
		cold, node, want := build(true)
		twin, _, _ := build(false)
		cmd := claim(cold)
		before := node.calls.Load()
		inline, encode, err := cold.m.ApplyJournaledReply(cmd, true, nil)
		require.NoError(t, err)
		require.Nil(t, inline)
		require.NotNil(t, encode)
		got, err := encode()
		require.NoError(t, err)
		require.Equal(t, twin.m.Apply(cmd), got)
		for _, body := range want {
			require.True(t, bytes.Contains(got, body))
		}
		require.EqualValues(t, 1+2, node.calls.Load()-before, "two plain bodies share a read, each spliced body reads alone")
	})
	t.Run("no range reader", func(t *testing.T) {
		f := newColdFix(t)
		wire, err := EncodePublishBatch(queueName, f.inc, coldBodies(32, 1<<10))
		require.NoError(t, err)
		f.publishWire(wire, noRangeSource{f.node.append(wire, 0)})
		require.EqualValues(t, 32, f.mustRun(f.claim(32)).encodeReads)
	})
}

func TestColdRunReaderIdentity(t *testing.T) {
	f := newColdFix(t)
	other := &nodeJournal{}
	bodies := coldBodies(8, 1<<10)
	f.publishBatch(bodies[:4], 0)
	// The second node's offsets continue right where the first one ends, so
	// only the reader tells the two batches apart.
	other.pad(len(f.node.data))
	wire, err := EncodePublishBatch(queueName, f.inc, bodies[4:])
	require.NoError(t, err)
	f.publishWire(wire, other.append(wire, 0))
	r := f.mustRun(f.claim(8))
	require.EqualValues(t, 1, r.encodeReads, "one read from the first node")
	require.EqualValues(t, 1, other.calls.Load(), "one read from the second node")
	require.EqualValues(t, 1, f.node.calls.Load())
}

func TestColdRunScratchBound(t *testing.T) {
	f := newColdFix(t)
	f.publishBatch(coldBodies(32, 1<<10), 0)

	var lent [][]byte
	for range maxColdRunBuffers {
		buffer, ok := takeColdRunBuffer()
		require.True(t, ok)
		lent = append(lent, buffer)
	}
	_, ok := takeColdRunBuffer()
	require.False(t, ok, "a seventeenth buffer is never allocated")
	r := f.mustRun(f.claim(32))
	require.EqualValues(t, 32, r.encodeReads, "with no scratch free every body is read alone")
	for _, buffer := range lent {
		putColdRunBuffer(buffer)
	}

	f.publishBatch(coldBodies(32, 1<<10), 0)
	claim := f.claim(32)
	_, encode, err := f.m.ApplyJournaledReply(claim, true, nil)
	require.NoError(t, err)
	want := f.twin.Apply(claim)
	var wg sync.WaitGroup
	for range 64 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			got, err := encode()
			if err != nil || !bytes.Equal(got, want) {
				t.Errorf("concurrent encode differs: %v", err)
			}
		}()
	}
	wg.Wait()
	coldRunBuffers.Lock()
	defer coldRunBuffers.Unlock()
	require.LessOrEqual(t, coldRunBuffers.allocated, maxColdRunBuffers)
}
