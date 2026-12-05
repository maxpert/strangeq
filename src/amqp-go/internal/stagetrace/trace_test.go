package stagetrace

import (
	"math"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// publishTrace stamps every publish stage at 10 us intervals, except skip
// (left unreached) and the stages in early (stamped 1 us after the start).
func publishTrace(skip Stage, early ...Stage) *Trace {
	t := New(Publish)
	for i, s := range paths[Publish].chain {
		if s == skip {
			continue
		}
		t.at[s].Store(int64(i+1) * 10_000)
	}
	for _, s := range early {
		t.at[s].Store(1_000)
	}
	return t
}

func gapOf(t *testing.T, p *Path, to string) Gap {
	t.Helper()
	for _, g := range p.Gaps {
		if g.To == to {
			return g
		}
	}
	t.Fatalf("no gap to %s", to)
	return Gap{}
}

func TestRecordedGapsSumToTheEndToEndTime(t *testing.T) {
	Reset()
	defer Reset()
	publishTrace(numStages).Release()
	p := Snapshot().Paths[Publish]
	require.EqualValues(t, 1, p.Traces)
	require.Zero(t, p.Incomplete)
	n := len(paths[Publish].chain)
	require.InDelta(t, float64(n-1)*10, p.EndToEnd.Sum, 1e-9)
	var shares float64
	for _, g := range p.Gaps {
		require.InDelta(t, 10, g.Sum, 1e-9, "%s->%s", g.From, g.To)
		require.Zero(t, g.Missing)
		require.Zero(t, g.Early)
		shares += g.Share
	}
	require.InDelta(t, 1, shares, 1e-9)
}

func TestUnreachedAndEarlyStagesJoinTheirPredecessor(t *testing.T) {
	Reset()
	defer Reset()
	publishTrace(Synced, Committed).Release()
	p := Snapshot().Paths[Publish]
	require.EqualValues(t, 1, p.Traces)
	synced, published := gapOf(t, &p, "synced"), gapOf(t, &p, "published")
	require.EqualValues(t, 1, synced.Missing)
	require.Zero(t, synced.Sum)
	require.InDelta(t, 20, published.Sum, 1e-9, "the write's gap runs to the next stage reached")
	committed, applied := gapOf(t, &p, "committed"), gapOf(t, &p, "applied")
	require.EqualValues(t, 1, committed.Early)
	require.Zero(t, committed.Sum)
	require.InDelta(t, 20, applied.Sum, 1e-9, "the commit joined the publish, so the apply gap runs from it")
	require.InDelta(t, float64(len(paths[Publish].chain)-1)*10, p.EndToEnd.Sum, 1e-9)
}

func TestATraceMissingARequiredStageIsIncomplete(t *testing.T) {
	Reset()
	defer Reset()
	publishTrace(Picked).Release()
	tr := publishTrace(numStages)
	tr.Abandon()
	p := Snapshot().Paths[Publish]
	require.Zero(t, p.Traces)
	require.EqualValues(t, 2, p.Incomplete)
}

func TestTheLastOwnerRecords(t *testing.T) {
	Reset()
	defer Reset()
	tr := publishTrace(numStages)
	tr.Hold()
	tr.Release()
	require.Zero(t, Snapshot().Paths[Publish].Traces)
	tr.Release()
	require.EqualValues(t, 1, Snapshot().Paths[Publish].Traces)
}

func TestAReleasePastTheLastOwnerIsCountedNotRecorded(t *testing.T) {
	Reset()
	defer Reset()
	tr := publishTrace(numStages)
	tr.Release()
	tr.Abandon()
	p := Snapshot().Paths[Publish]
	require.EqualValues(t, 1, p.Traces)
	require.Zero(t, p.Incomplete)
	require.EqualValues(t, 1, p.OverReleased, "releases past the last owner")
}

func TestFollowerAcksAreOrderedFromTheTake(t *testing.T) {
	Reset()
	defer Reset()
	tr := publishTrace(numStages)
	taken := tr.At(Taken)
	tr.Sent(2)
	tr.Sent(3)
	tr.peers[0].acked, tr.peers[1].acked = taken+900_000, taken+300_000
	require.True(t, tr.AllAcked())
	tr.Release()
	f := Snapshot().Paths[Publish].Followers
	require.Len(t, f, 2)
	require.InEpsilon(t, 300, f[0].P50, 1.0/16)
	require.InEpsilon(t, 900, f[1].P50, 1.0/16)
}

func TestPercentilesAreWithinOneSixteenth(t *testing.T) {
	var h hist
	for v := int64(1); v <= 100_000; v++ {
		h.observe(v * 1_000)
	}
	d := h.dist(microsecond)
	require.EqualValues(t, 100_000, d.Count)
	require.InEpsilon(t, 50_000, d.P50, 1.0/16)
	require.InEpsilon(t, 90_000, d.P90, 1.0/16)
	require.InEpsilon(t, 99_000, d.P99, 1.0/16)
	require.InDelta(t, 100_000, d.Max, 1e-9)
	require.InDelta(t, 50_000.5, d.Mean, 1e-6)
	for v := int64(0); v < 1<<20; v += 7 {
		lo := bucketMid(bucketOf(v))
		require.LessOrEqual(t, math.Abs(lo-float64(v)), float64(v)/16+1, "v=%d", v)
	}
	require.Less(t, bucketOf(math.MaxInt64), histBuckets)
}

func TestConfirmsReleaseTheTagsAnAckCovers(t *testing.T) {
	Reset()
	defer Reset()
	var c Confirms
	low, high := publishTrace(Confirmed), publishTrace(Confirmed)
	c.Wait(low, 3)
	c.Wait(high, 5)
	c.Confirm(4, false)
	require.Zero(t, Snapshot().Paths[Publish].Traces, "a single ack covers only its own tag")
	c.Confirm(4, true)
	require.EqualValues(t, 1, Snapshot().Paths[Publish].Traces)
	require.True(t, low.Has(Confirmed))
	c.Confirm(5, false)
	require.EqualValues(t, 2, Snapshot().Paths[Publish].Traces)
	require.Zero(t, c.waiting.Load())
}

func TestTableHandsATraceFromTagToAttempt(t *testing.T) {
	Reset()
	defer Reset()
	var byTag, byAttempt Table
	require.False(t, byTag.Holding())
	tr := New(Consume)
	tr.Mark(Offered)
	byTag.Put(7, tr)
	require.True(t, byTag.Holding())
	byTag.Mark(7, Delivered)
	byTag.Mark(8, Delivered) // nothing filed: no effect
	moved := byTag.Take(7)
	require.Same(t, tr, moved)
	require.False(t, byTag.Holding())
	require.Nil(t, byTag.Take(7))
	moved.MarkAt(AckRead, now())
	moved.Mark(AckQueued)
	byAttempt.Put(3, moved)
	byAttempt.Mark(3, AckApplied)
	byAttempt.Finish(3, CreditReturned)
	byAttempt.Finish(3, CreditReturned) // already finished: no second record
	require.False(t, byAttempt.Holding())
	p := Snapshot().Paths[Consume]
	require.EqualValues(t, 1, p.Traces)
	for _, g := range p.Gaps {
		require.Zero(t, g.Missing, g.To)
	}
}

func TestOffTracesNothing(t *testing.T) {
	defer SetSampleEvery(SampleEvery())
	SetSampleEvery(0)
	require.Zero(t, Clock())
	require.False(t, Sample())
	require.False(t, SampledID(0))
	require.Nil(t, NewReplica())
	require.Nil(t, NewPublish(Clock()))
	SetSampleEvery(1)
	require.NotZero(t, Clock())
	require.True(t, Sample())
	require.True(t, SampledID(12345))
	require.NotNil(t, NewReplica())
}

// A Reset that lands while a trace is being recorded leaves a consistent
// window: the trace is counted whole in the window it started recording in,
// so the new window holds none of it. (A torn record left a gap count above
// the window's traces until the next Reset.)
func TestAResetDuringARecordLeavesNoPartOfIt(t *testing.T) {
	Reset()
	defer Reset()
	recordHook = func(step int) {
		if step == hookGaps {
			Reset()
		}
	}
	defer func() { recordHook = nil }()
	publishTrace(numStages).Release()
	recordHook = nil
	p, whole := paths[Publish].read(current.Load()[Publish])
	require.True(t, whole, "the window after the reset holds part of a record")
	require.Zero(t, p.Traces, "traces in the window after the reset")
	require.Zero(t, p.EndToEnd.Count, "end to end in the window after the reset")
	for _, g := range p.Gaps {
		require.Zero(t, g.Count, "%s->%s in the window after the reset", g.From, g.To)
	}
}

// A read of the window taken at any step of a record, before its last, holds
// none of the record or is not whole; once the record ends it is whole and
// holds all of it.
func TestAReadNeverTakesPartOfARecord(t *testing.T) {
	Reset()
	defer Reset()
	publishTrace(numStages).Release() // one whole trace already in the window
	var steps []int
	recordHook = func(step int) {
		steps = append(steps, step)
		out, whole := paths[Publish].read(current.Load()[Publish])
		require.False(t, whole, "a read at step %d of a record is whole", step)
		require.EqualValues(t, 1, out.Traces, "traces counted at step %d", step)
	}
	defer func() { recordHook = nil }()
	tr := publishTrace(numStages)
	tr.Sent(1)
	tr.Acked(1)
	tr.Set(0, 7)
	tr.Release()
	recordHook = nil
	require.Equal(t, []int{hookGaps, hookEndToEnd, hookValues}, steps)
	p := Snapshot().Paths[Publish]
	require.EqualValues(t, 2, p.Traces)
	require.EqualValues(t, 2, p.EndToEnd.Count)
	for _, g := range p.Gaps {
		require.EqualValues(t, 2, g.Count, "%s->%s", g.From, g.To)
	}
}

// holdRecord records tr on another goroutine and holds it after its gaps,
// before its end to end and its count. finish lets it end and waits for it.
func holdRecord(tr *Trace) (finish func()) {
	held, release, done := make(chan struct{}), make(chan struct{}), make(chan struct{})
	recordHook = func(step int) {
		if step == hookGaps {
			close(held)
			<-release
		}
	}
	go func() {
		defer close(done)
		tr.Release()
	}()
	<-held
	var once sync.Once
	return func() {
		once.Do(func() {
			close(release)
			<-done
			recordHook = nil
		})
	}
}

// A Snapshot taken while a record is held part way returns after
// snapshotReads reads of the path and says the read is torn, rather than
// spinning until the record ends (a Prometheus scrape waited on it).
func TestASnapshotOfAPathHeldPartWayEndsTorn(t *testing.T) {
	Reset()
	defer Reset()
	pub := current.Load()[Publish]
	publishTrace(numStages).Release()
	finish := holdRecord(publishTrace(numStages))
	defer finish()
	reads := 0
	readHook = func(step int, h *hist) {
		if step == readMissingTaken && h == &pub.gaps[0] {
			reads++
		}
	}
	defer func() { readHook = nil }()
	done := make(chan Report)
	go func() { done <- Snapshot() }()
	var r Report
	select {
	case r = <-done:
	case <-time.After(10 * time.Second): // a hang guard: an unbounded Snapshot never returns
		t.Fatal("Snapshot did not return while a record was held part way")
	}
	readHook = nil
	require.Equal(t, snapshotReads, reads, "reads of the held path")
	require.True(t, r.Paths[Publish].Torn, "a path whose every read caught a record part way is torn")
	require.EqualValues(t, 1, r.Paths[Publish].Traces)
	require.False(t, r.Paths[Replica].Torn, "a path with no record in flight is torn")
	finish()
	p := Snapshot().Paths[Publish]
	require.False(t, p.Torn, "a path read once its record ended is torn")
	require.EqualValues(t, 2, p.Traces)
}

// A Snapshot whose first read catches a record part way reads again, and
// reports the whole window once the record has ended.
func TestASnapshotReadsAgainOnceARecordEnds(t *testing.T) {
	Reset()
	defer Reset()
	pub := current.Load()[Publish]
	publishTrace(numStages).Release()
	finish := holdRecord(publishTrace(numStages))
	defer finish()
	readHook = func(step int, h *hist) {
		if step == readMissingTaken && h == &pub.gaps[0] {
			finish()
		}
	}
	defer func() { readHook = nil }()
	p := Snapshot().Paths[Publish]
	readHook = nil
	require.False(t, p.Torn, "the read after the record ended is torn")
	require.EqualValues(t, 2, p.Traces, "traces once the record ended")
	require.EqualValues(t, 2, p.EndToEnd.Count)
	for _, g := range p.Gaps {
		require.EqualValues(t, 2, g.Count, "%s->%s", g.From, g.To)
	}
}

// readHolding reads the publish window once, holding tr part way from the
// moment the read reaches step on the first gap's hist.
func readHolding(t *testing.T, step int, tr *Trace) (Path, bool) {
	t.Helper()
	pub := current.Load()[Publish]
	var finish func()
	readHook = func(s int, h *hist) {
		if s == step && h == &pub.gaps[0] && finish == nil {
			finish = holdRecord(tr)
		}
	}
	out, whole := paths[Publish].read(pub)
	readHook = nil
	require.NotNil(t, finish, "the read never reached the hook")
	finish()
	return out, whole
}

// A record that lands between a read's load of a gap's missing count and its
// load of the gap's hist shows in the hist's count, so the read is not whole.
// (Read the other way round, the read holds the missing count and no count.)
func TestAReadTakesAGapsMissingBeforeItsHist(t *testing.T) {
	Reset()
	defer Reset()
	publishTrace(numStages).Release()
	out, whole := readHolding(t, readMissingTaken, publishTrace(Body))
	require.False(t, whole, "a read holding the first gap's missing count of a part record is whole (missing %d)",
		out.Gaps[0].Missing)
	require.Zero(t, out.Gaps[0].Missing, "the missing count was taken before the held record's stamps")
}

// A record that lands between a read's load of a hist's sum and its load of
// the hist's counts shows in the counts, so the read is not whole. (Read the
// other way round, the read holds the record's sum and none of its count.)
func TestAReadTakesAHistsSumBeforeItsCounts(t *testing.T) {
	Reset()
	defer Reset()
	publishTrace(numStages).Release()
	out, whole := readHolding(t, readSumTaken, publishTrace(numStages))
	require.False(t, whole, "a read holding the first gap's sum of a part record is whole (sum %v)", out.Gaps[0].Sum)
	require.EqualValues(t, 10.0, out.Gaps[0].Sum, "the sum was taken before the held record's gap")
}
