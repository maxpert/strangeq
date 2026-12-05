package stagetrace

import (
	"math"
	"testing"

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
