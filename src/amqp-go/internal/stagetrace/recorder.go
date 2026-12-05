package stagetrace

import (
	"math/bits"
	"slices"
	"sync/atomic"
)

// A path is the chain of stages one kind of trace walks, in order. A gap is
// the time between two consecutive stages of the chain. A stage that was not
// reached, or was reached before its predecessor (a commit the followers
// formed before the leader's own write returned), counts as reached together
// with its predecessor, so the gaps of a trace always sum to its end-to-end
// time and each gap's share of the total is its share of the work.
type path struct {
	name     string
	chain    []Stage
	required []Stage // a trace missing one of these is counted as incomplete
}

var paths = [numKinds]path{
	Publish: {name: "publish",
		chain: []Stage{Read, Body, Batched, Closed, Proposed, Accepted, Taken, Submitted, Queued, Picked, Framed,
			Written, Synced, Published, Committed, Applied, Replied, Settled, Confirmed},
		required: []Stage{Read, Batched, Accepted, Picked, Applied, Settled}},
	Replica: {name: "replica",
		chain:    []Stage{Arrived, Accepted, Taken, Submitted, Queued, Picked, Framed, Written, Synced, Published},
		required: []Stage{Arrived, Picked, Published}},
	Consume: {name: "consume",
		chain:    []Stage{Offered, Delivered, AckRead, AckQueued, AckApplied, CreditReturned},
		required: []Stage{Offered, Delivered, AckApplied}},
}

// stats is what one path recorded in a window.
type stats struct {
	gaps     []hist
	e2e      hist
	peers    [2]hist // Taken to the first, then the second follower ack
	values   [numValues]hist
	recorded atomic.Uint64
	broken   atomic.Uint64
	// over counts releases past the last owner: an owner released twice.
	over atomic.Uint64
	// missing and early count, per gap, the recorded traces whose later stage
	// was not reached or was reached before the earlier one.
	missing, early []atomic.Uint64
}

// A window is every path's stats since a Reset. A record writes the whole
// trace into the window it loaded, and Reset swaps in a new one, so a Reset
// during a record leaves none of that trace in the new window.
type window [numKinds]*stats

var current atomic.Pointer[window]

func init() { Reset() }

func newWindow() *window {
	var w window
	for k := range paths {
		n := len(paths[k].chain) - 1
		w[k] = &stats{gaps: make([]hist, n), missing: make([]atomic.Uint64, n), early: make([]atomic.Uint64, n)}
	}
	return &w
}

// recordHook is a test seam: record calls it after each step but the last,
// counting the trace.
var recordHook func(step int)

// readHook is a test seam: read calls it between the loads whose order makes a
// part of a record show, with the hist it is about to take the counts of.
var readHook func(step int, h *hist)

const (
	readMissingTaken = iota // a gap's missing and early, before its hist
	readSumTaken            // a hist's sum and max, before its counts
)

const (
	hookGaps = iota
	hookEndToEnd
	hookValues
)

func record(t *Trace) {
	p, w := &paths[t.kind], current.Load()[t.kind]
	if t.broken.Load() {
		w.broken.Add(1)
		return
	}
	for _, s := range p.required {
		if !t.Has(s) {
			w.broken.Add(1)
			return
		}
	}
	start := t.At(p.chain[0])
	prev := start
	// Every write that is not a gap's or the end to end's count follows such a
	// count that read takes after it (see read), so a read holding part of a
	// record holds a count that does not match.
	for i, s := range p.chain[1:] {
		at := t.At(s)
		missing, early := at == 0, at != 0 && at < prev
		if missing || early {
			at = prev
		}
		w.gaps[i].observe(at - prev)
		if missing {
			w.missing[i].Add(1)
		}
		if early {
			w.early[i].Add(1)
		}
		prev = at
	}
	if recordHook != nil {
		recordHook(hookGaps)
	}
	w.e2e.observe(prev - start)
	if recordHook != nil {
		recordHook(hookEndToEnd)
	}
	if taken := t.At(Taken); taken != 0 {
		var acks []int64
		for _, peer := range t.peers {
			if peer.acked != 0 {
				acks = append(acks, peer.acked)
			}
		}
		slices.Sort(acks)
		for i, at := range acks[:min(len(acks), len(w.peers))] {
			w.peers[i].observe(at - taken)
		}
	}
	set := t.isSet.Load()
	for v := range numValues {
		if set&(1<<v) != 0 {
			w.values[v].observe(t.vals[v].Load())
		}
	}
	if recordHook != nil {
		recordHook(hookValues)
	}
	w.recorded.Add(1)
}

// hist is a log-linear histogram: exact below 16, then 8 buckets per power of
// two, so a percentile is within 1/16 of the value it reports.
type hist struct {
	counts [histBuckets]atomic.Uint64
	sum    atomic.Uint64
	max    atomic.Int64
}

const (
	subBits     = 3
	histBuckets = 64 << subBits
)

func bucketOf(v int64) int {
	if v < 1<<(subBits+1) {
		return int(max(v, 0))
	}
	u := uint64(v)
	shift := bits.Len64(u) - subBits - 1
	return shift<<subBits + int(u>>shift) //nolint:gosec // u>>shift < 1<<(subBits+1)
}

// bucketMid is the middle of bucket i's range.
func bucketMid(i int) float64 {
	if i < 1<<(subBits+1) {
		return float64(i)
	}
	shift := i>>subBits - 1
	top := uint64(i&(1<<subBits-1) | 1<<subBits) //nolint:gosec // a non-negative bucket offset
	return (float64(top<<shift) + float64((top+1)<<shift-1)) / 2
}

func (h *hist) observe(v int64) {
	v = max(v, 0)
	h.counts[bucketOf(v)].Add(1)
	h.sum.Add(uint64(v))
	for {
		m := h.max.Load()
		if v <= m || h.max.CompareAndSwap(m, v) {
			return
		}
	}
}

// Dist summarizes a histogram in its unit (microseconds for gaps).
type Dist struct {
	Count uint64  `json:"count"`
	P50   float64 `json:"p50"`
	P90   float64 `json:"p90"`
	P99   float64 `json:"p99"`
	Max   float64 `json:"max"`
	Mean  float64 `json:"mean"`
	Sum   float64 `json:"sum"`
}

// dist reads the sum and the max before the counts that observe writes first,
// so a dist that holds part of an observation holds its count.
func (h *hist) dist(scale float64) Dist {
	d := Dist{Max: float64(h.max.Load()) / scale, Sum: float64(h.sum.Load()) / scale}
	if readHook != nil {
		readHook(readSumTaken, h)
	}
	var counts [histBuckets]uint64
	var n uint64
	for i := range counts {
		counts[i] = h.counts[i].Load()
		n += counts[i]
	}
	d.Count = n
	if n == 0 {
		return d
	}
	d.Mean = d.Sum / float64(n)
	quantile := func(q float64) float64 {
		rank := uint64(q*float64(n-1)) + 1
		var seen uint64
		for i, c := range &counts {
			if seen += c; seen >= rank {
				return min(bucketMid(i)/scale, d.Max)
			}
		}
		return d.Max
	}
	d.P50, d.P90, d.P99 = quantile(0.50), quantile(0.90), quantile(0.99)
	return d
}

// Gap is one gap's distribution in microseconds, and its share of the path's
// summed end-to-end time.
type Gap struct {
	From  string  `json:"from"`
	To    string  `json:"to"`
	Share float64 `json:"share"`
	// Missing counts traces that never reached To, Early those that reached
	// it before From; both count as reaching it with From.
	Missing uint64 `json:"missing,omitempty"`
	Early   uint64 `json:"early,omitempty"`
	Dist
}

// Values is a recorded size or depth's distribution.
type Values struct {
	Name string `json:"name"`
	Dist
}

// Path is one path's report.
type Path struct {
	Path       string `json:"path"`
	Traces     uint64 `json:"traces"`
	Incomplete uint64 `json:"incomplete"`
	// OverReleased counts releases after a trace was already recorded: an
	// owner that released twice. It is zero unless a hook is wrong.
	OverReleased uint64 `json:"over_released"`
	// Torn is set when every read Snapshot took caught a record part way: the
	// counts may disagree by the records then in flight.
	Torn      bool     `json:"torn,omitempty"`
	EndToEnd  Dist     `json:"end_to_end_us"`
	Gaps      []Gap    `json:"gaps_us"`
	Followers []Gap    `json:"follower_acks_us,omitempty"`
	Values    []Values `json:"values,omitempty"`
}

// Report is every path's report.
type Report struct {
	SampleEvery int    `json:"sample_every"`
	Paths       []Path `json:"paths"`
}

const microsecond = 1e3

// snapshotReads bounds the reads Snapshot takes of one path. A read is whole
// unless a record completes or is part way while it runs, so the chance a read
// is whole falls with the record rate, and with recorders that never pause it
// is never whole: unbounded, a scrape spun for seconds. With paced recording
// up to 100k traces a second a whole Snapshot took under 150 µs, a few reads
// per path; 16 leaves room above that and caps a scrape at 16 reads a path.
const snapshotReads = 16

// Snapshot reports what the traces recorded since the last Reset. A read that
// caught a record part way is taken again, up to snapshotReads times; a path
// whose every read caught one reports its last read with Torn set.
func Snapshot() Report {
	r := Report{SampleEvery: SampleEvery()}
	cur := current.Load()
	for k := range paths {
		var out Path
		whole := false
		for range snapshotReads {
			if out, whole = paths[k].read(cur[k]); whole {
				break
			}
		}
		out.Torn = !whole
		r.Paths = append(r.Paths, out)
	}
	return r
}

// read reports w once. It is whole if no record was part way through it: the
// traces recorded did not move and every gap and the end to end hold exactly
// them. record writes the gaps, then the end to end, then the follower acks
// and values, then the trace count; read takes those in the opposite order,
// and within a gap takes missing and early before the gap's hist, so any part
// of a record it holds shows in a count that does not match.
func (p *path) read(w *stats) (out Path, whole bool) {
	out = Path{Path: p.name, Traces: w.recorded.Load(), Incomplete: w.broken.Load(), OverReleased: w.over.Load()}
	for i, name := range [...]string{"first_follower_ack", "second_follower_ack"} {
		if d := w.peers[i].dist(microsecond); d.Count != 0 {
			out.Followers = append(out.Followers, Gap{From: Taken.String(), To: name, Dist: d})
		}
	}
	for v := range numValues {
		if d := w.values[v].dist(1); d.Count != 0 {
			out.Values = append(out.Values, Values{Name: valueNames[v], Dist: d})
		}
	}
	out.EndToEnd = w.e2e.dist(microsecond)
	whole = out.EndToEnd.Count == out.Traces
	out.Gaps = make([]Gap, len(w.gaps))
	for i := len(w.gaps) - 1; i >= 0; i-- {
		g := &out.Gaps[i]
		g.From, g.To = p.chain[i].String(), p.chain[i+1].String()
		g.Missing, g.Early = w.missing[i].Load(), w.early[i].Load()
		if readHook != nil {
			readHook(readMissingTaken, &w.gaps[i])
		}
		g.Dist = w.gaps[i].dist(microsecond)
		whole = whole && g.Count == out.Traces
		if total := out.EndToEnd.Sum; total > 0 {
			g.Share = g.Sum / total
		}
	}
	return out, whole && w.recorded.Load() == out.Traces
}

// Reset starts a new window, so the next Snapshot covers only what follows.
func Reset() { current.Store(newWindow()) }
