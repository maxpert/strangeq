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

var paths = [numKinds]*path{
	Publish: newPath("publish",
		[]Stage{Read, Body, Batched, Closed, Proposed, Accepted, Taken, Submitted, Queued, Picked, Framed,
			Written, Synced, Published, Committed, Applied, Replied, Settled, Confirmed},
		[]Stage{Read, Batched, Accepted, Picked, Applied, Settled}),
	Replica: newPath("replica",
		[]Stage{Arrived, Accepted, Taken, Submitted, Queued, Picked, Framed, Written, Synced, Published},
		[]Stage{Arrived, Picked, Published}),
	Consume: newPath("consume",
		[]Stage{Offered, Delivered, AckRead, AckQueued, AckApplied, CreditReturned},
		[]Stage{Offered, Delivered, AckApplied}),
}

func newPath(name string, chain, required []Stage) *path {
	n := len(chain) - 1
	return &path{name: name, chain: chain, required: required, gaps: make([]hist, n),
		missing: make([]atomic.Uint64, n), early: make([]atomic.Uint64, n)}
}

func record(t *Trace) {
	p := paths[t.kind]
	if t.broken.Load() {
		p.broken.Add(1)
		return
	}
	for _, s := range p.required {
		if !t.Has(s) {
			p.broken.Add(1)
			return
		}
	}
	start := t.At(p.chain[0])
	prev := start
	for i, s := range p.chain[1:] {
		at := t.At(s)
		switch {
		case at == 0:
			p.missing[i].Add(1)
			at = prev
		case at < prev:
			p.early[i].Add(1)
			at = prev
		}
		p.gaps[i].observe(at - prev)
		prev = at
	}
	p.e2e.observe(prev - start)
	if taken := t.At(Taken); taken != 0 {
		var acks []int64
		for _, peer := range t.peers {
			if peer.acked != 0 {
				acks = append(acks, peer.acked)
			}
		}
		slices.Sort(acks)
		for i, at := range acks[:min(len(acks), len(p.peers))] {
			p.peers[i].observe(at - taken)
		}
	}
	set := t.isSet.Load()
	for v := range numValues {
		if set&(1<<v) != 0 {
			p.values[v].observe(t.vals[v].Load())
		}
	}
	p.recorded.Add(1)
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

func (h *hist) reset() {
	for i := range h.counts {
		h.counts[i].Store(0)
	}
	h.sum.Store(0)
	h.max.Store(0)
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

func (h *hist) dist(scale float64) Dist {
	var counts [histBuckets]uint64
	var n uint64
	for i := range counts {
		counts[i] = h.counts[i].Load()
		n += counts[i]
	}
	d := Dist{Count: n, Max: float64(h.max.Load()) / scale, Sum: float64(h.sum.Load()) / scale}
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
	OverReleased uint64   `json:"over_released"`
	EndToEnd     Dist     `json:"end_to_end_us"`
	Gaps         []Gap    `json:"gaps_us"`
	Followers    []Gap    `json:"follower_acks_us,omitempty"`
	Values       []Values `json:"values,omitempty"`
}

// Report is every path's report.
type Report struct {
	SampleEvery int    `json:"sample_every"`
	Paths       []Path `json:"paths"`
}

const microsecond = 1e3

// Snapshot reports what the traces recorded since the last Reset.
func Snapshot() Report {
	r := Report{SampleEvery: SampleEvery()}
	for _, p := range paths {
		out := Path{Path: p.name, Traces: p.recorded.Load(), Incomplete: p.broken.Load(), OverReleased: p.over.Load(), EndToEnd: p.e2e.dist(microsecond)}
		total := out.EndToEnd.Sum
		for i := range p.gaps {
			g := Gap{From: p.chain[i].String(), To: p.chain[i+1].String(), Dist: p.gaps[i].dist(microsecond),
				Missing: p.missing[i].Load(), Early: p.early[i].Load()}
			if total > 0 {
				g.Share = g.Sum / total
			}
			out.Gaps = append(out.Gaps, g)
		}
		for i, name := range [...]string{"first_follower_ack", "second_follower_ack"} {
			if d := p.peers[i].dist(microsecond); d.Count != 0 {
				out.Followers = append(out.Followers, Gap{From: Taken.String(), To: name, Dist: d})
			}
		}
		for v := range numValues {
			if d := p.values[v].dist(1); d.Count != 0 {
				out.Values = append(out.Values, Values{Name: valueNames[v], Dist: d})
			}
		}
		r.Paths = append(r.Paths, out)
	}
	return r
}

// Reset clears every histogram, so the next Snapshot covers only what follows.
func Reset() {
	for _, p := range paths {
		for i := range p.gaps {
			p.gaps[i].reset()
			p.missing[i].Store(0)
			p.early[i].Store(0)
		}
		p.e2e.reset()
		for i := range p.peers {
			p.peers[i].reset()
		}
		for i := range p.values {
			p.values[i].reset()
		}
		p.recorded.Store(0)
		p.broken.Store(0)
		p.over.Store(0)
	}
}
