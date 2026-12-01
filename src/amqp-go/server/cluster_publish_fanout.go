package server

import (
	"errors"
	"sync"

	"github.com/maxpert/amqp-go/broker"
	"github.com/maxpert/amqp-go/internal/clusterqueue"
)

// clusterFanoutParallel bounds the targets one burst publishes to at once.
const clusterFanoutParallel = 16

// fanoutTarget is one target's progress through a burst's items. Its worker
// writes it under fanoutRun.mu.
type fanoutTarget struct {
	target clusterTarget
	wait   *capacityWaiter
	// stored counts items[:stored] committed on this target.
	stored int
	// done means no attempt is left. A done target that stored fewer items than
	// the burst either failed (err set) or was dropped as stale.
	done bool
	err  error
}

// fanoutView is what the confirming goroutine needs of a fanoutTarget.
type fanoutView struct {
	stored int
	err    error
}

// fanoutRun publishes one burst to several targets. Each target gets its own
// workers' batches, tag, waiter and busy backoff, and the connection's frame
// processor confirms an item once every target is past it.
type fanoutRun struct {
	p       *clusterPublishBurst
	start   int
	records []clusterqueue.PublishRecord
	targets []*fanoutTarget
	views   []fanoutView
	// gateMu serializes the reader gate, which every target's waiter may arm.
	gateMu sync.Mutex

	mu      sync.Mutex
	wake    chan struct{}
	aborted bool
	gated   []string
}

func (f *fanoutRun) waiter() *capacityWaiter {
	w := f.p.waiter()
	w.resolve = &resolveState{}
	if w.beforeWait != nil {
		w.beforeWait = func() {
			f.gateMu.Lock()
			defer f.gateMu.Unlock()
			f.p.armReaderGate()
		}
	}
	return w
}

// submitFanout publishes items[start:] to every target as parallel batches
// and settles each item once all the targets have. One burst is in flight per
// connection, so every target sees its batches in order.
//
// Targets on one shard run one after another. They share the channel's dedup
// window of 128 sequences per shard, which two in-flight batches of 64 already
// fill, so a third could be refused as stale if it applied first.
func (p *clusterPublishBurst) submitFanout(start int, targets []clusterTarget) error {
	f := &fanoutRun{p: p, start: start, wake: make(chan struct{}, 1)}
	f.records = make([]clusterqueue.PublishRecord, len(p.items)-start)
	for i, item := range p.items[start:] {
		f.records[i] = p.broker.publishRecord(item.header, item.message.Body)
	}
	var groups [][]*fanoutTarget
	shards := make(map[string]int, len(targets))
	for _, target := range targets {
		t := &fanoutTarget{target: target, wait: f.waiter()}
		f.targets = append(f.targets, t)
		key := p.broker.capacityKey(target.Queue)
		if g, ok := shards[key]; ok {
			groups[g] = append(groups[g], t)
			continue
		}
		shards[key] = len(groups)
		groups = append(groups, []*fanoutTarget{t})
	}
	f.views = make([]fanoutView, len(f.targets))

	slots := make(chan struct{}, clusterFanoutParallel)
	var workers sync.WaitGroup
	for _, group := range groups {
		workers.Add(1)
		go func() {
			defer workers.Done()
			slots <- struct{}{}
			defer func() { <-slots }()
			for _, t := range group {
				f.runTarget(t)
			}
		}()
	}
	done := make(chan struct{})
	go func() {
		workers.Wait()
		close(done)
	}()

	var err error
	settled := 0
	for finished := false; !finished && err == nil; {
		select {
		case <-f.wake:
		case <-done:
			finished = true
		}
		var stop bool
		if settled, stop, err = f.settle(settled); stop {
			break
		}
	}
	<-done
	return err
}

// runTarget publishes the burst to one target until every item is stored or the
// target is done with a failure. A committed item is never sent twice.
func (f *fanoutRun) runTarget(t *fanoutTarget) {
	p := f.p
	n := len(f.records)
	var busy busyBackoff
	for {
		at := t.stored
		var res targetResult
		if n-at == 1 {
			res = f.submitOne(t, at)
		} else {
			res = p.submitTarget(t.target, f.records[at:], t.wait)
		}
		var gated string
		if res.published > 0 && res.queue != "" &&
			p.broker.depth.observePublish(res.queue, res.depth, p.wireBytes*res.published/len(p.items), res.published) {
			gated = res.queue
		}
		if res.stale {
			p.pruneStale(p.items[f.start].message.Exchange, t.target)
		}
		complete := at+res.published == n
		if res.retry == retryNone && !complete && !res.abort && res.fail == nil && !res.stale {
			res.fail = errors.New("cluster fanout target ended before storing every item")
		}
		terminal := complete || res.abort || res.fail != nil || res.stale
		res.fail = targetFailure(t.target.Queue, res.fail)
		f.report(t, res, gated, terminal)
		if terminal {
			return
		}
		if res.retry == retryBusy {
			if err := busy.wait(t.wait); err != nil {
				f.report(t, abortOr(err), "", true)
				return
			}
		}
	}
}

// submitOne publishes the last item of a target as a single record, since a
// batch holds at least two.
func (f *fanoutRun) submitOne(t *fanoutTarget, at int) targetResult {
	item := f.p.items[f.start+at]
	result, err := f.p.broker.publishRecordWaiting(t.wait, t.target, f.records[at], len(item.header)+len(item.message.Body), f.p.publisher)
	if err == nil {
		err = result.Err()
	}
	switch {
	case err == nil:
		return targetResult{published: 1, queue: t.target.Queue, depth: result.Queue}
	case errors.Is(err, clusterqueue.ErrQueueNotFound), errors.Is(err, clusterqueue.ErrQueueIncarnation):
		return targetResult{stale: true}
	case errors.Is(err, clusterqueue.ErrMaxLength):
		return targetResult{fail: broker.ErrMaxLengthExceeded}
	}
	return abortOr(err)
}

func (f *fanoutRun) report(t *fanoutTarget, res targetResult, gated string, done bool) {
	f.mu.Lock()
	t.stored += res.published
	if res.abort {
		f.aborted = true
	}
	if done {
		t.done, t.err = true, res.fail
	}
	if gated != "" {
		f.gated = append(f.gated, gated)
	}
	f.mu.Unlock()
	select {
	case f.wake <- struct{}{}:
	default:
	}
}

// settle confirms or nacks every item that all targets are past, and arms the
// depth gate a target's reply asked for. It reports how many items are
// settled, and whether to stop: everything is settled, or the connection is
// closing and nobody is left to confirm to.
func (f *fanoutRun) settle(settled int) (int, bool, error) {
	p := f.p
	n := len(f.records)
	f.mu.Lock()
	aborted := f.aborted
	gated := f.gated
	f.gated = nil
	upto := n
	for i, t := range f.targets {
		f.views[i] = fanoutView{stored: t.stored, err: t.err}
		if !t.done {
			upto = min(upto, t.stored)
		}
	}
	f.mu.Unlock()
	if aborted {
		return settled, true, nil
	}
	for _, queue := range gated {
		p.server.armClusterDepthGate(p.conn, p.broker, queue)
	}
	run := 0
	for i := settled; i < upto; i++ {
		stored, err := f.outcome(i)
		if err == nil && stored {
			run++
			continue
		}
		if run > 0 {
			if err := p.finishCommitted(f.start+i-run, run, "", clusterqueue.QueueInfo{}); err != nil {
				return i, true, err
			}
			run = 0
		}
		if err == nil && p.items[f.start+i].message.Mandatory {
			err = broker.ErrNoRoute
		}
		if err := p.finish(f.start+i, err); err != nil {
			return i, true, err
		}
	}
	if run > 0 {
		if err := p.finishCommitted(f.start+upto-run, run, "", clusterqueue.QueueInfo{}); err != nil {
			return settled, true, err
		}
	}
	return upto, upto == n, nil
}

// outcome reports whether any target stored item i, and the first target's
// failure for it. An item no target stored is unroutable.
func (f *fanoutRun) outcome(i int) (bool, error) {
	stored := false
	for _, v := range f.views {
		if v.err != nil && i >= v.stored {
			return false, v.err
		}
		stored = stored || v.stored > i
	}
	return stored, nil
}
