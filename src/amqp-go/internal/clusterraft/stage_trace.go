package clusterraft

import (
	"bytes"
	"context"
	"slices"

	"github.com/maxpert/amqp-go/internal/stagetrace"
	pb "go.etcd.io/raft/v3/raftpb"
)

// groupTrace is a sampled entry the group follows: a leader's proposal from
// RawNode to apply and every follower's ack, or a replica's MsgApp from Step
// to its MsgAppResp. Under g.mu.
type groupTrace struct {
	t     *stagetrace.Trace
	id    key    // a proposal's id, to find its entry in the Ready that takes it
	index uint64 // the entry's index; 0 until a Ready holds it
	// applied: the leader applied the entry; the trace waits for the acks of
	// the followers that were sent it.
	applied bool
}

// maxGroupTraces bounds what a group follows. Past it the oldest is let go:
// an entry a deposed leader never applies, or an ack that never comes.
const maxGroupTraces = 64

func (g *Group) addTrace(e groupTrace) {
	if len(g.traced) == maxGroupTraces {
		g.dropTrace(0)
	}
	g.traced = append(g.traced, e)
}

// dropTrace lets go of traced[i]: an applied entry is recorded with the acks it
// has, anything else is counted incomplete.
func (g *Group) dropTrace(i int) {
	e := g.traced[i]
	g.traced = slices.Delete(g.traced, i, i+1)
	if e.applied || e.t.Kind() == stagetrace.Replica {
		e.t.Release()
	} else {
		e.t.Abandon()
	}
}

// traceAccepted follows a proposal RawNode just took, if its caller traces it.
func (g *Group) traceAccepted(ctx context.Context, id key) {
	t := stagetrace.FromContext(ctx)
	if t == nil {
		return
	}
	t.Hold()
	t.Mark(stagetrace.Accepted)
	g.addTrace(groupTrace{t: t, id: id})
}

// traceArrivedAppend follows a MsgApp a replica's RawNode just took.
func (g *Group) traceArrivedAppend(t *stagetrace.Trace, message *pb.Message) {
	entries := message.GetEntries()
	t.Mark(stagetrace.Accepted)
	g.addTrace(groupTrace{t: t, index: entries[len(entries)-1].GetIndex()})
}

// traceTaken stamps the traced entries a taken Ready appends, and the MsgApps
// that carry them to the followers, which the Ready already sent.
func (g *Group) traceTaken(appended *pb.Message, messages []*pb.Message) {
	if len(g.traced) == 0 || appended == nil || len(appended.GetEntries()) == 0 {
		return
	}
	entries := appended.GetEntries()
	first, last := entries[0].GetIndex(), entries[len(entries)-1].GetIndex()
	for i := range g.traced {
		e := &g.traced[i]
		if e.index == 0 {
			for _, entry := range entries {
				if bytes.HasPrefix(entry.GetData(), e.id[:]) {
					e.index = entry.GetIndex()
					break
				}
			}
		}
		if e.index < first || e.index > last {
			continue
		}
		e.t.Mark(stagetrace.Taken)
		for _, message := range messages {
			if sent := message.GetEntries(); message.GetType() == pb.MsgApp && len(sent) != 0 &&
				sent[0].GetIndex() <= e.index && e.index <= sent[len(sent)-1].GetIndex() {
				e.t.Sent(message.GetTo())
			}
		}
	}
}

// traceSubmitted stamps the traced entries of a job going to the submitter and
// lists them on its write, for the journal's stamps.
func (g *Group) traceSubmitted(job *appendJob) {
	entries := job.append.GetEntries()
	if len(g.traced) == 0 || len(entries) == 0 {
		return
	}
	first, last := entries[0].GetIndex(), entries[len(entries)-1].GetIndex()
	for i := range g.traced {
		t := g.traced[i].t
		if index := g.traced[i].index; index >= first && index <= last && !t.Has(stagetrace.Submitted) {
			t.Mark(stagetrace.Submitted)
			job.write.traces = t.Push(job.write.traces)
		}
	}
}

// tracePublished stamps the traces of a write the completer took back. It
// runs before the write is published, so a sole voter's commit follows it.
func tracePublished(job *appendJob) {
	for t := job.write.traces; t != nil; t = t.Next() {
		t.Mark(stagetrace.Published)
	}
}

// traceRepliesSent lets go of the replica traces of a published write: its
// MsgAppResp has left.
func (g *Group) traceRepliesSent(job *appendJob) {
	if job.write.traces == nil {
		return
	}
	for i := len(g.traced) - 1; i >= 0; i-- {
		if t := g.traced[i].t; t.Kind() == stagetrace.Replica && t.Has(stagetrace.Published) {
			g.dropTrace(i)
		}
	}
}

// traceStepped stamps what a response RawNode just stepped tells: a
// follower's ack and a commit that covers traced entries.
func (g *Group) traceStepped(message *pb.Message) {
	if len(g.traced) == 0 {
		return
	}
	from := message.GetFrom()
	ack := message.GetType() == pb.MsgAppResp && !message.GetReject() && from != g.cfg.ID
	var commit uint64
	for i := len(g.traced) - 1; i >= 0; i-- {
		e := &g.traced[i]
		if e.t.Kind() != stagetrace.Publish || e.index == 0 {
			continue
		}
		if commit == 0 {
			commit = g.node.BasicStatus().GetCommit()
		}
		if ack && e.index <= message.GetIndex() {
			e.t.Acked(from)
		}
		if e.index <= commit {
			e.t.Mark(stagetrace.Committed)
		}
		if e.applied && e.t.AllAcked() {
			g.dropTrace(i)
		}
	}
}

// traceApplied stamps a traced entry the queue machine just applied, before
// its proposer is answered.
func (g *Group) traceApplied(index uint64) {
	for i := range g.traced {
		e := &g.traced[i]
		if e.index != index || e.t.Kind() != stagetrace.Publish {
			continue
		}
		e.t.Mark(stagetrace.Committed)
		e.t.Mark(stagetrace.Applied)
		e.applied = true
		if e.t.AllAcked() {
			g.dropTrace(i)
		}
		return
	}
}

// journalTimes are the writer's stamps for one request, read off its
// completion. Zero while tracing is off.
type journalTimes struct {
	queued, picked, framed, written, synced int64
	requests, bytes                         int64
}

func (j journalTimes) stamp(traces *stagetrace.Trace) {
	for t := traces; t != nil; t = t.Next() {
		t.MarkAt(stagetrace.Queued, j.queued)
		t.MarkAt(stagetrace.Picked, j.picked)
		t.MarkAt(stagetrace.Framed, j.framed)
		t.MarkAt(stagetrace.Written, j.written)
		t.MarkAt(stagetrace.Synced, j.synced)
		t.Set(stagetrace.WriteRequests, j.requests)
		t.Set(stagetrace.WriteBytes, j.bytes)
	}
}
