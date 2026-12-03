package clusterraft

import (
	"go.etcd.io/raft/v3"
	pb "go.etcd.io/raft/v3/raftpb"
)

// applyAhead lets a data-shard leader apply entries its followers' acks have
// just committed while its own next append is still in flight. Raft hands out
// no Ready then, so these entries would otherwise wait for that append to
// finish. Only published (locally durable), current-term, normal, committed
// entries qualify: only this leader writes entries of its term, so its journal
// copy equals Raft's log. A synthetic apply response keeps Raft's applying
// index, and with it the checkpoint ceiling, equal to g.applied.
// The caller holds g.mu.
func (g *Group) applyAhead(status raft.BasicStatus) error {
	if !g.cfg.DeferJournalCommit || g.appending == nil || g.appending.apply != nil ||
		(g.parked != nil && g.parked.apply != nil) ||
		g.exclusiveWaiters != 0 || g.terminal != nil || status.RaftState != raft.StateLeader {
		return nil
	}
	last, _ := g.store.LastIndex()
	hi := min(status.GetCommit(), last)
	if hi <= g.applied {
		return nil
	}
	// Decide from memory whether anything qualifies, so that a prior-term or
	// configuration entry at the head does not make every drive allocate or
	// read the journal under g.mu.
	term, err := g.store.Term(g.applied + 1)
	if err != nil {
		return err
	}
	if term != status.GetTerm() {
		return nil
	}
	ref := g.store.state.entries[g.applied-g.store.state.snapshot.metadata.GetIndex()]
	if entry := g.store.node.recentEntries.lookup(ref); entry != nil && entry.GetType() != pb.EntryNormal {
		return nil
	}
	entries, err := g.store.Entries(g.applied+1, hi+1, raftAppendMessageBytes)
	if err != nil {
		return err
	}
	n := 0
	for n < len(entries) && entries[n].GetType() == pb.EntryNormal && entries[n].GetTerm() == term {
		n++
	}
	if n == 0 {
		return nil
	}
	entries = entries[:n]
	for _, entry := range entries {
		if err := g.apply(entry); err != nil {
			return err
		}
	}
	g.store.raiseCommitFloor(g.applied)
	return g.node.Step(&pb.Message{
		Type: pb.MsgStorageApplyResp.Enum(), To: new(g.cfg.ID), From: new(raft.LocalApplyThread),
		Term: new(uint64(0)), Entries: entries,
	})
}
