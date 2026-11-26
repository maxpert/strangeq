package clusterraft

import (
	"time"

	"go.etcd.io/raft/v3"
	"go.etcd.io/raft/v3/tracker"
)

// stalledFollowerAfter is how long a follower may keep answering heartbeats
// without appending anything the leader holds for it before the leader
// compacts past it. A follower past its peer-append refusal line drops every
// append that carries entries but still answers heartbeats, and the entries
// that would free its space are among those it drops. A snapshot
// replaces its state instead. Heartbeats go out every 200 ms, so this is 15
// unanswered rounds of appends, far past any slow-disk append.
var stalledFollowerAfter = 3 * time.Second

// followerWatch is the match index the leader last saw a follower at and
// since when. compact is set once the leader asked for a checkpoint past it.
type followerWatch struct {
	match   uint64
	since   time.Time
	compact bool
}

// watchStalledFollowers runs on each leader tick under g.mu. A follower that
// answers heartbeats and is behind the last index, and whose match has not moved
// for stalledFollowerAfter, gets a checkpoint taken past it if anything was
// applied since the last one, so whatever Raft sends it next is the newest
// state. Once the stored checkpoint is past its match, a follower still in
// replicate is moved to probe, so Raft finds its next entry compacted and
// sends that snapshot; one in probe or snapshot gets it on Raft's next try.
func (g *Group) watchStalledFollowers(now time.Time) {
	if g.node.BasicStatus().RaftState != raft.StateLeader {
		clear(g.followers)
		return
	}
	last, err := g.store.LastIndex()
	if err != nil {
		return
	}
	if g.followers == nil {
		g.followers = make(map[uint64]followerWatch)
	}
	var probe []uint64
	g.node.WithProgress(func(id uint64, typ raft.ProgressType, pr tracker.Progress) {
		if id == g.cfg.ID || typ != raft.ProgressTypePeer {
			return
		}
		w, seen := g.followers[id]
		if !seen || pr.Match != w.match || pr.Match >= last {
			g.followers[id] = followerWatch{match: pr.Match, since: now}
			return
		}
		// CheckQuorum clears RecentActive every election timeout and the next
		// heartbeat response sets it again, so a quiet moment is no progress.
		if !pr.RecentActive {
			return
		}
		if now.Sub(w.since) >= stalledFollowerAfter {
			w.since, w.compact = now, true
			if g.applied > g.snapshotIndex && g.applied > pr.Match {
				g.pressureCheckpoint = true
			}
		}
		if w.compact && g.snapshotIndex > pr.Match {
			w.compact = false
			if pr.State == tracker.StateReplicate {
				probe = append(probe, id)
			}
		}
		g.followers[id] = w
	})
	for _, id := range probe {
		g.node.ReportUnreachable(id)
	}
}
