package cluster

import (
	"cmp"
	"context"
	"slices"
	"time"

	"github.com/maxpert/amqp-go/internal/clusterraft"
)

// stepDownInterval is how often a node past its refusal line hands off the
// shards it still leads. Raft finishes a transfer within an election timeout
// (1 s), so a shard is asked again only once the last try had time to land.
const stepDownInterval = time.Second

// stepDownPastRefusal hands off every data shard this node leads once its own
// journal is past its peer-append refusal line. As leader it refuses the
// shards' publishes and the bounded dead-letter moves out of them, which need
// room on the leader, so nothing it holds could move while it catches up by
// snapshot. A leader with room admits both.
func (n *Node) stepDownPastRefusal(now time.Time) {
	if n.journal == nil {
		return
	}
	if _, room := n.journal.PressureRoom(); room > n.pressure.refusalLine() {
		return
	}
	n.handOffLeadership(now)
}

// handOffLeadership transfers each data shard this node leads to the voter
// with the most room that is fresh, not excluded, has room and is caught up.
func (n *Node) handOffLeadership(now time.Time) {
	n.groupsMu.RLock()
	groups := make([]*clusterraft.Group, 0, len(n.groups))
	for id, g := range n.groups {
		if id != catalogID && id != authGroupID && id != mqttGroupID {
			groups = append(groups, g)
		}
	}
	n.groupsMu.RUnlock()
	for _, g := range groups {
		st := g.Status()
		if st.Leader != n.cfg.Peer.ID {
			continue
		}
		for _, target := range n.handOffTargets(st.Voters, now) {
			ctx, cancel := context.WithTimeout(n.ctx, time.Second)
			err := g.TransferLeadership(ctx, target)
			cancel()
			if err == nil {
				break
			}
		}
	}
}

// handOffTargets returns the other voters with fresh, positive room that are
// not excluded, most room first.
func (n *Node) handOffTargets(voters []uint64, now time.Time) []uint64 {
	type candidate struct {
		id   uint64
		room int64
	}
	var candidates []candidate
	for _, id := range voters {
		if id == n.cfg.Peer.ID {
			continue
		}
		if room, excluded, ok := n.pressure.standing(id, now); ok && !excluded && room > 0 {
			candidates = append(candidates, candidate{id, room})
		}
	}
	slices.SortStableFunc(candidates, func(a, b candidate) int { return cmp.Compare(b.room, a.room) })
	targets := make([]uint64, len(candidates))
	for i, c := range candidates {
		targets[i] = c.id
	}
	return targets
}

// excludedPeer reports whether a peer is fresh and excluded for being past
// its refusal line, so no shard is handed to it.
func (n *Node) excludedPeer(id uint64) bool {
	_, excluded, ok := n.pressure.standing(id, time.Now())
	return ok && excluded
}
