package cluster

import (
	"context"

	"github.com/maxpert/amqp-go/internal/clusterraft"
)

// WorkShard identifies the data shard that owns a queue key.
func (n *Node) WorkShard(queue string) uint64 { return groupFor(queue, n.cfg.Shards) }

// LocalWorkShards finds locally led data shards with work using a cheap
// advisory predicate. The worker must authorize its effects by quorum.
func (n *Node) LocalWorkShards(pending func(clusterraft.Machine) bool) []uint64 {
	if n.Ready() != nil {
		return nil
	}
	var shards []uint64
	for id := uint64(1); id <= n.cfg.Shards; id++ {
		if group := n.group(id); group != nil && group.HasLocalWork(pending) {
			shards = append(shards, id)
		}
	}
	return shards
}

func (n *Node) ReadLocalWork(ctx context.Context, id uint64, capture func(clusterraft.Machine) (func() ([]byte, error), int, error)) ([]byte, error) {
	if group := n.group(id); group != nil {
		return group.CaptureAppliedLeader(ctx, capture)
	}
	return nil, clusterraft.ErrNotLeader
}

func (n *Node) SubmitLocalWork(ctx context.Context, id uint64, data []byte) ([]byte, error) {
	if group := n.group(id); group != nil {
		return group.Propose(ctx, data)
	}
	return nil, clusterraft.ErrNotLeader
}

// PreferredLocalShards returns the data shard count and, in increasing order,
// the data shards whose preferred leader in the installed view is this node.
// The reconciler hands each shard's leadership to its preferred leader, so a
// queue named onto one of these shards is led here.
func (n *Node) PreferredLocalShards() (uint64, []uint64) {
	v := n.view()
	var local []uint64
	for id := uint64(1); id <= n.cfg.Shards; id++ {
		if wanted := desiredMembers(v, id); len(wanted) > 0 && wanted[0] == n.cfg.Peer.ID {
			local = append(local, id)
		}
	}
	return n.cfg.Shards, local
}
