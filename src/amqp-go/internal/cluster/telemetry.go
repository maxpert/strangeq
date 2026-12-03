package cluster

import (
	"github.com/maxpert/amqp-go/internal/clusterqueue"
	"github.com/maxpert/amqp-go/internal/clusterraft"
)

// Telemetry is one reading of the counters a node keeps for /metrics. Write,
// Read and Retention come from the node's one journal, so each is reported once
// (the process-wide directory-sync counters ride inside Write). Queue is the sum
// over the data shards this node hosts, and its slot 0 holds the exchange
// entries those shards applied, since no queue command has kind 0. GroupsLed
// counts the data shards this node currently leads.
type Telemetry struct {
	Write     clusterraft.JournalWriteStats
	Read      clusterraft.JournalReadStats
	Retention clusterraft.JournalRetentionStats
	Queue     clusterqueue.QueueStats
	GroupsLed uint64
	// WatchLostAlive counts peer watch streams lost while the peer lived.
	WatchLostAlive uint64
}

// queueStatsMachine is a shard machine that reports its queue counters.
type queueStatsMachine interface {
	QueueStats() clusterqueue.QueueStats
}

// Telemetry reads the node's counters. It reports false on a node without a
// journal. A shard this node does not host, or whose group is stopped, adds
// nothing.
func (n *Node) Telemetry() (Telemetry, bool) {
	if n.journal == nil {
		return Telemetry{}, false
	}
	out := Telemetry{Write: n.journal.WriteStats(), Read: n.journal.ReadStats(), Retention: n.journal.RetentionStats(),
		WatchLostAlive: n.watchLostAlive.Load()}
	for id := uint64(1); id <= n.cfg.Shards; id++ {
		group := n.group(id)
		if group == nil {
			continue
		}
		if group.Leader() == n.cfg.Peer.ID {
			out.GroupsLed++
		}
		_ = group.ObserveMachine(func(m clusterraft.Machine) {
			if q, ok := m.(queueStatsMachine); ok {
				out.Queue = out.Queue.Add(q.QueueStats())
			}
		})
	}
	return out, true
}
