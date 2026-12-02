package server

import (
	"github.com/maxpert/amqp-go/internal/clusterproposal"
	"github.com/maxpert/amqp-go/internal/clusterqueue"
)

// JournalClass tells the shard's Raft group what a command does to journal
// space, which decides how far it is admitted while the quota is nearly
// full. Exchange commands carry no message bodies.
func (m *ClusterMachine) JournalClass(data []byte) clusterproposal.Class {
	if len(data) > 0 && data[0] == exchangePrefix {
		return clusterproposal.Free
	}
	return clusterqueue.JournalClass(data)
}
