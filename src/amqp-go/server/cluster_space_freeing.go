package server

import "github.com/maxpert/amqp-go/internal/clusterqueue"

// AddsNoBody tells the shard's Raft group which commands may still be
// proposed while the journal quota is nearly full. Exchange commands carry
// no message bodies.
func (m *ClusterMachine) AddsNoBody(data []byte) bool {
	if len(data) > 0 && data[0] == exchangePrefix {
		return true
	}
	return clusterqueue.IsSpaceFreeingCommand(data)
}

// BoundedUnderPressure marks the commands the journal may still admit under
// pressure, against a ceiling below the follower refusal line. Today that is
// a by-reference dead-letter move, which adds only a new header.
func (m *ClusterMachine) BoundedUnderPressure(data []byte) bool {
	return clusterqueue.IsBoundedUnderPressure(data)
}
