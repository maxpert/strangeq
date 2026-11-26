package cluster

import (
	"math"

	"github.com/maxpert/amqp-go/internal/clusterqueue"
	"github.com/maxpert/amqp-go/internal/clusterraft"
)

// versionedMachine is a machine that reports its replicated version.
type versionedMachine interface {
	MachineVersion() uint8
}

// MachineVersion is the lowest machine version this node's replicas of the data
// shards have applied, or 0 when any shard is not hosted here, is stopped or
// runs a machine that reports no version. A version applied on one replica is
// committed, so every later leader applies it too. Versions only rise, so once
// the pipelines version is seen it is cached and later calls take no lock.
func (n *Node) MachineVersion() uint32 {
	if v := n.machineVersion.Load(); v >= clusterqueue.MachineVersionPipelines {
		return v
	}
	lowest := uint32(math.MaxUint32)
	for id := uint64(1); id <= n.cfg.Shards; id++ {
		group := n.group(id)
		if group == nil {
			return 0
		}
		known := false
		err := group.ObserveMachine(func(m clusterraft.Machine) {
			if v, ok := m.(versionedMachine); ok {
				lowest, known = min(lowest, uint32(v.MachineVersion())), true
			}
		})
		if err != nil || !known {
			return 0
		}
	}
	if n.cfg.Shards == 0 {
		return 0
	}
	if lowest >= clusterqueue.MachineVersionPipelines {
		n.machineVersion.Store(lowest)
	}
	return lowest
}
