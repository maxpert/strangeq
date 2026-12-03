package clusterqueue

import (
	"crypto/sha256"
	"encoding/binary"
)

// ShardFor is the data shard, 1 through shards, that holds queue. Every node
// routes a queue's commands by its name alone, so the mapping is a pure
// function of the name and the cluster's shard count.
func ShardFor(queue string, shards uint64) uint64 {
	digest := sha256.Sum256([]byte(queue))
	return binary.BigEndian.Uint64(digest[:8])%shards + 1
}
