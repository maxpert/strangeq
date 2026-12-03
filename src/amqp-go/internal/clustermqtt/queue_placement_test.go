package clustermqtt

import (
	"fmt"
	"slices"
	"testing"
	"time"

	"github.com/maxpert/amqp-go/internal/clusterqueue"
	"github.com/stretchr/testify/require"
)

// A claim that names its local shards gets a queue generation whose queue
// lands on one of them, on every replica, and no generation is ever issued
// twice: the machine epoch is raised to each one.
func TestClaimPlacesSessionQueueOnClaimingNodesShard(t *testing.T) {
	const shards = 32
	local := []uint64{3, 9, 17, 28} // an eighth of the shards: the first candidate misses most claims
	primary, replica := NewMachine(nil), NewMachine(nil)
	claim := func(clientID string, clean bool) Reply {
		cmd := Command{Op: OpClaimSession, ClaimSession: &ClaimSessionCmd{
			ClientID: clientID, OwnerNodeID: 2, CleanSession: clean, SessionExpiryNS: int64(time.Hour),
			NowUnixNS: 1, QueueShards: shards, LocalQueueShards: local,
		}}
		raw, err := EncodeCommand(cmd)
		require.NoError(t, err)
		reply := mustApply(t, primary, cmd)
		other, err := DecodeReply(replica.Apply(raw))
		require.NoError(t, err)
		require.Equal(t, reply.QueueGeneration, other.QueueGeneration, "replicas must agree")
		return reply
	}
	issued := map[string]bool{}
	misses := 0
	for i := range 40 {
		clientID := fmt.Sprintf("placed-%d", i)
		before := primary.Epoch()
		reply := claim(clientID, true)
		if reply.QueueGeneration != before+1 {
			misses++
		}
		shard := clusterqueue.ShardFor(SessionQueueName(clientID, reply.QueueGeneration), shards)
		require.True(t, slices.Contains(local, shard), "client %s queue on shard %d", clientID, shard)
		require.GreaterOrEqual(t, primary.Epoch(), reply.QueueGeneration)
		name := SessionQueueName(clientID, reply.QueueGeneration)
		require.False(t, issued[name])
		issued[name] = true
	}
	require.Positive(t, misses, "the test must exercise the search past the next epoch")

	// A clean restart takes a new generation above every earlier one.
	first := claim("placed-0", true).QueueGeneration
	again := claim("placed-0", true).QueueGeneration
	require.Greater(t, again, first)
	// A resumed session keeps its queue wherever it was placed.
	resumed := mustApply(t, primary, Command{Op: OpClaimSession, ClaimSession: &ClaimSessionCmd{
		ClientID: "placed-0", OwnerNodeID: 3, SessionExpiryNS: int64(time.Hour), NowUnixNS: 2,
		QueueShards: shards, LocalQueueShards: []uint64{1},
	}})
	require.True(t, resumed.SessionPresent)
	require.Equal(t, again, resumed.QueueGeneration)
}

// Without placement the generation is the next epoch, as before.
func TestClaimWithoutPlacementTakesNextEpoch(t *testing.T) {
	m := NewMachine(nil)
	before := m.Epoch()
	reply := mustApply(t, m, Command{Op: OpClaimSession, ClaimSession: &ClaimSessionCmd{
		ClientID: "plain", OwnerNodeID: 1, SessionExpiryNS: int64(time.Hour), NowUnixNS: 1,
	}})
	require.Equal(t, before+1, reply.QueueGeneration)
}
