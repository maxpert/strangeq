package server

import (
	"testing"

	"github.com/maxpert/amqp-go/internal/clusterqueue"
	"github.com/stretchr/testify/require"
)

func exchangeEntry(t *testing.T, request clusterExchangeCommand) []byte {
	t.Helper()
	data, err := exchangeRequest(request)
	require.NoError(t, err)
	return data
}

func queueEntry(t *testing.T, command clusterqueue.QueueCommand) []byte {
	t.Helper()
	data, err := clusterqueue.EncodeCommand(command)
	require.NoError(t, err)
	return data
}

func TestIO0ClusterMachineForwardsQueueStatsAndCountsExchangeEntries(t *testing.T) {
	require.Equal(t, clusterqueue.QueueStats{}, NewClusterMachine().QueueStats(), "a machine that applied nothing reports zeros")
	require.Equal(t, clusterqueue.QueueStats{}, (&ClusterMachine{}).QueueStats())

	declare := exchangeEntry(t, clusterExchangeCommand{Kind: exchangeDeclare, Name: "x", Exchange: clusterExchange{Name: "x", Type: "direct", Durable: true}})
	describe := exchangeEntry(t, clusterExchangeCommand{Kind: exchangeDescribe, Name: "x"})
	queue := queueEntry(t, clusterqueue.QueueCommand{Kind: clusterqueue.DeclareQueue, Queue: "q"})
	for name, machine := range map[string]*ClusterMachine{
		"plain": NewClusterMachine(),
		"hot":   NewClusterHotPayloadMachine(clusterqueue.NewShardedHotPayloadCache(clusterqueue.NodeHotPayloadBytes).ForShard(1)),
	} {
		t.Run(name, func(t *testing.T) {
			_, err := machine.ApplyCommitted(declare, true)
			require.NoError(t, err)
			_, err = machine.ApplyCommitted(describe, false)
			require.NoError(t, err, "a describe applied without a reply is still an entry")
			_, err = machine.ApplyCommitted(queue, true)
			require.NoError(t, err)
			_, err = machine.ApplyCommitted([]byte{exchangePrefix, '{'}, true)
			require.NoError(t, err)

			got := machine.QueueStats()
			require.EqualValues(t, 2, got.AppliedEntries[0], "slot 0 holds the exchange entries that decoded")
			require.EqualValues(t, len(declare)+len(describe), got.AppliedBytes[0])
			require.EqualValues(t, 1, got.AppliedEntries[clusterqueue.DeclareQueue])
			require.EqualValues(t, len(queue), got.AppliedBytes[clusterqueue.DeclareQueue])
		})
	}
}

func TestIO0ClusterMachineStatsSurviveCaptureAndRestore(t *testing.T) {
	machine := NewClusterMachine()
	declare := exchangeEntry(t, clusterExchangeCommand{Kind: exchangeDeclare, Name: "x", Exchange: clusterExchange{Name: "x", Type: "fanout", Durable: true}})
	_, err := machine.ApplyCommitted(declare, true)
	require.NoError(t, err)
	_, err = machine.ApplyCommitted(queueEntry(t, clusterqueue.QueueCommand{Kind: clusterqueue.DeclareQueue, Queue: "q"}), true)
	require.NoError(t, err)
	before := machine.QueueStats()
	require.EqualValues(t, 1, before.AppliedEntries[0])

	encode := machine.CaptureRefSnapshot()
	_, err = machine.ApplyCommitted(declare, true)
	require.NoError(t, err)
	after := machine.QueueStats()
	require.EqualValues(t, 2, after.AppliedEntries[0], "a capture never copies the counters")
	snapshot, refs, err := encode()
	require.NoError(t, err)
	require.Empty(t, refs)

	require.NoError(t, machine.Restore(snapshot))
	require.Equal(t, after, machine.QueueStats(), "restoring state keeps the machine's counters, exchange entries included")
	_, err = machine.ApplyCommitted(declare, true)
	require.NoError(t, err)
	require.EqualValues(t, 3, machine.QueueStats().AppliedEntries[0], "counting continues after a restore")

	fresh := NewClusterMachine()
	require.NoError(t, fresh.Restore(snapshot))
	require.Equal(t, clusterqueue.QueueStats{}, fresh.QueueStats(), "a restore never imports another machine's counters")
}
