package main

import (
	"fmt"
	"net"
	"path/filepath"
	"strconv"
	"testing"
	"time"

	"github.com/maxpert/amqp-go/config"
	"github.com/maxpert/amqp-go/interfaces"
	"github.com/stretchr/testify/require"
)

// proofRequireHealthy fails if any node's journal failed or any group lacks a leader.
func proofRequireHealthy(t *testing.T, nodes []testClusterBroker) {
	t.Helper()
	for i := range nodes {
		require.NoError(t, nodes[i].node.Ready(), "node %d not ready", i+1)
		statuses := nodes[i].node.LocalGroupStatuses()
		require.NotEmpty(t, statuses)
		for id, st := range statuses {
			require.NotZero(t, st.Leader, "node %d group %d has no leader", i+1, id)
		}
	}
}

// A single node holds a backlog and one message claimed on a connection that
// stays open. It activates peers and two nodes join as voters. Every group then
// has three voters that have applied their configuration, the claimed message
// is still claimed on the newest voter, and once its connection closes it comes
// back redelivered there, after the backlog, which is intact. Publishing while
// nodes join is TestLocalAMQPPromotesWithoutReplacingGatewayAndSurvivesSeedLoss
// and the snapshot install under a live tail is
// TestLocalActivationInstallsCompactedSnapshotAndLiveTail.
func TestActivationKeepsAClaimedMessageAndTheBacklog(t *testing.T) {
	for _, mode := range []string{interfaces.DurabilityBarrier, interfaces.DurabilityProcess} {
		t.Run(mode, func(t *testing.T) { checkActivation(t, mode) })
	}
}

func checkActivation(t *testing.T, mode string) {
	const (
		stuckQueue   = "act-stuck"
		backlogQueue = "act-backlog"
		stuckBody    = "act-stuck-body\x00\xff"
		backlogCount = 8
	)
	nodes := newTestCluster(t, 3, 1, 1)
	transport := nodes[0].config.Cluster
	nodes[0].config.Cluster = config.ClusterConfig{Local: true, Shards: 1}
	nodes[0].config.Storage.Durability = mode
	nodes[0].start(t)
	original := nodes[0].node
	setup := waitQueue(t, &nodes[0], backlogQueue, false)
	writer := openClusterChannel(t, setup)
	require.NoError(t, writer.Confirm(false))
	for i := range backlogCount {
		publishClusterConfirm(t, writer, backlogQueue, fmt.Sprintf("backlog-%d", i))
	}

	// One message claimed and never acked, on a connection that stays open.
	stuckConn := nodes[0].dial(t)
	stuckCh := openClusterChannel(t, stuckConn)
	_, err := stuckCh.QueueDeclare(stuckQueue, true, false, false, false, nil)
	require.NoError(t, err)
	require.NoError(t, stuckCh.Confirm(false))
	publishClusterConfirm(t, stuckCh, stuckQueue, stuckBody)
	stuck := getClusterMessage(t, stuckCh, stuckQueue, stuckBody, false)
	require.NotZero(t, stuck.DeliveryTag)
	waitClusterQueueDepth(t, &nodes[0], stuckQueue, 0, 1)

	lineage, id := nodes[0].node.Identity()
	activation := *nodes[0].config
	_, port, err := net.SplitHostPort(activation.Network.Address)
	require.NoError(t, err)
	activation.Network.Port, err = strconv.Atoi(port)
	require.NoError(t, err)
	activation.Cluster = transport
	activation.Cluster.Local = true
	activation.Cluster.ID = ""
	activation.Cluster.NodeID = 0
	activation.Cluster.Seeds = nil
	configPath := filepath.Join(t.TempDir(), "broker.yaml")
	require.NoError(t, activation.Save(configPath))
	groups := len(nodes[0].node.LocalGroupStatuses())
	require.Equal(t, 4, groups, "catalog, authentication, MQTT, and one data shard")
	require.NoError(t, reloadClusterPeers(nodes[0].node, nodes[0].config, configPath))
	require.Same(t, original, nodes[0].node)

	allVoters := func(count int) bool {
		for i := 0; i < count; i++ {
			statuses := nodes[i].node.LocalGroupStatuses()
			if len(statuses) != groups {
				return false
			}
			for _, st := range statuses {
				if len(st.Voters) != count || len(st.Learners) != 0 || st.ConfigIndex == 0 || st.Applied < st.ConfigIndex {
					return false
				}
			}
		}
		return true
	}
	for i := 1; i < 3; i++ {
		nodes[i].config.Cluster.ID = lineage
		nodes[i].config.Cluster.NodeID = id + uint64(i)
		nodes[i].config.Cluster.Seeds = []string{fmt.Sprintf("%d@%s", id, transport.PeerAddress)}
		nodes[i].config.Cluster.Discovery = nil
		nodes[i].start(t)
		require.Eventually(t, func() bool { return allVoters(i + 1) }, 30*time.Second, 20*time.Millisecond,
			"every group must apply %d voters", i+1)
		require.False(t, stuckConn.IsClosed(), "the claiming connection survives the join")
	}

	// The message is still claimed, then redeliverable from the newest voter.
	waitClusterQueueDepth(t, &nodes[2], stuckQueue, 0, 1)
	require.NoError(t, stuckConn.Close())
	waitClusterQueueDepth(t, &nodes[2], stuckQueue, 1, 0)
	reader := openClusterChannel(t, waitQueue(t, &nodes[2], stuckQueue, true))
	redelivered := getClusterMessage(t, reader, stuckQueue, stuckBody, true)
	require.NoError(t, redelivered.Ack(false))
	waitClusterQueueDepth(t, &nodes[2], stuckQueue, 0, 0)

	// The pre-activation backlog is intact on the newest voter.
	backlog := openClusterChannel(t, waitQueue(t, &nodes[2], backlogQueue, true))
	for i := range backlogCount {
		message := getClusterMessage(t, backlog, backlogQueue, fmt.Sprintf("backlog-%d", i), false)
		require.NoError(t, message.Ack(false))
	}
	waitClusterQueueDepth(t, &nodes[2], backlogQueue, 0, 0)
	proofRequireHealthy(t, nodes)
}
