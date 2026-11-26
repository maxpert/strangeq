package main

import (
	"testing"

	"github.com/maxpert/amqp-go/config"
	"github.com/maxpert/amqp-go/internal/clusterqueue"
	"github.com/stretchr/testify/require"
)

func TestJournalQuotaClusterOptionsPlumbed(t *testing.T) {
	cfg := config.DefaultConfig()
	cfg.Cluster = config.ClusterConfig{Local: true}

	options, err := clusterOptions(cfg)
	require.NoError(t, err)
	require.Equal(t, int64(8<<30), options.JournalQuotaBytes, "unset key means 8 GiB")

	cfg.Cluster.JournalQuotaBytes = 2 << 30
	options, err = clusterOptions(cfg)
	require.NoError(t, err)
	require.Equal(t, int64(2<<30), options.JournalQuotaBytes)
}

func TestClusterOptionsUpgradeToPushAssignmentsVersion(t *testing.T) {
	cfg := config.DefaultConfig()
	cfg.Cluster = config.ClusterConfig{Local: true}
	options, err := clusterOptions(cfg)
	require.NoError(t, err)
	command, err := clusterqueue.DecodeCommand(options.UpgradeCommand)
	require.NoError(t, err)
	require.Equal(t, clusterqueue.UpgradeMachine, command.Kind)
	require.EqualValues(t, clusterqueue.MachineVersionPushAssignments, command.MachineVersion)

	for _, from := range []uint8{0, clusterqueue.MachineVersionIndexed, clusterqueue.MachineVersionRefMove, clusterqueue.MachineVersionCrossLend, clusterqueue.MachineVersionPublishDedup, clusterqueue.MachineVersionPipelines} {
		var machine clusterqueue.Machine
		if from != 0 {
			start, err := clusterqueue.EncodeUpgradeMachine(from)
			require.NoError(t, err)
			machine.Apply(start)
		}
		require.EqualValues(t, from, machine.MachineVersion())
		machine.Apply(options.UpgradeCommand)
		require.EqualValues(t, clusterqueue.MachineVersionPushAssignments, machine.MachineVersion(), "from V%d", from)
	}
}
