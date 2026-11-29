package main

import (
	"testing"

	"github.com/maxpert/amqp-go/config"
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
