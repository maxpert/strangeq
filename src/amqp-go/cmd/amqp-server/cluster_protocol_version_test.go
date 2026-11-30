package main

import (
	"testing"

	"github.com/maxpert/amqp-go/config"
	"github.com/maxpert/amqp-go/internal/clusterwire"
	"github.com/stretchr/testify/require"
)

func TestClusterOptionsPlumbsPeerProtocolBounds(t *testing.T) {
	cfg := config.DefaultConfig()
	cfg.Cluster.MinPeerProtocolVersion = clusterwire.ProtocolVersionBase
	cfg.Cluster.MaxPeerProtocolVersion = clusterwire.ProtocolVersionBase + 1
	require.NoError(t, cfg.Validate())

	options, err := clusterOptions(cfg)
	require.NoError(t, err)
	require.Equal(t, uint8(clusterwire.ProtocolVersionBase), options.MinProtocolVersion)
	require.Equal(t, uint8(clusterwire.ProtocolVersionBase+1), options.MaxProtocolVersion)
}
