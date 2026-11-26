package config

import (
	"fmt"
	"testing"

	"github.com/maxpert/amqp-go/internal/clusterqueue"
	"github.com/stretchr/testify/require"
)

func clusterMessageLimit(cfg *AMQPConfig) int64 {
	return int64(clusterqueue.MaxPublishEnvelopeBytes) - int64(cfg.Server.MaxFrameSize) - clusterEnvelopeOverheadBytes
}

func localClusterConfig() *AMQPConfig {
	cfg := DefaultConfig()
	cfg.Cluster.Local = true
	return cfg
}

func TestClusterMaxMessageSizeValidate(t *testing.T) {
	cfg := localClusterConfig()
	require.NoError(t, cfg.Validate(), "the 16 MiB default stays valid")

	limit := clusterMessageLimit(cfg)
	cfg.Server.MaxMessageSize = limit
	require.NoError(t, cfg.Validate())

	cfg.Server.MaxMessageSize = limit + 1
	err := cfg.Validate()
	require.ErrorContains(t, err, "server.max_message_size")
	require.ErrorContains(t, err, fmt.Sprint(limit))
}

func TestClusterMaxMessageSizeTracksFrameMax(t *testing.T) {
	cfg := localClusterConfig()
	cfg.Server.MaxFrameSize = 1 << 20
	limit := clusterMessageLimit(cfg)
	cfg.Server.MaxMessageSize = limit
	require.NoError(t, cfg.Validate())
	cfg.Server.MaxMessageSize = limit + 1
	require.ErrorContains(t, cfg.Validate(), "server.max_message_size")
}

func TestStandaloneMaxMessageSizeUnchanged(t *testing.T) {
	cfg := DefaultConfig()
	cfg.Server.MaxMessageSize = clusterMessageLimit(cfg) + 1
	require.NoError(t, cfg.Validate())
}

func TestClusterMaxMessageSizeLoad(t *testing.T) {
	limit := clusterMessageLimit(DefaultConfig())

	cfg, err := loadQuotaYAML(t, quotaClusterYAML)
	require.NoError(t, err)
	require.NoError(t, cfg.Validate())

	cfg, err = loadQuotaYAML(t, quotaClusterYAML+fmt.Sprintf("server:\n  max_message_size: %d\n", limit))
	require.NoError(t, err)
	require.Equal(t, limit, cfg.Server.MaxMessageSize)
	require.NoError(t, cfg.Validate())

	_, err = loadQuotaYAML(t, quotaClusterYAML+fmt.Sprintf("server:\n  max_message_size: %d\n", limit+1))
	require.ErrorContains(t, err, "server.max_message_size")

	t.Setenv("AMQP_SERVER_MAX_MESSAGE_SIZE", fmt.Sprint(limit+1))
	_, err = loadQuotaYAML(t, quotaClusterYAML)
	require.ErrorContains(t, err, "server.max_message_size")
}

func TestStandaloneMaxMessageSizeLoad(t *testing.T) {
	limit := clusterMessageLimit(DefaultConfig())
	cfg, err := loadQuotaYAML(t, fmt.Sprintf("server:\n  max_message_size: %d\n", limit+1))
	require.NoError(t, err)
	require.Equal(t, limit+1, cfg.Server.MaxMessageSize)
	require.NoError(t, cfg.Validate())
}
