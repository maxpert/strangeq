package config

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/maxpert/amqp-go/internal/clusterwire"
	"github.com/stretchr/testify/require"
)

func TestClusterConfigRequiresExplicitSecurePeerSettings(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "broker.yml")
	require.NoError(t, os.WriteFile(path, []byte(`
cluster:
  id: demo
  node_id: 4
  peer_address: 127.0.0.1:24404
  seeds: ["1@127.0.0.1:24401"]
  discovery: ["127.0.0.1:24402", "127.0.0.1:24403"]
  token_file: peer.token
  allow_loopback_plaintext: true
`), 0600))
	cfg, report, err := LoadConfig(path)
	require.NoError(t, err)
	require.Empty(t, report.UnknownKeys)
	require.NoError(t, cfg.Validate())
	cfg.ResolvePaths(dir)
	require.Equal(t, filepath.Join(dir, "peer.token"), cfg.Cluster.TokenFile)
	require.Equal(t, uint64(4), cfg.Cluster.NodeID)
	require.Equal(t, []string{"1@127.0.0.1:24401"}, cfg.Cluster.Seeds)
	require.Equal(t, []string{"127.0.0.1:24402", "127.0.0.1:24403"}, cfg.Cluster.Discovery)

	cfg.Cluster.Discovery = []string{"192.0.2.1:24402"}
	require.ErrorContains(t, cfg.Validate(), "discovery")
	cfg.Cluster.Discovery = []string{"127.0.0.1:0"}
	require.ErrorContains(t, cfg.Validate(), "discovery")
	cfg.Cluster.Discovery = nil
	seeds := cfg.Cluster.Seeds
	cfg.Cluster.Seeds = nil
	require.ErrorContains(t, cfg.Validate(), "one to three")
	cfg.Cluster.Seeds = append(seeds, "2@127.0.0.1:24402", "3@127.0.0.1:24403")
	require.NoError(t, cfg.Validate())
	cfg.Cluster.Seeds = append(cfg.Cluster.Seeds, "4@127.0.0.1:24404")
	require.ErrorContains(t, cfg.Validate(), "one to three")
	cfg.Cluster.Seeds = seeds

	cfg.Cluster.AllowLoopbackPlaintext = false
	require.ErrorContains(t, cfg.Validate(), "peer TLS")
	cfg.Cluster.PeerCertFile = "peer.crt"
	cfg.Cluster.PeerKeyFile = "peer.key"
	require.NoError(t, cfg.Validate())
	cfg.Management.Enabled = true
	cfg.Management.Authentication = ManagementAuthenticationNone
	require.NoError(t, cfg.Validate())
	require.NoError(t, DefaultConfig().Validate())
}

func TestClusterPeerProtocolBoundsLoadAndValidate(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "broker.yml")
	require.NoError(t, os.WriteFile(path, []byte(`
cluster:
  min_peer_protocol_version: 172
  max_peer_protocol_version: 173
`), 0600))

	cfg, report, err := LoadConfig(path)
	require.NoError(t, err)
	require.Empty(t, report.UnknownKeys)
	require.Equal(t, uint8(clusterwire.ProtocolVersionBase), cfg.Cluster.MinPeerProtocolVersion)
	require.Equal(t, uint8(clusterwire.ProtocolVersionBase+1), cfg.Cluster.MaxPeerProtocolVersion)
	require.NoError(t, cfg.Validate())

	for _, tc := range []struct {
		name    string
		minimum uint8
		maximum uint8
		want    string
	}{
		{name: "reversed", minimum: 173, maximum: 172, want: "invalid peer protocol version interval"},
		{name: "current below minimum", minimum: 173, maximum: 174, want: "outside accepted interval"},
		{name: "incompatible prior Raft protocol", minimum: 171, maximum: 172, want: "predates Raft command compatibility"},
		{name: "current above maximum", minimum: 170, maximum: 171, want: "outside accepted interval"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			candidate := *cfg
			candidate.Cluster.MinPeerProtocolVersion = tc.minimum
			candidate.Cluster.MaxPeerProtocolVersion = tc.maximum
			require.ErrorContains(t, candidate.Validate(), tc.want)
		})
	}
}

func TestClusterPeerProtocolBoundsUseEffectiveFeatureVersion(t *testing.T) {
	cfg := DefaultConfig()
	cfg.Cluster.ExperimentalAssignments = true
	cfg.Cluster.MinPeerProtocolVersion = clusterwire.ProtocolVersionBase
	cfg.Cluster.MaxPeerProtocolVersion = clusterwire.ProtocolVersionAssignments
	require.NoError(t, cfg.Validate())

	cfg.Cluster.MaxPeerProtocolVersion = clusterwire.ProtocolVersionAssignments - 1
	require.ErrorContains(t, cfg.Validate(), "outside accepted interval")
}
