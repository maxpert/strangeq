package config

import (
	"fmt"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
)

const quotaClusterYAML = `
cluster:
  id: quota-fixture
  node_id: 1
  peer_address: "127.0.0.1:24401"
  seeds: ["1@127.0.0.1:24401"]
  token_file: peer.token
  allow_loopback_plaintext: true
`

func loadQuotaYAML(t *testing.T, body string) (*AMQPConfig, error) {
	t.Helper()
	path := filepath.Join(t.TempDir(), "broker.yml")
	require.NoError(t, os.WriteFile(path, []byte(body), 0600))
	cfg, _, err := LoadConfig(path)
	return cfg, err
}

// RabbitMQ's resource alarms always run: rabbit_alarm starts with the node and
// has no off switch, and its defaults are vm_memory_high_watermark 0.6 and
// disk_free_limit 50000000 (deps/rabbit/Makefile). StrangeQ's are the same in
// every mode, and the old resourcealarms.enabled key is an unknown key.
func TestResourceAlarmsAlwaysOnWithRabbitMQDefaults(t *testing.T) {
	for name, body := range map[string]string{
		"standalone":    "server:\n  log_level: info\n",
		"cluster":       quotaClusterYAML,
		"cluster local": "cluster:\n  local: true\n",
	} {
		t.Run(name, func(t *testing.T) {
			cfg, err := loadQuotaYAML(t, body)
			require.NoError(t, err)
			require.Equal(t, 0.6, cfg.ResourceAlarms.MemoryHighWatermark)
			require.Equal(t, int64(50_000_000), cfg.ResourceAlarms.DiskFreeLimitBytes)
		})
	}
	require.Equal(t, int64(50_000_000), DefaultConfig().ResourceAlarms.DiskFreeLimitBytes)

	path := filepath.Join(t.TempDir(), "broker.yml")
	require.NoError(t, os.WriteFile(path, []byte("resource_alarms:\n  enabled: false\n"), 0600))
	cfg, report, err := LoadConfig(path)
	require.NoError(t, err)
	require.Contains(t, report.UnknownKeys, "resourcealarms.enabled")
	require.Equal(t, 0.6, cfg.ResourceAlarms.MemoryHighWatermark)
}

func TestJournalQuotaBoundsRejectedAtLoad(t *testing.T) {
	for _, tc := range []struct {
		name  string
		value int64
		ok    bool
	}{
		{"zero is the default", 0, true},
		{"exact minimum", 1 << 30, true},
		{"exact maximum", 8 << 30, true},
		{"below 1 GiB", 1<<30 - 1, false},
		{"tiny", 4096, false},
		{"negative", -1, false},
		{"above 8 GiB", 8<<30 + 1, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			body := quotaClusterYAML + fmt.Sprintf("  journal_quota_bytes: %d\n", tc.value)
			cfg, err := loadQuotaYAML(t, body)
			if tc.ok {
				require.NoError(t, err)
				require.Equal(t, tc.value, cfg.Cluster.JournalQuotaBytes)
				require.NoError(t, cfg.Validate())
				return
			}
			require.ErrorContains(t, err, "cluster.journal_quota_bytes")
			programmatic := DefaultConfig()
			programmatic.Cluster = ClusterConfig{ID: "quota-fixture", NodeID: 1, PeerAddress: "127.0.0.1:24401",
				Seeds: []string{"1@127.0.0.1:24401"}, TokenFile: "peer.token", AllowLoopbackPlaintext: true,
				JournalQuotaBytes: tc.value}
			require.ErrorContains(t, programmatic.Validate(), "cluster.journal_quota_bytes")
		})
	}
}

func TestJournalQuotaZeroMeansEightGiB(t *testing.T) {
	cfg, err := loadQuotaYAML(t, quotaClusterYAML)
	require.NoError(t, err)
	require.Equal(t, DefaultJournalQuotaBytes, cfg.Cluster.JournalQuotaBytes)
	require.Equal(t, int64(8<<30), cfg.Cluster.JournalQuota())
	cfg.Cluster.JournalQuotaBytes = 0
	require.Equal(t, int64(8<<30), cfg.Cluster.JournalQuota())
	cfg.Cluster.JournalQuotaBytes = 2 << 30
	require.Equal(t, int64(2<<30), cfg.Cluster.JournalQuota())
}

func TestJournalQuotaValidatedInDefaultUnifiedMode(t *testing.T) {
	cfg := DefaultConfig()
	require.Equal(t, DefaultJournalQuotaBytes, cfg.Cluster.JournalQuotaBytes)
	cfg.Cluster.JournalQuotaBytes = 2 << 30
	require.NoError(t, cfg.Validate())
	cfg.Cluster.JournalQuotaBytes = 4096
	require.ErrorContains(t, cfg.Validate(), "cluster.journal_quota_bytes")
}

func TestJournalQuotaEnvKey(t *testing.T) {
	t.Setenv("AMQP_CLUSTER_JOURNAL_QUOTA_BYTES", "2147483648")
	cfg, err := loadQuotaYAML(t, quotaClusterYAML)
	require.NoError(t, err)
	require.Equal(t, int64(2<<30), cfg.Cluster.JournalQuotaBytes)
}
