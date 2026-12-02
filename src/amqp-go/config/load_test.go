package config

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/maxpert/amqp-go/interfaces"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// writeConfigFile writes body to a temp file and returns its path.
func writeConfigFile(t *testing.T, body string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "config.yaml")
	require.NoError(t, os.WriteFile(path, []byte(body), 0600))
	return path
}

// repoFile returns an absolute path to a file relative to the package dir.
func repoFile(t *testing.T, rel string) string {
	t.Helper()
	abs, err := filepath.Abs(rel)
	require.NoError(t, err)
	return abs
}

// TestConfig_MinimalSnippets_LoadWithDefaults proves that a config file is
// merged onto DefaultConfig() rather than decoded onto a zero value, and that
// every shipped snippet loads with zero unknown-key warnings.
func TestConfig_MinimalSnippets_LoadWithDefaults(t *testing.T) {
	tlsDir := t.TempDir()
	certFile := filepath.Join(tlsDir, "cert.pem")
	keyFile := filepath.Join(tlsDir, "key.pem")
	require.NoError(t, os.WriteFile(certFile, []byte("cert"), 0600))
	require.NoError(t, os.WriteFile(keyFile, []byte("key"), 0600))

	cases := []struct {
		name string
		body string
		// authEnabled is asserted when non-nil.
		authEnabled *bool
	}{
		{
			name: "README minimal snippet as shipped today",
			body: `network:
  address: :5672
  port: 5672

storage:
  path: ./data

server:
  loglevel: info
`,
		},
		{
			name: "systemd guide heredoc as shipped today",
			body: `network:
  address: 0.0.0.0:5672
  maxconnections: 10000

storage:
  path: /var/lib/amqp/data

security:
  authenticationenabled: true
  authenticationfilepath: /etc/amqp/auth.json

server:
  loglevel: info
`,
		},
		{
			name: "new deployment/systemd/config.yaml",
			body: fileBody(t, repoFile(t, "../../../deployment/systemd/config.yaml")),
			authEnabled: func() *bool {
				b := true
				return &b
			}(),
		},
		{
			name: "new README minimal snippet",
			body: `network:
  address: 127.0.0.1:5672

storage:
  path: ./data

server:
  loglevel: info
`,
		},
		{
			name: "new README production snippet",
			body: `network:
  address: "0.0.0.0:5672"
  maxconnections: 10000
  tcpkeepalive: true

storage:
  path: /var/lib/amqp

security:
  tlsenabled: true
  tlscertfile: ` + certFile + `
  tlskeyfile: ` + keyFile + `
  authenticationenabled: true
  authenticationfilepath: /etc/amqp/auth.json

server:
  loglevel: info

engine:
  consumerselecttimeoutms: 1
  consumermaxbatchsize: 200

resourcealarms:
  memoryhighwatermark: 0.4

telemetry:
  enabled: true
  address: 127.0.0.1
  port: 9419
`,
		},
		{
			name: "config.sample.yaml",
			body: fileBody(t, repoFile(t, "../config.sample.yaml")),
		},
		{
			name: "examples/config.yaml",
			body: fileBody(t, repoFile(t, "../examples/config.yaml")),
		},
		{
			name: "examples/config.json.example",
			body: fileBody(t, repoFile(t, "../examples/config.json.example")),
		},
		{
			name: "snake_case keys bind",
			body: `security:
  authentication_enabled: true
  auth_mechanisms: [PLAIN, ANONYMOUS]
`,
			authEnabled: func() *bool {
				b := true
				return &b
			}(),
		},
		{
			name: "authmechanisms replaces default slice",
			body: `security:
  authmechanisms: [ANONYMOUS]
`,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			path := writeConfigFile(t, tc.body)
			cfg, report, err := LoadConfig(path)
			require.NoError(t, err)
			require.NoError(t, cfg.Validate())
			assert.Empty(t, report.UnknownKeys)
			assert.Equal(t, path, report.File)

			// Unset keys retain DefaultConfig values; keys the snippet sets win.
			def := DefaultConfig()
			if !strings.Contains(tc.body, "consumermaxbatchsize") {
				assert.Equal(t, def.Engine.ConsumerMaxBatchSize, cfg.Engine.ConsumerMaxBatchSize)
			}
			assert.Equal(t, def.Server.MaxFrameSize, cfg.Server.MaxFrameSize)
			if !strings.Contains(tc.body, "maxconnections") {
				assert.Equal(t, def.Network.MaxConnections, cfg.Network.MaxConnections)
			}
			assert.Equal(t, interfaces.DurabilityBarrier, cfg.Durability())
			assert.Equal(t, []string{"PLAIN"}, def.Security.AuthMechanisms)

			if tc.authEnabled != nil {
				assert.Equal(t, *tc.authEnabled, cfg.Security.AuthenticationEnabled)
			}
			switch tc.name {
			case "authmechanisms replaces default slice":
				assert.Equal(t, []string{"ANONYMOUS"}, cfg.Security.AuthMechanisms)
			case "snake_case keys bind":
				assert.Equal(t, []string{"PLAIN", "ANONYMOUS"}, cfg.Security.AuthMechanisms)
			}
		})
	}
}

// fileBody reads a file that must exist. Tests that reference shipped docs
// fail loudly when the doc regresses to a non-loadable snippet.
func fileBody(t *testing.T, path string) string {
	t.Helper()
	data, err := os.ReadFile(path)
	require.NoError(t, err, "reading %s", path)
	return string(data)
}

func TestConfig_EnvWithoutConfigFile(t *testing.T) {
	dir := t.TempDir()
	t.Setenv("AMQP_STORAGE_PATH", dir)
	t.Setenv("AMQP_NETWORK_PORT", "5673")
	t.Setenv("AMQP_SECURITY_AUTHENTICATION_ENABLED", "true")

	cfg, report, err := LoadConfig("")
	require.NoError(t, err)
	assert.Equal(t, dir, cfg.Storage.Path)
	assert.Equal(t, 5673, cfg.Network.Port)
	assert.Equal(t, "127.0.0.1:5673", cfg.Network.Address)
	assert.True(t, cfg.Security.AuthenticationEnabled)
	assert.Equal(t, "", report.File)
	assert.ElementsMatch(t,
		[]string{"AMQP_STORAGE_PATH", "AMQP_NETWORK_PORT", "AMQP_SECURITY_AUTHENTICATION_ENABLED"},
		report.EnvKeys)

	t.Run("ignored env names are reported without failing", func(t *testing.T) {
		t.Setenv("AMQP_URL", "amqp://x")
		_, report, err := LoadConfig("")
		require.NoError(t, err)
		assert.Contains(t, report.IgnoredEnv, "AMQP_URL")
		assert.NotContains(t, report.EnvKeys, "AMQP_URL")
	})

	t.Run("resource alarms section aliases", func(t *testing.T) {
		// Both RESOURCE_ALARMS and the concatenated
		// RESOURCEALARMS alias map onto the resourcealarms section.
		for _, name := range []string{"AMQP_RESOURCE_ALARMS_CHECK_INTERVAL_MS", "AMQP_RESOURCEALARMS_CHECKINTERVALMS"} {
			t.Run(name, func(t *testing.T) {
				t.Setenv(name, "250")
				cfg, report, err := LoadConfig("")
				require.NoError(t, err)
				assert.Equal(t, int64(250), cfg.ResourceAlarms.CheckIntervalMS)
				assert.Contains(t, report.EnvKeys, name)
				assert.NotContains(t, report.IgnoredEnv, name)
			})
		}
	})
}

func TestConfig_AuthenticationConfigMap_KeySpellings(t *testing.T) {
	// security.authenticationconfig is a free-form map: its child keys must
	// survive verbatim so AuthenticationConfig["user_file"] (read by
	// server/builder.go) binds. That exemption must hold for the snake_case
	// spelling of the section too, not just the canonical concatenated one.
	for name, yamlDoc := range map[string]string{
		"canonical":  "security:\n  authenticationconfig:\n    user_file: /etc/amqp/users.json\n",
		"snake_case": "security:\n  authentication_config:\n    user_file: /etc/amqp/users.json\n",
	} {
		t.Run(name, func(t *testing.T) {
			cfg, report, err := LoadConfig(writeConfigFile(t, yamlDoc))
			require.NoError(t, err)
			assert.Empty(t, report.UnknownKeys)
			assert.Equal(t, "/etc/amqp/users.json", cfg.Security.AuthenticationConfig["user_file"])
		})
	}
}

func TestConfig_AddressPortConflict(t *testing.T) {
	path := writeConfigFile(t, `network:
  address: "127.0.0.1:5672"
  port: 5673
`)
	_, _, err := LoadConfig(path)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "5672")
	assert.Contains(t, err.Error(), "5673")
	assert.Contains(t, err.Error(), "conflicts")

	t.Run("address without port gets configured port", func(t *testing.T) {
		path := writeConfigFile(t, `network:
  address: "0.0.0.0"
`)
		cfg, _, err := LoadConfig(path)
		require.NoError(t, err)
		assert.Equal(t, "0.0.0.0:5672", cfg.Network.Address)
	})
}

func TestConfig_UnknownKey_WarnsOrErrors(t *testing.T) {
	path := writeConfigFile(t, `server:
  memorylimitpercent: 60
engine:
  walbatchtimeout: 10ms
`)
	cfg, report, err := LoadConfig(path)
	require.NoError(t, err)
	require.NoError(t, cfg.Validate())
	assert.Contains(t, report.UnknownKeys, "server.memorylimitpercent")
	assert.Contains(t, report.UnknownKeys, "engine.walbatchtimeout")

	t.Run("duplicate normalized keys are an error", func(t *testing.T) {
		path := writeConfigFile(t, `security:
  auth_mechanisms: [PLAIN]
  authmechanisms: [ANONYMOUS]
`)
		_, _, err := LoadConfig(path)
		require.Error(t, err)
		assert.Contains(t, err.Error(), "duplicate config key")
	})
}

func TestConfig_Validate_NewRules(t *testing.T) {
	tests := []struct {
		name    string
		mutate  func(*AMQPConfig)
		wantErr string
	}{
		{
			name:    "telemetry port zero",
			mutate:  func(c *AMQPConfig) { c.Telemetry.Port = 0 },
			wantErr: "invalid telemetry port",
		},
		{
			name:    "telemetry port too large",
			mutate:  func(c *AMQPConfig) { c.Telemetry.Port = 70000 },
			wantErr: "invalid telemetry port",
		},
		{
			name:    "invalid log level",
			mutate:  func(c *AMQPConfig) { c.Server.LogLevel = "verbose" },
			wantErr: "allowed levels",
		},
		{
			name:    "empty log level accepted",
			mutate:  func(c *AMQPConfig) { c.Server.LogLevel = "" },
			wantErr: "",
		},
		{
			name:    "silent log level accepted",
			mutate:  func(c *AMQPConfig) { c.Server.LogLevel = "silent" },
			wantErr: "",
		},
		{
			name:    "hostname in allowed hosts",
			mutate:  func(c *AMQPConfig) { c.Security.AllowedHosts = []string{"db.example.com"} },
			wantErr: "db.example.com",
		},
		{
			name: "valid host list",
			mutate: func(c *AMQPConfig) {
				c.Security.AllowedHosts = []string{"10.0.0.0/8", "::1", "localhost"}
			},
			wantErr: "",
		},
		{
			name:    "negative auth failure limit",
			mutate:  func(c *AMQPConfig) { c.Security.AuthFailureLimit = -1 },
			wantErr: "authfailurelimit",
		},
		{
			name:    "telemetry address hostname",
			mutate:  func(c *AMQPConfig) { c.Telemetry.Address = "metrics.example.com" },
			wantErr: "telemetry address",
		},
		{
			name:    "empty user entry",
			mutate:  func(c *AMQPConfig) { c.Security.AllowedUsers = []string{""} },
			wantErr: "allowedusers",
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			cfg := DefaultConfig()
			tc.mutate(cfg)
			err := cfg.Validate()
			if tc.wantErr == "" {
				assert.NoError(t, err)
				return
			}
			require.Error(t, err)
			assert.Contains(t, err.Error(), tc.wantErr)
		})
	}
}

func TestConfig_SaveMode0600(t *testing.T) {
	path := filepath.Join(t.TempDir(), "generated.yaml")
	require.NoError(t, DefaultConfig().Save(path))
	info, err := os.Stat(path)
	require.NoError(t, err)
	assert.Equal(t, os.FileMode(0600), info.Mode().Perm())
}

func TestConfig_ResolvePaths(t *testing.T) {
	base := t.TempDir()
	cfg := DefaultConfig()
	cfg.Storage.Path = "./data"
	cfg.Server.LogFile = "logs/server.log"
	cfg.Server.PidFile = "run/server.pid"
	cfg.Security.AuthenticationFilePath = "auth.json"
	cfg.Security.TLSCertFile = "certs/x.pem"
	cfg.Security.TLSKeyFile = "certs/y.pem"
	cfg.Security.TLSCAFile = "certs/ca.pem"
	cfg.Management.TLS.CertFile = "mgmt/cert.pem"
	cfg.Management.TLS.KeyFile = "mgmt/key.pem"
	cfg.Management.TLS.CAFile = "mgmt/ca.pem"
	cfg.Security.AuthenticationConfig["user_file"] = "users.json"

	cfg.ResolvePaths(base)

	assert.Equal(t, filepath.Join(base, "data"), cfg.Storage.Path)
	assert.Equal(t, filepath.Join(base, "logs/server.log"), cfg.Server.LogFile)
	assert.Equal(t, filepath.Join(base, "run/server.pid"), cfg.Server.PidFile)
	assert.Equal(t, filepath.Join(base, "auth.json"), cfg.Security.AuthenticationFilePath)
	assert.Equal(t, filepath.Join(base, "certs/x.pem"), cfg.Security.TLSCertFile)
	assert.Equal(t, filepath.Join(base, "certs/y.pem"), cfg.Security.TLSKeyFile)
	assert.Equal(t, filepath.Join(base, "certs/ca.pem"), cfg.Security.TLSCAFile)
	assert.Equal(t, filepath.Join(base, "mgmt/cert.pem"), cfg.Management.TLS.CertFile)
	assert.Equal(t, filepath.Join(base, "mgmt/key.pem"), cfg.Management.TLS.KeyFile)
	assert.Equal(t, filepath.Join(base, "mgmt/ca.pem"), cfg.Management.TLS.CAFile)
	assert.Equal(t, filepath.Join(base, "users.json"), cfg.Security.AuthenticationConfig["user_file"])

	t.Run("absolute and empty paths are untouched", func(t *testing.T) {
		cfg := DefaultConfig()
		cfg.Storage.Path = "/abs/data"
		cfg.Server.LogFile = ""
		cfg.Management.TLS.CertFile = "/abs/mgmt-cert.pem"
		cfg.Management.TLS.KeyFile = ""
		cfg.ResolvePaths(base)
		assert.Equal(t, "/abs/data", cfg.Storage.Path)
		assert.Equal(t, "", cfg.Server.LogFile)
		assert.Equal(t, "/abs/mgmt-cert.pem", cfg.Management.TLS.CertFile)
		assert.Equal(t, "", cfg.Management.TLS.KeyFile)
	})
}

func TestConfig_ZeroValueLoadPreservesExplicitZeroAndCustomValues(t *testing.T) {
	t.Run("explicit zero consumer select timeout and rate_limits values are preserved", func(t *testing.T) {
		path := writeConfigFile(t, `network:
  address: "127.0.0.1:5672"
  port: 5672
  maxconnections: 100
storage:
  path: ./data
server:
  maxchannelsperconnection: 16
  maxframesize: 131072
  maxmessagesize: 16777216
engine:
  consumerselecttimeoutms: 0
  consumermaxbatchsize: 10
management:
  enabled: true
  authentication: none
  rate_limits:
    publish: 5
    definitions_import_seconds: 0
`)
		cfg := &AMQPConfig{}
		require.NoError(t, cfg.Load(path))
		assert.Equal(t, int64(0), cfg.Engine.ConsumerSelectTimeoutMS)
		assert.Equal(t, 10, cfg.Engine.ConsumerMaxBatchSize)
		assert.Equal(t, 5, cfg.Management.RateLimits.Publish)
		assert.Equal(t, 0, cfg.Management.RateLimits.DefinitionsImportSeconds)
	})
}

func TestLoadReport_Helpers(t *testing.T) {
	rep := &LoadReport{
		File:        "/etc/amqp/config.yaml",
		EnvKeys:     []string{"AMQP_STORAGE_PATH"},
		UnknownKeys: []string{"server.memorylimitpercent"},
	}
	var sb strings.Builder
	PrintLoadReport(&sb, rep)
	out := sb.String()
	assert.Contains(t, out, "defaults")
	assert.Contains(t, out, "file=/etc/amqp/config.yaml")
	assert.Contains(t, out, "env=[AMQP_STORAGE_PATH]")
	assert.Contains(t, out, `unknown config key "server.memorylimitpercent"`)

	t.Run("no file no env", func(t *testing.T) {
		var sb strings.Builder
		PrintLoadReport(&sb, &LoadReport{})
		assert.Contains(t, sb.String(), "Config sources: defaults")
	})
}

// RabbitMQ's key deprecated_features.permit.transient_nonexcl_queues loads
// verbatim and defaults to false (denied_by_default since RabbitMQ 4.3).
func TestConfig_DeprecatedFeaturesPermitTransientNonexclQueues(t *testing.T) {
	cfg, report, err := LoadConfig("")
	require.NoError(t, err)
	assert.False(t, cfg.DeprecatedFeatures.Permit.TransientNonexclQueues, "denied by default")
	assert.Empty(t, report.UnknownKeys)

	path := writeConfigFile(t, `deprecated_features:
  permit:
    transient_nonexcl_queues: true
`)
	cfg, report, err = LoadConfig(path)
	require.NoError(t, err)
	assert.True(t, cfg.DeprecatedFeatures.Permit.TransientNonexclQueues, "permit from the RabbitMQ key spelling")
	assert.Empty(t, report.UnknownKeys)
}

// vm_memory_high_watermark.absolute and total_memory_available_override_value
// take RabbitMQ information units (rabbit_resource_monitor_misc).
func TestConfig_MemoryWatermarkAbsoluteAcceptsInformationUnits(t *testing.T) {
	path := writeConfigFile(t, `resourcealarms:
  memoryhighwatermarkabsolute: 1228MiB
  totalmemoryavailableoverride: 2147483648
`)
	cfg, report, err := LoadConfig(path)
	require.NoError(t, err)
	require.Empty(t, report.UnknownKeys)
	require.Equal(t, uint64(1228<<20), uint64(*cfg.ResourceAlarms.MemoryHighWatermarkAbsolute))
	require.Equal(t, uint64(2<<30), uint64(cfg.ResourceAlarms.TotalMemoryAvailableOverride))

	_, _, err = LoadConfig(writeConfigFile(t, "resourcealarms:\n  memoryhighwatermarkabsolute: 1.5G\n"))
	require.Error(t, err, "RabbitMQ rejects a fractional size")

	t.Setenv("AMQP_RESOURCE_ALARMS_MEMORY_HIGH_WATERMARK_ABSOLUTE", "2GB")
	cfg, _, err = LoadConfig(path)
	require.NoError(t, err)
	require.Equal(t, uint64(2_000_000_000), uint64(*cfg.ResourceAlarms.MemoryHighWatermarkAbsolute))

	// Unset and 0 differ: RabbitMQ's absolute 0 holds the memory alarm set.
	require.Nil(t, DefaultConfig().ResourceAlarms.MemoryHighWatermarkAbsolute)
	t.Setenv("AMQP_RESOURCE_ALARMS_MEMORY_HIGH_WATERMARK_ABSOLUTE", "0")
	cfg, _, err = LoadConfig(path)
	require.NoError(t, err)
	require.NotNil(t, cfg.ResourceAlarms.MemoryHighWatermarkAbsolute)
	require.Zero(t, *cfg.ResourceAlarms.MemoryHighWatermarkAbsolute)
}

// mqtt.prefetch is RabbitMQ's key (https://www.rabbitmq.com/docs/mqtt, Flow
// Control); it must be positive.
func TestConfig_MQTTPrefetch(t *testing.T) {
	cfg, _, err := LoadConfig(writeConfigFile(t, "mqtt:\n  enabled: true\n"))
	require.NoError(t, err)
	require.Equal(t, 16, cfg.MQTT.Prefetch)
	require.NoError(t, cfg.Validate())
	cfg, _, err = LoadConfig(writeConfigFile(t, "mqtt:\n  enabled: true\n  prefetch: 10\n"))
	require.NoError(t, err)
	require.Equal(t, 10, cfg.MQTT.Prefetch)
	require.NoError(t, cfg.Validate())
	cfg, _, err = LoadConfig(writeConfigFile(t, "mqtt:\n  enabled: true\n  prefetch: 0\n"))
	require.NoError(t, err)
	require.ErrorContains(t, cfg.Validate(), "mqtt.prefetch")
	cfg, _, err = LoadConfig(writeConfigFile(t, "mqtt:\n  enabled: true\n  prefetch: 2000\n"))
	require.NoError(t, err)
	require.NoError(t, cfg.Validate(), "the consumer credit cap, the largest window")
	cfg, _, err = LoadConfig(writeConfigFile(t, "mqtt:\n  enabled: true\n  prefetch: 2001\n"))
	require.NoError(t, err)
	require.ErrorContains(t, cfg.Validate(), "mqtt.prefetch", "a window above the consumer credit cap")
	zero := &AMQPConfig{}
	require.NoError(t, zero.Load(writeConfigFile(t, validYAMLWithStorageExtra("mqtt:\n  enabled: true\n"))),
		"a zero-value Load seeds the default")
	require.Equal(t, 16, zero.MQTT.Prefetch)
}
