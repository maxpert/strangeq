package config

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/maxpert/amqp-go/interfaces"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestDefaultConfig(t *testing.T) {
	config := DefaultConfig()

	// Test default values
	assert.Equal(t, "127.0.0.1:5672", config.Network.Address)
	assert.Equal(t, 5672, config.Network.Port)
	assert.Equal(t, 1000, config.Network.MaxConnections)
	assert.Equal(t, "./data", config.Storage.Path)
	assert.Equal(t, interfaces.DurabilityBarrier, config.Storage.Durability)
	assert.Equal(t, false, config.Security.TLSEnabled)
	assert.Equal(t, "amqp-go-server", config.Server.Name)

	// HeartbeatIntervalMS is wired into sendConnectionTune (server package)
	assert.Equal(t, int64(60000), config.Network.HeartbeatIntervalMS,
		"HeartbeatIntervalMS should be 60s by default")

	// Consumer delivery defaults
	assert.Equal(t, int64(1), config.Engine.ConsumerSelectTimeoutMS)
	assert.Equal(t, 100, config.Engine.ConsumerMaxBatchSize)

	// Unified Raft cluster defaults
	assert.Equal(t, uint64(32), config.Cluster.Shards)
	assert.Equal(t, DefaultJournalQuotaBytes, config.Cluster.JournalQuotaBytes)
	assert.False(t, config.Cluster.MultiNode())

	// Test validation passes
	err := config.Validate()
	assert.NoError(t, err)
}

func TestConfigValidation(t *testing.T) {
	tests := []struct {
		name    string
		modify  func(*AMQPConfig)
		wantErr bool
	}{
		{
			name: "valid config",
			modify: func(c *AMQPConfig) {
				// Default config should be valid
			},
			wantErr: false,
		},
		{
			name: "invalid port - zero",
			modify: func(c *AMQPConfig) {
				c.Network.Port = 0
			},
			wantErr: true,
		},
		{
			name: "invalid port - too high",
			modify: func(c *AMQPConfig) {
				c.Network.Port = 70000
			},
			wantErr: true,
		},
		{
			name: "invalid max connections",
			modify: func(c *AMQPConfig) {
				c.Network.MaxConnections = -1
			},
			wantErr: true,
		},
		{
			name: "empty storage path",
			modify: func(c *AMQPConfig) {
				c.Storage.Path = ""
			},
			wantErr: true,
		},
		{
			name: "TLS enabled without cert file",
			modify: func(c *AMQPConfig) {
				c.Security.TLSEnabled = true
				c.Security.TLSCertFile = ""
			},
			wantErr: true,
		},
		{
			name: "TLS enabled without key file",
			modify: func(c *AMQPConfig) {
				c.Security.TLSEnabled = true
				c.Security.TLSCertFile = "/dev/null"
				c.Security.TLSKeyFile = ""
			},
			wantErr: true,
		},
		{
			name: "TLS enabled with non-existent cert",
			modify: func(c *AMQPConfig) {
				c.Security.TLSEnabled = true
				c.Security.TLSCertFile = "/nonexistent/cert.pem"
				c.Security.TLSKeyFile = "/dev/null"
			},
			wantErr: true,
		},
		{
			name: "TLS enabled with non-existent key",
			modify: func(c *AMQPConfig) {
				c.Security.TLSEnabled = true
				c.Security.TLSCertFile = "/dev/null"
				c.Security.TLSKeyFile = "/nonexistent/key.pem"
			},
			wantErr: true,
		},
		{
			name: "TLS enabled with non-existent CA file",
			modify: func(c *AMQPConfig) {
				c.Security.TLSEnabled = true
				c.Security.TLSCertFile = "/dev/null"
				c.Security.TLSKeyFile = "/dev/null"
				c.Security.TLSCAFile = "/nonexistent/ca.pem"
			},
			wantErr: true,
		},
		{
			name: "TLS disabled with non-existent CA file (CA not checked when TLS off)",
			modify: func(c *AMQPConfig) {
				c.Security.TLSEnabled = false
				c.Security.TLSCAFile = "/nonexistent/ca.pem"
			},
			wantErr: false,
		},
		{
			name: "invalid max channels",
			modify: func(c *AMQPConfig) {
				c.Server.MaxChannelsPerConnection = 0
			},
			wantErr: true,
		},
		{
			name: "negative consumer select timeout",
			modify: func(c *AMQPConfig) {
				c.Engine.ConsumerSelectTimeoutMS = -1
			},
			wantErr: true,
		},
		{
			name: "zero consumer max batch size",
			modify: func(c *AMQPConfig) {
				c.Engine.ConsumerMaxBatchSize = 0
			},
			wantErr: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			config := DefaultConfig()
			tt.modify(config)

			err := config.Validate()
			if tt.wantErr {
				assert.Error(t, err)
			} else {
				assert.NoError(t, err)
			}
		})
	}
}

func TestConfigSaveLoad(t *testing.T) {
	// Create a temporary file
	tmpDir := t.TempDir()
	configFile := filepath.Join(tmpDir, "test-config.json")

	// Create a config with custom values
	originalConfig := DefaultConfig()
	originalConfig.Network.Address = ":8080"
	originalConfig.Network.MaxConnections = 500
	originalConfig.Storage.Path = "/tmp/amqp-data"
	originalConfig.Storage.Durability = interfaces.DurabilityBarrier
	originalConfig.Server.LogLevel = "debug"

	// Save the config
	err := originalConfig.Save(configFile)
	require.NoError(t, err)

	// Verify file was created
	assert.FileExists(t, configFile)

	// Load the config
	loadedConfig := &AMQPConfig{}
	err = loadedConfig.Load(configFile)
	require.NoError(t, err)

	// Verify values were preserved
	assert.Equal(t, ":8080", loadedConfig.Network.Address)
	assert.Equal(t, 500, loadedConfig.Network.MaxConnections)
	assert.Equal(t, "/tmp/amqp-data", loadedConfig.Storage.Path)
	assert.Equal(t, interfaces.DurabilityBarrier, loadedConfig.Durability())
	assert.Equal(t, "debug", loadedConfig.Server.LogLevel)
}

func TestConfigLoadNonexistent(t *testing.T) {
	config := &AMQPConfig{}
	err := config.Load("/nonexistent/path.json")
	assert.Error(t, err)
}

func TestConfigLoadInvalidJSON(t *testing.T) {
	// Create a temporary file with invalid JSON
	tmpDir := t.TempDir()
	configFile := filepath.Join(tmpDir, "invalid.json")

	err := os.WriteFile(configFile, []byte("invalid json content"), 0644)
	require.NoError(t, err)

	config := &AMQPConfig{}
	err = config.Load(configFile)
	assert.Error(t, err)
}

func TestConfigLoadYAML(t *testing.T) {
	tmpDir := t.TempDir()
	configFile := filepath.Join(tmpDir, "test.yaml")

	yamlContent := `
network:
  address: ":8080"
  port: 8080
  maxconnections: 1000
  heartbeatintervalms: 60000
  tcpkeepalive: true
  tcpkeepaliveintervalms: 30000
storage:
  path: ./test-data
  durability: flush
server:
  loglevel: debug
  maxchannelsperconnection: 2047
  maxframesize: 131072
  maxmessagesize: 16777216
  cleanupintervalms: 300000
engine:
  consumerselecttimeoutms: 1
  consumermaxbatchsize: 100
`
	err := os.WriteFile(configFile, []byte(yamlContent), 0644)
	require.NoError(t, err)

	config := &AMQPConfig{}
	err = config.Load(configFile)
	assert.NoError(t, err)
	assert.Equal(t, ":8080", config.Network.Address)
	assert.Equal(t, "debug", config.Server.LogLevel)
	assert.Equal(t, interfaces.DurabilityFlush, config.Storage.Durability)
	assert.Equal(t, interfaces.DurabilityFlush, config.Durability())
}

func TestConfigBuilder(t *testing.T) {
	config, err := NewConfigBuilder().
		WithAddress(":9090").
		WithPort(9090).
		WithMaxConnections(2000).
		WithStoragePath("/tmp/test-storage").
		WithDurability(interfaces.DurabilityFlush).
		WithLogging("debug", "/var/log/amqp.log").
		WithServerInfo("test-server", "1.0.0", "Test AMQP", "Test", "Test Corp").
		Build()

	require.NoError(t, err)

	assert.Equal(t, ":9090", config.Network.Address)
	assert.Equal(t, 9090, config.Network.Port)
	assert.Equal(t, 2000, config.Network.MaxConnections)
	assert.Equal(t, "/tmp/test-storage", config.Storage.Path)
	assert.Equal(t, interfaces.DurabilityFlush, config.Durability())
	assert.Equal(t, "debug", config.Server.LogLevel)
	assert.Equal(t, "/var/log/amqp.log", config.Server.LogFile)
	assert.Equal(t, "test-server", config.Server.Name)
}

func TestConfigBuilderFromExisting(t *testing.T) {
	originalConfig := DefaultConfig()
	originalConfig.Network.Address = ":8080"

	newConfig, err := FromConfig(originalConfig).
		WithPort(9090).
		Build()

	require.NoError(t, err)

	// Should preserve original address
	assert.Equal(t, ":8080", newConfig.Network.Address)
	// Should have new port
	assert.Equal(t, 9090, newConfig.Network.Port)
}

func TestConfigBuilderTLS(t *testing.T) {
	// Create temporary cert files for testing
	tmpDir := t.TempDir()
	certFile := filepath.Join(tmpDir, "cert.pem")
	keyFile := filepath.Join(tmpDir, "key.pem")

	err := os.WriteFile(certFile, []byte("fake cert"), 0644)
	require.NoError(t, err)
	err = os.WriteFile(keyFile, []byte("fake key"), 0644)
	require.NoError(t, err)

	config, err := NewConfigBuilder().
		WithTLS(certFile, keyFile).
		Build()

	require.NoError(t, err)

	assert.True(t, config.Security.TLSEnabled)
	assert.Equal(t, certFile, config.Security.TLSCertFile)
	assert.Equal(t, keyFile, config.Security.TLSKeyFile)
}

func TestConfigBuilderValidationError(t *testing.T) {
	_, err := NewConfigBuilder().
		WithPort(0). // Invalid port
		Build()

	assert.Error(t, err)
}

func TestConfigBuilderBuildUnsafe(t *testing.T) {
	config := NewConfigBuilder().
		WithPort(0). // Invalid port
		BuildUnsafe()

	// Should return config without validation
	assert.Equal(t, 0, config.Network.Port)

	// But validation should fail
	err := config.Validate()
	assert.Error(t, err)
}

// validYAMLWithStorageExtra builds a full, Validate()-passing config YAML whose
// storage section additionally carries the (already indented) lines in extra.
// Pass "" to omit them.
func validYAMLWithStorageExtra(extra string) string {
	return `
network:
  address: ":8080"
  port: 8080
  maxconnections: 1000
  heartbeatintervalms: 60000
  tcpkeepalive: true
  tcpkeepaliveintervalms: 30000
storage:
  path: ./test-data
` + extra + `server:
  loglevel: debug
  maxchannelsperconnection: 2047
  maxframesize: 131072
  maxmessagesize: 16777216
  cleanupintervalms: 300000
engine:
  consumerselecttimeoutms: 1
  consumermaxbatchsize: 100
`
}

// validYAMLWithEngineExtra builds a full, Validate()-passing config YAML whose
// engine section additionally carries the (already indented) lines in extra.
// Pass "" to omit them.
func validYAMLWithEngineExtra(extra string) string {
	return `
network:
  address: ":8080"
  port: 8080
  maxconnections: 1000
  heartbeatintervalms: 60000
  tcpkeepalive: true
  tcpkeepaliveintervalms: 30000
storage:
  path: ./test-data
server:
  loglevel: debug
  maxchannelsperconnection: 2047
  maxframesize: 131072
  maxmessagesize: 16777216
  cleanupintervalms: 300000
engine:
` + extra + `  consumerselecttimeoutms: 1
  consumermaxbatchsize: 100
`
}

// validYAMLWithDurability is validYAMLWithStorageExtra specialised to a single
// storage.durability line ("" omits the key).
func validYAMLWithDurability(durabilityLine string) string {
	return validYAMLWithStorageExtra(durabilityLine)
}

func loadYAML(t *testing.T, content string) *AMQPConfig {
	t.Helper()
	dir := t.TempDir()
	f := filepath.Join(dir, "cfg.yaml")
	require.NoError(t, os.WriteFile(f, []byte(content), 0644))
	// The file-load path seeds a ZERO-VALUE AMQPConfig{} before Load (not
	// DefaultConfig), so an omitted durability key must be exercised from the
	// zero value.
	c := &AMQPConfig{}
	require.NoError(t, c.Load(f))
	return c
}

// TestDurability_Defaults pins the single durability option at the config
// layer: the barrier is the default, and a zero-value config normalizes "" to
// the barrier.
func TestDurability_Defaults(t *testing.T) {
	// DefaultConfig is explicitly durable (the barrier).
	assert.Equal(t, interfaces.DurabilityBarrier, DefaultConfig().Storage.Durability)
	assert.Equal(t, interfaces.DurabilityBarrier, DefaultConfig().Durability())

	// A zero-value config (and an omitted key) normalizes "" -> barrier.
	assert.Equal(t, interfaces.DurabilityBarrier, (&AMQPConfig{}).Durability())
}

// TestDurability_LoadPaths pins the file-load path: an omitted key stays "" on
// a zero-value load but resolves to the barrier, and each explicit value
// round-trips.
func TestDurability_LoadPaths(t *testing.T) {
	cOmit := loadYAML(t, validYAMLWithDurability(""))
	assert.Equal(t, "", cOmit.Storage.Durability, "omitted durability stays empty on a zero-value load")
	assert.Equal(t, interfaces.DurabilityBarrier, cOmit.Durability(), "omitted durability defaults to the barrier")

	for _, v := range []string{interfaces.DurabilityProcess, interfaces.DurabilityBarrier, interfaces.DurabilityFlush} {
		c := loadYAML(t, validYAMLWithDurability("  durability: "+v+"\n"))
		assert.Equal(t, v, c.Storage.Durability)
		assert.Equal(t, v, c.Durability())
	}
}

// TestDurability_InvalidRejectedAtBoot pins that a value outside the three
// documented ones (including retired "none") FAILS at boot through both entry
// points: Load/LoadConfig and Validate directly.
func TestDurability_InvalidRejectedAtBoot(t *testing.T) {
	for _, bad := range []string{"none", "bogus", "true", "NONE", "force_flush", "flushed"} {
		t.Run(bad, func(t *testing.T) {
			f := filepath.Join(t.TempDir(), "cfg.yaml")
			require.NoError(t, os.WriteFile(f, []byte(validYAMLWithDurability("  durability: "+bad+"\n")), 0644))

			c := &AMQPConfig{}
			err := c.Load(f)
			require.Error(t, err, "an unknown or retired durability must fail at boot")
			assert.Contains(t, err.Error(), "storage.durability")
			assert.Contains(t, err.Error(), interfaces.DurabilityProcess)
			assert.Contains(t, err.Error(), interfaces.DurabilityBarrier)
			assert.Contains(t, err.Error(), interfaces.DurabilityFlush)

			// Validate directly, the entry point main and server.Builder use.
			v := DefaultConfig()
			v.Storage.Durability = bad
			require.Error(t, v.Validate(), "Validate must reject an unknown or retired durability")
		})
	}
}

// TestLegacyDurabilityKeysRejected pins the HARD rejection of the retired
// storage.fsync, storage.crash_model, storage.crccheck, storage.messagettl,
// storage.unsaferecovery keys and storage.durability: none, from a file AND
// from the environment.
func TestLegacyDurabilityKeysRejected(t *testing.T) {
	fileCases := []struct {
		name    string
		body    string
		contain string
	}{
		{"fsync true", validYAMLWithStorageExtra("  fsync: true\n"), "storage.durability"},
		{"fsync false", validYAMLWithStorageExtra("  fsync: false\n"), "storage.durability"},
		{"crash_model barrier", validYAMLWithStorageExtra("  crash_model: barrier\n"), "storage.durability"},
		{"crash_model force_flush", validYAMLWithStorageExtra("  crash_model: force_flush\n"), "storage.durability"},
		{"durability none", validYAMLWithDurability("  durability: none\n"), "no longer supported"},
		{"crccheck", validYAMLWithStorageExtra("  crccheck: false\n"), "storage.crccheck"},
		{"messagettl", validYAMLWithStorageExtra("  messagettl: 60\n"), "storage.messagettl"},
		{"unsaferecovery", validYAMLWithStorageExtra("  unsaferecovery: true\n"), "storage.unsaferecovery"},
	}
	for _, tc := range fileCases {
		t.Run("file/"+tc.name, func(t *testing.T) {
			path := writeConfigFile(t, tc.body)
			_, report, err := LoadConfig(path)
			require.Error(t, err, "a retired storage key must fail at boot")
			assert.Nil(t, report, "LoadConfig must return no report on a hard error")
			assert.Contains(t, err.Error(), tc.contain)
		})
	}

	t.Run("method/Load rejects fsync", func(t *testing.T) {
		path := writeConfigFile(t, validYAMLWithStorageExtra("  fsync: true\n"))
		c := &AMQPConfig{}
		err := c.Load(path)
		require.Error(t, err)
		assert.Contains(t, err.Error(), "storage.durability")
	})

	t.Run("env/AMQP_STORAGE_FSYNC", func(t *testing.T) {
		t.Setenv("AMQP_STORAGE_FSYNC", "false")
		_, _, err := LoadConfig("")
		require.Error(t, err)
		assert.Contains(t, err.Error(), "storage.durability")
	})

	t.Run("env/AMQP_STORAGE_CRASH_MODEL", func(t *testing.T) {
		t.Setenv("AMQP_STORAGE_CRASH_MODEL", "force_flush")
		_, _, err := LoadConfig("")
		require.Error(t, err)
		assert.Contains(t, err.Error(), "storage.durability")
	})

	t.Run("env/AMQP_STORAGE_DURABILITY=none", func(t *testing.T) {
		t.Setenv("AMQP_STORAGE_DURABILITY", "none")
		_, _, err := LoadConfig("")
		require.Error(t, err)
		assert.Contains(t, err.Error(), "no longer supported")
	})

	t.Run("no legacy key means no error", func(t *testing.T) {
		path := writeConfigFile(t, validYAMLWithDurability("  durability: flush\n"))
		cfg, report, err := LoadConfig(path)
		require.NoError(t, err)
		require.NoError(t, cfg.Validate())
		assert.NotContains(t, report.UnknownKeys, "storage.fsync")
		assert.NotContains(t, report.UnknownKeys, "storage.crashmodel")
		assert.Equal(t, interfaces.DurabilityFlush, cfg.Durability())
	})
}

// TestLegacyEngineKeysRejected pins the HARD rejection of retired standalone
// WAL/segment/hot-cache/backlog engine keys, from a file AND from the
// environment.
func TestLegacyEngineKeysRejected(t *testing.T) {
	fileCases := []struct {
		name string
		line string
		seen string
	}{
		{"ringbuffersize", "  ringbuffersize: 65536\n", "engine.ringbuffersize"},
		{"spillthresholdpercent", "  spillthresholdpercent: 80\n", "engine.spillthresholdpercent"},
		{"depthhighwmoverride", "  depthhighwmoverride: 1000\n", "engine.depthhighwmoverride"},
		{"depthhighwm", "  depthhighwm: 1000\n", "engine.depthhighwm"},
		{"maxqueuebacklog", "  maxqueuebacklog: 52428\n", "engine.maxqueuebacklog"},
		{"hotcachequeuebytes", "  hotcachequeuebytes: 67108864\n", "engine.hotcachequeuebytes"},
		{"hotcacheglobalbytes", "  hotcacheglobalbytes: 268435456\n", "engine.hotcacheglobalbytes"},
		{"walbatchsize", "  walbatchsize: 1000\n", "engine.walbatchsize"},
		{"walfilesize", "  walfilesize: 536870912\n", "engine.walfilesize"},
		{"segmentsize", "  segmentsize: 67108864\n", "engine.segmentsize"},
		{"unlimitedprefetchcap", "  unlimitedprefetchcap: 2000\n", "engine.unlimitedprefetchcap"},
	}
	for _, tc := range fileCases {
		t.Run("file/"+tc.name, func(t *testing.T) {
			path := writeConfigFile(t, validYAMLWithEngineExtra(tc.line))
			_, report, err := LoadConfig(path)
			require.Error(t, err, "a retired engine key must fail at boot")
			assert.Nil(t, report, "LoadConfig must return no report on a hard error")
			assert.Contains(t, err.Error(), tc.seen+" is no longer supported")
		})
	}

	// The snake_case spelling normalizes onto the same dotted path.
	t.Run("file/snake_case ring_buffer_size", func(t *testing.T) {
		path := writeConfigFile(t, validYAMLWithEngineExtra("  ring_buffer_size: 65536\n"))
		_, _, err := LoadConfig(path)
		require.Error(t, err)
		assert.Contains(t, err.Error(), "engine.ringbuffersize is no longer supported")
	})

	envCases := []struct {
		name  string
		env   string
		value string
		seen  string
	}{
		{"ringbuffersize", "AMQP_ENGINE_RINGBUFFERSIZE", "65536", "engine.ringbuffersize"},
		{"maxqueuebacklog", "AMQP_ENGINE_MAXQUEUEBACKLOG", "52428", "engine.maxqueuebacklog"},
		{"walbatchsize", "AMQP_ENGINE_WALBATCHSIZE", "1000", "engine.walbatchsize"},
		{"segmentsize", "AMQP_ENGINE_SEGMENTSIZE", "67108864", "engine.segmentsize"},
	}
	for _, tc := range envCases {
		t.Run("env/"+tc.name, func(t *testing.T) {
			t.Setenv(tc.env, tc.value)
			_, _, err := LoadConfig("")
			require.Error(t, err)
			assert.Contains(t, err.Error(), tc.seen+" is no longer supported")
		})
	}

	t.Run("remaining engine keys load cleanly", func(t *testing.T) {
		path := writeConfigFile(t, validYAMLWithEngineExtra(""))
		cfg, report, err := LoadConfig(path)
		require.NoError(t, err)
		require.NoError(t, cfg.Validate())
		assert.Equal(t, int64(1), cfg.Engine.ConsumerSelectTimeoutMS)
		assert.Equal(t, 100, cfg.Engine.ConsumerMaxBatchSize)
		assert.Empty(t, report.UnknownKeys)
	})
}

// TestGenerateConfig_EmitsDurability pins that --generate-config writes the new
// key and none of the retired ones.
func TestGenerateConfig_EmitsDurability(t *testing.T) {
	path := filepath.Join(t.TempDir(), "generated.yaml")
	require.NoError(t, DefaultConfig().Save(path))
	data, err := os.ReadFile(path)
	require.NoError(t, err)
	out := string(data)
	assert.Contains(t, out, "durability: barrier")
	assert.NotContains(t, out, "fsync")
	assert.NotContains(t, out, "crash_model")
}

// TestDurability_BuilderWiring pins the fluent builder setter.
func TestDurability_BuilderWiring(t *testing.T) {
	cfg, err := NewConfigBuilder().WithDurability(interfaces.DurabilityFlush).Build()
	require.NoError(t, err)
	assert.Equal(t, interfaces.DurabilityFlush, cfg.Durability())

	_, err = NewConfigBuilder().WithDurability("bogus").Build()
	require.Error(t, err, "Build must reject an unknown durability")
}
