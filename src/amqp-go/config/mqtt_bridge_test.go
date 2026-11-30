package config

import (
	"strings"
	"testing"
)

func TestMQTTBridgeDefaultsOffAndRequiresMQTT(t *testing.T) {
	cfg := DefaultConfig()
	if cfg.MQTT.BridgeEnabled {
		t.Fatal("mqtt bridge must default off")
	}
	cfg.MQTT.BridgeEnabled = true
	if err := cfg.Validate(); err == nil || !strings.Contains(err.Error(), "requires mqtt.enabled") {
		t.Fatalf("Validate() error = %v", err)
	}
	cfg.MQTT.Enabled = true
	if err := cfg.Validate(); err != nil {
		t.Fatalf("enabled bridge config rejected: %v", err)
	}
}

func TestMQTTBridgeConfigLoadsSnakeCase(t *testing.T) {
	path := writeConfigFile(t, "mqtt:\n  enabled: true\n  bridge_enabled: true\n")
	cfg, _, err := LoadConfig(path)
	if err != nil {
		t.Fatalf("LoadConfig: %v", err)
	}
	if !cfg.MQTT.BridgeEnabled {
		t.Fatal("mqtt.bridge_enabled was not loaded")
	}
}
