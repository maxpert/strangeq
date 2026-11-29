package config

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"golang.org/x/crypto/bcrypt"
)

// TestConfig_ManagementDefaults pins the safe defaults: the management surface
// is OFF, loopback, on 15672, with broker-auth inherited.
func TestConfig_ManagementDefaults(t *testing.T) {
	cfg := DefaultConfig()
	m := cfg.Management
	if m.Enabled {
		t.Fatalf("management must be disabled by default, got Enabled=true")
	}
	if m.Address != "127.0.0.1" {
		t.Fatalf("management.address default = %q, want 127.0.0.1", m.Address)
	}
	if m.Port != 15672 {
		t.Fatalf("management.port default = %d, want 15672", m.Port)
	}
	if m.Authentication != ManagementAuthenticationInherit {
		t.Fatalf("management.authentication default = %q, want %q", m.Authentication, ManagementAuthenticationInherit)
	}
	if m.AllowUnauthenticated || m.AllowUnauthenticatedMutations || m.AllowConnectionClose {
		t.Fatalf("management allow_* flags must default false")
	}
	if m.Session.IdleTimeoutSeconds != 28800 || m.Session.MaxSessions != 1024 {
		t.Fatalf("session defaults wrong: %+v", m.Session)
	}
	if m.Limits.MaxPageSize != 500 || m.Limits.MaxInFlight != 64 || m.Limits.MaxResponseBytes != 4<<20 {
		t.Fatalf("limits defaults wrong: %+v", m.Limits)
	}
	// Import body cap is 20 MiB (the documented default), distinct
	// from the ordinary 2 MiB endpoint cap.
	if m.Limits.MaxBodyBytes != 2<<20 {
		t.Fatalf("limits.max_body_bytes default = %d, want %d", m.Limits.MaxBodyBytes, 2<<20)
	}
	if m.Limits.MaxImportBodyBytes != 20<<20 {
		t.Fatalf("limits.max_import_body_bytes default = %d, want %d", m.Limits.MaxImportBodyBytes, 20<<20)
	}
	// Definitions import is rate-limited out of the box (10 s window).
	if m.RateLimits.DefinitionsImportSeconds != 10 {
		t.Fatalf("rate_limits.definitions_import_seconds default = %d, want 10", m.RateLimits.DefinitionsImportSeconds)
	}
	if m.Async.MessageThreshold != 10000 || m.Async.EntityThreshold != 1000 || m.Async.MaxJobs != 128 {
		t.Fatalf("async defaults wrong: %+v", m.Async)
	}
	if m.Get.MaxCount != 100 {
		t.Fatalf("get.max_count default = %d, want 100", m.Get.MaxCount)
	}
	if err := cfg.Validate(); err != nil {
		t.Fatalf("defaults must validate: %v", err)
	}
}

// TestConfig_RefusesInheritAuthOffWithoutAllow checks that inherit + broker auth disabled
// without allow_unauthenticated is refused AND the error names the exact key.
func TestConfig_RefusesInheritAuthOffWithoutAllow(t *testing.T) {
	cfg := DefaultConfig()
	cfg.Management.Enabled = true
	cfg.Security.AuthenticationEnabled = false
	cfg.Management.Authentication = ManagementAuthenticationInherit

	err := cfg.Validate()
	if err == nil {
		t.Fatalf("expected refusal: inherit auth with broker auth disabled and no allow_unauthenticated")
	}
	if !strings.Contains(err.Error(), "management.allow_unauthenticated") {
		t.Fatalf("refusal must name management.allow_unauthenticated, got %q", err.Error())
	}

	// The opt-in makes it valid on loopback.
	cfg.Management.AllowUnauthenticated = true
	if err := cfg.Validate(); err != nil {
		t.Fatalf("allow_unauthenticated on loopback must validate: %v", err)
	}

	// ...but not on a non-loopback bind.
	cfg.Management.Address = "0.0.0.0"
	if err := cfg.Validate(); err == nil {
		t.Fatalf("allow_unauthenticated must require a loopback bind")
	}
}

// TestConfig_RefusesBasicWithBadHash checks that basic auth with a non-bcrypt
// password hash is refused, and a real bcrypt hash validates.
func TestConfig_RefusesBasicWithBadHash(t *testing.T) {
	cfg := DefaultConfig()
	cfg.Management.Enabled = true
	cfg.Management.Authentication = ManagementAuthenticationBasic

	cfg.Management.Basic.PasswordHash = "not-a-bcrypt-hash"
	if err := cfg.Validate(); err == nil {
		t.Fatalf("expected refusal for a non-bcrypt password_hash")
	}

	hash, err := bcrypt.GenerateFromPassword([]byte("secret"), bcrypt.MinCost)
	if err != nil {
		t.Fatalf("bcrypt: %v", err)
	}
	cfg.Management.Basic.PasswordHash = string(hash)
	cfg.Management.Basic.Username = "admin"
	if err := cfg.Validate(); err != nil {
		t.Fatalf("a real bcrypt hash must validate: %v", err)
	}
}

// TestConfig_RefusesNoneOnNonLoopback checks that authentication "none" is refused on a
// non-loopback address and accepted on loopback.
func TestConfig_RefusesNoneOnNonLoopback(t *testing.T) {
	cfg := DefaultConfig()
	cfg.Management.Enabled = true
	cfg.Management.Authentication = ManagementAuthenticationNone
	cfg.Management.Address = "0.0.0.0"
	if err := cfg.Validate(); err == nil {
		t.Fatalf("authentication \"none\" on a non-loopback address must be refused")
	}
	cfg.Management.Address = "::1"
	if err := cfg.Validate(); err != nil {
		t.Fatalf("authentication \"none\" on ::1 must validate: %v", err)
	}
}

// TestConfig_DisabledIgnoresBadManagement pins the fail-closed note: a disabled
// surface ignores bad management.* values rather than refusing to boot.
func TestConfig_DisabledIgnoresBadManagement(t *testing.T) {
	cfg := DefaultConfig()
	cfg.Management.Enabled = false
	cfg.Management.Authentication = "bogus-mode"
	cfg.Management.Port = 0
	cfg.Management.Basic.PasswordHash = "nonsense"
	if err := cfg.Validate(); err != nil {
		t.Fatalf("disabled management must not fail validation: %v", err)
	}
}

// TestConfig_ManagementEnvBinding proves AMQP_MANAGEMENT_* flows through the
// existing env transform.
func TestConfig_ManagementEnvBinding(t *testing.T) {
	t.Setenv("AMQP_MANAGEMENT_PORT", "15673")
	t.Setenv("AMQP_MANAGEMENT_ENABLED", "true")
	t.Setenv("AMQP_MANAGEMENT_ADDRESS", "127.0.0.1")
	t.Setenv("AMQP_MANAGEMENT_AUTHENTICATION", "none")

	cfg, _, err := LoadConfig("")
	if err != nil {
		t.Fatalf("LoadConfig: %v", err)
	}
	if !cfg.Management.Enabled {
		t.Fatalf("AMQP_MANAGEMENT_ENABLED did not bind")
	}
	if cfg.Management.Port != 15673 {
		t.Fatalf("AMQP_MANAGEMENT_PORT = %d, want 15673", cfg.Management.Port)
	}
	if cfg.Management.Authentication != "none" {
		t.Fatalf("AMQP_MANAGEMENT_AUTHENTICATION = %q", cfg.Management.Authentication)
	}
}

// TestConfig_RequireTagKnobIsUnknownKey pins that there is deliberately no
// capability-requirement knob, so management.capabilities.require_tag must be
// reported as an unknown key and ignored.
func TestConfig_RequireTagKnobIsUnknownKey(t *testing.T) {
	dir := t.TempDir()
	path := dir + "/cfg.yaml"
	body := "management:\n  enabled: false\n  capabilities:\n    require_tag: false\n"
	if err := os.WriteFile(path, []byte(body), 0o600); err != nil {
		t.Fatalf("write: %v", err)
	}
	_, report, err := LoadConfig(path)
	if err != nil {
		t.Fatalf("LoadConfig: %v", err)
	}
	found := false
	for _, k := range report.UnknownKeys {
		if strings.Contains(k, "capabilities") {
			found = true
		}
	}
	if !found {
		t.Fatalf("management.capabilities.require_tag must be reported as an unknown key, got %v", report.UnknownKeys)
	}
}

func TestConfig_ManagementNestedEnvBinding(t *testing.T) {
	dir := t.TempDir()
	certFile := filepath.Join(dir, "cert.pem")
	keyFile := filepath.Join(dir, "key.pem")
	if err := os.WriteFile(certFile, []byte("cert"), 0o600); err != nil {
		t.Fatalf("write cert: %v", err)
	}
	if err := os.WriteFile(keyFile, []byte("key"), 0o600); err != nil {
		t.Fatalf("write key: %v", err)
	}

	t.Setenv("AMQP_MANAGEMENT_ENABLED", "true")
	t.Setenv("AMQP_MANAGEMENT_AUTHENTICATION", "basic")
	t.Setenv("AMQP_MANAGEMENT_ALLOW_UNAUTHENTICATED_MUTATIONS", "true")
	t.Setenv("AMQP_MANAGEMENT_TLS_ENABLED", "true")
	t.Setenv("AMQP_MANAGEMENT_TLS_CERT_FILE", certFile)
	t.Setenv("AMQP_MANAGEMENT_TLS_KEY_FILE", keyFile)
	t.Setenv("AMQP_MANAGEMENT_RATE_LIMITS_PUBLISH", "12")
	t.Setenv("AMQP_MANAGEMENT_RATE_LIMITS_DEFINITIONS_IMPORT_SECONDS", "0")
	t.Setenv("AMQP_MANAGEMENT_SESSION_IDLE_TIMEOUT_SECONDS", "600")
	t.Setenv("AMQP_MANAGEMENT_LIMITS_MAX_PAGE_SIZE", "100")
	t.Setenv("AMQP_MANAGEMENT_BASIC_USERNAME", "ops")
	t.Setenv("AMQP_MANAGEMENT_BASIC_ADMIN", "true")
	t.Setenv("AMQP_MANAGEMENT_CORS_ALLOWED_ORIGINS", "https://console.example")
	t.Setenv("AMQP_MANAGEMENT_DEFINITIONS_MAX_QUEUES", "42")
	t.Setenv("AMQP_MANAGEMENT_ASYNC_MAX_JOBS", "16")
	t.Setenv("AMQP_MANAGEMENT_GET_MAX_COUNT", "25")
	t.Setenv("AMQP_MANAGEMENT_AUDIT_LOGFILE", "/tmp/mgmt-audit.log")

	cfg, report, err := LoadConfig("")
	if err != nil {
		t.Fatalf("LoadConfig: %v", err)
	}
	if len(report.UnknownKeys) > 0 {
		t.Fatalf("unexpected unknown keys: %v", report.UnknownKeys)
	}
	if len(report.IgnoredEnv) > 0 {
		t.Fatalf("unexpected ignored env vars: %v", report.IgnoredEnv)
	}
	if !cfg.Management.AllowUnauthenticatedMutations {
		t.Fatalf("flat management flag did not bind")
	}
	if !cfg.Management.TLS.Enabled || cfg.Management.TLS.CertFile != certFile || cfg.Management.TLS.KeyFile != keyFile {
		t.Fatalf("management.tls.* env did not bind: %+v", cfg.Management.TLS)
	}
	if cfg.Management.RateLimits.Publish != 12 || cfg.Management.RateLimits.DefinitionsImportSeconds != 0 {
		t.Fatalf("management.rate_limits.* env did not bind: %+v", cfg.Management.RateLimits)
	}
	if cfg.Management.Session.IdleTimeoutSeconds != 600 {
		t.Fatalf("management.session.* env did not bind: %+v", cfg.Management.Session)
	}
	if cfg.Management.Limits.MaxPageSize != 100 {
		t.Fatalf("management.limits.* env did not bind: %+v", cfg.Management.Limits)
	}
	if cfg.Management.Basic.Username != "ops" || !cfg.Management.Basic.Admin {
		t.Fatalf("management.basic.* env did not bind: %+v", cfg.Management.Basic)
	}
	if len(cfg.Management.CORS.AllowedOrigins) != 1 || cfg.Management.CORS.AllowedOrigins[0] != "https://console.example" {
		t.Fatalf("management.cors.* env did not bind: %+v", cfg.Management.CORS)
	}
	if cfg.Management.Definitions.MaxQueues != 42 {
		t.Fatalf("management.definitions.* env did not bind: %+v", cfg.Management.Definitions)
	}
	if cfg.Management.Async.MaxJobs != 16 {
		t.Fatalf("management.async.* env did not bind: %+v", cfg.Management.Async)
	}
	if cfg.Management.Get.MaxCount != 25 {
		t.Fatalf("management.get.* env did not bind: %+v", cfg.Management.Get)
	}
	if cfg.Management.Audit.Logfile != "/tmp/mgmt-audit.log" {
		t.Fatalf("management.audit.* env did not bind: %+v", cfg.Management.Audit)
	}
}

func TestConfig_ManagementTLSValidation(t *testing.T) {
	dir := t.TempDir()
	certFile := filepath.Join(dir, "cert.pem")
	keyFile := filepath.Join(dir, "key.pem")
	if err := os.WriteFile(certFile, []byte("cert"), 0o600); err != nil {
		t.Fatalf("write cert: %v", err)
	}
	if err := os.WriteFile(keyFile, []byte("key"), 0o600); err != nil {
		t.Fatalf("write key: %v", err)
	}

	base := func() *AMQPConfig {
		cfg := DefaultConfig()
		cfg.Management.Enabled = true
		cfg.Management.Authentication = ManagementAuthenticationNone
		cfg.Management.TLS.Enabled = true
		cfg.Management.TLS.CertFile = certFile
		cfg.Management.TLS.KeyFile = keyFile
		return cfg
	}

	if err := base().Validate(); err != nil {
		t.Fatalf("valid management TLS config rejected: %v", err)
	}

	missingCert := base()
	missingCert.Management.TLS.CertFile = filepath.Join(dir, "missing-cert.pem")
	if err := missingCert.Validate(); err == nil || !strings.Contains(err.Error(), "management.tls.cert_file") {
		t.Fatalf("expected missing cert error, got %v", err)
	}

	missingKey := base()
	missingKey.Management.TLS.KeyFile = filepath.Join(dir, "missing-key.pem")
	if err := missingKey.Validate(); err == nil || !strings.Contains(err.Error(), "management.tls.key_file") {
		t.Fatalf("expected missing key error, got %v", err)
	}
}
