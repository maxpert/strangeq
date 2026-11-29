package auth

import (
	"bytes"
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"testing"

	"github.com/maxpert/amqp-go/interfaces"
	"github.com/maxpert/amqp-go/internal/clusterauth"
	"golang.org/x/crypto/bcrypt"
)

type directSubmitter struct {
	machine  *clusterauth.Machine
	lastCmds [][]byte
}

func (d *directSubmitter) Submit(_ context.Context, cmd []byte) ([]byte, error) {
	d.lastCmds = append(d.lastCmds, append([]byte(nil), cmd...))
	return d.machine.Apply(cmd), nil
}

func newTestRaftAuth() (*RaftAuthenticator, *directSubmitter) {
	m := clusterauth.NewMachine(nil)
	sub := &directSubmitter{machine: m}
	ra := NewRaftAuthenticator(m, sub)
	ra.bcryptCost = bcrypt.MinCost
	return ra, sub
}

func TestRaftAuthenticator_AMQPAuthenticateAuthorizeRefresh(t *testing.T) {
	ctx := context.Background()
	ra, sub := newTestRaftAuth()

	err := ra.UpsertUser(ctx, "alice", "s3cr3t-pw", []string{"management"}, []string{"devs"}, false,
		map[string]clusterauth.VHostPerm{
			"/": {Configure: "^alice\\.", Write: "^(amq\\.default|alice\\.)", Read: "^alice\\."},
		},
		nil,
		false,
	)
	if err != nil {
		t.Fatalf("UpsertUser: %v", err)
	}

	// Verify plaintext password NEVER entered the Raft command bytes.
	if len(sub.lastCmds) != 1 {
		t.Fatalf("expected 1 submitted command, got %d", len(sub.lastCmds))
	}
	if bytes.Contains(sub.lastCmds[0], []byte("s3cr3t-pw")) {
		t.Fatal("plaintext password leaked into Raft proposal bytes")
	}

	// Valid credentials succeed.
	user, err := ra.Authenticate("alice", "s3cr3t-pw")
	if err != nil {
		t.Fatalf("Authenticate valid: %v", err)
	}
	if user.Username != "alice" || len(user.Tags) != 1 || user.Tags[0] != "management" {
		t.Fatalf("unexpected user: %+v", user)
	}

	// Wrong password fails with canonical error.
	if _, err := ra.Authenticate("alice", "wrong"); err == nil || err.Error() != "invalid credentials" {
		t.Fatalf("wrong password err = %v, want invalid credentials", err)
	}

	// AMQP Authorize checks: configure, write (including default exchange "" -> "amq.default"), read, denied vhost.
	if err := ra.Authorize(user, interfaces.Operation{Action: interfaces.ActionConfigure, ResourceType: interfaces.ResourceQueue, Resource: "alice.q1", VHost: "/"}); err != nil {
		t.Fatalf("Authorize configure own queue failed: %v", err)
	}
	if err := ra.Authorize(user, interfaces.Operation{Action: interfaces.ActionWrite, ResourceType: interfaces.ResourceExchange, Resource: "", VHost: "/"}); err != nil {
		t.Fatalf("Authorize write default exchange failed: %v", err)
	}
	if err := ra.Authorize(user, interfaces.Operation{Action: interfaces.ActionConfigure, ResourceType: interfaces.ResourceQueue, Resource: "bob.q1", VHost: "/"}); err == nil {
		t.Fatal("Authorize configure bob.q1 unexpectedly succeeded")
	}
	if err := ra.Authorize(user, interfaces.Operation{Action: interfaces.ActionRead, ResourceType: interfaces.ResourceQueue, Resource: "alice.q1", VHost: "/other"}); err == nil {
		t.Fatal("Authorize on unauthorized vhost unexpectedly succeeded")
	}

	// Update permissions via Raft and RefreshUser on existing connection's User pointer.
	if err := ra.SetPermissions(ctx, "alice", "/other", clusterauth.VHostPerm{Configure: ".*", Write: ".*", Read: ".*"}); err != nil {
		t.Fatalf("SetPermissions: %v", err)
	}
	if err := ra.RefreshUser(user); err != nil {
		t.Fatalf("RefreshUser: %v", err)
	}
	if err := ra.Authorize(user, interfaces.Operation{Action: interfaces.ActionRead, ResourceType: interfaces.ResourceQueue, Resource: "any", VHost: "/other"}); err != nil {
		t.Fatalf("Authorize on /other after RefreshUser failed: %v", err)
	}
}

func TestRaftAuthenticator_UnknownAndDisabledUserTimingDummy(t *testing.T) {
	ctx := context.Background()
	ra, _ := newTestRaftAuth()

	if err := ra.UpsertUser(ctx, "alice", "pw", nil, nil, false, nil, nil, false); err != nil {
		t.Fatalf("UpsertUser alice: %v", err)
	}
	if err := ra.UpsertUser(ctx, "disabled-user", "pw", nil, nil, false, nil, nil, true); err != nil {
		t.Fatalf("UpsertUser disabled-user: %v", err)
	}

	aliceHash := ra.Machine().View().Users["alice"].PasswordHash

	var comparedHashes [][]byte
	ra.compare = func(hash, pw []byte) error {
		comparedHashes = append(comparedHashes, append([]byte(nil), hash...))
		return bcrypt.ErrMismatchedHashAndPassword
	}

	// Unknown user compares against dummyHash().
	if _, err := ra.Authenticate("nobody", "pw"); err == nil || err.Error() != "invalid credentials" {
		t.Fatalf("unknown user err = %v, want invalid credentials", err)
	}
	if len(comparedHashes) != 1 || string(comparedHashes[0]) != string(dummyHash()) {
		t.Fatalf("unknown user did not compare against dummyHash (calls=%d)", len(comparedHashes))
	}

	// Disabled user also compares against dummyHash() and returns identical error.
	comparedHashes = nil
	if _, err := ra.Authenticate("disabled-user", "pw"); err == nil || err.Error() != "invalid credentials" {
		t.Fatalf("disabled user err = %v, want invalid credentials", err)
	}
	if len(comparedHashes) != 1 || string(comparedHashes[0]) != string(dummyHash()) {
		t.Fatalf("disabled user did not compare against dummyHash (calls=%d)", len(comparedHashes))
	}

	// Known active user compares against stored hash.
	comparedHashes = nil
	if _, err := ra.Authenticate("alice", "wrong"); err == nil || err.Error() != "invalid credentials" {
		t.Fatalf("known user err = %v, want invalid credentials", err)
	}
	if len(comparedHashes) != 1 || string(comparedHashes[0]) != aliceHash {
		t.Fatalf("known user did not compare against stored hash (calls=%d)", len(comparedHashes))
	}
}

func TestRaftAuthenticator_AuthorizeMQTT(t *testing.T) {
	ctx := context.Background()
	ra, _ := newTestRaftAuth()
	retainFalse := false

	err := ra.UpsertUser(ctx, "sensor1", "pw", nil, nil, false, nil, []clusterauth.TopicACL{
		{Action: clusterauth.ActionPublish, Permission: clusterauth.PermAllow, Topic: "devices/${username}/${clientid}/#", QoS: []uint8{0, 1}, Retain: &retainFalse},
		{Action: clusterauth.ActionSubscribe, Permission: clusterauth.PermAllow, Topic: "cmd/${username}/+"},
	}, false)
	if err != nil {
		t.Fatalf("UpsertUser: %v", err)
	}

	if !ra.AuthorizeMQTT("sensor1", "c1", clusterauth.ActionPublish, "devices/sensor1/c1/temp", 1, false) {
		t.Fatal("expected publish to own device topic to be allowed")
	}
	if ra.AuthorizeMQTT("sensor1", "c1", clusterauth.ActionPublish, "devices/sensor1/c1/temp", 1, true) {
		t.Fatal("expected retained publish to be denied")
	}
	if ra.AuthorizeMQTT("sensor1", "c1", clusterauth.ActionPublish, "devices/sensor1/c2/temp", 0, false) {
		t.Fatal("expected publish under another clientid to be denied")
	}
	if !ra.AuthorizeMQTT("sensor1", "c1", clusterauth.ActionSubscribe, "cmd/sensor1/reboot", 0, false) {
		t.Fatal("expected subscribe to own cmd topic to be allowed")
	}
	if ra.AuthorizeMQTT("unknown", "c1", clusterauth.ActionPublish, "devices/unknown/c1/temp", 0, false) {
		t.Fatal("expected unknown user to be denied")
	}

	// Delete user -> immediate denial on lock-free local view.
	if err := ra.DeleteUser(ctx, "sensor1"); err != nil {
		t.Fatalf("DeleteUser: %v", err)
	}
	if ra.AuthorizeMQTT("sensor1", "c1", clusterauth.ActionPublish, "devices/sensor1/c1/temp", 0, false) {
		t.Fatal("expected deleted user to be immediately denied")
	}
}

func TestRaftAuthenticator_APIKeysVerificationExpiryAndRevocation(t *testing.T) {
	ctx := context.Background()
	ra, sub := newTestRaftAuth()

	const rawToken = "sq_live_supersecret_token_12345"
	const expiresAt int64 = 1_700_000_000_000_000_000

	err := ra.CreateAPIKey(ctx, "k-1", "ops-bot", rawToken, []string{"administrator"}, []string{"manage_users", "read_cluster"}, expiresAt)
	if err != nil {
		t.Fatalf("CreateAPIKey: %v", err)
	}

	// Plaintext token must NEVER appear in the Raft log bytes.
	if bytes.Contains(sub.lastCmds[0], []byte(rawToken)) {
		t.Fatal("plaintext API key token leaked into Raft proposal bytes")
	}

	// Valid before expiration.
	user, ok := ra.AuthenticateAPIKey(rawToken, expiresAt-1)
	if !ok || user == nil || user.Username != "ops-bot" {
		t.Fatalf("AuthenticateAPIKey before expiry = (%+v, %v), want ops-bot/true", user, ok)
	}
	if user.Metadata["api_key_id"] != "k-1" {
		t.Fatalf("api_key_id metadata = %v, want k-1", user.Metadata["api_key_id"])
	}

	// Expired at exact boundary (now >= expiresAt).
	if _, ok := ra.AuthenticateAPIKey(rawToken, expiresAt); ok {
		t.Fatal("expected API key to be rejected at expiration boundary")
	}

	// Wrong token rejected.
	if _, ok := ra.AuthenticateAPIKey("sq_live_wrong_token", expiresAt-100); ok {
		t.Fatal("expected wrong API key to be rejected")
	}

	// Revoke key -> rejected even before expiration.
	if err := ra.RevokeAPIKey(ctx, "k-1"); err != nil {
		t.Fatalf("RevokeAPIKey: %v", err)
	}
	if _, ok := ra.AuthenticateAPIKey(rawToken, expiresAt-100); ok {
		t.Fatal("expected revoked API key to be rejected")
	}
}

func TestRaftAuthenticator_ImportFromFileAuth(t *testing.T) {
	ctx := context.Background()
	ra, _ := newTestRaftAuth()

	pwHash, err := bcrypt.GenerateFromPassword([]byte("legacy-pass"), bcrypt.MinCost)
	if err != nil {
		t.Fatalf("bcrypt: %v", err)
	}

	authFile := AuthFile{
		Users: []UserEntry{
			{
				Username:     "modern-user",
				PasswordHash: string(pwHash),
				Tags:         []string{"administrator"},
				VHostPermissions: []interfaces.VHostPermission{
					{VHost: "/", Permission: interfaces.Permission{Configure: ".*", Write: ".*", Read: ".*"}},
				},
			},
			{
				Username:     "legacy-user",
				PasswordHash: string(pwHash),
				LegacyPermissions: []legacyPermission{
					{Action: "write", Pattern: "^events\\."},
					{Action: "read", Pattern: "^events\\."},
				},
			},
		},
	}
	raw, err := json.Marshal(authFile)
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	path := filepath.Join(t.TempDir(), "auth.json")
	if err := os.WriteFile(path, raw, 0600); err != nil {
		t.Fatalf("write auth.json: %v", err)
	}

	n, err := ra.ImportFromFileAuth(ctx, path)
	if err != nil {
		t.Fatalf("ImportFromFileAuth: %v", err)
	}
	if n != 2 {
		t.Fatalf("imported count = %d, want 2", n)
	}

	// Both users authenticate with their preserved bcrypt hash.
	uModern, err := ra.Authenticate("modern-user", "legacy-pass")
	if err != nil {
		t.Fatalf("Authenticate modern-user: %v", err)
	}
	if err := ra.Authorize(uModern, interfaces.Operation{Action: interfaces.ActionConfigure, ResourceType: interfaces.ResourceQueue, Resource: "q1", VHost: "/"}); err != nil {
		t.Fatalf("modern-user authorize failed: %v", err)
	}

	uLegacy, err := ra.Authenticate("legacy-user", "legacy-pass")
	if err != nil {
		t.Fatalf("Authenticate legacy-user: %v", err)
	}
	// Legacy user had no configure rule -> migrated to "^$" (deny all), write/read "^events\\.".
	if err := ra.Authorize(uLegacy, interfaces.Operation{Action: interfaces.ActionConfigure, ResourceType: interfaces.ResourceQueue, Resource: "events.q", VHost: "/"}); err == nil {
		t.Fatal("legacy-user configure should be denied")
	}
	if err := ra.Authorize(uLegacy, interfaces.Operation{Action: interfaces.ActionWrite, ResourceType: interfaces.ResourceExchange, Resource: "events.in", VHost: "/"}); err != nil {
		t.Fatalf("legacy-user write events.in should be allowed: %v", err)
	}
}
