package management

import (
	"bytes"
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/maxpert/amqp-go/auth"
	"github.com/maxpert/amqp-go/config"
	"github.com/maxpert/amqp-go/interfaces"
	"github.com/maxpert/amqp-go/internal/clusterauth"
	"go.uber.org/zap"
)

// Compile-time assertions that *auth.RaftAuthenticator satisfies both
// management structural seams.
var (
	_ AuthStore           = (*auth.RaftAuthenticator)(nil)
	_ apiKeyAuthenticator = (*auth.RaftAuthenticator)(nil)
)

// directAuthSubmitter applies Raft auth commands synchronously against a local
// clusterauth.Machine and counts every committed Raft proposal.
type directAuthSubmitter struct {
	machine *clusterauth.Machine
	commits atomic.Int64
}

func (d *directAuthSubmitter) Submit(_ context.Context, cmd []byte) ([]byte, error) {
	d.commits.Add(1)
	return d.machine.Apply(cmd), nil
}

type raftAuthEnv struct {
	*env
	ra        *auth.RaftAuthenticator
	submitter *directAuthSubmitter
}

// newRaftAuthEnv creates a management Server in inherit mode backed by a live
// RaftAuthenticator pre-seeded with an administrator ("admin"/"secret") and a
// non-admin management reader ("reader"/"secret").
func newRaftAuthEnv(t *testing.T) *raftAuthEnv {
	t.Helper()

	machine := clusterauth.NewMachine(nil)
	sub := &directAuthSubmitter{machine: machine}
	ra := auth.NewRaftAuthenticator(machine, sub)

	hash := secretHash(t)
	ctx := context.Background()
	if err := ra.UpsertUserPrehashed(ctx, clusterauth.UserRecord{
		Username:     "admin",
		PasswordHash: hash,
		Tags:         []string{"administrator"},
		Permissions: map[string]clusterauth.VHostPerm{
			"/": {Configure: ".*", Write: ".*", Read: ".*"},
		},
	}); err != nil {
		t.Fatalf("seed admin: %v", err)
	}
	if err := ra.UpsertUserPrehashed(ctx, clusterauth.UserRecord{
		Username:     "reader",
		PasswordHash: hash,
		Tags:         []string{"management"},
		Permissions: map[string]clusterauth.VHostPerm{
			"/": {Configure: "^$", Write: "^$", Read: ".*"},
		},
	}); err != nil {
		t.Fatalf("seed reader: %v", err)
	}
	sub.commits.Store(0)

	cfg := baseEnvConfig(t, func(cfg *config.AMQPConfig) {
		cfg.Security.AuthenticationEnabled = true
		cfg.Security.AuthorizationEnabled = true
		cfg.Management.Authentication = config.ManagementAuthenticationInherit
	})

	mgmt, err := New(Options{
		Config:        cfg,
		Authenticator: ra,
		Logger:        zap.NewNop(),
	})
	if err != nil {
		t.Fatalf("management.New: %v", err)
	}

	return &raftAuthEnv{
		env:       &env{t: t, cfg: cfg, mgmt: mgmt},
		ra:        ra,
		submitter: sub,
	}
}

func TestManagementUserAndPermissionReadsFollowRaftWrites(t *testing.T) {
	re := newRaftAuthEnv(t)
	hdr := basicAuthHeader()
	version := re.do(http.MethodGet, "/api/strangeq/version", nil, hdr)
	wantStatus(t, version, http.StatusOK)
	if !decode[versionResponse](t, version).Capabilities.UserCRUD {
		t.Fatal("Raft user CRUD must be advertised by the management API")
	}

	user := re.do(http.MethodPut, "/api/strangeq/auth/users/device", re.jsonBody(t, map[string]any{
		"password": "device-secret",
		"tags":     []string{"management"},
	}), hdr)
	wantStatus(t, user, http.StatusCreated)

	gotUser := re.do(http.MethodGet, "/api/users/device", nil, hdr)
	wantStatus(t, gotUser, http.StatusOK)
	if u := decode[userInfo](t, gotUser); u.Name != "device" || len(u.Tags) != 1 || u.Tags[0] != "management" {
		t.Fatalf("user projection = %+v", u)
	}

	const permissionURL = "/api/permissions/%2F/device"
	write := re.do(http.MethodPut, permissionURL, re.jsonBody(t, map[string]string{
		"configure": "^$", "write": "^device$", "read": ".*",
	}), hdr)
	wantStatus(t, write, http.StatusCreated)
	read := re.do(http.MethodGet, permissionURL, nil, hdr)
	wantStatus(t, read, http.StatusOK)
	if p := decode[permissionInfo](t, read); p.User != "device" || p.VHost != "/" || p.Write != "^device$" {
		t.Fatalf("permission projection = %+v", p)
	}
	for _, path := range []string{"/api/permissions", "/api/users/device/permissions", "/api/vhosts/%2F/permissions"} {
		got := re.do(http.MethodGet, path, nil, hdr)
		wantStatus(t, got, http.StatusOK)
		if !strings.Contains(got.Body.String(), "^device$") {
			t.Fatalf("%s did not show the new permission: %s", path, got.Body.String())
		}
	}

	wantStatus(t, re.do(http.MethodDelete, "/api/users/device", nil, hdr), http.StatusNoContent)
	wantStatus(t, re.do(http.MethodGet, "/api/users/device", nil, hdr), http.StatusNotFound)
	wantStatus(t, re.do(http.MethodGet, permissionURL, nil, hdr), http.StatusNotFound)
}

func TestStrangeQPutUser_AtomicCredentialsAndMQTTACLs(t *testing.T) {
	re := newRaftAuthEnv(t)
	hdr := basicAuthHeader()
	retainFalse := false

	body := re.jsonBody(t, map[string]any{
		"password": "device-pass-123",
		"tags":     []string{},
		"groups":   []string{"iot-fleet"},
		"permissions": map[string]any{
			"/": map[string]string{"configure": "^$", "write": "^amq\\.topic$", "read": "^$"},
		},
		"topic_acls": []clusterauth.TopicACL{
			{Action: clusterauth.ActionAll, Permission: clusterauth.PermDeny, Topic: "devices/${username}/admin/#"},
			{Action: clusterauth.ActionPublish, Permission: clusterauth.PermAllow, Topic: "devices/${username}/telemetry/#", QoS: []uint8{0, 1}, Retain: &retainFalse},
			{Action: clusterauth.ActionSubscribe, Permission: clusterauth.PermAllow, Topic: "devices/${username}/cmd/+"},
		},
	})

	rec := re.do(http.MethodPut, "/api/strangeq/auth/users/sensor-01", body, hdr)
	wantStatus(t, rec, http.StatusCreated)

	// Must have committed credentials + AMQP permissions + MQTT ACLs in ONE Raft commit.
	if got := re.submitter.commits.Load(); got != 1 {
		t.Fatalf("raft commits = %d, want 1 atomic commit", got)
	}

	// Response must never expose password_hash.
	if strings.Contains(rec.Body.String(), "password_hash") || strings.Contains(rec.Body.String(), "$2a$") {
		t.Fatalf("response leaked password hash: %s", rec.Body.String())
	}

	// Verify immediate Authenticate + AuthorizeMQTT enforcement.
	u, err := re.ra.Authenticate("sensor-01", "device-pass-123")
	if err != nil || u.Username != "sensor-01" {
		t.Fatalf("Authenticate(sensor-01) = %v, %v; want success", u, err)
	}
	if !re.ra.AuthorizeMQTT("sensor-01", "cid-1", clusterauth.ActionPublish, "devices/sensor-01/telemetry/temp", 1, false) {
		t.Fatal("expected publish to devices/sensor-01/telemetry/temp QoS 1 retain=false to be allowed")
	}
	if re.ra.AuthorizeMQTT("sensor-01", "cid-1", clusterauth.ActionPublish, "devices/sensor-01/telemetry/temp", 2, false) {
		t.Fatal("expected QoS 2 publish to be denied by ACL QoS constraint")
	}
	if re.ra.AuthorizeMQTT("sensor-01", "cid-1", clusterauth.ActionPublish, "devices/sensor-01/telemetry/temp", 1, true) {
		t.Fatal("expected retain=true publish to be denied by ACL retain=false constraint")
	}
	if re.ra.AuthorizeMQTT("sensor-01", "cid-1", clusterauth.ActionPublish, "devices/sensor-01/admin/reboot", 0, false) {
		t.Fatal("expected admin topic to be denied by first-match-wins deny rule")
	}
	if re.ra.AuthorizeMQTT("sensor-01", "cid-1", clusterauth.ActionPublish, "devices/sensor-02/telemetry/temp", 0, false) {
		t.Fatal("expected cross-device topic to be denied")
	}
	if !re.ra.AuthorizeMQTT("sensor-01", "cid-1", clusterauth.ActionSubscribe, "devices/sensor-01/cmd/ping", 0, false) {
		t.Fatal("expected subscribe to devices/sensor-01/cmd/ping to be allowed")
	}

	// GET user returns full metadata + permissions + ordered ACLs, never password hash.
	getRec := re.do(http.MethodGet, "/api/strangeq/auth/users/sensor-01", nil, hdr)
	wantStatus(t, getRec, http.StatusOK)
	if strings.Contains(getRec.Body.String(), "password_hash") || strings.Contains(getRec.Body.String(), "$2a$") {
		t.Fatalf("GET user leaked password hash: %s", getRec.Body.String())
	}
	gotUser := decode[strangeQUserResponse](t, getRec)
	if gotUser.Username != "sensor-01" || !gotUser.HasPassword || len(gotUser.TopicACLs) != 3 {
		t.Fatalf("unexpected GET user payload: %+v", gotUser)
	}

	// GET / PUT / DELETE user ACLs endpoints.
	getACLs := re.do(http.MethodGet, "/api/strangeq/auth/users/sensor-01/acls", nil, hdr)
	wantStatus(t, getACLs, http.StatusOK)
	aclResp := decode[strangeQUserACLsResponse](t, getACLs)
	if len(aclResp.TopicACLs) != 3 {
		t.Fatalf("GET acls len = %d, want 3", len(aclResp.TopicACLs))
	}

	putACLs := re.do(http.MethodPut, "/api/strangeq/auth/users/sensor-01/acls", re.jsonBody(t, map[string]any{
		"topic_acls": []clusterauth.TopicACL{
			{Action: clusterauth.ActionSubscribe, Permission: clusterauth.PermAllow, Topic: "broadcast/#"},
		},
	}), hdr)
	wantStatus(t, putACLs, http.StatusOK)
	if re.ra.AuthorizeMQTT("sensor-01", "cid-1", clusterauth.ActionPublish, "devices/sensor-01/telemetry/temp", 1, false) {
		t.Fatal("old telemetry ACL should no longer be allowed after PUT /acls")
	}
	if !re.ra.AuthorizeMQTT("sensor-01", "cid-1", clusterauth.ActionSubscribe, "broadcast/alerts", 0, false) {
		t.Fatal("new broadcast ACL should be allowed immediately")
	}

	delACLs := re.do(http.MethodDelete, "/api/strangeq/auth/users/sensor-01/acls", nil, hdr)
	wantStatus(t, delACLs, http.StatusNoContent)
	if re.ra.AuthorizeMQTT("sensor-01", "cid-1", clusterauth.ActionSubscribe, "broadcast/alerts", 0, false) {
		t.Fatal("expected default-deny after DELETE /acls")
	}

	// DELETE user removes user completely.
	delUser := re.do(http.MethodDelete, "/api/strangeq/auth/users/sensor-01", nil, hdr)
	wantStatus(t, delUser, http.StatusNoContent)
	wantStatus(t, re.do(http.MethodGet, "/api/strangeq/auth/users/sensor-01", nil, hdr), http.StatusNotFound)
}

func TestStrangeQBatchAuth_BulkUpsertInSingleRaftCommit(t *testing.T) {
	re := newRaftAuthEnv(t)
	hdr := basicAuthHeader()
	prehash := secretHash(t)

	const bulkCount = 120
	items := make([]map[string]any, 0, bulkCount+1)
	for i := 0; i < bulkCount; i++ {
		items = append(items, map[string]any{
			"username":      fmt.Sprintf("dev-%04d", i),
			"password_hash": prehash,
			"topic_acls": []clusterauth.TopicACL{
				{Action: clusterauth.ActionPublish, Permission: clusterauth.PermAllow, Topic: "fleet/${username}/#"},
			},
		})
	}
	// Also include one plaintext-password user to verify local bcrypt hashing in batch.
	items = append(items, map[string]any{
		"username": "dev-plain",
		"password": "plain-batch-password",
		"topic_acls": []clusterauth.TopicACL{
			{Action: clusterauth.ActionAll, Permission: clusterauth.PermAllow, Topic: "fleet/${username}/#"},
		},
	})

	rec := re.do(http.MethodPost, "/api/strangeq/auth/batch", re.jsonBody(t, map[string]any{
		"upsert": items,
	}), hdr)
	wantStatus(t, rec, http.StatusOK)

	// All 121 users + ACLs must commit in ONE Raft commit.
	if got := re.submitter.commits.Load(); got != 1 {
		t.Fatalf("raft commits = %d, want 1 single batch commit", got)
	}
	resp := decode[strangeQBatchResponse](t, rec)
	if resp.Upserted != bulkCount+1 || resp.Deleted != 0 || resp.Epoch == 0 {
		t.Fatalf("unexpected batch response: %+v", resp)
	}

	// Spot-check first, last, and plaintext users.
	if !re.ra.AuthorizeMQTT("dev-0000", "c0", clusterauth.ActionPublish, "fleet/dev-0000/status", 0, false) {
		t.Fatal("dev-0000 should be authorized immediately after batch")
	}
	if !re.ra.AuthorizeMQTT("dev-0119", "c119", clusterauth.ActionPublish, "fleet/dev-0119/status", 0, false) {
		t.Fatal("dev-0119 should be authorized immediately after batch")
	}
	if re.ra.AuthorizeMQTT("dev-0119", "c119", clusterauth.ActionPublish, "fleet/dev-0000/status", 0, false) {
		t.Fatal("dev-0119 must not be authorized for dev-0000's topic")
	}
	if _, err := re.ra.Authenticate("dev-plain", "plain-batch-password"); err != nil {
		t.Fatalf("dev-plain Authenticate failed: %v", err)
	}

	// Batch delete removes specified users.
	delRec := re.do(http.MethodPost, "/api/strangeq/auth/batch", re.jsonBody(t, map[string]any{
		"delete": []string{"dev-0000", "dev-0001"},
	}), hdr)
	wantStatus(t, delRec, http.StatusOK)
	delResp := decode[strangeQBatchResponse](t, delRec)
	if delResp.Deleted != 2 {
		t.Fatalf("batch deleted = %d, want 2", delResp.Deleted)
	}
	if re.ra.AuthorizeMQTT("dev-0000", "c0", clusterauth.ActionPublish, "fleet/dev-0000/status", 0, false) {
		t.Fatal("deleted dev-0000 should no longer be authorized")
	}

	// Batch over MaxBatchUpsert (1000) is rejected with 400.
	oversized := make([]string, clusterauth.MaxBatchUpsert+1)
	for i := range oversized {
		oversized[i] = fmt.Sprintf("u-%d", i)
	}
	overRec := re.do(http.MethodPost, "/api/strangeq/auth/batch", re.jsonBody(t, map[string]any{
		"delete": oversized,
	}), hdr)
	wantStatus(t, overRec, http.StatusBadRequest)
}

func TestRabbitMQCompat_UsersPermissionsTopicPermissionsAndHashPassword(t *testing.T) {
	re := newRaftAuthEnv(t)
	hdr := basicAuthHeader()

	// 1. POST /api/auth/hash_password
	hashRec := re.do(http.MethodPost, "/api/auth/hash_password", re.jsonBody(t, map[string]string{
		"password": "rabbit-password",
	}), hdr)
	wantStatus(t, hashRec, http.StatusOK)
	hashed := decode[hashPasswordResponse](t, hashRec)
	// RabbitMQ's default password_hashing_module is salted SHA-256.
	if hashed.Algorithm != auth.HashingSHA256 || !auth.VerifyPassword(hashed.Algorithm, hashed.PasswordHash, "rabbit-password") {
		t.Fatalf("invalid sha256 hash returned: %+v", hashed)
	}

	// 2. PUT /api/users/{name} with RabbitMQ CSV tags + pre-hashed password
	putUser := re.do(http.MethodPut, "/api/users/alice", re.jsonBody(t, map[string]any{
		"password_hash": hashed.PasswordHash,
		"tags":          "management, monitoring",
		"loopback_only": true,
	}), hdr)
	wantStatus(t, putUser, http.StatusCreated)

	u, err := re.ra.Authenticate("alice", "rabbit-password")
	if err != nil {
		t.Fatalf("Authenticate(alice) failed: %v", err)
	}
	if !u.LoopbackOnly || len(u.Tags) != 2 || u.Tags[0] != "management" || u.Tags[1] != "monitoring" {
		t.Fatalf("unexpected alice user fields: %+v", u)
	}

	// 3. PUT /api/permissions/%2F/alice -> 201, verify Authorize
	putPerm := re.do(http.MethodPut, "/api/permissions/%2F/alice", re.jsonBody(t, map[string]string{
		"configure": "^orders\\..*$",
		"write":     "^orders\\..*$",
		"read":      "^orders\\..*$",
	}), hdr)
	wantStatus(t, putPerm, http.StatusCreated)

	u, _ = re.ra.GetUser("alice")
	if err := re.ra.Authorize(u, interfaces.Operation{
		Action:       interfaces.ActionWrite,
		ResourceType: interfaces.ResourceQueue,
		Resource:     "orders.new",
		VHost:        "/",
	}); err != nil {
		t.Fatalf("expected alice to be authorized on orders.new: %v", err)
	}

	// Re-PUT /api/users/alice with tags only keeps her permissions and, as on
	// rabbitmq:4.4.0, clears her password. This assertion used to require the
	// password be kept; the probe (.notes/perf-rmq-2026-11-30/http-auth.md:
	// tags-only PUT -> has_password false, login 401) proved that spec wrong.
	// TestRabbitMQCompat_PutUserWithoutPasswordClearsIt pins it in full.
	updateUser := re.do(http.MethodPut, "/api/users/alice", re.jsonBody(t, map[string]any{
		"tags": []string{"policymaker"},
	}), hdr)
	wantStatus(t, updateUser, http.StatusNoContent)
	if _, err := re.ra.Authenticate("alice", "rabbit-password"); err == nil {
		t.Fatal("a tags-only PUT must clear the password, as RabbitMQ does")
	}
	u, _ = re.ra.GetUser("alice")
	if len(u.VHostPermissions) != 1 {
		t.Fatalf("permissions should be preserved on PUT /api/users update: %+v", u.VHostPermissions)
	}

	// 4. PUT / DELETE /api/topic-permissions/%2F/alice
	putTopic := re.do(http.MethodPut, "/api/topic-permissions/%2F/alice", re.jsonBody(t, map[string]string{
		"exchange": "amq.topic",
		"write":    "orders/#",
		"read":     "orders/+",
	}), hdr)
	wantStatus(t, putTopic, http.StatusNoContent)
	if !re.ra.AuthorizeMQTT("alice", "c1", clusterauth.ActionPublish, "orders/123/created", 0, false) {
		t.Fatal("expected publish to orders/123/created allowed via topic-permissions")
	}
	delTopic := re.do(http.MethodDelete, "/api/topic-permissions/%2F/alice", nil, hdr)
	wantStatus(t, delTopic, http.StatusNoContent)
	if re.ra.AuthorizeMQTT("alice", "c1", clusterauth.ActionPublish, "orders/123/created", 0, false) {
		t.Fatal("expected topic permission to be revoked after DELETE")
	}

	// 5. DELETE /api/permissions/%2F/alice
	delPerm := re.do(http.MethodDelete, "/api/permissions/%2F/alice", nil, hdr)
	wantStatus(t, delPerm, http.StatusNoContent)
	u, _ = re.ra.GetUser("alice")
	if err := re.ra.Authorize(u, interfaces.Operation{
		Action:       interfaces.ActionWrite,
		ResourceType: interfaces.ResourceQueue,
		Resource:     "orders.new",
		VHost:        "/",
	}); err == nil {
		t.Fatal("expected alice authorization to fail after DELETE /api/permissions")
	}

	// 6. DELETE /api/users/alice
	delUser := re.do(http.MethodDelete, "/api/users/alice", nil, hdr)
	wantStatus(t, delUser, http.StatusNoContent)
	if _, err := re.ra.GetUser("alice"); err == nil {
		t.Fatal("expected alice to be deleted")
	}
}

func TestAPIKeys_CreateBearerAuthAndImmediateRevocation(t *testing.T) {
	re := newRaftAuthEnv(t)
	adminHdr := basicAuthHeader()

	// Non-admin reader cannot create API keys (capManageUsers enforced).
	readerHdr := map[string]string{"Authorization": "Basic " + basicToken("reader", "secret")}
	wantStatus(t, re.do(http.MethodPost, "/api/strangeq/auth/apikeys", re.jsonBody(t, map[string]any{
		"name": "unauth-key",
		"tags": []string{"administrator"},
	}), readerHdr), http.StatusForbidden)

	// Admin creates an administrator API key.
	createRec := re.do(http.MethodPost, "/api/strangeq/auth/apikeys", re.jsonBody(t, map[string]any{
		"id":     "ci-provisioner",
		"name":   "CI IoT Provisioner",
		"tags":   []string{"administrator"},
		"scopes": []string{"auth:write"},
	}), adminHdr)
	wantStatus(t, createRec, http.StatusCreated)
	created := decode[createAPIKeyResponse](t, createRec)
	if created.ID != "ci-provisioner" || !strings.HasPrefix(created.Token, "sq_") || len(created.Token) < 20 {
		t.Fatalf("unexpected created api key: %+v", created)
	}

	// List API keys must NOT expose plaintext token or key_hash.
	listRec := re.do(http.MethodGet, "/api/strangeq/auth/apikeys", nil, adminHdr)
	wantStatus(t, listRec, http.StatusOK)
	if strings.Contains(listRec.Body.String(), created.Token) || strings.Contains(listRec.Body.String(), "key_hash") {
		t.Fatalf("list API keys leaked secret or hash: %s", listRec.Body.String())
	}
	listed := decode[[]strangeQAPIKeyResponse](t, listRec)
	if len(listed) != 1 || listed[0].ID != "ci-provisioner" || listed[0].Revoked {
		t.Fatalf("unexpected API key list: %+v", listed)
	}

	// Use `Authorization: Bearer <token>` to provision a user + ACLs WITHOUT any CSRF token.
	bearerHdr := map[string]string{"Authorization": "Bearer " + created.Token}
	provRec := re.do(http.MethodPut, "/api/strangeq/auth/users/iot-via-key", re.jsonBody(t, map[string]any{
		"password_hash": secretHash(t),
		"topic_acls": []clusterauth.TopicACL{
			{Action: clusterauth.ActionPublish, Permission: clusterauth.PermAllow, Topic: "sensors/${username}/data"},
		},
	}), bearerHdr)
	wantStatus(t, provRec, http.StatusCreated)
	if !re.ra.AuthorizeMQTT("iot-via-key", "c1", clusterauth.ActionPublish, "sensors/iot-via-key/data", 0, false) {
		t.Fatal("user provisioned via Bearer API key should be authorized immediately")
	}

	// Create a read-only API key ("management" tag) and verify it can read /api/whoami
	// but is refused 403 on user provisioning mutations.
	roRec := re.do(http.MethodPost, "/api/strangeq/auth/apikeys", re.jsonBody(t, map[string]any{
		"id":   "ro-key",
		"tags": []string{"management"},
	}), adminHdr)
	wantStatus(t, roRec, http.StatusCreated)
	roCreated := decode[createAPIKeyResponse](t, roRec)
	roHdr := map[string]string{"Authorization": "Bearer " + roCreated.Token}

	wantStatus(t, re.do(http.MethodGet, "/api/whoami", nil, roHdr), http.StatusOK)
	wantStatus(t, re.do(http.MethodPut, "/api/strangeq/auth/users/blocked", re.jsonBody(t, map[string]any{
		"password_hash": secretHash(t),
	}), roHdr), http.StatusForbidden)

	// Revoke the admin API key -> immediate 401 on next Bearer request.
	revokeRec := re.do(http.MethodDelete, "/api/strangeq/auth/apikeys/ci-provisioner", nil, adminHdr)
	wantStatus(t, revokeRec, http.StatusNoContent)

	afterRevoke := re.do(http.MethodPut, "/api/strangeq/auth/users/should-fail", re.jsonBody(t, map[string]any{
		"password_hash": secretHash(t),
	}), bearerHdr)
	wantStatus(t, afterRevoke, http.StatusUnauthorized)
}

func TestAuthHandlers_FallbackTo501WithoutRaftStore(t *testing.T) {
	e := basicEnv(t, true, nil)
	hdr := basicAuthHeader()

	cases := []struct {
		method string
		path   string
		body   []byte
	}{
		{http.MethodPut, "/api/users/bob", []byte(`{"password":"x"}`)},
		{http.MethodDelete, "/api/users/bob", nil},
		{http.MethodPut, "/api/permissions/%2F/bob", []byte(`{"configure":".*","write":".*","read":".*"}`)},
		{http.MethodDelete, "/api/permissions/%2F/bob", nil},
		{http.MethodPut, "/api/topic-permissions/%2F/bob", []byte(`{"write":"a/#"}`)},
		{http.MethodDelete, "/api/topic-permissions/%2F/bob", nil},
		{http.MethodPost, "/api/auth/hash_password", []byte(`{"password":"x"}`)},
		{http.MethodGet, "/api/strangeq/auth/users/bob", nil},
		{http.MethodPut, "/api/strangeq/auth/users/bob", []byte(`{"password":"x"}`)},
		{http.MethodDelete, "/api/strangeq/auth/users/bob", nil},
		{http.MethodGet, "/api/strangeq/auth/users/bob/acls", nil},
		{http.MethodPut, "/api/strangeq/auth/users/bob/acls", []byte(`{"topic_acls":[]}`)},
		{http.MethodDelete, "/api/strangeq/auth/users/bob/acls", nil},
		{http.MethodPost, "/api/strangeq/auth/batch", []byte(`{"upsert":[]}`)},
		{http.MethodGet, "/api/strangeq/auth/apikeys", nil},
		{http.MethodPost, "/api/strangeq/auth/apikeys", []byte(`{"name":"k"}`)},
		{http.MethodDelete, "/api/strangeq/auth/apikeys/k1", nil},
	}
	for _, tc := range cases {
		rec := e.do(tc.method, tc.path, tc.body, hdr)
		if rec.Code != http.StatusNotImplemented {
			t.Fatalf("%s %s = %d, want 501; body=%s", tc.method, tc.path, rec.Code, rec.Body.String())
		}
	}
}

func TestUserUpsert_InvalidatesActiveSessionCookies(t *testing.T) {
	re := newRaftAuthEnv(t)
	adminHdr := basicAuthHeader()
	hash := secretHash(t)
	ctx := context.Background()

	seedAdmin := func(username string) {
		t.Helper()
		if err := re.ra.UpsertUserPrehashed(ctx, clusterauth.UserRecord{
			Username:     username,
			PasswordHash: hash,
			Tags:         []string{"administrator"},
		}); err != nil {
			t.Fatalf("seed %s: %v", username, err)
		}
	}
	loginCookie := func(username, password string) map[string]string {
		t.Helper()
		rec := re.do(http.MethodPost, "/api/strangeq/session",
			re.jsonBody(t, sessionRequest{Username: username, Password: password}), nil)
		wantStatus(t, rec, http.StatusOK)
		for _, c := range rec.Result().Cookies() {
			if c.Name == sessionCookieName {
				return map[string]string{"Cookie": c.String()}
			}
		}
		t.Fatalf("no %s cookie set for %s", sessionCookieName, username)
		return nil
	}

	// 1. PUT /api/users/{name} demoting an administrator invalidates their active session cookie.
	seedAdmin("ops1")
	ops1Cookie := loginCookie("ops1", "secret")
	wantStatus(t, re.do(http.MethodGet, "/api/whoami", nil, ops1Cookie), http.StatusOK)

	wantStatus(t, re.do(http.MethodPut, "/api/users/ops1", re.jsonBody(t, map[string]any{
		"tags": []string{"management"},
	}), adminHdr), http.StatusNoContent)
	wantStatus(t, re.do(http.MethodGet, "/api/whoami", nil, ops1Cookie), http.StatusUnauthorized)

	// 2. PUT /api/strangeq/auth/users/{name} disabling a user invalidates their active session cookie.
	seedAdmin("ops2")
	ops2Cookie := loginCookie("ops2", "secret")
	wantStatus(t, re.do(http.MethodGet, "/api/whoami", nil, ops2Cookie), http.StatusOK)

	wantStatus(t, re.do(http.MethodPut, "/api/strangeq/auth/users/ops2", re.jsonBody(t, map[string]any{
		"tags":     []string{"administrator"},
		"disabled": true,
	}), adminHdr), http.StatusOK)
	wantStatus(t, re.do(http.MethodGet, "/api/whoami", nil, ops2Cookie), http.StatusUnauthorized)

	// 3. POST /api/strangeq/auth/batch upsert disabling/demoting a user invalidates their active session cookie.
	seedAdmin("ops3")
	ops3Cookie := loginCookie("ops3", "secret")
	wantStatus(t, re.do(http.MethodGet, "/api/whoami", nil, ops3Cookie), http.StatusOK)

	wantStatus(t, re.do(http.MethodPost, "/api/strangeq/auth/batch", re.jsonBody(t, map[string]any{
		"upsert": []map[string]any{
			{
				"username": "ops3",
				"tags":     []string{"management"},
				"disabled": true,
			},
		},
	}), adminHdr), http.StatusOK)
	wantStatus(t, re.do(http.MethodGet, "/api/whoami", nil, ops3Cookie), http.StatusUnauthorized)
}

func TestAPIKeys_BearerRejectedOutsideInheritMode(t *testing.T) {
	const rawToken = "sq_mode_isolation_test_token_123456"

	modes := []string{
		config.ManagementAuthenticationBasic,
		config.ManagementAuthenticationNone,
	}
	for _, mode := range modes {
		t.Run(mode, func(t *testing.T) {
			machine := clusterauth.NewMachine(nil)
			sub := &directAuthSubmitter{machine: machine}
			ra := auth.NewRaftAuthenticator(machine, sub)
			if err := ra.CreateAPIKey(context.Background(), "ci-key", "CI", rawToken, []string{"administrator"}, nil, 0); err != nil {
				t.Fatalf("CreateAPIKey: %v", err)
			}

			cfg := baseEnvConfig(t, func(cfg *config.AMQPConfig) {
				cfg.Management.Authentication = mode
				if mode == config.ManagementAuthenticationBasic {
					cfg.Management.Basic.Username = "admin"
					cfg.Management.Basic.PasswordHash = secretHash(t)
					cfg.Management.Basic.Admin = true
				}
			})
			mgmt, err := New(Options{
				Config:        cfg,
				Authenticator: ra,
				Logger:        zap.NewNop(),
			})
			if err != nil {
				t.Fatalf("management.New: %v", err)
			}
			e := &env{t: t, cfg: cfg, mgmt: mgmt}

			rec := e.do(http.MethodGet, "/api/whoami", nil, map[string]string{
				"Authorization": "Bearer " + rawToken,
			})
			wantStatus(t, rec, http.StatusUnauthorized)
		})
	}
}

func TestPutUser_PreservesDisabledAndLoopbackOnlyWhenOmitted(t *testing.T) {
	re := newRaftAuthEnv(t)
	hdr := basicAuthHeader()

	// Create user with loopback_only=true and disabled=true.
	wantStatus(t, re.do(http.MethodPut, "/api/users/locked", re.jsonBody(t, map[string]any{
		"password_hash": secretHash(t),
		"tags":          []string{"management"},
		"loopback_only": true,
		"disabled":      true,
	}), hdr), http.StatusCreated)

	rec := re.ra.Machine().View().Users["locked"]
	if rec == nil || !rec.LoopbackOnly || !rec.Disabled {
		t.Fatalf("initial user = %+v, want loopback_only=true and disabled=true", rec)
	}

	// Update tags only, omitting loopback_only and disabled -> both must be preserved.
	wantStatus(t, re.do(http.MethodPut, "/api/users/locked", re.jsonBody(t, map[string]any{
		"tags": []string{"monitoring"},
	}), hdr), http.StatusNoContent)

	rec = re.ra.Machine().View().Users["locked"]
	if rec == nil || !rec.LoopbackOnly || !rec.Disabled {
		t.Fatalf("after tag-only PUT user = %+v, want loopback_only=true and disabled=true preserved", rec)
	}

	// Explicitly setting false clears both flags.
	wantStatus(t, re.do(http.MethodPut, "/api/users/locked", re.jsonBody(t, map[string]any{
		"tags":          []string{"monitoring"},
		"loopback_only": false,
		"disabled":      false,
	}), hdr), http.StatusNoContent)

	rec = re.ra.Machine().View().Users["locked"]
	if rec == nil || rec.LoopbackOnly || rec.Disabled {
		t.Fatalf("after explicit false PUT user = %+v, want loopback_only=false and disabled=false", rec)
	}
}

func TestStrangeQBatchAuth_CanceledContextAbortsLoop(t *testing.T) {
	re := newRaftAuthEnv(t)
	body := re.jsonBody(t, map[string]any{
		"upsert": []map[string]any{
			{"username": "u1", "password": "plain-password-1"},
			{"username": "u2", "password": "plain-password-2"},
		},
	})

	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	req := httptest.NewRequest(http.MethodPost, "/api/strangeq/auth/batch", bytes.NewReader(body)).WithContext(ctx)
	req.RemoteAddr = "127.0.0.1:43210"
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Authorization", "Basic "+basicToken("admin", "secret"))

	rec := httptest.NewRecorder()
	re.mgmt.Handler().ServeHTTP(rec, req)
	wantStatus(t, rec, http.StatusServiceUnavailable)
	if got := re.submitter.commits.Load(); got != 0 {
		t.Fatalf("raft commits = %d, want 0 after canceled context", got)
	}
}

// TestRabbitMQCompat_PutUserHashingAlgorithm pins RabbitMQ 4.4's handling of
// pre-hashed passwords on PUT /api/users (probed against rabbitmq:4.4.0): the
// stored form is base64(salt ++ H(salt ++ password)), hashing_algorithm picks
// the module (absent = sha256), an unknown module and a non-base64 hash are
// 400, and reads report hashing_algorithm and has_password, never the hash.
func TestRabbitMQCompat_PutUserHashingAlgorithm(t *testing.T) {
	re := newRaftAuthEnv(t)
	hdr := basicAuthHeader()
	const (
		sha512pw5 = "AQIDBIhFvXlQbG+sPpWyw9/h0b71exKoSIb+73U+PsEeSif2X6WEzS9AxlS2NIJ72XZoEATBrTnSD89EJqeN2qmElxs="
		sha256pw  = "JaomrmBikZVcpIt6Oy82ao4HGL30uurnE099mcqm0TSl4qNG"
	)
	put := func(name string, body map[string]any) *httptest.ResponseRecorder {
		return re.do(http.MethodPut, "/api/users/"+name, re.jsonBody(t, body), hdr)
	}

	wantStatus(t, put("s512", map[string]any{"password_hash": sha512pw5, "hashing_algorithm": auth.HashingSHA512, "tags": ""}), http.StatusCreated)
	wantStatus(t, put("sdef", map[string]any{"password_hash": sha256pw, "tags": ""}), http.StatusCreated)
	if _, err := re.ra.Authenticate("s512", "pw5"); err != nil {
		t.Fatalf("sha512 user: %v", err)
	}
	if _, err := re.ra.Authenticate("sdef", "pw"); err != nil {
		t.Fatalf("user with no hashing_algorithm: %v", err)
	}

	bogus := put("bx", map[string]any{"password_hash": sha256pw, "hashing_algorithm": "bogus", "tags": ""})
	wantStatus(t, bogus, http.StatusBadRequest)
	if !strings.Contains(bogus.Body.String(), `["unsupported_hashing_algorithm","bogus"]`) {
		t.Fatalf("bogus algorithm body = %s", bogus.Body.String())
	}
	notB64 := put("by", map[string]any{"password_hash": "not base64!!", "tags": ""})
	wantStatus(t, notB64, http.StatusBadRequest)
	if !strings.Contains(notB64.Body.String(), "not_base64") || strings.Contains(notB64.Body.String(), "not base64!!") {
		t.Fatalf("non-base64 hash body = %s", notB64.Body.String())
	}
	if _, ok := re.ra.Machine().View().Users["bx"]; ok {
		t.Fatal("rejected user was stored")
	}

	get := re.do(http.MethodGet, "/api/users/s512", nil, hdr)
	wantStatus(t, get, http.StatusOK)
	if body := get.Body.String(); !strings.Contains(body, `"hashing_algorithm":"rabbit_password_hashing_sha512"`) ||
		!strings.Contains(body, `"has_password":true`) || strings.Contains(body, `"password_hash"`) {
		t.Fatalf("GET /api/users/s512 = %s", body)
	}
}

// TestRabbitMQCompat_PutUserWithoutPasswordClearsIt: on rabbitmq:4.4.0 a PUT
// /api/users/{name} with neither password nor password_hash on a user who
// has a password leaves him with none (has_password false, login 401), and
// a later password restores it.
func TestRabbitMQCompat_PutUserWithoutPasswordClearsIt(t *testing.T) {
	re := newRaftAuthEnv(t)
	hdr := basicAuthHeader()
	put := func(body map[string]any) *httptest.ResponseRecorder {
		return re.do(http.MethodPut, "/api/users/carol", re.jsonBody(t, body), hdr)
	}
	wantStatus(t, put(map[string]any{"password": "pw1", "tags": "management"}), http.StatusCreated)
	if _, err := re.ra.Authenticate("carol", "pw1"); err != nil {
		t.Fatalf("login before tags-only PUT: %v", err)
	}

	wantStatus(t, put(map[string]any{"tags": "monitoring"}), http.StatusNoContent)
	if _, err := re.ra.Authenticate("carol", "pw1"); err == nil {
		t.Fatal("a PUT with neither password nor password_hash must clear the password")
	}
	get := re.do(http.MethodGet, "/api/users/carol", nil, hdr)
	wantStatus(t, get, http.StatusOK)
	if u := decode[userInfo](t, get); u.HasPassword || len(u.Tags) != 1 || u.Tags[0] != "monitoring" {
		t.Fatalf("after tags-only PUT user = %+v, want has_password false and tags [monitoring]", u)
	}
}

// newRaftAuthBrokerEnv is newRaftAuthEnv with an in-process broker, which
// the definitions endpoints need.
func newRaftAuthBrokerEnv(t *testing.T) *raftAuthEnv {
	t.Helper()
	re := newRaftAuthEnv(t)
	broker := newEnv(t, true, nil)
	mgmt, err := New(Options{Server: broker.srv, Config: re.cfg, Authenticator: re.ra, Logger: zap.NewNop()})
	if err != nil {
		t.Fatalf("management.New: %v", err)
	}
	re.env = &env{t: t, cfg: re.cfg, srv: broker.srv, mgmt: mgmt}
	return re
}

// TestDefinitionsImport_CreatesWorkingUsers pins RabbitMQ 4.4's import of
// users and permissions (probed against rabbitmq:4.4.0): a user is created
// from password_hash and hashing_algorithm (absent = sha256) and logs in;
// permissions are set; an existing user is overwritten but keeps what the
// document cannot express. A rejected hash fails that user without echoing it.
func TestDefinitionsImport_CreatesWorkingUsers(t *testing.T) {
	re := newRaftAuthBrokerEnv(t)
	const (
		sha512pw5 = "AQIDBIhFvXlQbG+sPpWyw9/h0b71exKoSIb+73U+PsEeSif2X6WEzS9AxlS2NIJ72XZoEATBrTnSD89EJqeN2qmElxs="
		sha256pw  = "JaomrmBikZVcpIt6Oy82ao4HGL30uurnE099mcqm0TSl4qNG"
	)
	acls := []clusterauth.TopicACL{{Action: "all", Permission: "allow", Topic: "keep/#"}}
	if err := re.ra.UpsertUser(context.Background(), "old", "oldpw", []string{"management"}, nil, false, nil, acls, false); err != nil {
		t.Fatal(err)
	}

	doc := definitionsImportRequest{
		Users: []map[string]any{
			{"name": "s512", "password_hash": sha512pw5, "hashing_algorithm": auth.HashingSHA512, "tags": []string{"monitoring"}, "limits": map[string]any{}},
			{"name": "sdef", "password_hash": sha256pw, "tags": "management,policymaker"},
			{"name": "old", "password_hash": sha256pw, "tags": []string{}},
			{"name": "bogus", "password_hash": sha256pw, "hashing_algorithm": "bogus"},
			{"name": "nob64", "password_hash": "not base64!!"},
		},
		Permissions: []map[string]any{
			{"user": "s512", "vhost": "/", "configure": "^$", "write": "w.*", "read": ".*"},
			{"user": "sdef", "vhost": "other", "configure": ".*", "write": ".*", "read": ".*"},
		},
	}
	rec := importDefs(t, re.env, "", re.jsonBody(t, doc), nil)
	wantStatus(t, rec, http.StatusOK)
	if strings.Contains(rec.Body.String(), "not base64!!") {
		t.Fatalf("import response echoes a rejected hash: %s", rec.Body.String())
	}
	res := decode[defsImportResponse](t, rec)
	for _, name := range []string{"s512", "sdef", "old"} {
		if !containsName(res, res.Applied, "user", name) {
			t.Fatalf("user %q not applied: %+v", name, res)
		}
	}
	if !containsName(res, res.Applied, "permission", "s512") {
		t.Fatalf("permission not applied: %+v", res)
	}
	wantFailed := map[string]string{"bogus": "unsupported_hashing_algorithm", "nob64": "not_base64"}
	for _, it := range res.Failed {
		if it.Type == "user" && wantFailed[it.Name] == it.Reason {
			delete(wantFailed, it.Name)
		}
	}
	if len(wantFailed) != 0 || !containsName(res, res.Failed, "permission", "sdef") {
		t.Fatalf("failed = %+v, missing %v or the non-root permission", res.Failed, wantFailed)
	}

	for user, pw := range map[string]string{"s512": "pw5", "sdef": "pw", "old": "pw"} {
		if _, err := re.ra.Authenticate(user, pw); err != nil {
			t.Fatalf("imported user %q cannot log in: %v", user, err)
		}
	}
	view := re.ra.Machine().View()
	if got := view.Users["s512"].Permissions["/"]; got != (clusterauth.VHostPerm{Configure: "^$", Write: "w.*", Read: ".*"}) {
		t.Fatalf("s512 permissions = %+v", got)
	}
	if got := view.Users["sdef"].Tags; len(got) != 2 || got[0] != "management" || got[1] != "policymaker" {
		t.Fatalf("sdef tags = %v", got)
	}
	if got := view.Users["old"]; len(got.Tags) != 0 || len(got.TopicACLs) != 1 || got.TopicACLs[0].Topic != "keep/#" {
		t.Fatalf("existing user = %+v, want tags overwritten and topic ACLs kept", got)
	}
	for _, name := range []string{"bogus", "nob64"} {
		if _, ok := view.Users[name]; ok {
			t.Fatalf("rejected user %q was stored", name)
		}
	}
}

// TestDefinitionsImport_RoundTripsUsers: the users and permissions an export
// carries recreate, in an empty store, users who log in with the same
// passwords and hold the same permissions, bcrypt-hashed users included.
func TestDefinitionsImport_RoundTripsUsers(t *testing.T) {
	src := newRaftAuthBrokerEnv(t)
	hdr := basicAuthHeader()
	wantStatus(t, src.do(http.MethodPut, "/api/users/dave", src.jsonBody(t, map[string]any{"password": "davepw", "tags": "management"}), hdr), http.StatusCreated)
	wantStatus(t, src.do(http.MethodPut, "/api/permissions/%2F/dave", src.jsonBody(t, map[string]any{"configure": "", "write": "d.*", "read": ".*"}), hdr), http.StatusCreated)
	export := src.do(http.MethodGet, "/api/definitions", nil, hdr)
	wantStatus(t, export, http.StatusOK)

	// The destination keeps its admin (the importing principal) and loses
	// reader, so reader (bcrypt) and dave (sha256) are created by the import.
	dst := newRaftAuthBrokerEnv(t)
	wantStatus(t, dst.do(http.MethodDelete, "/api/users/reader", nil, hdr), http.StatusNoContent)
	rec := importDefs(t, dst.env, "", export.Body.Bytes(), nil)
	wantStatus(t, rec, http.StatusOK)
	res := decode[defsImportResponse](t, rec)
	if len(res.Failed) != 0 || !containsName(res, res.Applied, "user", "reader") || !containsName(res, res.Applied, "user", "dave") {
		t.Fatalf("round-trip import = %+v", res)
	}
	for user, pw := range map[string]string{"admin": "secret", "reader": "secret", "dave": "davepw"} {
		if _, err := dst.ra.Authenticate(user, pw); err != nil {
			t.Fatalf("round-tripped user %q cannot log in: %v", user, err)
		}
	}
	if got := dst.ra.Machine().View().Users["dave"].Permissions["/"]; got != (clusterauth.VHostPerm{Write: "d.*", Read: ".*"}) {
		t.Fatalf("round-tripped permissions = %+v", got)
	}
}

// TestPlanUsers_RequiresManageUsers: the planner never writes a user or a
// permission for a principal without manage_users.
func TestPlanUsers_RequiresManageUsers(t *testing.T) {
	re := newRaftAuthEnv(t)
	p := &definitionsPayload{
		Users:       []defsUser{{Name: "eve", PasswordHash: "JaomrmBikZVcpIt6Oy82ao4HGL30uurnE099mcqm0TSl4qNG"}},
		Permissions: []defsPermission{{User: "eve", Vhost: "/", Configure: ".*", Write: ".*", Read: ".*"}},
	}
	actions := re.mgmt.planUsers(p, false)
	if len(actions) != 2 {
		t.Fatalf("actions = %+v, want one per entry", actions)
	}
	for _, a := range actions {
		if a.Apply != nil || a.Result != "failed" || a.Reason != "access refused" {
			t.Fatalf("action %+v, want failed with access refused and no apply", a)
		}
	}
}

// TestDefinitionsImport_UsersNeedNoVhostConfigure: users and permissions are
// not vhost resources, so importing them needs manage_users only. An
// administrator whose AMQP configure pattern matches nothing still creates
// them, as in RabbitMQ.
func TestDefinitionsImport_UsersNeedNoVhostConfigure(t *testing.T) {
	re := newRaftAuthBrokerEnv(t)
	if err := re.ra.UpsertUserPrehashed(context.Background(), clusterauth.UserRecord{
		Username:     "ops",
		PasswordHash: secretHash(t),
		Tags:         []string{"administrator"},
		Permissions:  map[string]clusterauth.VHostPerm{"/": {Configure: "^$", Write: "^$", Read: "^$"}},
	}); err != nil {
		t.Fatal(err)
	}
	doc := definitionsImportRequest{
		Users:       []map[string]any{{"name": "frank", "password_hash": "JaomrmBikZVcpIt6Oy82ao4HGL30uurnE099mcqm0TSl4qNG"}},
		Permissions: []map[string]any{{"user": "frank", "vhost": "/", "configure": "", "write": "", "read": ".*"}},
	}
	rec := importDefs(t, re.env, "", re.jsonBody(t, doc), map[string]string{"Authorization": "Basic " + basicToken("ops", "secret")})
	wantStatus(t, rec, http.StatusOK)
	res := decode[defsImportResponse](t, rec)
	if len(res.Failed) != 0 || !containsName(res, res.Applied, "user", "frank") || !containsName(res, res.Applied, "permission", "frank") {
		t.Fatalf("import by an administrator without configure = %+v", res)
	}
	if _, err := re.ra.Authenticate("frank", "pw"); err != nil {
		t.Fatalf("imported user cannot log in: %v", err)
	}
}
