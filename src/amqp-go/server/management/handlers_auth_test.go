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
	"golang.org/x/crypto/bcrypt"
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

// setTestRoute replaces an existing matching route (same method + pattern) or
// appends a new one so handlers_auth_test exercises the full middleware stack
// both before and after routes.go wires the handlers.
func setTestRoute(rt *router, method, pattern string, h func(http.ResponseWriter, *http.Request)) {
	segs := splitPath(pattern)
	for _, r := range rt.routes {
		if r.method == method && r.pattern == pattern {
			r.handler = h
			return
		}
	}
	rt.routes = append(rt.routes, &route{
		method:  method,
		pattern: pattern,
		segs:    segs,
		handler: h,
	})
}

func wireAuthRoutesForTest(s *Server) {
	rt := s.router
	// RabbitMQ-compatible runtime user & permission CRUD
	setTestRoute(rt, http.MethodPut, "/api/users/{name}", s.hPutUser)
	setTestRoute(rt, http.MethodDelete, "/api/users/{name}", s.hDeleteUser)
	setTestRoute(rt, http.MethodPut, "/api/permissions/{vhost}/{user}", s.hPutPermission)
	setTestRoute(rt, http.MethodDelete, "/api/permissions/{vhost}/{user}", s.hDeletePermission)
	setTestRoute(rt, http.MethodPut, "/api/topic-permissions/{vhost}/{user}", s.hPutTopicPermission)
	setTestRoute(rt, http.MethodDelete, "/api/topic-permissions/{vhost}/{user}", s.hDeleteTopicPermission)
	setTestRoute(rt, http.MethodPost, "/api/auth/hash_password", s.hHashPassword)

	// StrangeQ Unified / EMQX-style IoT Provisioning API
	setTestRoute(rt, http.MethodGet, "/api/strangeq/auth/users/{name}", s.hStrangeQGetUser)
	setTestRoute(rt, http.MethodPut, "/api/strangeq/auth/users/{name}", s.hStrangeQPutUser)
	setTestRoute(rt, http.MethodDelete, "/api/strangeq/auth/users/{name}", s.hStrangeQDeleteUser)
	setTestRoute(rt, http.MethodGet, "/api/strangeq/auth/users/{name}/acls", s.hStrangeQGetUserACLs)
	setTestRoute(rt, http.MethodPut, "/api/strangeq/auth/users/{name}/acls", s.hStrangeQPutUserACLs)
	setTestRoute(rt, http.MethodDelete, "/api/strangeq/auth/users/{name}/acls", s.hStrangeQDeleteUserACLs)
	setTestRoute(rt, http.MethodPost, "/api/strangeq/auth/batch", s.hStrangeQBatchAuth)
	setTestRoute(rt, http.MethodGet, "/api/strangeq/auth/apikeys", s.hStrangeQListAPIKeys)
	setTestRoute(rt, http.MethodPost, "/api/strangeq/auth/apikeys", s.hStrangeQCreateAPIKey)
	setTestRoute(rt, http.MethodDelete, "/api/strangeq/auth/apikeys/{id}", s.hStrangeQRevokeAPIKey)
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
	wireAuthRoutesForTest(mgmt)

	return &raftAuthEnv{
		env:       &env{t: t, cfg: cfg, mgmt: mgmt},
		ra:        ra,
		submitter: sub,
	}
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
	if hashed.Algorithm != "bcrypt" || bcrypt.CompareHashAndPassword([]byte(hashed.PasswordHash), []byte("rabbit-password")) != nil {
		t.Fatalf("invalid bcrypt hash returned: %+v", hashed)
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

	// Re-PUT /api/users/alice updating tags preserves existing password & permissions.
	updateUser := re.do(http.MethodPut, "/api/users/alice", re.jsonBody(t, map[string]any{
		"tags": []string{"policymaker"},
	}), hdr)
	wantStatus(t, updateUser, http.StatusNoContent)
	if _, err := re.ra.Authenticate("alice", "rabbit-password"); err != nil {
		t.Fatalf("password should be preserved on tag update: %v", err)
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
	wireAuthRoutesForTest(e.mgmt)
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
