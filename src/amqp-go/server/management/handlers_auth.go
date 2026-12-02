package management

import (
	"bytes"
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"io"
	"maps"
	"net/http"
	"slices"
	"strings"
	"time"

	"github.com/maxpert/amqp-go/auth"
	"github.com/maxpert/amqp-go/internal/clusterauth"
)

// AuthStore is the dynamic, Raft-backed authentication and authorization store
// consumed by the runtime provisioning endpoints. *auth.RaftAuthenticator
// satisfies this interface. When Options.Authenticator does not implement
// AuthStore (for example, static FileAuthenticator or disabled auth), runtime
// provisioning endpoints fall back cleanly to 501 Not Implemented.
type AuthStore interface {
	Machine() *clusterauth.Machine
	Epoch() uint64
	UpsertUser(ctx context.Context, username, password string, tags, groups []string, loopbackOnly bool, perms map[string]clusterauth.VHostPerm, acls []clusterauth.TopicACL, disabled bool) error
	UpsertUserPrehashed(ctx context.Context, rec clusterauth.UserRecord) error
	DeleteUser(ctx context.Context, username string) error
	SetPermissions(ctx context.Context, username, vhost string, perm clusterauth.VHostPerm) error
	DeletePermissions(ctx context.Context, username, vhost string) error
	SetTopicACLs(ctx context.Context, username string, acls []clusterauth.TopicACL) error
	DeleteTopicACLs(ctx context.Context, username string) error
	BatchUpsert(ctx context.Context, users []clusterauth.UserRecord) error
	CreateAPIKey(ctx context.Context, id, name, rawToken string, tags, scopes []string, expiresAtUnixNS int64) error
	RevokeAPIKey(ctx context.Context, id string) error
}

// authStore returns the dynamic AuthStore if Options.Authenticator implements
// it, or nil when only static/no auth is configured.
func (s *Server) authStore() AuthStore {
	if s.opts.Authenticator == nil {
		return nil
	}
	store, _ := s.opts.Authenticator.(AuthStore)
	return store
}

// requireAuthStore enforces capManageUsers and verifies a dynamic AuthStore is
// configured. When action/kind/target are non-empty, capability denials are
// recorded in the audit log.
func (s *Server) requireAuthStore(w http.ResponseWriter, r *http.Request, subsystem, kind, target, action string) (AuthStore, bool) {
	if aerr := s.requireCapability(principalFrom(r), capManageUsers); aerr != nil {
		if action != "" {
			s.auditMutation(r, kind, target, action, aerr.status)
		}
		s.writeAPIError(w, r, aerr)
		return nil, false
	}
	store := s.authStore()
	if store == nil {
		s.writeAPIError(w, r, errNotImpl(subsystem+" is not implemented: StrangeQ has no dynamic runtime auth store configured"))
		return nil, false
	}
	return store, true
}

// decodeJSONBody reads a bounded request body and decodes a single JSON value,
// rejecting empty payloads and trailing non-whitespace bytes.
func (s *Server) decodeJSONBody(r *http.Request, limit int, dst any) *apiError {
	body, aerr := s.readBodyLimited(r, limit)
	if aerr != nil {
		return aerr
	}
	if len(bytes.TrimSpace(body)) == 0 {
		return errBad("request body is required")
	}
	dec := json.NewDecoder(bytes.NewReader(body))
	if err := dec.Decode(dst); err != nil {
		return errBad("invalid JSON body: " + err.Error())
	}
	var extra any
	if err := dec.Decode(&extra); err != io.EOF {
		return errBad("trailing data after JSON body")
	}
	return nil
}

// mapAuthStoreError translates errors returned by AuthStore/clusterauth into
// structured HTTP API errors without leaking internal Raft transport details.
func mapAuthStoreError(err error) *apiError {
	if err == nil {
		return nil
	}
	if errors.Is(err, context.DeadlineExceeded) || errors.Is(err, context.Canceled) {
		return errUnavailableMsg("auth store commit timed out")
	}
	msg := err.Error()
	lower := strings.ToLower(msg)
	switch {
	case strings.Contains(lower, "not found"):
		return errNotFoundMsg(msg)
	case strings.Contains(lower, "already registered"):
		return apiErr(http.StatusConflict, errConflict, msg)
	case strings.Contains(lower, "submitter is not configured"):
		return errUnavailableMsg("auth store is read-only on this node")
	case strings.HasPrefix(msg, "clusterauth:"), strings.HasPrefix(msg, "auth:"):
		return errBad(msg)
	default:
		return errUnavailableMsg("auth store commit failed")
	}
}

// flexibleTags accepts either a JSON array of strings (["administrator"]) or
// RabbitMQ's comma-separated string ("administrator,monitoring").
type flexibleTags []string

func (t *flexibleTags) UnmarshalJSON(data []byte) error {
	trimmed := bytes.TrimSpace(data)
	if len(trimmed) == 0 || bytes.Equal(trimmed, []byte("null")) {
		*t = nil
		return nil
	}
	if trimmed[0] == '"' {
		var s string
		if err := json.Unmarshal(trimmed, &s); err != nil {
			return err
		}
		if strings.TrimSpace(s) == "" {
			*t = []string{}
			return nil
		}
		parts := strings.Split(s, ",")
		out := make([]string, 0, len(parts))
		for _, p := range parts {
			if p = strings.TrimSpace(p); p != "" {
				out = append(out, p)
			}
		}
		*t = out
		return nil
	}
	var list []string
	if err := json.Unmarshal(trimmed, &list); err != nil {
		return err
	}
	out := make([]string, 0, len(list))
	for _, p := range list {
		if p = strings.TrimSpace(p); p != "" {
			out = append(out, p)
		}
	}
	*t = out
	return nil
}

// --- RabbitMQ-compatible runtime user & permission CRUD ---

type putUserRequest struct {
	Password     string                           `json:"password"`
	PasswordHash string                           `json:"password_hash"`
	HashingAlg   string                           `json:"hashing_algorithm"`
	Tags         flexibleTags                     `json:"tags"`
	Groups       []string                         `json:"groups"`
	LoopbackOnly *bool                            `json:"loopback_only"`
	Disabled     *bool                            `json:"disabled"`
	Permissions  map[string]clusterauth.VHostPerm `json:"permissions"`
	TopicACLs    []clusterauth.TopicACL           `json:"topic_acls"`
}

// hPutUser implements PUT /api/users/{name}.
// Accepts password or password_hash, tags (array or RabbitMQ CSV string),
// loopback_only, and optional inline permissions / topic_acls.
func (s *Server) hPutUser(w http.ResponseWriter, r *http.Request) {
	name := pathValue(endpointLabel(r), r.URL.EscapedPath(), "name")
	if name == "" {
		s.writeAPIError(w, r, errBad("username is required"))
		return
	}
	store, ok := s.requireAuthStore(w, r, "runtime user management", "user", name, "upsert")
	if !ok {
		return
	}
	var req putUserRequest
	if aerr := s.decodeJSONBody(r, s.mcfg.Limits.MaxBodyBytes, &req); aerr != nil {
		s.auditMutation(r, "user", name, "upsert", aerr.status)
		s.writeAPIError(w, r, aerr)
		return
	}
	if req.Password != "" && req.PasswordHash != "" {
		aerr := errBad("cannot specify both password and password_hash")
		s.auditMutation(r, "user", name, "upsert", aerr.status)
		s.writeAPIError(w, r, aerr)
		return
	}

	view := store.Machine().View()
	existing, existed := view.Users[name]

	perms := req.Permissions
	if perms == nil && existed && existing.Permissions != nil {
		perms = maps.Clone(existing.Permissions)
	}
	acls := req.TopicACLs
	if acls == nil && existed {
		acls = slices.Clone(existing.TopicACLs)
	}
	groups := req.Groups
	if groups == nil && existed {
		groups = slices.Clone(existing.Groups)
	}
	loopbackOnly := false
	if req.LoopbackOnly != nil {
		loopbackOnly = *req.LoopbackOnly
	} else if existed {
		loopbackOnly = existing.LoopbackOnly
	}
	disabled := false
	if req.Disabled != nil {
		disabled = *req.Disabled
	} else if existed {
		disabled = existing.Disabled
	}

	var err error
	if req.Password != "" {
		err = store.UpsertUser(r.Context(), name, req.Password, req.Tags, groups, loopbackOnly, perms, acls, disabled)
	} else {
		// RabbitMQ: neither password nor password_hash leaves the user with
		// no password, even when he had one (rabbit_mgmt_wm_user put_user).
		algorithm, hash, aerr := prehashedPassword(req.HashingAlg, req.PasswordHash, nil)
		if aerr != nil {
			s.auditMutation(r, "user", name, "upsert", aerr.status)
			s.writeAPIError(w, r, aerr)
			return
		}
		err = store.UpsertUserPrehashed(r.Context(), clusterauth.UserRecord{
			Username:         name,
			PasswordHash:     hash,
			HashingAlgorithm: algorithm,
			Tags:             req.Tags,
			Groups:           groups,
			LoopbackOnly:     loopbackOnly,
			Permissions:      perms,
			TopicACLs:        acls,
			Disabled:         disabled,
		})
	}
	if err != nil {
		aerr := mapAuthStoreError(err)
		s.auditMutation(r, "user", name, "upsert", aerr.status)
		s.writeAPIError(w, r, aerr)
		return
	}

	s.InvalidateUserSessions(name)

	status := http.StatusNoContent
	if !existed {
		status = http.StatusCreated
	}
	s.auditMutation(r, "user", name, "upsert", status)
	w.WriteHeader(status)
}

// hDeleteUser implements DELETE /api/users/{name}.
func (s *Server) hDeleteUser(w http.ResponseWriter, r *http.Request) {
	name := pathValue(endpointLabel(r), r.URL.EscapedPath(), "name")
	if name == "" {
		s.writeAPIError(w, r, errBad("username is required"))
		return
	}
	store, ok := s.requireAuthStore(w, r, "runtime user management", "user", name, "delete")
	if !ok {
		return
	}
	if aerr := s.auditDestructive(r, "user", name, "delete", http.StatusNoContent); aerr != nil {
		s.writeAPIError(w, r, aerr)
		return
	}
	if err := store.DeleteUser(r.Context(), name); err != nil {
		aerr := mapAuthStoreError(err)
		s.auditMutation(r, "user", name, "delete", aerr.status)
		s.writeAPIError(w, r, aerr)
		return
	}
	s.InvalidateUserSessions(name)
	w.WriteHeader(http.StatusNoContent)
}

type putPermissionRequest struct {
	Configure string `json:"configure"`
	Write     string `json:"write"`
	Read      string `json:"read"`
}

// hPutPermission implements PUT /api/permissions/{vhost}/{user}.
func (s *Server) hPutPermission(w http.ResponseWriter, r *http.Request) {
	vhost, aerr := vhostParam(r)
	if aerr != nil {
		s.writeAPIError(w, r, aerr)
		return
	}
	user := pathValue(endpointLabel(r), r.URL.EscapedPath(), "user")
	if user == "" {
		s.writeAPIError(w, r, errBad("user is required"))
		return
	}
	target := user + "@" + vhost
	store, ok := s.requireAuthStore(w, r, "runtime permission management", "permission", target, "set")
	if !ok {
		return
	}
	var req putPermissionRequest
	if aerr := s.decodeJSONBody(r, s.mcfg.Limits.MaxBodyBytes, &req); aerr != nil {
		s.auditMutation(r, "permission", target, "set", aerr.status)
		s.writeAPIError(w, r, aerr)
		return
	}
	existed := false
	if rec, ok := store.Machine().View().Users[user]; ok {
		_, existed = rec.Permissions[vhost]
	}
	if err := store.SetPermissions(r.Context(), user, vhost, clusterauth.VHostPerm{
		Configure: req.Configure,
		Write:     req.Write,
		Read:      req.Read,
	}); err != nil {
		aerr := mapAuthStoreError(err)
		s.auditMutation(r, "permission", target, "set", aerr.status)
		s.writeAPIError(w, r, aerr)
		return
	}
	s.InvalidateUserSessions(user)
	status := http.StatusNoContent
	if !existed {
		status = http.StatusCreated
	}
	s.auditMutation(r, "permission", target, "set", status)
	w.WriteHeader(status)
}

// hDeletePermission implements DELETE /api/permissions/{vhost}/{user}.
func (s *Server) hDeletePermission(w http.ResponseWriter, r *http.Request) {
	vhost, aerr := vhostParam(r)
	if aerr != nil {
		s.writeAPIError(w, r, aerr)
		return
	}
	user := pathValue(endpointLabel(r), r.URL.EscapedPath(), "user")
	if user == "" {
		s.writeAPIError(w, r, errBad("user is required"))
		return
	}
	target := user + "@" + vhost
	store, ok := s.requireAuthStore(w, r, "runtime permission management", "permission", target, "delete")
	if !ok {
		return
	}
	if aerr := s.auditDestructive(r, "permission", target, "delete", http.StatusNoContent); aerr != nil {
		s.writeAPIError(w, r, aerr)
		return
	}
	if err := store.DeletePermissions(r.Context(), user, vhost); err != nil {
		aerr := mapAuthStoreError(err)
		s.auditMutation(r, "permission", target, "delete", aerr.status)
		s.writeAPIError(w, r, aerr)
		return
	}
	s.InvalidateUserSessions(user)
	w.WriteHeader(http.StatusNoContent)
}

type putTopicPermissionRequest struct {
	Exchange  string                 `json:"exchange"`
	Write     string                 `json:"write"`
	Read      string                 `json:"read"`
	TopicACLs []clusterauth.TopicACL `json:"topic_acls"`
}

// topicACLsFromWriteRead is RabbitMQ's write/read topic permission as ordered
// allow ACLs: write is publish, read is subscribe. An empty filter adds none.
func topicACLsFromWriteRead(write, read string) []clusterauth.TopicACL {
	var acls []clusterauth.TopicACL
	if write != "" {
		acls = append(acls, clusterauth.TopicACL{Action: clusterauth.ActionPublish, Permission: clusterauth.PermAllow, Topic: write})
	}
	if read != "" {
		acls = append(acls, clusterauth.TopicACL{Action: clusterauth.ActionSubscribe, Permission: clusterauth.PermAllow, Topic: read})
	}
	return acls
}

// hPutTopicPermission implements PUT /api/topic-permissions/{vhost}/{user}.
// Accepts either StrangeQ ordered topic_acls or RabbitMQ-style write/read topic
// filters and commits them to the user's Raft-replicated topic ACLs.
func (s *Server) hPutTopicPermission(w http.ResponseWriter, r *http.Request) {
	vhost, aerr := vhostParam(r)
	if aerr != nil {
		s.writeAPIError(w, r, aerr)
		return
	}
	user := pathValue(endpointLabel(r), r.URL.EscapedPath(), "user")
	if user == "" {
		s.writeAPIError(w, r, errBad("user is required"))
		return
	}
	target := user + "@" + vhost
	store, ok := s.requireAuthStore(w, r, "runtime topic permission management", "topic_permission", target, "set")
	if !ok {
		return
	}
	var req putTopicPermissionRequest
	if aerr := s.decodeJSONBody(r, s.mcfg.Limits.MaxBodyBytes, &req); aerr != nil {
		s.auditMutation(r, "topic_permission", target, "set", aerr.status)
		s.writeAPIError(w, r, aerr)
		return
	}

	acls := req.TopicACLs
	if acls == nil {
		acls = topicACLsFromWriteRead(req.Write, req.Read)
		if len(acls) == 0 {
			aerr := errBad("topic_acls or write/read topic filter is required")
			s.auditMutation(r, "topic_permission", target, "set", aerr.status)
			s.writeAPIError(w, r, aerr)
			return
		}
	}

	if err := store.SetTopicACLs(r.Context(), user, acls); err != nil {
		aerr := mapAuthStoreError(err)
		s.auditMutation(r, "topic_permission", target, "set", aerr.status)
		s.writeAPIError(w, r, aerr)
		return
	}
	s.auditMutation(r, "topic_permission", target, "set", http.StatusNoContent)
	w.WriteHeader(http.StatusNoContent)
}

// hDeleteTopicPermission implements DELETE /api/topic-permissions/{vhost}/{user}.
func (s *Server) hDeleteTopicPermission(w http.ResponseWriter, r *http.Request) {
	vhost, aerr := vhostParam(r)
	if aerr != nil {
		s.writeAPIError(w, r, aerr)
		return
	}
	user := pathValue(endpointLabel(r), r.URL.EscapedPath(), "user")
	if user == "" {
		s.writeAPIError(w, r, errBad("user is required"))
		return
	}
	target := user + "@" + vhost
	store, ok := s.requireAuthStore(w, r, "runtime topic permission management", "topic_permission", target, "delete")
	if !ok {
		return
	}
	if aerr := s.auditDestructive(r, "topic_permission", target, "delete", http.StatusNoContent); aerr != nil {
		s.writeAPIError(w, r, aerr)
		return
	}
	if err := store.DeleteTopicACLs(r.Context(), user); err != nil {
		aerr := mapAuthStoreError(err)
		s.auditMutation(r, "topic_permission", target, "delete", aerr.status)
		s.writeAPIError(w, r, aerr)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

type hashPasswordRequest struct {
	Password string `json:"password"`
}

type hashPasswordResponse struct {
	PasswordHash string `json:"password_hash"`
	Algorithm    string `json:"algorithm"`
}

// hHashPassword implements POST /api/auth/hash_password.
// Returns a salted hash in the default algorithm, in RabbitMQ's stored form,
// suitable for pre-hashed user provisioning.
func (s *Server) hHashPassword(w http.ResponseWriter, r *http.Request) {
	if _, ok := s.requireAuthStore(w, r, "password hashing", "auth", "hash_password", "hash_password"); !ok {
		return
	}
	var req hashPasswordRequest
	if aerr := s.decodeJSONBody(r, 64<<10, &req); aerr != nil {
		s.writeAPIError(w, r, aerr)
		return
	}
	if req.Password == "" {
		s.writeAPIError(w, r, errBad("password is required"))
		return
	}
	algorithm, hash, err := auth.HashPassword(req.Password)
	if err != nil {
		s.writeAPIError(w, r, errBad("could not hash password: "+err.Error()))
		return
	}
	s.auditMutation(r, "auth", "hash_password", "hash_password", http.StatusOK)
	s.writeJSON(w, r, http.StatusOK, hashPasswordResponse{
		PasswordHash: hash,
		Algorithm:    algorithm,
	})
}

// --- StrangeQ Unified / EMQX-style IoT Provisioning API ---

type strangeQUserResponse struct {
	Username     string                           `json:"username"`
	Tags         []string                         `json:"tags"`
	Groups       []string                         `json:"groups"`
	LoopbackOnly bool                             `json:"loopback_only"`
	Disabled     bool                             `json:"disabled"`
	HasPassword  bool                             `json:"has_password"`
	Permissions  map[string]clusterauth.VHostPerm `json:"permissions"`
	TopicACLs    []clusterauth.TopicACL           `json:"topic_acls"`
	Epoch        uint64                           `json:"epoch"`
}

func strangeQUserFromRecord(rec *clusterauth.UserRecord, epoch uint64) strangeQUserResponse {
	tags := slices.Clone(rec.Tags)
	if tags == nil {
		tags = []string{}
	}
	groups := slices.Clone(rec.Groups)
	if groups == nil {
		groups = []string{}
	}
	perms := make(map[string]clusterauth.VHostPerm, len(rec.Permissions))
	for k, v := range rec.Permissions {
		perms[k] = v
	}
	acls := make([]clusterauth.TopicACL, len(rec.TopicACLs))
	for i, a := range rec.TopicACLs {
		cp := a
		cp.QoS = slices.Clone(a.QoS)
		if a.Retain != nil {
			v := *a.Retain
			cp.Retain = &v
		}
		acls[i] = cp
	}
	return strangeQUserResponse{
		Username:     rec.Username,
		Tags:         tags,
		Groups:       groups,
		LoopbackOnly: rec.LoopbackOnly,
		Disabled:     rec.Disabled,
		HasPassword:  rec.PasswordHash != "",
		Permissions:  perms,
		TopicACLs:    acls,
		Epoch:        epoch,
	}
}

// hStrangeQGetUser implements GET /api/strangeq/auth/users/{name}.
// Returns user metadata, AMQP vhost permissions, and ordered MQTT topic ACLs.
// Password hashes are never exposed.
func (s *Server) hStrangeQGetUser(w http.ResponseWriter, r *http.Request) {
	store, ok := s.requireAuthStore(w, r, "unified auth API", "", "", "")
	if !ok {
		return
	}
	name := pathValue(endpointLabel(r), r.URL.EscapedPath(), "name")
	if name == "" {
		s.writeAPIError(w, r, errBad("username is required"))
		return
	}
	view := store.Machine().View()
	rec, exists := view.Users[name]
	if !exists {
		s.writeAPIError(w, r, errNotFoundMsg("unknown user"))
		return
	}
	s.writeJSON(w, r, http.StatusOK, strangeQUserFromRecord(rec, view.Epoch))
}

// hStrangeQPutUser implements PUT /api/strangeq/auth/users/{name}.
// Atomically upserts user credentials, AMQP permissions, and inline MQTT
// topic_acls in a single Raft commit.
func (s *Server) hStrangeQPutUser(w http.ResponseWriter, r *http.Request) {
	name := pathValue(endpointLabel(r), r.URL.EscapedPath(), "name")
	if name == "" {
		s.writeAPIError(w, r, errBad("username is required"))
		return
	}
	store, ok := s.requireAuthStore(w, r, "unified auth API", "user", name, "upsert")
	if !ok {
		return
	}
	var req putUserRequest
	if aerr := s.decodeJSONBody(r, s.mcfg.Limits.MaxBodyBytes, &req); aerr != nil {
		s.auditMutation(r, "user", name, "upsert", aerr.status)
		s.writeAPIError(w, r, aerr)
		return
	}
	if req.Password != "" && req.PasswordHash != "" {
		aerr := errBad("cannot specify both password and password_hash")
		s.auditMutation(r, "user", name, "upsert", aerr.status)
		s.writeAPIError(w, r, aerr)
		return
	}

	view := store.Machine().View()
	existing, existed := view.Users[name]

	loopbackOnly := req.LoopbackOnly != nil && *req.LoopbackOnly
	disabled := req.Disabled != nil && *req.Disabled

	var err error
	if req.Password != "" {
		err = store.UpsertUser(r.Context(), name, req.Password, req.Tags, req.Groups, loopbackOnly, req.Permissions, req.TopicACLs, disabled)
	} else {
		algorithm, hash, aerr := prehashedPassword(req.HashingAlg, req.PasswordHash, existing)
		if aerr != nil {
			s.auditMutation(r, "user", name, "upsert", aerr.status)
			s.writeAPIError(w, r, aerr)
			return
		}
		err = store.UpsertUserPrehashed(r.Context(), clusterauth.UserRecord{
			Username:         name,
			PasswordHash:     hash,
			HashingAlgorithm: algorithm,
			Tags:             req.Tags,
			Groups:           req.Groups,
			LoopbackOnly:     loopbackOnly,
			Permissions:      req.Permissions,
			TopicACLs:        req.TopicACLs,
			Disabled:         disabled,
		})
	}
	if err != nil {
		aerr := mapAuthStoreError(err)
		s.auditMutation(r, "user", name, "upsert", aerr.status)
		s.writeAPIError(w, r, aerr)
		return
	}

	s.InvalidateUserSessions(name)

	status := http.StatusOK
	if !existed {
		status = http.StatusCreated
	}
	s.auditMutation(r, "user", name, "upsert", status)

	nextView := store.Machine().View()
	rec, exists := nextView.Users[name]
	if !exists {
		w.WriteHeader(status)
		return
	}
	s.writeJSON(w, r, status, strangeQUserFromRecord(rec, nextView.Epoch))
}

// hStrangeQDeleteUser implements DELETE /api/strangeq/auth/users/{name}.
func (s *Server) hStrangeQDeleteUser(w http.ResponseWriter, r *http.Request) {
	s.hDeleteUser(w, r)
}

type strangeQUserACLsResponse struct {
	Username  string                 `json:"username"`
	TopicACLs []clusterauth.TopicACL `json:"topic_acls"`
	Epoch     uint64                 `json:"epoch"`
}

// hStrangeQGetUserACLs implements GET /api/strangeq/auth/users/{name}/acls.
func (s *Server) hStrangeQGetUserACLs(w http.ResponseWriter, r *http.Request) {
	store, ok := s.requireAuthStore(w, r, "unified auth API", "", "", "")
	if !ok {
		return
	}
	name := pathValue(endpointLabel(r), r.URL.EscapedPath(), "name")
	if name == "" {
		s.writeAPIError(w, r, errBad("username is required"))
		return
	}
	view := store.Machine().View()
	rec, exists := view.Users[name]
	if !exists {
		s.writeAPIError(w, r, errNotFoundMsg("unknown user"))
		return
	}
	u := strangeQUserFromRecord(rec, view.Epoch)
	s.writeJSON(w, r, http.StatusOK, strangeQUserACLsResponse{
		Username:  u.Username,
		TopicACLs: u.TopicACLs,
		Epoch:     view.Epoch,
	})
}

// hStrangeQPutUserACLs implements PUT /api/strangeq/auth/users/{name}/acls.
// Accepts {"topic_acls": [...]}, {"acls": [...]}, or a JSON array [...].
func (s *Server) hStrangeQPutUserACLs(w http.ResponseWriter, r *http.Request) {
	name := pathValue(endpointLabel(r), r.URL.EscapedPath(), "name")
	if name == "" {
		s.writeAPIError(w, r, errBad("username is required"))
		return
	}
	store, ok := s.requireAuthStore(w, r, "unified auth API", "topic_acls", name, "set")
	if !ok {
		return
	}
	body, aerr := s.readBodyLimited(r, s.mcfg.Limits.MaxBodyBytes)
	if aerr != nil {
		s.auditMutation(r, "topic_acls", name, "set", aerr.status)
		s.writeAPIError(w, r, aerr)
		return
	}
	trimmed := bytes.TrimSpace(body)
	if len(trimmed) == 0 {
		aerr := errBad("request body is required")
		s.auditMutation(r, "topic_acls", name, "set", aerr.status)
		s.writeAPIError(w, r, aerr)
		return
	}

	var acls []clusterauth.TopicACL
	if trimmed[0] == '[' {
		if err := decodeStrictJSONBody(trimmed, &acls); err != nil {
			aerr := errBad("invalid JSON body: " + err.Error())
			s.auditMutation(r, "topic_acls", name, "set", aerr.status)
			s.writeAPIError(w, r, aerr)
			return
		}
	} else {
		var envelope struct {
			TopicACLs []clusterauth.TopicACL `json:"topic_acls"`
			ACLs      []clusterauth.TopicACL `json:"acls"`
		}
		if err := decodeStrictJSONBody(trimmed, &envelope); err != nil {
			aerr := errBad("invalid JSON body: " + err.Error())
			s.auditMutation(r, "topic_acls", name, "set", aerr.status)
			s.writeAPIError(w, r, aerr)
			return
		}
		switch {
		case envelope.TopicACLs != nil:
			acls = envelope.TopicACLs
		case envelope.ACLs != nil:
			acls = envelope.ACLs
		default:
			aerr := errBad("request body must include topic_acls")
			s.auditMutation(r, "topic_acls", name, "set", aerr.status)
			s.writeAPIError(w, r, aerr)
			return
		}
	}

	if err := store.SetTopicACLs(r.Context(), name, acls); err != nil {
		aerr := mapAuthStoreError(err)
		s.auditMutation(r, "topic_acls", name, "set", aerr.status)
		s.writeAPIError(w, r, aerr)
		return
	}
	s.auditMutation(r, "topic_acls", name, "set", http.StatusOK)

	view := store.Machine().View()
	out := []clusterauth.TopicACL{}
	if rec, exists := view.Users[name]; exists {
		out = strangeQUserFromRecord(rec, view.Epoch).TopicACLs
	}
	s.writeJSON(w, r, http.StatusOK, strangeQUserACLsResponse{
		Username:  name,
		TopicACLs: out,
		Epoch:     view.Epoch,
	})
}

// hStrangeQDeleteUserACLs implements DELETE /api/strangeq/auth/users/{name}/acls.
func (s *Server) hStrangeQDeleteUserACLs(w http.ResponseWriter, r *http.Request) {
	name := pathValue(endpointLabel(r), r.URL.EscapedPath(), "name")
	if name == "" {
		s.writeAPIError(w, r, errBad("username is required"))
		return
	}
	store, ok := s.requireAuthStore(w, r, "unified auth API", "topic_acls", name, "delete")
	if !ok {
		return
	}
	if aerr := s.auditDestructive(r, "topic_acls", name, "delete", http.StatusNoContent); aerr != nil {
		s.writeAPIError(w, r, aerr)
		return
	}
	if err := store.DeleteTopicACLs(r.Context(), name); err != nil {
		aerr := mapAuthStoreError(err)
		s.auditMutation(r, "topic_acls", name, "delete", aerr.status)
		s.writeAPIError(w, r, aerr)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

type strangeQBatchUserItem struct {
	Username     string                           `json:"username"`
	Password     string                           `json:"password"`
	PasswordHash string                           `json:"password_hash"`
	HashingAlg   string                           `json:"hashing_algorithm"`
	Tags         flexibleTags                     `json:"tags"`
	Groups       []string                         `json:"groups"`
	LoopbackOnly bool                             `json:"loopback_only"`
	Disabled     bool                             `json:"disabled"`
	Permissions  map[string]clusterauth.VHostPerm `json:"permissions"`
	TopicACLs    []clusterauth.TopicACL           `json:"topic_acls"`
}

type strangeQBatchRequest struct {
	Upsert []strangeQBatchUserItem `json:"upsert"`
	Delete []string                `json:"delete"`
}

type strangeQBatchResponse struct {
	Upserted int    `json:"upserted"`
	Deleted  int    `json:"deleted"`
	Epoch    uint64 `json:"epoch"`
}

// hStrangeQBatchAuth implements POST /api/strangeq/auth/batch.
// Bulk upserts and/or deletes up to clusterauth.MaxBatchUpsert (1,000) users
// and their inline AMQP permissions / MQTT topic ACLs. All upserts are committed
// atomically in a single Raft entry.
func (s *Server) hStrangeQBatchAuth(w http.ResponseWriter, r *http.Request) {
	store, ok := s.requireAuthStore(w, r, "unified auth batch API", "auth_batch", "batch", "batch")
	if !ok {
		return
	}
	limit := s.preRoutingBodyLimit()
	if limit <= 0 || limit < clusterauth.MaxCommandBytes {
		limit = clusterauth.MaxCommandBytes
	}
	var req strangeQBatchRequest
	if aerr := s.decodeJSONBody(r, limit, &req); aerr != nil {
		s.auditMutation(r, "auth_batch", "batch", "batch", aerr.status)
		s.writeAPIError(w, r, aerr)
		return
	}
	totalOps := len(req.Upsert) + len(req.Delete)
	if totalOps == 0 {
		aerr := errBad("batch request must contain at least one upsert or delete operation")
		s.auditMutation(r, "auth_batch", "batch", "batch", aerr.status)
		s.writeAPIError(w, r, aerr)
		return
	}
	if totalOps > clusterauth.MaxBatchUpsert {
		aerr := errBad("batch request exceeds maximum of 1000 operations")
		s.auditMutation(r, "auth_batch", "batch", "batch", aerr.status)
		s.writeAPIError(w, r, aerr)
		return
	}

	view := store.Machine().View()
	records := make([]clusterauth.UserRecord, 0, len(req.Upsert))
	for i := range req.Upsert {
		if err := r.Context().Err(); err != nil {
			aerr := mapAuthStoreError(err)
			s.auditMutation(r, "auth_batch", "batch", "batch", aerr.status)
			s.writeAPIError(w, r, aerr)
			return
		}
		item := req.Upsert[i]
		if item.Username == "" {
			aerr := errBad("batch upsert item requires non-empty username")
			s.auditMutation(r, "auth_batch", "batch", "batch", aerr.status)
			s.writeAPIError(w, r, aerr)
			return
		}
		if item.Password != "" && item.PasswordHash != "" {
			aerr := errBad("batch upsert item cannot specify both password and password_hash")
			s.auditMutation(r, "auth_batch", "batch", "batch", aerr.status)
			s.writeAPIError(w, r, aerr)
			return
		}
		var algorithm, hash string
		var aerr *apiError
		if item.Password != "" {
			var err error
			if algorithm, hash, err = auth.HashPassword(item.Password); err != nil {
				aerr = errBad("could not hash password: " + err.Error())
			}
		} else {
			algorithm, hash, aerr = prehashedPassword(item.HashingAlg, item.PasswordHash, view.Users[item.Username])
		}
		if aerr != nil {
			s.auditMutation(r, "auth_batch", "batch", "batch", aerr.status)
			s.writeAPIError(w, r, aerr)
			return
		}
		records = append(records, clusterauth.UserRecord{
			Username:         item.Username,
			PasswordHash:     hash,
			HashingAlgorithm: algorithm,
			Tags:             item.Tags,
			Groups:           item.Groups,
			LoopbackOnly:     item.LoopbackOnly,
			Permissions:      item.Permissions,
			TopicACLs:        item.TopicACLs,
			Disabled:         item.Disabled,
		})
	}

	if len(req.Delete) > 0 {
		for _, u := range req.Delete {
			if u == "" {
				aerr := errBad("batch delete requires non-empty username")
				s.auditMutation(r, "auth_batch", "batch", "batch", aerr.status)
				s.writeAPIError(w, r, aerr)
				return
			}
		}
		if aerr := s.auditDestructive(r, "auth_batch", "batch", "batch", http.StatusOK); aerr != nil {
			s.writeAPIError(w, r, aerr)
			return
		}
	}

	if len(records) > 0 {
		if err := store.BatchUpsert(r.Context(), records); err != nil {
			aerr := mapAuthStoreError(err)
			s.auditMutation(r, "auth_batch", "batch", "batch", aerr.status)
			s.writeAPIError(w, r, aerr)
			return
		}
		for i := range records {
			s.InvalidateUserSessions(records[i].Username)
		}
	}

	deleted := 0
	for _, username := range req.Delete {
		if err := store.DeleteUser(r.Context(), username); err != nil {
			aerr := mapAuthStoreError(err)
			s.auditMutation(r, "auth_batch", username, "delete", aerr.status)
			s.writeAPIError(w, r, aerr)
			return
		}
		s.InvalidateUserSessions(username)
		deleted++
	}

	s.auditMutation(r, "auth_batch", "batch", "batch", http.StatusOK)
	s.writeJSON(w, r, http.StatusOK, strangeQBatchResponse{
		Upserted: len(records),
		Deleted:  deleted,
		Epoch:    store.Epoch(),
	})
}

// --- API Keys ---

type strangeQAPIKeyResponse struct {
	ID              string   `json:"id"`
	Name            string   `json:"name"`
	Tags            []string `json:"tags"`
	Scopes          []string `json:"scopes"`
	Revoked         bool     `json:"revoked"`
	ExpiresAtUnixNS int64    `json:"expires_at_unix_ns"`
}

func apiKeyResponseFromRecord(rec *clusterauth.APIKeyRecord) strangeQAPIKeyResponse {
	tags := slices.Clone(rec.Tags)
	if tags == nil {
		tags = []string{}
	}
	scopes := slices.Clone(rec.Scopes)
	if scopes == nil {
		scopes = []string{}
	}
	return strangeQAPIKeyResponse{
		ID:              rec.ID,
		Name:            rec.Name,
		Tags:            tags,
		Scopes:          scopes,
		Revoked:         rec.Revoked,
		ExpiresAtUnixNS: rec.ExpiresAtUnixNS,
	}
}

// hStrangeQListAPIKeys implements GET /api/strangeq/auth/apikeys.
// Lists API key metadata (never key hashes or raw tokens), sorted by ID.
func (s *Server) hStrangeQListAPIKeys(w http.ResponseWriter, r *http.Request) {
	store, ok := s.requireAuthStore(w, r, "API key management", "", "", "")
	if !ok {
		return
	}
	view := store.Machine().View()
	out := make([]strangeQAPIKeyResponse, 0, len(view.APIKeys))
	for _, rec := range view.APIKeys {
		out = append(out, apiKeyResponseFromRecord(rec))
	}
	slices.SortFunc(out, func(a, b strangeQAPIKeyResponse) int {
		return cmp.Compare(a.ID, b.ID)
	})
	s.writeJSON(w, r, http.StatusOK, out)
}

type createAPIKeyRequest struct {
	ID              string       `json:"id"`
	Name            string       `json:"name"`
	Tags            flexibleTags `json:"tags"`
	Scopes          []string     `json:"scopes"`
	ExpiresAtUnixNS int64        `json:"expires_at_unix_ns"`
	TTLSeconds      int64        `json:"ttl_seconds"`
}

type createAPIKeyResponse struct {
	strangeQAPIKeyResponse
	Token string `json:"token"`
	Epoch uint64 `json:"epoch"`
}

// hStrangeQCreateAPIKey implements POST /api/strangeq/auth/apikeys.
// Generates a cryptographically random bearer token, stores only its SHA-256
// hash in Raft, and returns the plaintext token ONCE in the 201 response.
func (s *Server) hStrangeQCreateAPIKey(w http.ResponseWriter, r *http.Request) {
	store, ok := s.requireAuthStore(w, r, "API key management", "api_key", "", "create")
	if !ok {
		return
	}
	var req createAPIKeyRequest
	if aerr := s.decodeJSONBody(r, 64<<10, &req); aerr != nil {
		s.auditMutation(r, "api_key", req.ID, "create", aerr.status)
		s.writeAPIError(w, r, aerr)
		return
	}
	if req.ExpiresAtUnixNS < 0 || req.TTLSeconds < 0 {
		aerr := errBad("expiration must be non-negative")
		s.auditMutation(r, "api_key", req.ID, "create", aerr.status)
		s.writeAPIError(w, r, aerr)
		return
	}

	id := strings.TrimSpace(req.ID)
	if id == "" {
		suffix, err := randomHex(8)
		if err != nil {
			s.writeAPIError(w, r, apiErr(http.StatusInternalServerError, errInternal, "failed to generate api key id"))
			return
		}
		id = "sqk_" + suffix
	}
	name := strings.TrimSpace(req.Name)
	if name == "" {
		name = id
	}

	expiresAt := req.ExpiresAtUnixNS
	if expiresAt == 0 && req.TTLSeconds > 0 {
		expiresAt = time.Now().Add(time.Duration(req.TTLSeconds) * time.Second).UnixNano()
	}

	secret, err := randomToken(32)
	if err != nil {
		s.writeAPIError(w, r, apiErr(http.StatusInternalServerError, errInternal, "failed to generate api key token"))
		return
	}
	rawToken := "sq_" + secret

	if err := store.CreateAPIKey(r.Context(), id, name, rawToken, req.Tags, req.Scopes, expiresAt); err != nil {
		aerr := mapAuthStoreError(err)
		s.auditMutation(r, "api_key", id, "create", aerr.status)
		s.writeAPIError(w, r, aerr)
		return
	}

	s.auditMutation(r, "api_key", id, "create", http.StatusCreated)
	view := store.Machine().View()
	meta := strangeQAPIKeyResponse{
		ID:              id,
		Name:            name,
		Tags:            nonNilStrings(req.Tags),
		Scopes:          nonNilStrings(req.Scopes),
		Revoked:         false,
		ExpiresAtUnixNS: expiresAt,
	}
	if rec, exists := view.APIKeys[id]; exists {
		meta = apiKeyResponseFromRecord(rec)
	}
	s.writeJSON(w, r, http.StatusCreated, createAPIKeyResponse{
		strangeQAPIKeyResponse: meta,
		Token:                  rawToken,
		Epoch:                  view.Epoch,
	})
}

// hStrangeQRevokeAPIKey implements DELETE /api/strangeq/auth/apikeys/{id}.
func (s *Server) hStrangeQRevokeAPIKey(w http.ResponseWriter, r *http.Request) {
	id := pathValue(endpointLabel(r), r.URL.EscapedPath(), "id")
	if id == "" {
		s.writeAPIError(w, r, errBad("api key id is required"))
		return
	}
	store, ok := s.requireAuthStore(w, r, "API key management", "api_key", id, "revoke")
	if !ok {
		return
	}
	if aerr := s.auditDestructive(r, "api_key", id, "revoke", http.StatusNoContent); aerr != nil {
		s.writeAPIError(w, r, aerr)
		return
	}
	if err := store.RevokeAPIKey(r.Context(), id); err != nil {
		aerr := mapAuthStoreError(err)
		s.auditMutation(r, "api_key", id, "revoke", aerr.status)
		s.writeAPIError(w, r, aerr)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

func decodeStrictJSONBody(raw []byte, dst any) error {
	dec := json.NewDecoder(bytes.NewReader(raw))
	if err := dec.Decode(dst); err != nil {
		return err
	}
	var extra any
	if err := dec.Decode(&extra); err != io.EOF {
		return errors.New("trailing data after JSON body")
	}
	return nil
}

func nonNilStrings(in []string) []string {
	if len(in) == 0 {
		return []string{}
	}
	return slices.Clone(in)
}

// prehashedPassword validates a pre-hashed password as RabbitMQ does (a known
// hashing_algorithm, a base64 hash) and returns the algorithm and hash to
// store. With no hash given, an existing user keeps its own; PUT /api/users
// passes nil there because RabbitMQ clears the password instead.
func prehashedPassword(algorithm, hash string, existing *clusterauth.UserRecord) (string, string, *apiError) {
	switch err := auth.ValidatePasswordHash(algorithm, hash); {
	case errors.Is(err, auth.ErrUnsupportedHashingAlgorithm):
		return "", "", errBadTerm(err.Error(), algorithm)
	case err != nil:
		// RabbitMQ echoes the rejected hash; it is credential material, so not here.
		return "", "", errBadTerm(err.Error())
	}
	if hash == "" && existing != nil {
		return existing.HashingAlgorithm, existing.PasswordHash, nil
	}
	return algorithm, hash, nil
}
