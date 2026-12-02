// Package clusterauth implements a deterministic Raft state machine for
// cluster-replicated users, AMQP vhost permissions, MQTT topic ACLs, and API keys.
package clusterauth

import (
	"bytes"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"slices"
	"strings"
)

// Bounded serialization and state limits to prevent allocation bombs and
// keep snapshots predictable across Raft replicas.
const (
	MaxCommandBytes     = 4 << 20  // 4 MiB per Raft command
	MaxSnapshotBytes    = 64 << 20 // 64 MiB per snapshot
	MaxUsers            = 200_000
	MaxAPIKeys          = 100_000
	MaxVHostsPerUser    = 256
	MaxTopicACLsPerUser = 1024
	MaxBatchUpsert      = 1000
	MaxTagsPerEntity    = 64
	MaxGroupsPerUser    = 64
	MaxScopesPerKey     = 64
	MaxStringLen        = 1024
)

// TopicACL action and permission values.
const (
	ActionPublish   = "publish"
	ActionSubscribe = "subscribe"
	ActionAll       = "all"

	PermAllow = "allow"
	PermDeny  = "deny"
)

// VHostPerm holds the RabbitMQ-compatible configure/write/read regex triple
// for a single virtual host.
type VHostPerm struct {
	Configure string `json:"configure"`
	Write     string `json:"write"`
	Read      string `json:"read"`
}

// TopicACL defines a single ordered MQTT topic authorization rule.
type TopicACL struct {
	Action     string  `json:"action"`           // "publish", "subscribe", or "all"
	Permission string  `json:"permission"`       // "allow" or "deny"
	Topic      string  `json:"topic"`            // MQTT filter supporting +, #, ${username}, ${clientid}
	QoS        []uint8 `json:"qos,omitempty"`    // optional allowed/matched QoS levels (0, 1, 2)
	Retain     *bool   `json:"retain,omitempty"` // optional retain permission/constraint
}

// UserRecord represents a replicated user with both AMQP permissions and MQTT topic ACLs.
type UserRecord struct {
	Username     string `json:"username"`
	PasswordHash string `json:"password_hash"`
	// HashingAlgorithm is the RabbitMQ hashing module of PasswordHash; ""
	// means the default (SHA-256). A bcrypt hash carries no algorithm.
	HashingAlgorithm string               `json:"hashing_algorithm,omitempty"`
	Tags             []string             `json:"tags,omitempty"`
	Groups           []string             `json:"groups,omitempty"`
	LoopbackOnly     bool                 `json:"loopback_only,omitempty"`
	Permissions      map[string]VHostPerm `json:"permissions,omitempty"`
	TopicACLs        []TopicACL           `json:"topic_acls,omitempty"`
	Disabled         bool                 `json:"disabled,omitempty"`
}

// APIKeyRecord represents a replicated API key identified by ID and indexed by SHA-256 KeyHash.
type APIKeyRecord struct {
	ID              string   `json:"id"`
	Name            string   `json:"name"`
	KeyHash         string   `json:"key_hash"` // 64-char lowercase hex SHA-256 digest
	Tags            []string `json:"tags,omitempty"`
	Scopes          []string `json:"scopes,omitempty"`
	Revoked         bool     `json:"revoked,omitempty"`
	ExpiresAtUnixNS int64    `json:"expires_at_unix_ns,omitempty"`
}

// CommandOp identifies a replicated auth mutation.
type CommandOp string

const (
	OpUpsertUser        CommandOp = "upsert_user"
	OpDeleteUser        CommandOp = "delete_user"
	OpSetPermissions    CommandOp = "set_permissions"
	OpDeletePermissions CommandOp = "delete_permissions"
	OpSetTopicACLs      CommandOp = "set_topic_acls"
	OpDeleteTopicACLs   CommandOp = "delete_topic_acls"
	OpBatchUpsert       CommandOp = "batch_upsert"
	OpUpsertAPIKey      CommandOp = "upsert_api_key"
	OpRevokeAPIKey      CommandOp = "revoke_api_key"
)

// Command is the wire envelope proposed through Raft for auth state mutations.
type Command struct {
	Op                CommandOp             `json:"op"`
	UpsertUser        *UpsertUserCmd        `json:"upsert_user,omitempty"`
	DeleteUser        *DeleteUserCmd        `json:"delete_user,omitempty"`
	SetPermissions    *SetPermissionsCmd    `json:"set_permissions,omitempty"`
	DeletePermissions *DeletePermissionsCmd `json:"delete_permissions,omitempty"`
	SetTopicACLs      *SetTopicACLsCmd      `json:"set_topic_acls,omitempty"`
	DeleteTopicACLs   *DeleteTopicACLsCmd   `json:"delete_topic_acls,omitempty"`
	BatchUpsert       *BatchUpsertCmd       `json:"batch_upsert,omitempty"`
	UpsertAPIKey      *UpsertAPIKeyCmd      `json:"upsert_api_key,omitempty"`
	RevokeAPIKey      *RevokeAPIKeyCmd      `json:"revoke_api_key,omitempty"`
}

type UpsertUserCmd struct {
	User UserRecord `json:"user"`
}

type DeleteUserCmd struct {
	Username string `json:"username"`
}

type SetPermissionsCmd struct {
	Username string    `json:"username"`
	VHost    string    `json:"vhost"`
	Perm     VHostPerm `json:"perm"`
}

type DeletePermissionsCmd struct {
	Username string `json:"username"`
	VHost    string `json:"vhost"`
}

type SetTopicACLsCmd struct {
	Username string     `json:"username"`
	ACLs     []TopicACL `json:"acls"`
}

type DeleteTopicACLsCmd struct {
	Username string `json:"username"`
}

type BatchUpsertCmd struct {
	Users []UserRecord `json:"users"`
}

type UpsertAPIKeyCmd struct {
	Key APIKeyRecord `json:"key"`
}

type RevokeAPIKeyCmd struct {
	ID string `json:"id"`
}

// Reply is returned by Machine.Apply as encoded JSON bytes.
type Reply struct {
	Epoch uint64 `json:"epoch"`
	Error string `json:"error,omitempty"`
}

// ChangeKind identifies the mutation type reported to the optional onChange hook.
type ChangeKind string

const (
	ChangeUpsertUser        ChangeKind = "upsert_user"
	ChangeDeleteUser        ChangeKind = "delete_user"
	ChangeSetPermissions    ChangeKind = "set_permissions"
	ChangeDeletePermissions ChangeKind = "delete_permissions"
	ChangeSetTopicACLs      ChangeKind = "set_topic_acls"
	ChangeDeleteTopicACLs   ChangeKind = "delete_topic_acls"
	ChangeBatchUpsert       ChangeKind = "batch_upsert"
	ChangeUpsertAPIKey      ChangeKind = "upsert_api_key"
	ChangeRevokeAPIKey      ChangeKind = "revoke_api_key"
	ChangeRestore           ChangeKind = "restore"
)

// ChangeEvent describes a committed state transition for live connection/session revocation.
type ChangeEvent struct {
	Kind      ChangeKind
	Epoch     uint64
	Usernames []string
	APIKeyIDs []string
}

var (
	ErrCommandTooLarge = errors.New("clusterauth: command exceeds size limit")
	ErrTrailingBytes   = errors.New("clusterauth: trailing bytes after JSON payload")
)

// EncodeCommand serializes a Command and enforces MaxCommandBytes.
func EncodeCommand(cmd Command) ([]byte, error) {
	data, err := json.Marshal(cmd)
	if err != nil {
		return nil, fmt.Errorf("clusterauth: encode command: %w", err)
	}
	if len(data) > MaxCommandBytes {
		return nil, ErrCommandTooLarge
	}
	return data, nil
}

// DecodeCommand deserializes a Command, enforcing MaxCommandBytes and rejecting trailing data.
func DecodeCommand(raw []byte) (Command, error) {
	if len(raw) == 0 {
		return Command{}, errors.New("clusterauth: empty command")
	}
	if len(raw) > MaxCommandBytes {
		return Command{}, ErrCommandTooLarge
	}
	var cmd Command
	if err := decodeStrictJSON(raw, &cmd); err != nil {
		return Command{}, fmt.Errorf("clusterauth: decode command: %w", err)
	}
	return cmd, nil
}

// EncodeReply serializes a Reply. Marshaling a Reply struct cannot fail.
func EncodeReply(r Reply) []byte {
	data, err := json.Marshal(r)
	if err != nil {
		panic(fmt.Sprintf("clusterauth: encode reply: %v", err))
	}
	return data
}

// DecodeReply deserializes a Reply returned by Machine.Apply.
func DecodeReply(raw []byte) (Reply, error) {
	var r Reply
	if err := decodeStrictJSON(raw, &r); err != nil {
		return Reply{}, fmt.Errorf("clusterauth: decode reply: %w", err)
	}
	return r, nil
}

func decodeStrictJSON(raw []byte, target any) error {
	dec := json.NewDecoder(bytes.NewReader(raw))
	if err := dec.Decode(target); err != nil {
		return err
	}
	var extra any
	if err := dec.Decode(&extra); err != io.EOF {
		return ErrTrailingBytes
	}
	return nil
}

func cloneTopicACL(a TopicACL) TopicACL {
	out := TopicACL{
		Action:     a.Action,
		Permission: a.Permission,
		Topic:      a.Topic,
		QoS:        slices.Clone(a.QoS),
	}
	if a.Retain != nil {
		v := *a.Retain
		out.Retain = &v
	}
	return out
}

func cloneTopicACLs(in []TopicACL) []TopicACL {
	if len(in) == 0 {
		return nil
	}
	out := make([]TopicACL, len(in))
	for i := range in {
		out[i] = cloneTopicACL(in[i])
	}
	return out
}

func cloneUserRecord(u *UserRecord) *UserRecord {
	if u == nil {
		return nil
	}
	cp := &UserRecord{
		Username:         u.Username,
		PasswordHash:     u.PasswordHash,
		HashingAlgorithm: u.HashingAlgorithm,
		Tags:             slices.Clone(u.Tags),
		Groups:           slices.Clone(u.Groups),
		LoopbackOnly:     u.LoopbackOnly,
		TopicACLs:        cloneTopicACLs(u.TopicACLs),
		Disabled:         u.Disabled,
	}
	if len(u.Permissions) > 0 {
		cp.Permissions = maps.Clone(u.Permissions)
	}
	return cp
}

func cloneAPIKeyRecord(k *APIKeyRecord) *APIKeyRecord {
	if k == nil {
		return nil
	}
	return &APIKeyRecord{
		ID:              k.ID,
		Name:            k.Name,
		KeyHash:         k.KeyHash,
		Tags:            slices.Clone(k.Tags),
		Scopes:          slices.Clone(k.Scopes),
		Revoked:         k.Revoked,
		ExpiresAtUnixNS: k.ExpiresAtUnixNS,
	}
}

func validateVHostPerm(vhost string, p VHostPerm) error {
	if vhost == "" || len(vhost) > MaxStringLen {
		return errors.New("vhost must be non-empty and within length limit")
	}
	if len(p.Configure) > MaxStringLen || len(p.Write) > MaxStringLen || len(p.Read) > MaxStringLen {
		return errors.New("permission pattern exceeds length limit")
	}
	return nil
}

func validateTopicACL(a TopicACL) error {
	switch a.Action {
	case ActionPublish, ActionSubscribe, ActionAll:
	default:
		return fmt.Errorf("invalid topic ACL action %q", a.Action)
	}
	switch a.Permission {
	case PermAllow, PermDeny:
	default:
		return fmt.Errorf("invalid topic ACL permission %q", a.Permission)
	}
	if a.Topic == "" || len(a.Topic) > MaxStringLen {
		return errors.New("topic ACL filter must be non-empty and within length limit")
	}
	if !isValidTopicFilterTemplate(a.Topic) {
		return fmt.Errorf("invalid MQTT topic filter %q", a.Topic)
	}
	if len(a.QoS) > 3 {
		return errors.New("topic ACL qos list exceeds 3 entries")
	}
	for _, q := range a.QoS {
		if q > 2 {
			return fmt.Errorf("invalid MQTT QoS %d", q)
		}
	}
	return nil
}

func validateTopicACLs(acls []TopicACL) error {
	if len(acls) > MaxTopicACLsPerUser {
		return fmt.Errorf("topic ACL count %d exceeds limit %d", len(acls), MaxTopicACLsPerUser)
	}
	for i := range acls {
		if err := validateTopicACL(acls[i]); err != nil {
			return fmt.Errorf("topic ACL[%d]: %w", i, err)
		}
	}
	return nil
}

func validateUserRecord(u UserRecord) error {
	if u.Username == "" || len(u.Username) > MaxStringLen {
		return errors.New("username must be non-empty and within length limit")
	}
	if len(u.PasswordHash) > MaxStringLen || len(u.HashingAlgorithm) > MaxStringLen {
		return errors.New("password hash exceeds length limit")
	}
	if len(u.Tags) > MaxTagsPerEntity {
		return fmt.Errorf("tag count %d exceeds limit %d", len(u.Tags), MaxTagsPerEntity)
	}
	for _, tag := range u.Tags {
		if len(tag) > MaxStringLen {
			return errors.New("tag exceeds length limit")
		}
	}
	if len(u.Groups) > MaxGroupsPerUser {
		return fmt.Errorf("group count %d exceeds limit %d", len(u.Groups), MaxGroupsPerUser)
	}
	for _, g := range u.Groups {
		if len(g) > MaxStringLen {
			return errors.New("group exceeds length limit")
		}
	}
	if len(u.Permissions) > MaxVHostsPerUser {
		return fmt.Errorf("vhost permission count %d exceeds limit %d", len(u.Permissions), MaxVHostsPerUser)
	}
	for vhost, perm := range u.Permissions {
		if err := validateVHostPerm(vhost, perm); err != nil {
			return err
		}
	}
	return validateTopicACLs(u.TopicACLs)
}

func validateAPIKeyRecord(k APIKeyRecord) error {
	if k.ID == "" || len(k.ID) > MaxStringLen {
		return errors.New("api key id must be non-empty and within length limit")
	}
	if len(k.Name) > MaxStringLen {
		return errors.New("api key name exceeds length limit")
	}
	if !isValidSHA256Hex(k.KeyHash) {
		return errors.New("api key hash must be 64-character lowercase hex SHA-256")
	}
	if len(k.Tags) > MaxTagsPerEntity {
		return fmt.Errorf("api key tag count %d exceeds limit %d", len(k.Tags), MaxTagsPerEntity)
	}
	for _, tag := range k.Tags {
		if len(tag) > MaxStringLen {
			return errors.New("api key tag exceeds length limit")
		}
	}
	if len(k.Scopes) > MaxScopesPerKey {
		return fmt.Errorf("api key scope count %d exceeds limit %d", len(k.Scopes), MaxScopesPerKey)
	}
	for _, scope := range k.Scopes {
		if len(scope) > MaxStringLen {
			return errors.New("api key scope exceeds length limit")
		}
	}
	if k.ExpiresAtUnixNS < 0 {
		return errors.New("api key expiration must be non-negative")
	}
	return nil
}

func isValidSHA256Hex(s string) bool {
	if len(s) != 64 || s != strings.ToLower(s) {
		return false
	}
	_, err := hex.DecodeString(s)
	return err == nil
}
