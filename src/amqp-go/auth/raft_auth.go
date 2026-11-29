package auth

import (
	"cmp"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"os"
	"slices"

	amqperrors "github.com/maxpert/amqp-go/errors"
	"github.com/maxpert/amqp-go/interfaces"
	"github.com/maxpert/amqp-go/internal/clusterauth"
	"golang.org/x/crypto/bcrypt"
)

// Compile-time assertion that RaftAuthenticator implements interfaces.Authenticator.
var _ interfaces.Authenticator = (*RaftAuthenticator)(nil)

// Submitter proposes an encoded clusterauth.Command through Raft and returns
// the encoded clusterauth.Reply from Machine.Apply.
type Submitter interface {
	Submit(ctx context.Context, cmd []byte) ([]byte, error)
}

// RaftAuthenticator implements interfaces.Authenticator, MQTT topic ACL
// evaluation, and API key authentication backed by a local Raft-replicated
// clusterauth.Machine. All read/auth hot paths load from the lock-free
// atomic.Pointer[clusterauth.SnapshotView] with zero RPCs and zero mutexes.
type RaftAuthenticator struct {
	machine    *clusterauth.Machine
	submitter  Submitter
	bcryptCost int

	// compare hashes a password against a stored hash. nil defaults to
	// bcrypt.CompareHashAndPassword; tests override it to assert mechanism
	// (which hash was compared) instead of measuring wall-clock latency.
	compare func(hash, password []byte) error
}

// NewRaftAuthenticator creates a RaftAuthenticator backed by machine and submitter.
// submitter may be nil for read-only replicas, in which case write methods return an error.
func NewRaftAuthenticator(machine *clusterauth.Machine, submitter Submitter) *RaftAuthenticator {
	if machine == nil {
		machine = clusterauth.NewMachine(nil)
	}
	return &RaftAuthenticator{
		machine:    machine,
		submitter:  submitter,
		bcryptCost: bcrypt.DefaultCost,
	}
}

// Machine returns the underlying clusterauth.Machine.
func (r *RaftAuthenticator) Machine() *clusterauth.Machine {
	return r.machine
}

// Epoch returns the current committed state epoch from the local Raft view.
func (r *RaftAuthenticator) Epoch() uint64 {
	return r.machine.Epoch()
}

func (r *RaftAuthenticator) cost() int {
	if r.bcryptCost < bcrypt.MinCost || r.bcryptCost > bcrypt.MaxCost {
		return bcrypt.DefaultCost
	}
	return r.bcryptCost
}

func (r *RaftAuthenticator) compareHash(hash, password []byte) error {
	if r.compare != nil {
		return r.compare(hash, password)
	}
	return bcrypt.CompareHashAndPassword(hash, password)
}

// Authenticate validates user credentials against the lock-free local Raft view.
//
// The error text is deliberately identical for an unknown username, a disabled
// user, and a wrong password ("invalid credentials"), and all paths perform
// exactly one bcrypt comparison so callers and timing cannot enumerate users.
func (r *RaftAuthenticator) Authenticate(username, password string) (*interfaces.User, error) {
	view := r.machine.View()
	rec, exists := view.Users[username]

	hash := dummyHash()
	validCandidate := exists && !rec.Disabled && rec.PasswordHash != ""
	if validCandidate {
		hash = []byte(rec.PasswordHash)
	}

	if err := r.compareHash(hash, []byte(password)); err != nil || !validCandidate {
		return nil, fmt.Errorf("invalid credentials")
	}

	return userFromRecord(rec), nil
}

// Authorize checks if a user has permission for an AMQP operation per the
// RabbitMQ per-vhost configure/write/read regex model.
func (r *RaftAuthenticator) Authorize(user *interfaces.User, operation interfaces.Operation) error {
	if user == nil {
		return amqperrors.NewAuthError(amqperrors.AccessRefused, "cannot authorize nil user", "", "", string(operation.Action))
	}

	user.RLock()
	defer user.RUnlock()

	var vhostPerm *interfaces.VHostPermission
	for i := range user.VHostPermissions {
		if user.VHostPermissions[i].VHost == operation.VHost {
			vhostPerm = &user.VHostPermissions[i]
			break
		}
	}
	if vhostPerm == nil {
		return amqperrors.NewAuthError(amqperrors.AccessRefused,
			fmt.Sprintf("access to vhost %s refused for user %s", operation.VHost, user.Username),
			user.Username, operation.VHost, string(operation.Action))
	}

	resourceName := operation.Resource
	if operation.ResourceType == interfaces.ResourceExchange {
		resourceName = interfaces.NormalizeExchangeName(resourceName)
	}

	if !vhostPerm.Permission.Matches(operation.Action, resourceName) {
		return amqperrors.NewAuthorizationFailed(
			user.Username,
			fmt.Sprintf("%s %s", operation.ResourceType, operation.Resource),
			fmt.Sprintf("%s in vhost %s", operation.Action, operation.VHost),
		)
	}

	return nil
}

// GetUser retrieves user information from the lock-free local Raft view.
func (r *RaftAuthenticator) GetUser(username string) (*interfaces.User, error) {
	view := r.machine.View()
	rec, exists := view.Users[username]
	if !exists {
		return nil, fmt.Errorf("%w: %s", interfaces.ErrUserNotFound, username)
	}
	return userFromRecord(rec), nil
}

// RefreshUser updates an active connection's *interfaces.User fields from the
// latest committed local Raft view (zero disk I/O, zero RPCs).
func (r *RaftAuthenticator) RefreshUser(user *interfaces.User) error {
	if user == nil {
		return errors.New("auth: cannot refresh nil user")
	}
	updated, err := r.GetUser(user.Username)
	if err != nil {
		return err
	}

	user.Lock()
	defer user.Unlock()
	user.VHostPermissions = updated.VHostPermissions
	user.Tags = updated.Tags
	user.Groups = updated.Groups
	user.LoopbackOnly = updated.LoopbackOnly
	user.Metadata = updated.Metadata
	return nil
}

// AuthorizeMQTT evaluates a user's ordered MQTT topic ACLs directly against
// the lock-free local Raft view. Returns false for unknown or disabled users
// and defaults to deny when no rule matches.
func (r *RaftAuthenticator) AuthorizeMQTT(username, clientID, action, topic string, qos uint8, retain bool) bool {
	view := r.machine.View()
	rec, exists := view.Users[username]
	if !exists || rec.Disabled {
		return false
	}
	return clusterauth.EvaluateTopicACLs(rec.TopicACLs, username, clientID, action, topic, qos, retain)
}

// AuthenticateAPIKey verifies a raw bearer token against the SHA-256 indexed
// API keys in the lock-free local Raft view. nowUnixNS is supplied by the
// caller so time checks are deterministic and testable.
func (r *RaftAuthenticator) AuthenticateAPIKey(token string, nowUnixNS int64) (*interfaces.User, bool) {
	if token == "" {
		return nil, false
	}
	keyHash := HashAPIKey(token)
	view := r.machine.View()
	rec, exists := view.APIKeysByHash[keyHash]
	if !exists || rec.Revoked {
		return nil, false
	}
	if rec.ExpiresAtUnixNS > 0 && nowUnixNS >= rec.ExpiresAtUnixNS {
		return nil, false
	}

	username := rec.Name
	if username == "" {
		username = rec.ID
	}
	return &interfaces.User{
		Username: username,
		Tags:     slices.Clone(rec.Tags),
		Metadata: map[string]interface{}{
			"api_key_id": rec.ID,
			"scopes":     slices.Clone(rec.Scopes),
		},
	}, true
}

// HashAPIKey returns the lowercase 64-char hex SHA-256 digest of a raw API key token.
func HashAPIKey(token string) string {
	sum := sha256.Sum256([]byte(token))
	return hex.EncodeToString(sum[:])
}

func (r *RaftAuthenticator) submit(ctx context.Context, cmd clusterauth.Command) error {
	if r.submitter == nil {
		return errors.New("auth: raft submitter is not configured")
	}
	raw, err := clusterauth.EncodeCommand(cmd)
	if err != nil {
		return err
	}
	replyBytes, err := r.submitter.Submit(ctx, raw)
	if err != nil {
		return err
	}
	reply, err := clusterauth.DecodeReply(replyBytes)
	if err != nil {
		return err
	}
	if reply.Error != "" {
		return errors.New(reply.Error)
	}
	return nil
}

// UpsertUser hashes password with bcrypt locally BEFORE proposing to Raft,
// then commits the user, AMQP vhost permissions, and inline MQTT topic ACLs
// atomically in a single Raft entry.
func (r *RaftAuthenticator) UpsertUser(
	ctx context.Context,
	username, password string,
	tags, groups []string,
	loopbackOnly bool,
	perms map[string]clusterauth.VHostPerm,
	acls []clusterauth.TopicACL,
	disabled bool,
) error {
	if username == "" {
		return errors.New("auth: username must be non-empty")
	}
	var passwordHash string
	if password != "" {
		hash, err := bcrypt.GenerateFromPassword([]byte(password), r.cost())
		if err != nil {
			return fmt.Errorf("auth: hash password: %w", err)
		}
		passwordHash = string(hash)
	}
	return r.UpsertUserPrehashed(ctx, clusterauth.UserRecord{
		Username:     username,
		PasswordHash: passwordHash,
		Tags:         tags,
		Groups:       groups,
		LoopbackOnly: loopbackOnly,
		Permissions:  perms,
		TopicACLs:    acls,
		Disabled:     disabled,
	})
}

// UpsertUserPrehashed proposes a UserRecord whose PasswordHash is already hashed.
func (r *RaftAuthenticator) UpsertUserPrehashed(ctx context.Context, rec clusterauth.UserRecord) error {
	return r.submit(ctx, clusterauth.Command{
		Op:         clusterauth.OpUpsertUser,
		UpsertUser: &clusterauth.UpsertUserCmd{User: rec},
	})
}

// DeleteUser removes a user through Raft.
func (r *RaftAuthenticator) DeleteUser(ctx context.Context, username string) error {
	return r.submit(ctx, clusterauth.Command{
		Op:         clusterauth.OpDeleteUser,
		DeleteUser: &clusterauth.DeleteUserCmd{Username: username},
	})
}

// SetPermissions sets a user's AMQP permissions for a vhost through Raft.
func (r *RaftAuthenticator) SetPermissions(ctx context.Context, username, vhost string, perm clusterauth.VHostPerm) error {
	return r.submit(ctx, clusterauth.Command{
		Op: clusterauth.OpSetPermissions,
		SetPermissions: &clusterauth.SetPermissionsCmd{
			Username: username,
			VHost:    vhost,
			Perm:     perm,
		},
	})
}

// DeletePermissions removes a user's AMQP permissions for a vhost through Raft.
func (r *RaftAuthenticator) DeletePermissions(ctx context.Context, username, vhost string) error {
	return r.submit(ctx, clusterauth.Command{
		Op: clusterauth.OpDeletePermissions,
		DeletePermissions: &clusterauth.DeletePermissionsCmd{
			Username: username,
			VHost:    vhost,
		},
	})
}

// SetTopicACLs replaces a user's ordered MQTT topic ACLs through Raft.
func (r *RaftAuthenticator) SetTopicACLs(ctx context.Context, username string, acls []clusterauth.TopicACL) error {
	return r.submit(ctx, clusterauth.Command{
		Op: clusterauth.OpSetTopicACLs,
		SetTopicACLs: &clusterauth.SetTopicACLsCmd{
			Username: username,
			ACLs:     acls,
		},
	})
}

// DeleteTopicACLs clears a user's MQTT topic ACLs through Raft.
func (r *RaftAuthenticator) DeleteTopicACLs(ctx context.Context, username string) error {
	return r.submit(ctx, clusterauth.Command{
		Op:              clusterauth.OpDeleteTopicACLs,
		DeleteTopicACLs: &clusterauth.DeleteTopicACLsCmd{Username: username},
	})
}

// BatchUpsert proposes up to clusterauth.MaxBatchUpsert pre-hashed user records
// in a single atomic Raft commit.
func (r *RaftAuthenticator) BatchUpsert(ctx context.Context, users []clusterauth.UserRecord) error {
	return r.submit(ctx, clusterauth.Command{
		Op:          clusterauth.OpBatchUpsert,
		BatchUpsert: &clusterauth.BatchUpsertCmd{Users: users},
	})
}

// CreateAPIKey hashes rawToken with SHA-256 locally BEFORE proposing to Raft,
// so the plaintext secret never enters the Raft log or snapshots.
func (r *RaftAuthenticator) CreateAPIKey(ctx context.Context, id, name, rawToken string, tags, scopes []string, expiresAtUnixNS int64) error {
	if rawToken == "" {
		return errors.New("auth: api key token must be non-empty")
	}
	return r.submit(ctx, clusterauth.Command{
		Op: clusterauth.OpUpsertAPIKey,
		UpsertAPIKey: &clusterauth.UpsertAPIKeyCmd{
			Key: clusterauth.APIKeyRecord{
				ID:              id,
				Name:            name,
				KeyHash:         HashAPIKey(rawToken),
				Tags:            tags,
				Scopes:          scopes,
				ExpiresAtUnixNS: expiresAtUnixNS,
			},
		},
	})
}

// RevokeAPIKey marks an API key as revoked through Raft.
func (r *RaftAuthenticator) RevokeAPIKey(ctx context.Context, id string) error {
	return r.submit(ctx, clusterauth.Command{
		Op:           clusterauth.OpRevokeAPIKey,
		RevokeAPIKey: &clusterauth.RevokeAPIKeyCmd{ID: id},
	})
}

// ImportFromFileAuth reads a legacy auth.json file and migrates all users
// (preserving bcrypt password hashes and converting legacy permissions) into
// the Raft auth state machine in chunks of clusterauth.MaxBatchUpsert.
func (r *RaftAuthenticator) ImportFromFileAuth(ctx context.Context, fileAuthPath string) (int, error) {
	data, err := os.ReadFile(fileAuthPath)
	if err != nil {
		return 0, fmt.Errorf("auth: read auth file %s: %w", fileAuthPath, err)
	}
	var authFile AuthFile
	if err := json.Unmarshal(data, &authFile); err != nil {
		return 0, fmt.Errorf("auth: parse auth file %s: %w", fileAuthPath, err)
	}
	if len(authFile.Users) == 0 {
		return 0, nil
	}

	records := make([]clusterauth.UserRecord, 0, len(authFile.Users))
	for i := range authFile.Users {
		entry := authFile.Users[i]
		perms := make(map[string]clusterauth.VHostPerm, len(entry.VHostPermissions))
		for _, vp := range entry.VHostPermissions {
			perms[vp.VHost] = clusterauth.VHostPerm{
				Configure: vp.Permission.Configure,
				Write:     vp.Permission.Write,
				Read:      vp.Permission.Read,
			}
		}
		if len(perms) == 0 && len(entry.LegacyPermissions) > 0 {
			migrated := clusterauth.VHostPerm{Configure: "^$", Write: "^$", Read: "^$"}
			for _, lp := range entry.LegacyPermissions {
				switch lp.Action {
				case "configure":
					migrated.Configure = lp.Pattern
				case "write":
					migrated.Write = lp.Pattern
				case "read":
					migrated.Read = lp.Pattern
				default:
					log.Printf("[auth] WARNING: unknown legacy permission action %q for user %q during Raft import, ignoring", lp.Action, entry.Username)
				}
			}
			perms["/"] = migrated
		}
		if len(perms) == 0 {
			perms = nil
		}

		records = append(records, clusterauth.UserRecord{
			Username:     entry.Username,
			PasswordHash: entry.PasswordHash,
			Tags:         slices.Clone(entry.Tags),
			Groups:       slices.Clone(entry.Groups),
			LoopbackOnly: entry.LoopbackOnly,
			Permissions:  perms,
		})
	}

	imported := 0
	for start := 0; start < len(records); start += clusterauth.MaxBatchUpsert {
		end := min(start+clusterauth.MaxBatchUpsert, len(records))
		if err := r.BatchUpsert(ctx, records[start:end]); err != nil {
			return imported, fmt.Errorf("auth: import batch [%d:%d]: %w", start, end, err)
		}
		imported += end - start
	}
	return imported, nil
}

func userFromRecord(rec *clusterauth.UserRecord) *interfaces.User {
	var vhostPerms []interfaces.VHostPermission
	if len(rec.Permissions) > 0 {
		vhostPerms = make([]interfaces.VHostPermission, 0, len(rec.Permissions))
		for vhost, perm := range rec.Permissions {
			vhostPerms = append(vhostPerms, interfaces.VHostPermission{
				VHost: vhost,
				Permission: interfaces.Permission{
					Configure: perm.Configure,
					Write:     perm.Write,
					Read:      perm.Read,
				},
			})
		}
		slices.SortFunc(vhostPerms, func(a, b interfaces.VHostPermission) int {
			return cmp.Compare(a.VHost, b.VHost)
		})
	}
	return &interfaces.User{
		Username:         rec.Username,
		VHostPermissions: vhostPerms,
		Tags:             slices.Clone(rec.Tags),
		Groups:           slices.Clone(rec.Groups),
		LoopbackOnly:     rec.LoopbackOnly,
	}
}
