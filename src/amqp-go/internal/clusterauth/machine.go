package clusterauth

import (
	"fmt"
	"maps"
	"sync/atomic"

	"github.com/maxpert/amqp-go/internal/clusterraft"
)

// Compile-time assertion that Machine implements clusterraft.Machine.
var _ clusterraft.Machine = (*Machine)(nil)

// Machine is a deterministic Raft state machine for cluster authentication and
// authorization state. Apply and Restore execute serially in Raft log order;
// concurrent readers access committed state lock-free via View().
type Machine struct {
	current  atomic.Pointer[SnapshotView]
	onChange func(ChangeEvent)
}

// NewMachine initializes an empty auth state machine.
// If onChange is non-nil, it is invoked synchronously after every mutating
// Apply or Restore with the committed ChangeEvent.
func NewMachine(onChange func(ChangeEvent)) *Machine {
	m := &Machine{onChange: onChange}
	m.current.Store(newEmptyView())
	return m
}

// View returns the current immutable SnapshotView via a single atomic load.
func (m *Machine) View() *SnapshotView {
	return m.current.Load()
}

// Epoch returns the current monotonic state epoch.
func (m *Machine) Epoch() uint64 {
	return m.current.Load().Epoch
}

// Apply executes a single Raft-committed command deterministically (no wall clock,
// no randomness) and returns an encoded Reply.
func (m *Machine) Apply(raw []byte) []byte {
	cur := m.current.Load()
	cmd, err := DecodeCommand(raw)
	if err != nil {
		return EncodeReply(Reply{Epoch: cur.Epoch, Error: err.Error()})
	}

	var (
		next  *SnapshotView
		event ChangeEvent
	)

	switch cmd.Op {
	case OpUpsertUser:
		next, event, err = applyUpsertUser(cur, cmd.UpsertUser)
	case OpDeleteUser:
		next, event, err = applyDeleteUser(cur, cmd.DeleteUser)
	case OpSetPermissions:
		next, event, err = applySetPermissions(cur, cmd.SetPermissions)
	case OpDeletePermissions:
		next, event, err = applyDeletePermissions(cur, cmd.DeletePermissions)
	case OpSetTopicACLs:
		next, event, err = applySetTopicACLs(cur, cmd.SetTopicACLs)
	case OpDeleteTopicACLs:
		next, event, err = applyDeleteTopicACLs(cur, cmd.DeleteTopicACLs)
	case OpBatchUpsert:
		next, event, err = applyBatchUpsert(cur, cmd.BatchUpsert)
	case OpUpsertAPIKey:
		next, event, err = applyUpsertAPIKey(cur, cmd.UpsertAPIKey)
	case OpRevokeAPIKey:
		next, event, err = applyRevokeAPIKey(cur, cmd.RevokeAPIKey)
	default:
		err = fmt.Errorf("clusterauth: unknown command op %q", cmd.Op)
	}

	if err != nil {
		return EncodeReply(Reply{Epoch: cur.Epoch, Error: err.Error()})
	}
	if next == nil {
		return EncodeReply(Reply{Epoch: cur.Epoch})
	}

	m.current.Store(next)
	if m.onChange != nil {
		m.onChange(event)
	}
	return EncodeReply(Reply{Epoch: next.Epoch})
}

// Snapshot serializes the current state deterministically for Raft compaction/transfer.
func (m *Machine) Snapshot() ([]byte, error) {
	return encodeSnapshot(m.current.Load())
}

// Restore replaces the state machine contents from a Raft snapshot.
func (m *Machine) Restore(data []byte) error {
	view, err := decodeSnapshot(data)
	if err != nil {
		return err
	}
	m.current.Store(view)
	if m.onChange != nil {
		m.onChange(ChangeEvent{Kind: ChangeRestore, Epoch: view.Epoch})
	}
	return nil
}

func cloneViewUsers(cur *SnapshotView) *SnapshotView {
	return &SnapshotView{
		Epoch:         cur.Epoch + 1,
		Users:         maps.Clone(cur.Users),
		APIKeys:       cur.APIKeys,
		APIKeysByHash: cur.APIKeysByHash,
	}
}

func cloneViewAPIKeys(cur *SnapshotView) *SnapshotView {
	return &SnapshotView{
		Epoch:         cur.Epoch + 1,
		Users:         cur.Users,
		APIKeys:       maps.Clone(cur.APIKeys),
		APIKeysByHash: maps.Clone(cur.APIKeysByHash),
	}
}

func applyUpsertUser(cur *SnapshotView, c *UpsertUserCmd) (*SnapshotView, ChangeEvent, error) {
	if c == nil {
		return nil, ChangeEvent{}, fmt.Errorf("clusterauth: missing upsert_user payload")
	}
	if err := validateUserRecord(c.User); err != nil {
		return nil, ChangeEvent{}, fmt.Errorf("clusterauth: upsert_user: %w", err)
	}
	if _, exists := cur.Users[c.User.Username]; !exists && len(cur.Users)+1 > MaxUsers {
		return nil, ChangeEvent{}, fmt.Errorf("clusterauth: user count exceeds limit %d", MaxUsers)
	}

	next := cloneViewUsers(cur)
	next.Users[c.User.Username] = cloneUserRecord(&c.User)
	return next, ChangeEvent{
		Kind:      ChangeUpsertUser,
		Epoch:     next.Epoch,
		Usernames: []string{c.User.Username},
	}, nil
}

func applyDeleteUser(cur *SnapshotView, c *DeleteUserCmd) (*SnapshotView, ChangeEvent, error) {
	if c == nil || c.Username == "" {
		return nil, ChangeEvent{}, fmt.Errorf("clusterauth: delete_user requires username")
	}
	if _, exists := cur.Users[c.Username]; !exists {
		return nil, ChangeEvent{}, fmt.Errorf("clusterauth: user %q not found", c.Username)
	}

	next := cloneViewUsers(cur)
	delete(next.Users, c.Username)
	return next, ChangeEvent{
		Kind:      ChangeDeleteUser,
		Epoch:     next.Epoch,
		Usernames: []string{c.Username},
	}, nil
}

func applySetPermissions(cur *SnapshotView, c *SetPermissionsCmd) (*SnapshotView, ChangeEvent, error) {
	if c == nil || c.Username == "" {
		return nil, ChangeEvent{}, fmt.Errorf("clusterauth: set_permissions requires username")
	}
	if err := validateVHostPerm(c.VHost, c.Perm); err != nil {
		return nil, ChangeEvent{}, fmt.Errorf("clusterauth: set_permissions: %w", err)
	}
	existing, exists := cur.Users[c.Username]
	if !exists {
		return nil, ChangeEvent{}, fmt.Errorf("clusterauth: user %q not found", c.Username)
	}

	updated := cloneUserRecord(existing)
	if updated.Permissions == nil {
		updated.Permissions = make(map[string]VHostPerm, 1)
	}
	if _, hasVHost := updated.Permissions[c.VHost]; !hasVHost && len(updated.Permissions)+1 > MaxVHostsPerUser {
		return nil, ChangeEvent{}, fmt.Errorf("clusterauth: vhost permission count exceeds limit %d", MaxVHostsPerUser)
	}
	updated.Permissions[c.VHost] = c.Perm

	next := cloneViewUsers(cur)
	next.Users[c.Username] = updated
	return next, ChangeEvent{
		Kind:      ChangeSetPermissions,
		Epoch:     next.Epoch,
		Usernames: []string{c.Username},
	}, nil
}

func applyDeletePermissions(cur *SnapshotView, c *DeletePermissionsCmd) (*SnapshotView, ChangeEvent, error) {
	if c == nil || c.Username == "" || c.VHost == "" {
		return nil, ChangeEvent{}, fmt.Errorf("clusterauth: delete_permissions requires username and vhost")
	}
	existing, exists := cur.Users[c.Username]
	if !exists {
		return nil, ChangeEvent{}, fmt.Errorf("clusterauth: user %q not found", c.Username)
	}
	if _, hasVHost := existing.Permissions[c.VHost]; !hasVHost {
		return nil, ChangeEvent{}, fmt.Errorf("clusterauth: vhost %q permission not found for user %q", c.VHost, c.Username)
	}

	updated := cloneUserRecord(existing)
	delete(updated.Permissions, c.VHost)
	if len(updated.Permissions) == 0 {
		updated.Permissions = nil
	}

	next := cloneViewUsers(cur)
	next.Users[c.Username] = updated
	return next, ChangeEvent{
		Kind:      ChangeDeletePermissions,
		Epoch:     next.Epoch,
		Usernames: []string{c.Username},
	}, nil
}

func applySetTopicACLs(cur *SnapshotView, c *SetTopicACLsCmd) (*SnapshotView, ChangeEvent, error) {
	if c == nil || c.Username == "" {
		return nil, ChangeEvent{}, fmt.Errorf("clusterauth: set_topic_acls requires username")
	}
	if err := validateTopicACLs(c.ACLs); err != nil {
		return nil, ChangeEvent{}, fmt.Errorf("clusterauth: set_topic_acls: %w", err)
	}
	existing, exists := cur.Users[c.Username]
	if !exists {
		return nil, ChangeEvent{}, fmt.Errorf("clusterauth: user %q not found", c.Username)
	}

	updated := cloneUserRecord(existing)
	updated.TopicACLs = cloneTopicACLs(c.ACLs)

	next := cloneViewUsers(cur)
	next.Users[c.Username] = updated
	return next, ChangeEvent{
		Kind:      ChangeSetTopicACLs,
		Epoch:     next.Epoch,
		Usernames: []string{c.Username},
	}, nil
}

func applyDeleteTopicACLs(cur *SnapshotView, c *DeleteTopicACLsCmd) (*SnapshotView, ChangeEvent, error) {
	if c == nil || c.Username == "" {
		return nil, ChangeEvent{}, fmt.Errorf("clusterauth: delete_topic_acls requires username")
	}
	existing, exists := cur.Users[c.Username]
	if !exists {
		return nil, ChangeEvent{}, fmt.Errorf("clusterauth: user %q not found", c.Username)
	}

	updated := cloneUserRecord(existing)
	updated.TopicACLs = nil

	next := cloneViewUsers(cur)
	next.Users[c.Username] = updated
	return next, ChangeEvent{
		Kind:      ChangeDeleteTopicACLs,
		Epoch:     next.Epoch,
		Usernames: []string{c.Username},
	}, nil
}

func applyBatchUpsert(cur *SnapshotView, c *BatchUpsertCmd) (*SnapshotView, ChangeEvent, error) {
	if c == nil || len(c.Users) == 0 {
		return nil, ChangeEvent{}, fmt.Errorf("clusterauth: batch_upsert requires at least one user")
	}
	if len(c.Users) > MaxBatchUpsert {
		return nil, ChangeEvent{}, fmt.Errorf("clusterauth: batch_upsert size %d exceeds limit %d", len(c.Users), MaxBatchUpsert)
	}

	// Validate all records up front so the batch is atomic (all-or-nothing).
	newCount := 0
	seen := make(map[string]struct{}, len(c.Users))
	for i := range c.Users {
		u := c.Users[i]
		if err := validateUserRecord(u); err != nil {
			return nil, ChangeEvent{}, fmt.Errorf("clusterauth: batch_upsert[%d]: %w", i, err)
		}
		if _, alreadySeen := seen[u.Username]; !alreadySeen {
			seen[u.Username] = struct{}{}
			if _, exists := cur.Users[u.Username]; !exists {
				newCount++
			}
		}
	}
	if len(cur.Users)+newCount > MaxUsers {
		return nil, ChangeEvent{}, fmt.Errorf("clusterauth: batch_upsert would exceed user limit %d", MaxUsers)
	}

	next := cloneViewUsers(cur)
	usernames := make([]string, 0, len(c.Users))
	for i := range c.Users {
		u := cloneUserRecord(&c.Users[i])
		next.Users[u.Username] = u
		usernames = append(usernames, u.Username)
	}
	return next, ChangeEvent{
		Kind:      ChangeBatchUpsert,
		Epoch:     next.Epoch,
		Usernames: usernames,
	}, nil
}

func applyUpsertAPIKey(cur *SnapshotView, c *UpsertAPIKeyCmd) (*SnapshotView, ChangeEvent, error) {
	if c == nil {
		return nil, ChangeEvent{}, fmt.Errorf("clusterauth: missing upsert_api_key payload")
	}
	if err := validateAPIKeyRecord(c.Key); err != nil {
		return nil, ChangeEvent{}, fmt.Errorf("clusterauth: upsert_api_key: %w", err)
	}
	existing, exists := cur.APIKeys[c.Key.ID]
	if !exists && len(cur.APIKeys)+1 > MaxAPIKeys {
		return nil, ChangeEvent{}, fmt.Errorf("clusterauth: api key count exceeds limit %d", MaxAPIKeys)
	}
	if holder, dupHash := cur.APIKeysByHash[c.Key.KeyHash]; dupHash && holder.ID != c.Key.ID {
		return nil, ChangeEvent{}, fmt.Errorf("clusterauth: api key hash already registered to key %q", holder.ID)
	}

	next := cloneViewAPIKeys(cur)
	if exists && existing.KeyHash != c.Key.KeyHash {
		delete(next.APIKeysByHash, existing.KeyHash)
	}
	cp := cloneAPIKeyRecord(&c.Key)
	next.APIKeys[cp.ID] = cp
	next.APIKeysByHash[cp.KeyHash] = cp
	return next, ChangeEvent{
		Kind:      ChangeUpsertAPIKey,
		Epoch:     next.Epoch,
		APIKeyIDs: []string{cp.ID},
	}, nil
}

func applyRevokeAPIKey(cur *SnapshotView, c *RevokeAPIKeyCmd) (*SnapshotView, ChangeEvent, error) {
	if c == nil || c.ID == "" {
		return nil, ChangeEvent{}, fmt.Errorf("clusterauth: revoke_api_key requires id")
	}
	existing, exists := cur.APIKeys[c.ID]
	if !exists {
		return nil, ChangeEvent{}, fmt.Errorf("clusterauth: api key %q not found", c.ID)
	}

	updated := cloneAPIKeyRecord(existing)
	updated.Revoked = true

	next := cloneViewAPIKeys(cur)
	next.APIKeys[updated.ID] = updated
	next.APIKeysByHash[updated.KeyHash] = updated
	return next, ChangeEvent{
		Kind:      ChangeRevokeAPIKey,
		Epoch:     next.Epoch,
		APIKeyIDs: []string{updated.ID},
	}, nil
}
