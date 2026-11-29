package clusterauth

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"testing"
)

func applyMustSucceed(t *testing.T, m *Machine, cmd Command) Reply {
	t.Helper()
	raw, err := EncodeCommand(cmd)
	if err != nil {
		t.Fatalf("EncodeCommand: %v", err)
	}
	replyBytes := m.Apply(raw)
	reply, err := DecodeReply(replyBytes)
	if err != nil {
		t.Fatalf("DecodeReply: %v", err)
	}
	if reply.Error != "" {
		t.Fatalf("Apply(%s) unexpected error: %s", cmd.Op, reply.Error)
	}
	return reply
}

func applyExpectError(t *testing.T, m *Machine, cmd Command) Reply {
	t.Helper()
	raw, err := EncodeCommand(cmd)
	if err != nil {
		t.Fatalf("EncodeCommand: %v", err)
	}
	reply, err := DecodeReply(m.Apply(raw))
	if err != nil {
		t.Fatalf("DecodeReply: %v", err)
	}
	if reply.Error == "" {
		t.Fatalf("Apply(%s) succeeded, want error", cmd.Op)
	}
	return reply
}

func sha256Hex(s string) string {
	sum := sha256.Sum256([]byte(s))
	return hex.EncodeToString(sum[:])
}

func TestMachine_AtomicUpsertUserAndInlineACLs(t *testing.T) {
	var events []ChangeEvent
	m := NewMachine(func(ev ChangeEvent) {
		events = append(events, ev)
	})

	viewBefore := m.View()
	if viewBefore.Epoch != 0 || len(viewBefore.Users) != 0 {
		t.Fatalf("initial view = epoch %d users %d, want 0/0", viewBefore.Epoch, len(viewBefore.Users))
	}

	reply := applyMustSucceed(t, m, Command{
		Op: OpUpsertUser,
		UpsertUser: &UpsertUserCmd{
			User: UserRecord{
				Username:     "iot-gw-1",
				PasswordHash: "$2a$10$fakehashvalue",
				Tags:         []string{"iot"},
				Permissions: map[string]VHostPerm{
					"/": {Configure: "^$", Write: "^amq\\.topic$", Read: "^gw\\.1\\..*"},
				},
				TopicACLs: []TopicACL{
					{Action: ActionPublish, Permission: PermAllow, Topic: "devices/${username}/#", QoS: []uint8{0, 1}, Retain: boolPtr(false)},
					{Action: ActionSubscribe, Permission: PermAllow, Topic: "commands/${username}/#"},
				},
			},
		},
	})
	if reply.Epoch != 1 {
		t.Fatalf("epoch = %d, want 1", reply.Epoch)
	}

	// Old view must remain immutable (lock-free reader safety).
	if len(viewBefore.Users) != 0 {
		t.Fatal("previous SnapshotView was mutated after Apply")
	}

	view := m.View()
	u, ok := view.Users["iot-gw-1"]
	if !ok {
		t.Fatal("user iot-gw-1 not found after UpsertUser")
	}
	if u.Permissions["/"].Write != "^amq\\.topic$" {
		t.Fatalf("unexpected AMQP write perm: %+v", u.Permissions["/"])
	}
	if len(u.TopicACLs) != 2 || u.TopicACLs[0].Topic != "devices/${username}/#" {
		t.Fatalf("unexpected inline TopicACLs: %+v", u.TopicACLs)
	}
	if len(events) != 1 || events[0].Kind != ChangeUpsertUser || events[0].Epoch != 1 {
		t.Fatalf("unexpected change events: %+v", events)
	}
}

func TestMachine_BatchUpsert_600UsersAtomic(t *testing.T) {
	var lastEvent ChangeEvent
	m := NewMachine(func(ev ChangeEvent) { lastEvent = ev })

	const count = 600
	users := make([]UserRecord, count)
	for i := 0; i < count; i++ {
		users[i] = UserRecord{
			Username:     fmt.Sprintf("device-%04d", i),
			PasswordHash: "$2a$04$hash",
			TopicACLs: []TopicACL{
				{Action: ActionAll, Permission: PermAllow, Topic: "devices/${username}/#"},
			},
		}
	}

	reply := applyMustSucceed(t, m, Command{
		Op:          OpBatchUpsert,
		BatchUpsert: &BatchUpsertCmd{Users: users},
	})
	if reply.Epoch != 1 {
		t.Fatalf("batch upsert epoch = %d, want 1 (single commit)", reply.Epoch)
	}
	if got := len(m.View().Users); got != count {
		t.Fatalf("user count = %d, want %d", got, count)
	}
	if lastEvent.Kind != ChangeBatchUpsert || len(lastEvent.Usernames) != count {
		t.Fatalf("unexpected batch change event: kind=%s count=%d", lastEvent.Kind, len(lastEvent.Usernames))
	}

	// Atomicity check: one invalid record in a batch must reject the entire batch.
	badBatch := []UserRecord{
		{Username: "device-new-valid", PasswordHash: "$2a$04$hash"},
		{Username: "device-bad-acl", PasswordHash: "$2a$04$hash", TopicACLs: []TopicACL{
			{Action: "invalid-action", Permission: PermAllow, Topic: "a/#"},
		}},
	}
	applyExpectError(t, m, Command{
		Op:          OpBatchUpsert,
		BatchUpsert: &BatchUpsertCmd{Users: badBatch},
	})
	if m.Epoch() != 1 {
		t.Fatalf("failed batch incremented epoch to %d, want 1", m.Epoch())
	}
	if _, exists := m.View().Users["device-new-valid"]; exists {
		t.Fatal("failed batch partially applied device-new-valid")
	}

	// Exceeding MaxBatchUpsert (1000) must be rejected.
	tooBig := make([]UserRecord, MaxBatchUpsert+1)
	for i := range tooBig {
		tooBig[i] = UserRecord{Username: fmt.Sprintf("u-%d", i)}
	}
	applyExpectError(t, m, Command{
		Op:          OpBatchUpsert,
		BatchUpsert: &BatchUpsertCmd{Users: tooBig},
	})
}

func TestMachine_DeleteUserAndPermissionsAndACLs(t *testing.T) {
	var events []ChangeEvent
	m := NewMachine(func(ev ChangeEvent) { events = append(events, ev) })

	applyMustSucceed(t, m, Command{
		Op:         OpUpsertUser,
		UpsertUser: &UpsertUserCmd{User: UserRecord{Username: "alice", PasswordHash: "h1"}},
	})
	applyMustSucceed(t, m, Command{
		Op: OpSetPermissions,
		SetPermissions: &SetPermissionsCmd{
			Username: "alice",
			VHost:    "/",
			Perm:     VHostPerm{Configure: ".*", Write: ".*", Read: ".*"},
		},
	})
	applyMustSucceed(t, m, Command{
		Op: OpSetTopicACLs,
		SetTopicACLs: &SetTopicACLsCmd{
			Username: "alice",
			ACLs:     []TopicACL{{Action: ActionPublish, Permission: PermAllow, Topic: "t/#"}},
		},
	})

	if len(m.View().Users["alice"].Permissions) != 1 || len(m.View().Users["alice"].TopicACLs) != 1 {
		t.Fatal("expected permissions and topic ACLs to be set")
	}

	applyMustSucceed(t, m, Command{
		Op:                OpDeletePermissions,
		DeletePermissions: &DeletePermissionsCmd{Username: "alice", VHost: "/"},
	})
	applyMustSucceed(t, m, Command{
		Op:              OpDeleteTopicACLs,
		DeleteTopicACLs: &DeleteTopicACLsCmd{Username: "alice"},
	})
	if len(m.View().Users["alice"].Permissions) != 0 || len(m.View().Users["alice"].TopicACLs) != 0 {
		t.Fatal("expected permissions and topic ACLs to be deleted")
	}

	applyMustSucceed(t, m, Command{
		Op:         OpDeleteUser,
		DeleteUser: &DeleteUserCmd{Username: "alice"},
	})
	if _, exists := m.View().Users["alice"]; exists {
		t.Fatal("alice still exists after DeleteUser")
	}
	last := events[len(events)-1]
	if last.Kind != ChangeDeleteUser || len(last.Usernames) != 1 || last.Usernames[0] != "alice" {
		t.Fatalf("expected ChangeDeleteUser hook for alice, got %+v", last)
	}
}

func TestMachine_APIKeysAndSnapshotRestoreRoundTrip(t *testing.T) {
	m1 := NewMachine(nil)
	applyMustSucceed(t, m1, Command{
		Op: OpUpsertUser,
		UpsertUser: &UpsertUserCmd{User: UserRecord{
			Username:     "admin",
			PasswordHash: "$2a$10$abc",
			Tags:         []string{"administrator"},
			Permissions:  map[string]VHostPerm{"/": {Configure: ".*", Write: ".*", Read: ".*"}},
			TopicACLs:    []TopicACL{{Action: ActionAll, Permission: PermAllow, Topic: "#"}},
		}},
	})

	keyHash := sha256Hex("secret-token-1")
	applyMustSucceed(t, m1, Command{
		Op: OpUpsertAPIKey,
		UpsertAPIKey: &UpsertAPIKeyCmd{Key: APIKeyRecord{
			ID:              "key-1",
			Name:            "ci-deployer",
			KeyHash:         keyHash,
			Tags:            []string{"management"},
			Scopes:          []string{"manage_users", "read_cluster"},
			ExpiresAtUnixNS: 1900000000000000000,
		}},
	})

	// Duplicate hash under a different ID must fail.
	applyExpectError(t, m1, Command{
		Op: OpUpsertAPIKey,
		UpsertAPIKey: &UpsertAPIKeyCmd{Key: APIKeyRecord{
			ID:      "key-2",
			Name:    "dup",
			KeyHash: keyHash,
		}},
	})

	// Revoke key-1.
	applyMustSucceed(t, m1, Command{
		Op:           OpRevokeAPIKey,
		RevokeAPIKey: &RevokeAPIKeyCmd{ID: "key-1"},
	})
	if !m1.View().APIKeysByHash[keyHash].Revoked {
		t.Fatal("expected key-1 to be revoked in APIKeysByHash")
	}

	// Snapshot must be deterministic across repeated calls.
	snap1, err := m1.Snapshot()
	if err != nil {
		t.Fatalf("Snapshot 1: %v", err)
	}
	snap2, err := m1.Snapshot()
	if err != nil {
		t.Fatalf("Snapshot 2: %v", err)
	}
	if !bytes.Equal(snap1, snap2) {
		t.Fatal("Snapshot output is not deterministic")
	}

	// Restore into a fresh machine and verify identical state + hook firing.
	var restoreEv ChangeEvent
	m2 := NewMachine(func(ev ChangeEvent) { restoreEv = ev })
	if err := m2.Restore(snap1); err != nil {
		t.Fatalf("Restore: %v", err)
	}
	if m2.Epoch() != m1.Epoch() {
		t.Fatalf("restored epoch = %d, want %d", m2.Epoch(), m1.Epoch())
	}
	if restoreEv.Kind != ChangeRestore || restoreEv.Epoch != m1.Epoch() {
		t.Fatalf("unexpected restore event: %+v", restoreEv)
	}
	if _, ok := m2.View().Users["admin"]; !ok {
		t.Fatal("admin missing after Restore")
	}
	if k := m2.View().APIKeysByHash[keyHash]; k == nil || !k.Revoked || k.ID != "key-1" {
		t.Fatalf("restored API key mismatch: %+v", k)
	}

	// Reject malformed/trailing-bytes snapshot.
	if err := m2.Restore(append(append([]byte(nil), snap1...), []byte("trailing")...)); err == nil {
		t.Fatal("expected Restore to reject trailing bytes")
	}
}
