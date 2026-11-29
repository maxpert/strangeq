package clusterauth

import "testing"

func boolPtr(v bool) *bool { return &v }

func TestMatchMQTTTopic(t *testing.T) {
	tests := []struct {
		name   string
		filter string
		topic  string
		want   bool
	}{
		// Exact matches and empty-level preservation ("/a" != "a" != "a/")
		{name: "exact_single", filter: "sensors", topic: "sensors", want: true},
		{name: "exact_multi", filter: "sensors/temp/room1", topic: "sensors/temp/room1", want: true},
		{name: "leading_slash_mismatch", filter: "/a", topic: "a", want: false},
		{name: "trailing_slash_mismatch", filter: "a/", topic: "a", want: false},
		{name: "leading_vs_trailing_slash", filter: "/a", topic: "a/", want: false},
		{name: "leading_slash_exact", filter: "/a", topic: "/a", want: true},
		{name: "trailing_slash_exact", filter: "a/", topic: "a/", want: true},
		{name: "root_slash_exact", filter: "/", topic: "/", want: true},

		// Single-level wildcard '+' (MQTT 3.1.1 §4.7.1.3)
		{name: "plus_middle", filter: "sensors/+/temp", topic: "sensors/room1/temp", want: true},
		{name: "plus_no_multi_level", filter: "sensors/+/temp", topic: "sensors/a/b/temp", want: false},
		{name: "plus_matches_empty_trailing", filter: "sport/tennis/+", topic: "sport/tennis/", want: true},
		{name: "plus_not_parent", filter: "sport/tennis/+", topic: "sport/tennis", want: false},
		{name: "plus_plus_matches_leading_slash", filter: "+/+", topic: "/finance", want: true},
		{name: "slash_plus_matches_leading_slash", filter: "/+", topic: "/finance", want: true},
		{name: "single_plus_not_leading_slash", filter: "+", topic: "/finance", want: false},
		{name: "plus_rejects_hash_subscribe", filter: "devices/alice/+", topic: "devices/alice/#", want: false},
		{name: "plus_matches_plus_subscribe", filter: "devices/alice/+", topic: "devices/alice/+", want: true},

		// Multi-level wildcard '#' (MQTT 3.1.1 §4.7.1.2)
		{name: "hash_root", filter: "#", topic: "a/b/c", want: true},
		{name: "hash_parent_level", filter: "sport/tennis/player1/#", topic: "sport/tennis/player1", want: true},
		{name: "hash_trailing_slash", filter: "sport/tennis/player1/#", topic: "sport/tennis/player1/", want: true},
		{name: "hash_one_child", filter: "sport/tennis/player1/#", topic: "sport/tennis/player1/ranking", want: true},
		{name: "hash_deep_child", filter: "sport/tennis/player1/#", topic: "sport/tennis/player1/score/wimbledon", want: true},
		{name: "hash_prefix_mismatch", filter: "sport/tennis/player1/#", topic: "sport/tennis", want: false},
		{name: "hash_matches_sub_hash", filter: "devices/alice/#", topic: "devices/alice/sensors/#", want: true},

		// '$'-prefix rule (MQTT 3.1.1 §4.7.2)
		{name: "dollar_blocked_by_hash", filter: "#", topic: "$SYS/broker/clients", want: false},
		{name: "dollar_blocked_by_plus", filter: "+/broker/clients", topic: "$SYS/broker/clients", want: false},
		{name: "dollar_blocked_by_plus_hash", filter: "+/#", topic: "$SYS/broker/clients", want: false},
		{name: "dollar_allowed_explicit_hash", filter: "$SYS/#", topic: "$SYS/broker/clients", want: true},
		{name: "dollar_allowed_explicit_plus", filter: "$SYS/+/clients", topic: "$SYS/broker/clients", want: true},
		{name: "dollar_allowed_exact", filter: "$SYS/broker", topic: "$SYS/broker", want: true},

		// Invalid syntax rejected
		{name: "empty_filter", filter: "", topic: "a", want: false},
		{name: "empty_topic", filter: "a", topic: "", want: false},
		{name: "hash_not_terminal", filter: "a/#/b", topic: "a/x/b", want: false},
		{name: "hash_partial_level", filter: "a/b#", topic: "a/bx", want: false},
		{name: "plus_partial_level", filter: "a/b+", topic: "a/bx", want: false},
		{name: "nul_in_topic", filter: "a/#", topic: "a/\x00b", want: false},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got := MatchMQTTTopic(tc.filter, tc.topic)
			if got != tc.want {
				t.Fatalf("MatchMQTTTopic(%q, %q) = %v, want %v", tc.filter, tc.topic, got, tc.want)
			}
		})
	}
}

func TestExpandTopicTemplate_WildcardInjectionDefense(t *testing.T) {
	// Normal substitution
	got, ok := ExpandTopicTemplate("devices/${username}/${clientid}/telemetry", "alice", "dev-01")
	if !ok || got != "devices/alice/dev-01/telemetry" {
		t.Fatalf("normal expand = (%q, %v), want (devices/alice/dev-01/telemetry, true)", got, ok)
	}

	// Double-expansion defense: username containing "${clientid}" must not be expanded again.
	got, ok = ExpandTopicTemplate("devices/${username}/data", "${clientid}", "dev-01")
	if !ok || got != "devices/${clientid}/data" {
		t.Fatalf("double-expansion guard = (%q, %v), want (devices/${clientid}/data, true)", got, ok)
	}

	// Wildcard / level injection attempts MUST be rejected.
	badInputs := []struct {
		name     string
		pattern  string
		username string
		clientID string
	}{
		{"user_hash", "devices/${username}/#", "#", "c1"},
		{"user_plus", "devices/${username}/#", "+", "c1"},
		{"user_slash", "devices/${username}/#", "alice/bob", "c1"},
		{"user_empty", "devices/${username}/#", "", "c1"},
		{"user_nul", "devices/${username}/#", "a\x00b", "c1"},
		{"client_hash", "clients/${clientid}/+", "u1", "#"},
		{"client_plus", "clients/${clientid}/+", "u1", "x+y"},
		{"client_slash", "clients/${clientid}/+", "u1", "a/b"},
		{"client_empty", "clients/${clientid}/+", "u1", ""},
	}
	for _, tc := range badInputs {
		t.Run(tc.name, func(t *testing.T) {
			if out, ok := ExpandTopicTemplate(tc.pattern, tc.username, tc.clientID); ok {
				t.Fatalf("ExpandTopicTemplate(%q, %q, %q) unexpectedly succeeded with %q", tc.pattern, tc.username, tc.clientID, out)
			}
		})
	}
}

func TestEvaluateTopicACLs_PrecedenceAndConstraints(t *testing.T) {
	acls := []TopicACL{
		// Deny retained publishes on secret subtopic first
		{Action: ActionPublish, Permission: PermDeny, Topic: "devices/${username}/secret/#"},
		// Allow publish on own devices without retain, QoS 0 or 1 only
		{Action: ActionPublish, Permission: PermAllow, Topic: "devices/${username}/${clientid}/#", QoS: []uint8{0, 1}, Retain: boolPtr(false)},
		// Allow publish with retain on status topic
		{Action: ActionPublish, Permission: PermAllow, Topic: "devices/${username}/status", Retain: boolPtr(true)},
		// Deny retained messages on alerts, then allow non-retained alerts
		{Action: ActionPublish, Permission: PermDeny, Topic: "alerts/#", Retain: boolPtr(true)},
		{Action: ActionPublish, Permission: PermAllow, Topic: "alerts/#"},
		// Allow subscribe to own commands
		{Action: ActionSubscribe, Permission: PermAllow, Topic: "commands/${username}/#"},
	}

	// First-match-wins: explicit deny overrides later allow
	if EvaluateTopicACLs(acls, "alice", "c1", ActionPublish, "devices/alice/secret/key", 0, false) {
		t.Fatal("expected deny rule to win over later rules")
	}

	// Allowed publish within QoS and non-retained
	if !EvaluateTopicACLs(acls, "alice", "c1", ActionPublish, "devices/alice/c1/temp", 1, false) {
		t.Fatal("expected publish to own device topic QoS 1 non-retained to be allowed")
	}

	// Rejected by QoS constraint (QoS 2 not in [0,1])
	if EvaluateTopicACLs(acls, "alice", "c1", ActionPublish, "devices/alice/c1/temp", 2, false) {
		t.Fatal("expected QoS 2 to be denied by QoS constraint")
	}

	// Rejected by Retain: false constraint
	if EvaluateTopicACLs(acls, "alice", "c1", ActionPublish, "devices/alice/c1/temp", 0, true) {
		t.Fatal("expected retain=true to be denied by Retain:false allow rule")
	}

	// Retain: true allows both retained and non-retained
	if !EvaluateTopicACLs(acls, "alice", "c1", ActionPublish, "devices/alice/status", 0, true) {
		t.Fatal("expected retain=true on status topic to be allowed")
	}
	if !EvaluateTopicACLs(acls, "alice", "c1", ActionPublish, "devices/alice/status", 0, false) {
		t.Fatal("expected retain=false on status topic with Retain:true to be allowed")
	}

	// Deny with Retain: true blocks retained alerts but falls through to allow non-retained
	if EvaluateTopicACLs(acls, "alice", "c1", ActionPublish, "alerts/fire", 0, true) {
		t.Fatal("expected retained alert to be denied")
	}
	if !EvaluateTopicACLs(acls, "alice", "c1", ActionPublish, "alerts/fire", 0, false) {
		t.Fatal("expected non-retained alert to fall through and be allowed")
	}

	// Subscribe action isolation
	if !EvaluateTopicACLs(acls, "alice", "c1", ActionSubscribe, "commands/alice/+", 1, false) {
		t.Fatal("expected subscribe to commands/alice/+ to be allowed")
	}
	if EvaluateTopicACLs(acls, "alice", "c1", ActionSubscribe, "commands/bob/#", 1, false) {
		t.Fatal("expected subscribe to another user's commands to be denied")
	}

	// Publish with wildcards in topic name MUST be denied
	if EvaluateTopicACLs(acls, "alice", "c1", ActionPublish, "alerts/+", 0, false) {
		t.Fatal("expected publish to wildcard topic to be denied")
	}

	// Wildcard injection in username MUST NOT widen ACL
	if EvaluateTopicACLs(acls, "#", "c1", ActionSubscribe, "commands/bob/reboot", 0, false) {
		t.Fatal("expected wildcard-injected username '#' to be denied")
	}

	// Default deny on empty ACL list
	if EvaluateTopicACLs(nil, "alice", "c1", ActionPublish, "any/topic", 0, false) {
		t.Fatal("expected default deny for empty ACL list")
	}
}
