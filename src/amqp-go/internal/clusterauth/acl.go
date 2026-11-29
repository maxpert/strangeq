package clusterauth

import (
	"slices"
	"strings"
)

// isValidTopicFilter checks MQTT 3.1.1/5.0 topic filter syntax:
//   - Non-empty, no NUL bytes.
//   - '+' must occupy an entire level on its own.
//   - '#' must occupy an entire level on its own and appear only as the final level.
func isValidTopicFilter(filter string) bool {
	if filter == "" || strings.IndexByte(filter, 0) >= 0 {
		return false
	}
	levels := strings.Split(filter, "/")
	for i, lvl := range levels {
		if strings.Contains(lvl, "#") {
			if lvl != "#" || i != len(levels)-1 {
				return false
			}
		}
		if strings.Contains(lvl, "+") && lvl != "+" {
			return false
		}
	}
	return true
}

// isValidTopicFilterTemplate validates an ACL topic pattern that may contain
// ${username} and ${clientid} placeholders.
func isValidTopicFilterTemplate(pattern string) bool {
	expanded := strings.NewReplacer("${username}", "u", "${clientid}", "c").Replace(pattern)
	return isValidTopicFilter(expanded)
}

// hasForbiddenTemplateChars reports whether a substituted template value
// contains MQTT wildcard, level separator, or NUL characters that could
// widen or break a topic filter (wildcard injection defense).
func hasForbiddenTemplateChars(val string) bool {
	return val == "" || strings.ContainsAny(val, "/+#\x00")
}

// ExpandTopicTemplate substitutes ${username} and ${clientid} in a single pass
// (preventing double expansion). Returns ("", false) if a referenced variable is
// empty or contains '/', '+', '#', or NUL.
func ExpandTopicTemplate(pattern, username, clientID string) (string, bool) {
	if pattern == "" {
		return "", false
	}
	usesUser := strings.Contains(pattern, "${username}")
	usesClient := strings.Contains(pattern, "${clientid}")
	if usesUser && hasForbiddenTemplateChars(username) {
		return "", false
	}
	if usesClient && hasForbiddenTemplateChars(clientID) {
		return "", false
	}
	if !usesUser && !usesClient {
		return pattern, true
	}
	expanded := strings.NewReplacer(
		"${username}", username,
		"${clientid}", clientID,
	).Replace(pattern)
	return expanded, true
}

// MatchMQTTTopic matches topic against an MQTT topic filter per MQTT 3.1.1/5.0 §4.7:
//   - '/' delimiter with empty-level preservation ("/a" != "a" != "a/").
//   - '+' matches exactly one level (never matches a '#' wildcard in a subscribe filter).
//   - '#' at the final level matches zero or more remaining levels (including parent).
//   - '$'-prefix rule: filters starting with '+' or '#' never match topics starting with '$'.
func MatchMQTTTopic(filter, topic string) bool {
	if topic == "" || strings.IndexByte(topic, 0) >= 0 || !isValidTopicFilter(filter) {
		return false
	}

	// MQTT §4.7.2: A Server MUST NOT match Topic Filters starting with a
	// wildcard character (# or +) with Topic Names beginning with a $ character.
	if topic[0] == '$' && (filter[0] == '#' || filter[0] == '+') {
		return false
	}

	filterLevels := strings.Split(filter, "/")
	topicLevels := strings.Split(topic, "/")

	for i := 0; i < len(filterLevels); i++ {
		fl := filterLevels[i]
		if fl == "#" {
			return true
		}
		if i >= len(topicLevels) {
			return false
		}
		tl := topicLevels[i]
		if fl == "+" {
			// Single-level '+' in an ACL must never authorize a multi-level '#'
			// subscribe filter.
			if tl == "#" {
				return false
			}
			continue
		}
		if fl != tl {
			return false
		}
	}

	return len(filterLevels) == len(topicLevels)
}

// EvaluateTopicACLs evaluates an ordered slice of MQTT TopicACLs with
// first-match-wins semantics and default-deny when no rule matches.
func EvaluateTopicACLs(acls []TopicACL, username, clientID, action, topic string, qos uint8, retain bool) bool {
	if action != ActionPublish && action != ActionSubscribe {
		return false
	}
	if qos > 2 || topic == "" {
		return false
	}
	// Publish topics are concrete topic names and must not contain wildcards.
	if action == ActionPublish && strings.ContainsAny(topic, "+#") {
		return false
	}
	// Subscribe filters must themselves be syntactically valid MQTT filters.
	if action == ActionSubscribe && !isValidTopicFilter(topic) {
		return false
	}

	for i := range acls {
		rule := &acls[i]
		if rule.Action != ActionAll && rule.Action != action {
			continue
		}
		if len(rule.QoS) > 0 && !slices.Contains(rule.QoS, qos) {
			continue
		}
		if rule.Retain != nil {
			if rule.Permission == PermAllow {
				// Retain: false means retain is NOT permitted by this allow rule.
				// Retain: true means retain IS permitted (both retained and non-retained allowed).
				if !*rule.Retain && retain {
					continue
				}
			} else {
				// On deny rules, Retain matches the exact retain flag being denied.
				if *rule.Retain != retain {
					continue
				}
			}
		}

		expanded, ok := ExpandTopicTemplate(rule.Topic, username, clientID)
		if !ok {
			continue
		}
		if !MatchMQTTTopic(expanded, topic) {
			continue
		}
		return rule.Permission == PermAllow
	}

	return false
}
