package mqtt

import (
	"errors"
	"fmt"
	"strings"
)

var (
	// ErrInvalidTopicFilter is returned when an MQTT topic filter is syntactically invalid.
	ErrInvalidTopicFilter = errors.New("mqtt: invalid topic filter")

	// ErrInvalidBindingKey is returned when an AMQP topic binding key cannot be
	// represented as a valid MQTT topic filter.
	ErrInvalidBindingKey = errors.New("mqtt: invalid AMQP binding key")

	// ErrReservedTopicPrefix is returned when a filter or binding starts with '$'
	// (reserved for broker-internal $SYS and $share namespaces per MQTT §4.7.2).
	ErrReservedTopicPrefix = errors.New("mqtt: topics starting with '$' cannot be bridged")
)

// MQTTTopicToAMQPRoutingKey translates a concrete MQTT topic name to an AMQP
// topic exchange routing key by replacing '/' separators with '.'.
func MQTTTopicToAMQPRoutingKey(topic string) string {
	if strings.IndexByte(topic, '/') < 0 {
		return topic
	}
	var b strings.Builder
	b.Grow(len(topic))
	for i := 0; i < len(topic); i++ {
		if topic[i] == '/' {
			b.WriteByte('.')
		} else {
			b.WriteByte(topic[i])
		}
	}
	return b.String()
}

// AMQPRoutingKeyToMQTTTopic translates an AMQP topic exchange routing key to a
// concrete MQTT topic name by replacing '.' separators with '/'.
func AMQPRoutingKeyToMQTTTopic(key string) string {
	if strings.IndexByte(key, '.') < 0 {
		return key
	}
	var b strings.Builder
	b.Grow(len(key))
	for i := 0; i < len(key); i++ {
		if key[i] == '.' {
			b.WriteByte('/')
		} else {
			b.WriteByte(key[i])
		}
	}
	return b.String()
}

// MQTTFilterToAMQPBindingKey validates an MQTT topic filter and translates it
// into an AMQP topic exchange binding key ('/' -> '.', '+' -> '*', '#' -> '#').
// Filters starting with '$' (such as $SYS/... or $share/...) are rejected per
// MQTT §4.7.2.
func MQTTFilterToAMQPBindingKey(filter string) (string, error) {
	if filter == "" || strings.IndexByte(filter, 0) >= 0 {
		return "", fmt.Errorf("%w: empty or contains NUL", ErrInvalidTopicFilter)
	}
	if filter[0] == '$' {
		return "", fmt.Errorf("%w: %q", ErrReservedTopicPrefix, filter)
	}

	var b strings.Builder
	needsBuild := false
	for start := 0; ; {
		rel := strings.IndexByte(filter[start:], '/')
		end := len(filter)
		if rel >= 0 {
			end = start + rel
		}
		lvl := filter[start:end]
		isLast := rel < 0

		switch lvl {
		case "#":
			if !isLast {
				return "", fmt.Errorf("%w: '#' must be the final level in %q", ErrInvalidTopicFilter, filter)
			}
			if needsBuild {
				b.WriteByte('#')
			}
		case "+":
			if !needsBuild {
				b.Grow(len(filter))
				b.WriteString(filter[:start])
				needsBuild = true
			}
			b.WriteByte('*')
		default:
			if strings.ContainsAny(lvl, "+#*.") {
				return "", fmt.Errorf("%w: invalid character in level %q of %q", ErrInvalidTopicFilter, lvl, filter)
			}
			if needsBuild {
				b.WriteString(lvl)
			}
		}

		if isLast {
			break
		}
		if !needsBuild {
			b.Grow(len(filter))
			b.WriteString(filter[:end])
			needsBuild = true
		}
		b.WriteByte('.')
		start = end + 1
	}

	if !needsBuild {
		return filter, nil
	}
	return b.String(), nil
}

// AMQPBindingKeyToMQTTFilter validates an AMQP topic exchange binding key and
// translates it into an MQTT topic filter ('.' -> '/', '*' -> '+', trailing '#' -> '#').
// Mid-pattern '#' wildcards (e.g. "a.#.b" or "#.b") are rejected because MQTT
// only permits '#' as the final topic level.
func AMQPBindingKeyToMQTTFilter(binding string) (string, error) {
	if binding == "" || strings.IndexByte(binding, 0) >= 0 {
		return "", fmt.Errorf("%w: empty or contains NUL", ErrInvalidBindingKey)
	}
	if binding[0] == '$' {
		return "", fmt.Errorf("%w: %q", ErrReservedTopicPrefix, binding)
	}

	var b strings.Builder
	needsBuild := false
	for start := 0; ; {
		rel := strings.IndexByte(binding[start:], '.')
		end := len(binding)
		if rel >= 0 {
			end = start + rel
		}
		word := binding[start:end]
		isLast := rel < 0

		switch word {
		case "#":
			if !isLast {
				return "", fmt.Errorf("%w: '#' is only valid as the final level in MQTT (%q)", ErrInvalidBindingKey, binding)
			}
			if needsBuild {
				b.WriteByte('#')
			}
		case "*":
			if !needsBuild {
				b.Grow(len(binding))
				b.WriteString(binding[:start])
				needsBuild = true
			}
			b.WriteByte('+')
		default:
			if strings.ContainsAny(word, "*#+/") {
				return "", fmt.Errorf("%w: invalid character in word %q of %q", ErrInvalidBindingKey, word, binding)
			}
			if needsBuild {
				b.WriteString(word)
			}
		}

		if isLast {
			break
		}
		if !needsBuild {
			b.Grow(len(binding))
			b.WriteString(binding[:end])
			needsBuild = true
		}
		b.WriteByte('/')
		start = end + 1
	}

	if !needsBuild {
		return binding, nil
	}
	return b.String(), nil
}
