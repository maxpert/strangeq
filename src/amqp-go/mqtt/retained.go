package mqtt

import (
	"cmp"
	"slices"
	"strings"
	"sync"
)

// RetainedMessage represents a retained MQTT message stored on the broker.
type RetainedMessage struct {
	Topic           string
	Payload         []byte
	QoS             byte
	Properties      Properties
	TimestampUnixNS int64
	ExpiresAtUnixNS int64 // 0 means no expiration
}

func (m RetainedMessage) clone() RetainedMessage {
	cp := m
	if m.Payload != nil {
		cp.Payload = append([]byte(nil), m.Payload...)
	}
	cp.Properties = m.Properties.Clone()
	return cp
}

func (m *RetainedMessage) isExpired(nowUnixNS int64) bool {
	return m.ExpiresAtUnixNS > 0 && nowUnixNS >= m.ExpiresAtUnixNS
}

type retainedNode struct {
	children map[string]*retainedNode
	msg      *RetainedMessage
}

// RetainedStore is a concurrency-safe retained MQTT message store indexed by a
// topic trie for fast wildcard Match queries.
type RetainedStore struct {
	mu       sync.RWMutex
	messages map[string]*RetainedMessage
	root     *retainedNode
}

// NewRetainedStore creates an empty RetainedStore.
func NewRetainedStore() *RetainedStore {
	return &RetainedStore{
		messages: make(map[string]*RetainedMessage),
		root:     &retainedNode{},
	}
}

// replaceFrom takes ownership of a freshly built store that has never been
// published to readers. Keep s itself stable for callers holding its pointer.
func (s *RetainedStore) replaceFrom(next *RetainedStore) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.messages = next.messages
	s.root = next.root
}

// Set stores a retained message for topic. Per MQTT §3.3.1.3, setting a retained
// message with an empty payload deletes any existing retained message for topic.
func (s *RetainedStore) Set(topic string, msg RetainedMessage) {
	if !IsValidTopicName(topic) {
		return
	}
	if len(msg.Payload) == 0 {
		s.Delete(topic)
		return
	}

	cp := msg.clone()
	cp.Topic = topic

	s.mu.Lock()
	defer s.mu.Unlock()

	s.messages[topic] = &cp
	levels := strings.Split(topic, "/")
	curr := s.root
	for _, lvl := range levels {
		if curr.children == nil {
			curr.children = make(map[string]*retainedNode)
		}
		next := curr.children[lvl]
		if next == nil {
			next = &retainedNode{}
			curr.children[lvl] = next
		}
		curr = next
	}
	curr.msg = &cp
}

// Delete removes the retained message for topic, returning true if it existed.
func (s *RetainedStore) Delete(topic string) bool {
	s.mu.Lock()
	defer s.mu.Unlock()

	if _, exists := s.messages[topic]; !exists {
		return false
	}
	delete(s.messages, topic)

	levels := strings.Split(topic, "/")
	path := make([]*retainedNode, 0, len(levels)+1)
	curr := s.root
	path = append(path, curr)
	for _, lvl := range levels {
		next := curr.children[lvl]
		if next == nil {
			return true
		}
		curr = next
		path = append(path, curr)
	}
	curr.msg = nil

	for i := len(levels) - 1; i >= 0; i-- {
		parent := path[i]
		child := path[i+1]
		if child.msg == nil && len(child.children) == 0 {
			delete(parent.children, levels[i])
		} else {
			break
		}
	}
	return true
}

// Get returns the non-expired retained message for an exact topic.
func (s *RetainedStore) Get(topic string, nowUnixNS int64) (RetainedMessage, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()

	msg, ok := s.messages[topic]
	if !ok || msg.isExpired(nowUnixNS) {
		return RetainedMessage{}, false
	}
	return msg.clone(), true
}

// Match returns all non-expired retained messages matching an MQTT wildcard filter
// via trie lookup, sorted by Topic.
func (s *RetainedStore) Match(filter string, nowUnixNS int64) []RetainedMessage {
	if !IsValidTopicFilter(filter) {
		return nil
	}
	levels := strings.Split(filter, "/")

	s.mu.RLock()
	var out []RetainedMessage
	s.matchLocked(s.root, levels, 0, nowUnixNS, &out)
	s.mu.RUnlock()

	slices.SortFunc(out, func(a, b RetainedMessage) int {
		return cmp.Compare(a.Topic, b.Topic)
	})
	return out
}

// Prefix returns all non-expired retained messages whose topics have the
// literal prefix, sorted by Topic. As with a root-level "#" subscription,
// topics whose first level begins with '$' are excluded.
func (s *RetainedStore) Prefix(prefix string, nowUnixNS int64) []RetainedMessage {
	levels := strings.Split(prefix, "/")

	s.mu.RLock()
	node := s.root
	for depth, level := range levels[:len(levels)-1] {
		if depth == 0 && strings.HasPrefix(level, "$") {
			s.mu.RUnlock()
			return nil
		}
		node = node.children[level]
		if node == nil {
			s.mu.RUnlock()
			return nil
		}
	}

	last := levels[len(levels)-1]
	var out []RetainedMessage
	for level, child := range node.children {
		if node == s.root && strings.HasPrefix(level, "$") {
			continue
		}
		if strings.HasPrefix(level, last) {
			s.collectSubtreeLocked(child, nowUnixNS, &out)
		}
	}
	s.mu.RUnlock()

	slices.SortFunc(out, func(a, b RetainedMessage) int {
		return cmp.Compare(a.Topic, b.Topic)
	})
	return out
}

func (s *RetainedStore) matchLocked(node *retainedNode, levels []string, depth int, nowUnixNS int64, out *[]RetainedMessage) {
	if node == nil {
		return
	}
	if depth == len(levels) {
		if node.msg != nil && !node.msg.isExpired(nowUnixNS) {
			*out = append(*out, node.msg.clone())
		}
		return
	}

	lvl := levels[depth]
	switch lvl {
	case "#":
		// '#' matches current node (parent level, e.g. "a/b/#" matches "a/b") and all descendants.
		if depth > 0 && node.msg != nil && !node.msg.isExpired(nowUnixNS) {
			*out = append(*out, node.msg.clone())
		}
		for k, child := range node.children {
			if depth == 0 && strings.HasPrefix(k, "$") {
				continue
			}
			s.collectSubtreeLocked(child, nowUnixNS, out)
		}
	case "+":
		for k, child := range node.children {
			if depth == 0 && strings.HasPrefix(k, "$") {
				continue
			}
			s.matchLocked(child, levels, depth+1, nowUnixNS, out)
		}
	default:
		if child := node.children[lvl]; child != nil {
			s.matchLocked(child, levels, depth+1, nowUnixNS, out)
		}
	}
}

func (s *RetainedStore) collectSubtreeLocked(node *retainedNode, nowUnixNS int64, out *[]RetainedMessage) {
	if node.msg != nil && !node.msg.isExpired(nowUnixNS) {
		*out = append(*out, node.msg.clone())
	}
	for _, child := range node.children {
		s.collectSubtreeLocked(child, nowUnixNS, out)
	}
}

// List returns all non-expired retained messages sorted by Topic.
func (s *RetainedStore) List(nowUnixNS int64) []RetainedMessage {
	s.mu.RLock()
	out := make([]RetainedMessage, 0, len(s.messages))
	for _, msg := range s.messages {
		if !msg.isExpired(nowUnixNS) {
			out = append(out, msg.clone())
		}
	}
	s.mu.RUnlock()

	slices.SortFunc(out, func(a, b RetainedMessage) int {
		return cmp.Compare(a.Topic, b.Topic)
	})
	return out
}

// Len returns the number of stored entries (including not-yet-deleted expired entries).
func (s *RetainedStore) Len() int {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return len(s.messages)
}
