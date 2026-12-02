package mqtt

import (
	"cmp"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
)

// IsValidTopicName validates an MQTT publish topic name (non-empty, no wildcards or NUL).
func IsValidTopicName(topic string) bool {
	if topic == "" {
		return false
	}
	return !strings.ContainsAny(topic, "+#\x00")
}

// IsValidTopicFilter validates an MQTT topic filter (non-empty, no NUL, '+' occupies
// an entire level, '#' occupies an entire level and appears only as the final level).
func IsValidTopicFilter(filter string) bool {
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

// ParseSharedSubscription parses an MQTT 5.0 shared subscription filter of the form
// "$share/{ShareName}/{filter}". If rawFilter does not start with "$share/", it is
// validated as a regular topic filter and returned with isShared=false.
func ParseSharedSubscription(rawFilter string) (shareName, filter string, isShared, valid bool) {
	const prefix = "$share/"
	if !strings.HasPrefix(rawFilter, prefix) {
		return "", rawFilter, false, IsValidTopicFilter(rawFilter)
	}
	rest := rawFilter[len(prefix):]
	slash := strings.IndexByte(rest, '/')
	if slash <= 0 {
		return "", "", true, false
	}
	shareName = rest[:slash]
	filter = rest[slash+1:]
	if strings.ContainsAny(shareName, "+#\x00") {
		return "", "", true, false
	}
	if !IsValidTopicFilter(filter) {
		return "", "", true, false
	}
	return shareName, filter, true, true
}

// SubscriptionOptions are one filter's granted QoS and MQTT 5 options. ID 0
// is no Subscription Identifier.
type SubscriptionOptions struct {
	QoS               byte
	NoLocal           bool
	RetainAsPublished bool
	RetainHandling    byte
	ID                uint32
}

// MatchedSubscription identifies a regular delivery or a delivery for one
// exact shared filter. A regular match has an empty SharedFilter. As in
// RabbitMQ, a client's QoS 0 filters bind its QoS 0 queue and its other
// filters its QoS 1 queue (rabbit_mqtt_processor queue_name/2), so a client
// gets one regular match per queue the topic reaches. The filters of one queue
// merge into one match: the highest QoS, and NoLocal only when every matching
// filter has it (drop_local/2).
// Filters are the client's filters that matched, as RabbitMQ's binding_keys
// annotation records them; the session resolves Retain As Published and the
// Subscription Identifiers from them at delivery. Filters is shared with the
// trie and must not be written.
type MatchedSubscription struct {
	ClientID     string
	SharedFilter string
	Filters      []string
	QoS          byte
	NoLocal      bool
}

// merge adds one more matching filter of the same client. filters has
// capacity one, so the append copies it.
func (m *MatchedSubscription) merge(o MatchedSubscription) {
	m.QoS = max(m.QoS, o.QoS)
	m.NoLocal = m.NoLocal && o.NoLocal
	m.Filters = append(m.Filters, o.Filters...)
}

func newMatch(clientID string, o SubscriptionOptions, filters []string) MatchedSubscription {
	return MatchedSubscription{ClientID: clientID, QoS: o.QoS, NoLocal: o.NoLocal, Filters: filters}
}

// oneFilter is filter as a slice of capacity one, shared by every match of
// it without an allocation per publish.
func oneFilter(filter string) []string {
	return []string{filter}[:1:1]
}

type shareMember struct {
	clientID string
	opts     SubscriptionOptions
}

type shareGroup struct {
	filter  string
	filters []string
	mu      sync.RWMutex
	removed bool
	members []shareMember
	index   map[string]int
	rr      atomic.Uint64
}

func newShareGroup(filter string) *shareGroup {
	return &shareGroup{
		filter:  filter,
		filters: oneFilter(filter),
		index:   make(map[string]int),
	}
}

func (g *shareGroup) upsert(clientID string, opts SubscriptionOptions) bool {
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.removed {
		return false
	}
	if idx, ok := g.index[clientID]; ok {
		g.members[idx].opts = opts
		return true
	}
	g.index[clientID] = len(g.members)
	g.members = append(g.members, shareMember{clientID: clientID, opts: opts})
	return true
}

func (g *shareGroup) remove(clientID string) (removed, empty bool) {
	g.mu.Lock()
	defer g.mu.Unlock()
	idx, ok := g.index[clientID]
	if !ok {
		if len(g.members) == 0 {
			g.removed = true
		}
		return false, len(g.members) == 0
	}
	last := len(g.members) - 1
	if idx != last {
		moved := g.members[last]
		g.members[idx] = moved
		g.index[moved.clientID] = idx
	}
	g.members = g.members[:last]
	delete(g.index, clientID)
	if len(g.members) == 0 {
		g.removed = true
		return true, true
	}
	return true, false
}

func (g *shareGroup) pick() (shareMember, bool) {
	g.mu.RLock()
	defer g.mu.RUnlock()
	n := len(g.members)
	if n == 0 {
		return shareMember{}, false
	}
	idx := (g.rr.Add(1) - 1) % uint64(n)
	return g.members[idx], true
}

type trieNode struct {
	mu       sync.RWMutex
	removed  bool
	children map[string]*trieNode
	direct   map[string]SubscriptionOptions
	// filter is this node's regular filter, set with its first direct entry.
	filter []string
	shared map[string]*shareGroup
}

func newTrieNode() *trieNode {
	return &trieNode{}
}

func (n *trieNode) isEmptyLocked() bool {
	return len(n.children) == 0 && len(n.direct) == 0 && len(n.shared) == 0
}

// TopicTrie is a per-node concurrency-safe MQTT topic subscription trie supporting
// '+', '#' wildcards, empty levels, '$'-prefix isolation, shared subscriptions
// ($share/{ShareName}/{filter}) with atomic round-robin, and highest granted
// QoS per client for overlapping regular subscriptions.
type TopicTrie struct {
	root *trieNode
}

// NewTopicTrie creates an empty TopicTrie.
func NewTopicTrie() *TopicTrie {
	return &TopicTrie{root: newTrieNode()}
}

// Subscribe registers clientID for rawFilter (which may be a regular or $share/ filter)
// at the granted QoS. Returns false if rawFilter is syntactically invalid or qos > 2.
func (t *TopicTrie) Subscribe(clientID, rawFilter string, opts SubscriptionOptions) bool {
	if clientID == "" || opts.QoS > 2 {
		return false
	}
	shareName, filter, isShared, valid := ParseSharedSubscription(rawFilter)
	if !valid {
		return false
	}

	levels := strings.Split(filter, "/")
retry:
	for {
		curr := t.root
		for _, lvl := range levels {
			curr.mu.RLock()
			if curr.removed {
				curr.mu.RUnlock()
				continue retry
			}
			next := curr.children[lvl]
			curr.mu.RUnlock()
			if next == nil {
				curr.mu.Lock()
				if curr.removed {
					curr.mu.Unlock()
					continue retry
				}
				if curr.children == nil {
					curr.children = make(map[string]*trieNode)
				}
				next = curr.children[lvl]
				if next == nil {
					next = newTrieNode()
					curr.children[lvl] = next
				}
				curr.mu.Unlock()
			}
			curr = next
		}

		curr.mu.Lock()
		if curr.removed {
			curr.mu.Unlock()
			continue retry
		}
		if isShared {
			if curr.shared == nil {
				curr.shared = make(map[string]*shareGroup)
			}
			sg := curr.shared[shareName]
			if sg == nil {
				sg = newShareGroup(rawFilter)
				curr.shared[shareName] = sg
			}
			if !sg.upsert(clientID, opts) {
				curr.mu.Unlock()
				continue retry
			}
			curr.mu.Unlock()
			return true
		}
		if curr.direct == nil {
			curr.direct = make(map[string]SubscriptionOptions)
		}
		if curr.filter == nil {
			curr.filter = oneFilter(filter)
		}
		curr.direct[clientID] = opts
		curr.mu.Unlock()
		return true
	}
}

// Unsubscribe removes clientID's subscription to rawFilter and prunes empty trie nodes.
// Returns true if the subscription existed.
func (t *TopicTrie) Unsubscribe(clientID, rawFilter string) bool {
	shareName, filter, isShared, valid := ParseSharedSubscription(rawFilter)
	if !valid {
		return false
	}

	levels := strings.Split(filter, "/")
	path := make([]*trieNode, 0, len(levels)+1)
	curr := t.root
	path = append(path, curr)

	for _, lvl := range levels {
		curr.mu.RLock()
		next := curr.children[lvl]
		curr.mu.RUnlock()
		if next == nil {
			return false
		}
		curr = next
		path = append(path, curr)
	}

	var removed bool
	curr.mu.Lock()
	if isShared {
		if sg := curr.shared[shareName]; sg != nil {
			var empty bool
			removed, empty = sg.remove(clientID)
			if empty {
				delete(curr.shared, shareName)
			}
		}
	} else if curr.direct != nil {
		if _, ok := curr.direct[clientID]; ok {
			delete(curr.direct, clientID)
			removed = true
		}
	}
	curr.mu.Unlock()

	if !removed {
		return false
	}

	// Prune empty nodes bottom-up using strict parent -> child lock order.
	for i := len(levels) - 1; i >= 0; i-- {
		parent := path[i]
		lvl := levels[i]
		parent.mu.Lock()
		child := parent.children[lvl]
		if child == nil {
			parent.mu.Unlock()
			continue
		}
		child.mu.Lock()
		if child.isEmptyLocked() {
			child.removed = true
			delete(parent.children, lvl)
			child.mu.Unlock()
			parent.mu.Unlock()
		} else {
			child.mu.Unlock()
			parent.mu.Unlock()
			break
		}
	}
	return true
}

// Match returns one regular delivery per client queue the topic reaches, at
// the highest QoS granted among that queue's filters, and one independent
// delivery per matching shared group.
func (t *TopicTrie) Match(topic string) []MatchedSubscription {
	return t.match(topic, true)
}

func (t *TopicTrie) match(topic string, includeShared bool) []MatchedSubscription {
	if !IsValidTopicName(topic) {
		return nil
	}
	// Stack scratch for a typical topic and fan-out; larger ones grow.
	var levelBuf [16]string
	levels := levelBuf[:0]
	for level := range strings.SplitSeq(topic, "/") {
		levels = append(levels, level)
	}
	isDollar := topic[0] == '$'

	var matchBuf [16]MatchedSubscription
	matched := matchBuf[:0]
	var groups []*shareGroup
	var collectShared *[]*shareGroup
	if includeShared {
		collectShared = &groups
	}
	matched = t.matchNode(t.root, levels, 0, isDollar, matched, collectShared)
	if len(matched)+len(groups) == 0 {
		return nil
	}

	// One match per client queue: a client's QoS 0 filters and its QoS 1 or
	// 2 filters are two queues in RabbitMQ (rabbit_mqtt_processor
	// queue_type/3), each matching once.
	slices.SortFunc(matched, func(a, b MatchedSubscription) int {
		return cmp.Or(cmp.Compare(a.ClientID, b.ClientID), cmp.Compare(min(a.QoS, 1), min(b.QoS, 1)))
	})
	out := make([]MatchedSubscription, 0, len(matched)+len(groups))
	for _, m := range matched {
		if n := len(out) - 1; n >= 0 && out[n].ClientID == m.ClientID && min(out[n].QoS, 1) == min(m.QoS, 1) {
			out[n].merge(m)
			continue
		}
		out = append(out, m)
	}
	for _, group := range groups {
		if member, ok := group.pick(); ok {
			m := newMatch(member.clientID, member.opts, group.filters)
			m.SharedFilter = group.filter
			out = append(out, m)
		}
	}
	if len(groups) != 0 {
		slices.SortFunc(out, func(a, b MatchedSubscription) int {
			return cmp.Or(cmp.Compare(a.ClientID, b.ClientID), cmp.Compare(a.SharedFilter, b.SharedFilter), cmp.Compare(a.QoS, b.QoS))
		})
	}
	return out
}

func (t *TopicTrie) collectTerminal(node *trieNode, matched []MatchedSubscription, groups *[]*shareGroup) []MatchedSubscription {
	node.mu.RLock()
	for cid, opts := range node.direct {
		matched = append(matched, newMatch(cid, opts, node.filter))
	}
	if groups != nil {
		for _, sg := range node.shared {
			*groups = append(*groups, sg)
		}
	}
	node.mu.RUnlock()
	return matched
}

// matchNode appends the matches under node to matched and returns it; the
// slice is passed by value so match's stack scratch does not escape.
func (t *TopicTrie) matchNode(node *trieNode, levels []string, depth int, isDollar bool, matched []MatchedSubscription, groups *[]*shareGroup) []MatchedSubscription {
	node.mu.RLock()
	var hashChild, plusChild, literalChild *trieNode
	if depth == len(levels) {
		// Exact leaf match, plus trailing '#' matches parent level (e.g. "a/b/#" matches "a/b").
		for cid, opts := range node.direct {
			matched = append(matched, newMatch(cid, opts, node.filter))
		}
		if groups != nil {
			for _, sg := range node.shared {
				*groups = append(*groups, sg)
			}
		}
		if !(depth == 0 && isDollar) {
			hashChild = node.children["#"]
		}
		node.mu.RUnlock()
		if hashChild != nil {
			matched = t.collectTerminal(hashChild, matched, groups)
		}
		return matched
	}

	// MQTT §4.7.2: filters starting with '+' or '#' never match topics starting with '$'.
	if !(depth == 0 && isDollar) {
		hashChild = node.children["#"]
		plusChild = node.children["+"]
	}
	literalChild = node.children[levels[depth]]
	node.mu.RUnlock()

	if hashChild != nil {
		matched = t.collectTerminal(hashChild, matched, groups)
	}
	if plusChild != nil {
		matched = t.matchNode(plusChild, levels, depth+1, isDollar, matched, groups)
	}
	if literalChild != nil {
		matched = t.matchNode(literalChild, levels, depth+1, isDollar, matched, groups)
	}
	return matched
}
