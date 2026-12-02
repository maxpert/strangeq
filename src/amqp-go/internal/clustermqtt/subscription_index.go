package clustermqtt

import (
	"cmp"
	"slices"
	"sort"
	"strings"
)

// subscriptionIndex tracks the regular subscriptions of persistent and of
// connected sessions, and connected shared groups. The derived index is protected by the Machine lock.
type subscriptionIndex struct {
	root            subscriptionIndexNode
	bySession       map[string]map[string]struct{}
	sharedBySession map[string]map[string]string
}

type subscriptionIndexNode struct {
	children map[string]*subscriptionIndexNode
	clients  map[string]indexedSubscription
	shared   map[string]*sharedSubscriptionGroup
	filter   []string // the node's filter, capacity one, set with clients
}

type indexedSubscription struct {
	qos     byte
	noLocal bool
}

// SubscriptionMatch is one of a session's queues that a topic reaches. As in
// RabbitMQ, QoS 0 filters bind the session's QoS 0 queue and the others its
// QoS 1 queue (rabbit_mqtt_processor queue_name/2). QoS is the highest granted
// among the queue's matching filters, NoLocal holds when every one of them has
// No Local (drop_local/2), and Filters lists them (the binding_keys
// annotation). Filters is shared with the index and must not be written.
type SubscriptionMatch struct {
	QoS     byte
	NoLocal bool
	Filters []string
}

type subscriptionMatch struct {
	clientID string
	SubscriptionMatch
}

type sharedSubscriptionMember struct {
	clientID string
	qos      byte
}

type sharedSubscriptionGroup struct {
	filter  string
	members []sharedSubscriptionMember // sorted by client ID on mutation
}

// SharedSubscriptionMatch is one deterministic member selected for a matching
// shared subscription group.
type SharedSubscriptionMatch struct {
	ClientID string
	Filter   string
	QoS      byte
}

func newSubscriptionIndex() *subscriptionIndex {
	return &subscriptionIndex{
		bySession:       make(map[string]map[string]struct{}),
		sharedBySession: make(map[string]map[string]string),
	}
}

func validTopicFilter(filter string) bool {
	if filter == "" || strings.IndexByte(filter, 0) >= 0 {
		return false
	}
	levels := strings.Split(filter, "/")
	for i, level := range levels {
		if strings.Contains(level, "#") && (level != "#" || i != len(levels)-1) {
			return false
		}
		if strings.Contains(level, "+") && level != "+" {
			return false
		}
	}
	return true
}

func validRegularTopicFilter(filter string) bool {
	// Shared subscriptions are selected separately and must never be queued as
	// ordinary offline deliveries. A malformed $share filter is not regular.
	return !strings.HasPrefix(filter, "$share/") && validTopicFilter(filter)
}

func parseSharedTopicFilter(raw string) (string, bool) {
	const prefix = "$share/"
	if !strings.HasPrefix(raw, prefix) {
		return "", false
	}
	rest := raw[len(prefix):]
	slash := strings.IndexByte(rest, '/')
	if slash <= 0 || strings.ContainsAny(rest[:slash], "+#\x00") {
		return "", false
	}
	filter := rest[slash+1:]
	return filter, validTopicFilter(filter)
}

func validTopicName(topic string) bool {
	return topic != "" && !strings.ContainsAny(topic, "+#\x00")
}

func (idx *subscriptionIndex) replaceSession(clientID string, session *SessionRecord) {
	if filters := idx.bySession[clientID]; filters != nil {
		for filter := range filters {
			idx.unsubscribe(clientID, filter)
		}
		delete(idx.bySession, clientID)
	}
	if filters := idx.sharedBySession[clientID]; filters != nil {
		for rawFilter, filter := range filters {
			idx.unsubscribeShared(clientID, rawFilter, filter)
		}
		delete(idx.sharedBySession, clientID)
	}
	if session == nil {
		return
	}
	for rawFilter := range session.Subscriptions {
		idx.updateFilter(clientID, session, rawFilter)
	}
}

func (idx *subscriptionIndex) updateFilter(clientID string, session *SessionRecord, rawFilter string) {
	sub, exists := session.Subscriptions[rawFilter]
	if !exists {
		if filters := idx.bySession[clientID]; filters != nil {
			if _, indexed := filters[rawFilter]; indexed {
				idx.unsubscribe(clientID, rawFilter)
				delete(filters, rawFilter)
			}
			if len(filters) == 0 {
				delete(idx.bySession, clientID)
			}
		}
		if filters := idx.sharedBySession[clientID]; filters != nil {
			if filter, indexed := filters[rawFilter]; indexed {
				idx.unsubscribeShared(clientID, rawFilter, filter)
				delete(filters, rawFilter)
			}
			if len(filters) == 0 {
				delete(idx.sharedBySession, clientID)
			}
		}
		return
	}
	if (session.SessionExpiryNS != 0 || session.Connected) && validRegularTopicFilter(rawFilter) {
		if idx.bySession[clientID] == nil {
			idx.bySession[clientID] = make(map[string]struct{})
		}
		idx.bySession[clientID][rawFilter] = struct{}{}
		idx.subscribe(clientID, rawFilter, indexedSubscription{qos: sub.QoS, noLocal: sub.NoLocal})
	}
	if filter, valid := parseSharedTopicFilter(rawFilter); valid && session.Connected {
		if idx.sharedBySession[clientID] == nil {
			idx.sharedBySession[clientID] = make(map[string]string)
		}
		idx.sharedBySession[clientID][rawFilter] = filter
		idx.subscribeShared(clientID, rawFilter, filter, sub.QoS)
	}
}

func (idx *subscriptionIndex) subscribe(clientID, filter string, sub indexedSubscription) {
	node := &idx.root
	for _, level := range strings.Split(filter, "/") {
		if node.children == nil {
			node.children = make(map[string]*subscriptionIndexNode)
		}
		next := node.children[level]
		if next == nil {
			next = &subscriptionIndexNode{}
			node.children[level] = next
		}
		node = next
	}
	if node.clients == nil {
		node.clients = make(map[string]indexedSubscription)
		node.filter = []string{filter}[:1:1]
	}
	node.clients[clientID] = sub
}

func (idx *subscriptionIndex) unsubscribe(clientID, filter string) {
	levels := strings.Split(filter, "/")
	path := make([]*subscriptionIndexNode, 1, len(levels)+1)
	path[0] = &idx.root
	node := &idx.root
	for _, level := range levels {
		node = node.children[level]
		if node == nil {
			return
		}
		path = append(path, node)
	}
	delete(node.clients, clientID)
	for i := len(levels) - 1; i >= 0; i-- {
		child := path[i+1]
		if len(child.clients) != 0 || len(child.shared) != 0 || len(child.children) != 0 {
			break
		}
		delete(path[i].children, levels[i])
	}
}

func (idx *subscriptionIndex) subscribeShared(clientID, rawFilter, filter string, qos byte) {
	node := &idx.root
	for _, level := range strings.Split(filter, "/") {
		if node.children == nil {
			node.children = make(map[string]*subscriptionIndexNode)
		}
		next := node.children[level]
		if next == nil {
			next = &subscriptionIndexNode{}
			node.children[level] = next
		}
		node = next
	}
	if node.shared == nil {
		node.shared = make(map[string]*sharedSubscriptionGroup)
	}
	group := node.shared[rawFilter]
	if group == nil {
		group = &sharedSubscriptionGroup{filter: rawFilter}
		node.shared[rawFilter] = group
	}
	position := sort.Search(len(group.members), func(i int) bool {
		return group.members[i].clientID >= clientID
	})
	if position < len(group.members) && group.members[position].clientID == clientID {
		group.members[position].qos = qos
		return
	}
	group.members = append(group.members, sharedSubscriptionMember{})
	copy(group.members[position+1:], group.members[position:])
	group.members[position] = sharedSubscriptionMember{clientID: clientID, qos: qos}
}

func (idx *subscriptionIndex) unsubscribeShared(clientID, rawFilter, filter string) {
	levels := strings.Split(filter, "/")
	path := make([]*subscriptionIndexNode, 1, len(levels)+1)
	path[0] = &idx.root
	node := &idx.root
	for _, level := range levels {
		node = node.children[level]
		if node == nil {
			return
		}
		path = append(path, node)
	}
	group := node.shared[rawFilter]
	if group == nil {
		return
	}
	position := sort.Search(len(group.members), func(i int) bool {
		return group.members[i].clientID >= clientID
	})
	if position == len(group.members) || group.members[position].clientID != clientID {
		return
	}
	copy(group.members[position:], group.members[position+1:])
	group.members[len(group.members)-1] = sharedSubscriptionMember{}
	group.members = group.members[:len(group.members)-1]
	if len(group.members) != 0 {
		return
	}
	delete(node.shared, rawFilter)
	for i := len(levels) - 1; i >= 0; i-- {
		child := path[i+1]
		if len(child.clients) != 0 || len(child.shared) != 0 || len(child.children) != 0 {
			break
		}
		delete(path[i].children, levels[i])
	}
}

// match appends to matches, which the caller passes empty, one entry per
// session queue the topic reaches, ordered by client and then QoS 0 queue
// first, and returns it. The caller's scratch keeps a match off the heap.
func (idx *subscriptionIndex) match(topic string, matches []subscriptionMatch) []subscriptionMatch {
	if len(idx.bySession) == 0 || !validTopicName(topic) {
		return matches
	}
	var levelBuf [16]string
	levels := levelBuf[:0]
	for level := range strings.SplitSeq(topic, "/") {
		levels = append(levels, level)
	}
	matches = idx.matchNode(&idx.root, levels, 0, topic[0] == '$', matches)
	// One entry per session queue: a client's QoS 0 filters and its QoS 1 or
	// 2 filters are two queues (rabbit_mqtt_processor queue_type/3).
	slices.SortFunc(matches, func(a, b subscriptionMatch) int {
		return cmp.Or(cmp.Compare(a.clientID, b.clientID), cmp.Compare(min(a.QoS, 1), min(b.QoS, 1)))
	})
	out := matches[:0]
	for _, m := range matches {
		if n := len(out) - 1; n >= 0 && out[n].clientID == m.clientID && min(out[n].QoS, 1) == min(m.QoS, 1) {
			prev := &out[n]
			prev.QoS = max(prev.QoS, m.QoS)
			prev.NoLocal = prev.NoLocal && m.NoLocal
			// node.filter has capacity one, so the append copies it.
			prev.Filters = append(prev.Filters, m.Filters...)
			continue
		}
		out = append(out, m)
	}
	return out
}

func collectIndexedClients(node *subscriptionIndexNode, matches []subscriptionMatch) []subscriptionMatch {
	if node == nil {
		return matches
	}
	for clientID, sub := range node.clients {
		matches = append(matches, subscriptionMatch{
			clientID:          clientID,
			SubscriptionMatch: SubscriptionMatch{QoS: sub.qos, NoLocal: sub.noLocal, Filters: node.filter},
		})
	}
	return matches
}

func collectIndexedShared(node *subscriptionIndexNode, groups *[]*sharedSubscriptionGroup) {
	if node == nil {
		return
	}
	for _, group := range node.shared {
		*groups = append(*groups, group)
	}
}

func (idx *subscriptionIndex) matchNode(
	node *subscriptionIndexNode,
	levels []string,
	depth int,
	dollarTopic bool,
	matches []subscriptionMatch,
) []subscriptionMatch {
	if node == nil {
		return matches
	}
	if depth == len(levels) {
		matches = collectIndexedClients(node, matches)
		if depth != 0 || !dollarTopic {
			matches = collectIndexedClients(node.children["#"], matches)
		}
		return matches
	}
	if depth != 0 || !dollarTopic {
		matches = collectIndexedClients(node.children["#"], matches)
		matches = idx.matchNode(node.children["+"], levels, depth+1, dollarTopic, matches)
	}
	return idx.matchNode(node.children[levels[depth]], levels, depth+1, dollarTopic, matches)
}

func (idx *subscriptionIndex) matchShared(topic string, nextSequence func() uint64) []SharedSubscriptionMatch {
	if len(idx.sharedBySession) == 0 || !validTopicName(topic) {
		return nil
	}
	levels := strings.Split(topic, "/")
	var groups []*sharedSubscriptionGroup
	idx.matchSharedNode(&idx.root, levels, 0, topic[0] == '$', &groups)
	if len(groups) == 0 {
		return nil
	}
	slices.SortFunc(groups, func(a, b *sharedSubscriptionGroup) int {
		return strings.Compare(a.filter, b.filter)
	})
	sequence := nextSequence()
	out := make([]SharedSubscriptionMatch, 0, len(groups))
	for _, group := range groups {
		member := group.members[sequence%uint64(len(group.members))]
		out = append(out, SharedSubscriptionMatch{
			ClientID: member.clientID,
			Filter:   group.filter,
			QoS:      member.qos,
		})
	}
	return out
}

func (idx *subscriptionIndex) matchSharedNode(
	node *subscriptionIndexNode,
	levels []string,
	depth int,
	dollarTopic bool,
	groups *[]*sharedSubscriptionGroup,
) {
	if node == nil {
		return
	}
	if depth == len(levels) {
		collectIndexedShared(node, groups)
		if depth != 0 || !dollarTopic {
			collectIndexedShared(node.children["#"], groups)
		}
		return
	}
	if depth != 0 || !dollarTopic {
		collectIndexedShared(node.children["#"], groups)
		idx.matchSharedNode(node.children["+"], levels, depth+1, dollarTopic, groups)
	}
	idx.matchSharedNode(node.children[levels[depth]], levels, depth+1, dollarTopic, groups)
}
