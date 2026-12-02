package mqtt

import (
	"fmt"
	"reflect"
	"sync"
	"testing"
)

func TestTopicTrie_ExactAndWildcards(t *testing.T) {
	tr := NewTopicTrie()
	tr.Subscribe("c1", "sensors/room1/temp", SubscriptionOptions{QoS: 0})
	tr.Subscribe("c2", "sensors/+/temp", SubscriptionOptions{QoS: 1})
	tr.Subscribe("c3", "sensors/#", SubscriptionOptions{QoS: 2})
	tr.Subscribe("c4", "sensors/room1/#", SubscriptionOptions{QoS: 1})
	tr.Subscribe("c5", "#", SubscriptionOptions{QoS: 0})

	got := tr.Match("sensors/room1/temp")
	want := []MatchedSubscription{
		{ClientID: "c1", QoS: 0, Filters: []string{"sensors/room1/temp"}},
		{ClientID: "c2", QoS: 1, Filters: []string{"sensors/+/temp"}},
		{ClientID: "c3", QoS: 2, Filters: []string{"sensors/#"}},
		{ClientID: "c4", QoS: 1, Filters: []string{"sensors/room1/#"}},
		{ClientID: "c5", QoS: 0, Filters: []string{"#"}},
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("Match(sensors/room1/temp) = %+v, want %+v", got, want)
	}

	// Trailing '#' must match its parent topic ("sensors/room1/#" matches "sensors/room1").
	gotParent := tr.Match("sensors/room1")
	wantParent := []MatchedSubscription{
		{ClientID: "c3", QoS: 2, Filters: []string{"sensors/#"}},
		{ClientID: "c4", QoS: 1, Filters: []string{"sensors/room1/#"}},
		{ClientID: "c5", QoS: 0, Filters: []string{"#"}},
	}
	if !reflect.DeepEqual(gotParent, wantParent) {
		t.Fatalf("Match(sensors/room1) = %+v, want %+v", gotParent, wantParent)
	}
}

func TestTopicTrie_EmptyLevelPreservation(t *testing.T) {
	tr := NewTopicTrie()
	tr.Subscribe("lead", "/a", SubscriptionOptions{QoS: 0})
	tr.Subscribe("bare", "a", SubscriptionOptions{QoS: 0})
	tr.Subscribe("trail", "a/", SubscriptionOptions{QoS: 0})
	tr.Subscribe("plus", "+", SubscriptionOptions{QoS: 0})
	tr.Subscribe("leadPlus", "/+", SubscriptionOptions{QoS: 0})
	tr.Subscribe("twoPlus", "+/+", SubscriptionOptions{QoS: 0})

	check := func(topic string, wantClients ...string) {
		t.Helper()
		matches := tr.Match(topic)
		var got []string
		for _, m := range matches {
			got = append(got, m.ClientID)
		}
		if !reflect.DeepEqual(got, wantClients) {
			t.Fatalf("Match(%q) = %v, want %v", topic, got, wantClients)
		}
	}

	check("/a", "lead", "leadPlus", "twoPlus")
	check("a", "bare", "plus")
	check("a/", "trail", "twoPlus")
	check("/", "leadPlus", "twoPlus")
}

func TestTopicTrie_DollarPrefixIsolation(t *testing.T) {
	tr := NewTopicTrie()
	tr.Subscribe("all", "#", SubscriptionOptions{QoS: 1})
	tr.Subscribe("plusRoot", "+/broker/clients", SubscriptionOptions{QoS: 1})
	tr.Subscribe("sysHash", "$SYS/#", SubscriptionOptions{QoS: 1})
	tr.Subscribe("sysPlus", "$SYS/+/clients", SubscriptionOptions{QoS: 2})

	got := tr.Match("$SYS/broker/clients")
	want := []MatchedSubscription{
		{ClientID: "sysHash", QoS: 1, Filters: []string{"$SYS/#"}},
		{ClientID: "sysPlus", QoS: 2, Filters: []string{"$SYS/+/clients"}},
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("Match($SYS/broker/clients) = %+v, want %+v", got, want)
	}

	// "$SYS/#" also matches "$SYS" directly.
	gotRoot := tr.Match("$SYS")
	wantRoot := []MatchedSubscription{{ClientID: "sysHash", QoS: 1, Filters: []string{"$SYS/#"}}}
	if !reflect.DeepEqual(gotRoot, wantRoot) {
		t.Fatalf("Match($SYS) = %+v, want %+v", gotRoot, wantRoot)
	}
}

// A client's QoS 0 filters and its other filters bind different RabbitMQ
// queues (rabbit_mqtt_processor queue_name/2): one match per queue, at the
// highest QoS among that queue's filters.
func TestTopicTrie_OneMatchPerQoSQueue(t *testing.T) {
	tr := NewTopicTrie()
	tr.Subscribe("c1", "devices/+/temp", SubscriptionOptions{QoS: 0})
	tr.Subscribe("c1", "devices/#", SubscriptionOptions{QoS: 2})
	tr.Subscribe("c1", "devices/d1/temp", SubscriptionOptions{QoS: 1})

	got := tr.Match("devices/d1/temp")
	want := []MatchedSubscription{
		{ClientID: "c1", QoS: 0, Filters: []string{"devices/+/temp"}},
		{ClientID: "c1", QoS: 2, Filters: []string{"devices/#", "devices/d1/temp"}},
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("Match dedup = %+v, want %+v", got, want)
	}
}

func TestTopicTrie_SharedSubscriptionsRoundRobin(t *testing.T) {
	tr := NewTopicTrie()
	if !tr.Subscribe("w1", "$share/workers/sensors/+", SubscriptionOptions{QoS: 1}) {
		t.Fatal("Subscribe w1 failed")
	}
	if !tr.Subscribe("w2", "$share/workers/sensors/+", SubscriptionOptions{QoS: 1}) {
		t.Fatal("Subscribe w2 failed")
	}
	if !tr.Subscribe("w3", "$share/workers/sensors/+", SubscriptionOptions{QoS: 2}) {
		t.Fatal("Subscribe w3 failed")
	}
	// Separate share group receives independently.
	if !tr.Subscribe("audit1", "$share/auditors/sensors/+", SubscriptionOptions{QoS: 0}) {
		t.Fatal("Subscribe audit1 failed")
	}
	// Direct subscriber also receives every message.
	if !tr.Subscribe("monitor", "sensors/+", SubscriptionOptions{QoS: 0}) {
		t.Fatal("Subscribe monitor failed")
	}

	counts := map[string]int{}
	for i := 0; i < 9; i++ {
		matches := tr.Match("sensors/temp")
		// Exactly 3 recipients per publish: 1 from workers, 1 from auditors, 1 direct monitor.
		if len(matches) != 3 {
			t.Fatalf("publish %d: got %d matches (%+v), want 3", i, len(matches), matches)
		}
		for _, m := range matches {
			counts[m.ClientID]++
		}
	}

	if counts["w1"] != 3 || counts["w2"] != 3 || counts["w3"] != 3 {
		t.Fatalf("expected even round-robin (3,3,3), got %v", counts)
	}
	if counts["audit1"] != 9 || counts["monitor"] != 9 {
		t.Fatalf("expected audit1=9 and monitor=9, got %v", counts)
	}

	// Unsubscribe w2 and verify remaining workers still split evenly.
	if !tr.Unsubscribe("w2", "$share/workers/sensors/+") {
		t.Fatal("Unsubscribe w2 returned false")
	}
	counts2 := map[string]int{}
	for i := 0; i < 6; i++ {
		for _, m := range tr.Match("sensors/temp") {
			counts2[m.ClientID]++
		}
	}
	if counts2["w2"] != 0 || counts2["w1"] != 3 || counts2["w3"] != 3 {
		t.Fatalf("after removing w2, got counts %v, want w1=3, w3=3, w2=0", counts2)
	}
}

func TestTopicTrie_InvalidFiltersAndUnsubscribePruning(t *testing.T) {
	tr := NewTopicTrie()
	invalid := []string{
		"",
		"a/#/b",
		"a/b#",
		"a/+b",
		"a\x00b",
		"$share/",
		"$share/group",
		"$share/group/",
		"$share//a",
		"$share/g+/a",
		"$share/g#/a",
		"$share/g/a/#/b",
	}
	for _, f := range invalid {
		if tr.Subscribe("c1", f, SubscriptionOptions{QoS: 0}) {
			t.Fatalf("expected invalid filter %q to be rejected", f)
		}
	}

	if !tr.Subscribe("c1", "a/b/c", SubscriptionOptions{QoS: 1}) {
		t.Fatal("Subscribe a/b/c failed")
	}
	if !tr.Unsubscribe("c1", "a/b/c") {
		t.Fatal("Unsubscribe a/b/c returned false")
	}
	if tr.Unsubscribe("c1", "a/b/c") {
		t.Fatal("second Unsubscribe a/b/c should return false")
	}
	if len(tr.Match("a/b/c")) != 0 {
		t.Fatal("expected no matches after unsubscribe")
	}
	// Verify root pruned its empty children.
	tr.root.mu.RLock()
	remainingChildren := len(tr.root.children)
	tr.root.mu.RUnlock()
	if remainingChildren != 0 {
		t.Fatalf("expected empty trie children to be pruned, got %d", remainingChildren)
	}
}

func TestTopicTrie_ConcurrentAccess(t *testing.T) {
	tr := NewTopicTrie()
	var wg sync.WaitGroup
	for g := 0; g < 8; g++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			cid := fmt.Sprintf("c-%d", id)
			for i := 0; i < 200; i++ {
				f := fmt.Sprintf("ns/%d/+/events", i%10)
				tr.Subscribe(cid, f, SubscriptionOptions{QoS: byte(i % 3)})
				tr.Subscribe(cid, fmt.Sprintf("$share/g%d/ns/%d/#", id%2, i%10), SubscriptionOptions{QoS: 1})
				_ = tr.Match(fmt.Sprintf("ns/%d/x/events", i%10))
				tr.Unsubscribe(cid, f)
			}
		}(g)
	}
	wg.Wait()
}

func TestTopicTrie_ConcurrentSubscribeUnsubscribePruningRace(t *testing.T) {
	tr := NewTopicTrie()
	const (
		directFilter = "a/b/c/d"
		sharedFilter = "$share/grp/a/b/c/d"
		topic        = "a/b/c/d"
		iters        = 200
	)

	for round := 0; round < iters; round++ {
		var wg sync.WaitGroup
		start := make(chan struct{})

		// Churn goroutines rapidly subscribe & unsubscribe the same deep path and shareGroup,
		// triggering continuous node & shareGroup pruning.
		for g := 0; g < 4; g++ {
			wg.Add(1)
			go func(id int) {
				defer wg.Done()
				cid := fmt.Sprintf("churn-%d", id)
				<-start
				for i := 0; i < 20; i++ {
					tr.Subscribe(cid, directFilter, SubscriptionOptions{QoS: 1})
					tr.Unsubscribe(cid, directFilter)
					tr.Subscribe(cid, sharedFilter, SubscriptionOptions{QoS: 1})
					tr.Unsubscribe(cid, sharedFilter)
				}
			}(g)
		}

		// Two persistent subscribers attach concurrently with pruning and must NOT be lost
		// into an unlinked trieNode or shareGroup.
		wg.Add(2)
		go func() {
			defer wg.Done()
			<-start
			tr.Subscribe("keep-direct", directFilter, SubscriptionOptions{QoS: 2})
		}()
		go func() {
			defer wg.Done()
			<-start
			tr.Subscribe("keep-shared", sharedFilter, SubscriptionOptions{QoS: 1})
		}()

		close(start)
		wg.Wait()

		matches := tr.Match(topic)
		want := []MatchedSubscription{
			{ClientID: "keep-direct", QoS: 2, Filters: []string{directFilter}},
			{ClientID: "keep-shared", QoS: 1, SharedFilter: sharedFilter, Filters: []string{sharedFilter}},
		}
		if !reflect.DeepEqual(matches, want) {
			t.Fatalf("round %d: Match(%q) = %+v, want %+v (subscription lost to pruning race)", round, topic, matches, want)
		}

		tr.Unsubscribe("keep-direct", directFilter)
		tr.Unsubscribe("keep-shared", sharedFilter)
	}
}
