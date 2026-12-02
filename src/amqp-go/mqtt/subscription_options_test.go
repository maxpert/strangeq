package mqtt_test

import (
	"slices"
	"testing"
	"time"

	"github.com/maxpert/amqp-go/mqtt"
)

// The MQTT 5 subscription options as RabbitMQ 4.4 applies them
// (rabbit_mqtt_processor): No Local drops a publisher's own session only when
// every filter of that session matching the topic has No Local
// (drop_local/2); RETAIN on a forwarded message is the published flag when
// any matching filter has Retain As Published (retain/3); the PUBLISH lists
// the identifier of every matching filter that has one
// (maybe_add_subscription_ids/3). Overlapping filters of one QoS bind one
// queue, so they give one delivery; identifiers and RETAIN are resolved when
// the queue delivers, from the session's subscriptions at that moment
// (maybe_publish_to_client/4).

func subscribeV5(t *testing.T, c *testClient, packetID uint16, id uint32, subs ...mqtt.Subscription) {
	t.Helper()
	p := &mqtt.SubscribePacket{PacketID: packetID, Subscriptions: subs}
	if id != 0 {
		p.Properties.SubscriptionIdentifiers = []uint32{id}
	}
	c.send(p)
	ack := c.mustRecv(2 * time.Second).(*mqtt.SubAckPacket)
	for i, rc := range ack.ReasonCodes {
		if rc > 2 {
			t.Fatalf("SUBACK[%d] = %#x", i, rc)
		}
	}
}

func publishQoS1(t *testing.T, c *testClient, packetID uint16, topic string, retain bool) {
	t.Helper()
	c.send(&mqtt.PublishPacket{QoS: 1, PacketID: packetID, Retain: retain, Topic: topic, Payload: []byte(topic)})
}

// recvPublishes reads until quiet, acking QoS 1, and returns the PUBLISH
// packets; a publisher's own PUBACK is skipped.
func recvPublishes(t *testing.T, c *testClient, quiet time.Duration) []*mqtt.PublishPacket {
	t.Helper()
	var out []*mqtt.PublishPacket
	for {
		pkt, err := c.recv(quiet)
		if err != nil {
			return out
		}
		switch p := pkt.(type) {
		case *mqtt.PublishPacket:
			out = append(out, p)
			if p.QoS == 1 {
				c.send(&mqtt.PubAckPacket{PacketID: p.PacketID})
			}
		case *mqtt.PubAckPacket:
		default:
			t.Fatalf("unexpected %T", pkt)
		}
	}
}

func TestServer_NoLocalDropsOwnPublicationUnlessAnOverlapAllowsIt(t *testing.T) {
	srv := startTestServer(t, nil)
	addr := srv.Addr().String()
	self := dialMQTT(t, addr, mqtt.ProtocolMQTT50)
	self.connect("nl-self", "", "", nil)
	other := dialMQTT(t, addr, mqtt.ProtocolMQTT50)
	other.connect("nl-other", "", "", nil)
	subscribeV5(t, self, 1, 0, mqtt.Subscription{TopicFilter: "nl/a", QoS: 1, NoLocal: true})
	subscribeV5(t, other, 1, 0, mqtt.Subscription{TopicFilter: "nl/a", QoS: 1, NoLocal: true})

	publishQoS1(t, self, 10, "nl/a", false)
	if got := recvPublishes(t, self, 300*time.Millisecond); len(got) != 0 {
		t.Fatalf("No Local: the publisher received its own message %d times", len(got))
	}
	if got := recvPublishes(t, other, 300*time.Millisecond); len(got) != 1 {
		t.Fatalf("No Local applies only to the publisher's own session: other got %d, want 1", len(got))
	}

	// An overlapping filter without No Local makes the session a target again,
	// still once.
	subscribeV5(t, self, 2, 0, mqtt.Subscription{TopicFilter: "nl/+", QoS: 1})
	publishQoS1(t, self, 11, "nl/a", false)
	if got := recvPublishes(t, self, 300*time.Millisecond); len(got) != 1 {
		t.Fatalf("overlap without No Local: self got %d, want 1", len(got))
	}

	// Re-subscribing replaces the options: nl/+ with No Local drops it again.
	subscribeV5(t, self, 3, 0, mqtt.Subscription{TopicFilter: "nl/+", QoS: 1, NoLocal: true})
	publishQoS1(t, self, 12, "nl/a", false)
	if got := recvPublishes(t, self, 300*time.Millisecond); len(got) != 0 {
		t.Fatalf("replaced options: self got %d, want 0", len(got))
	}
}

func TestServer_RetainAsPublishedKeepsTheFlagOnLiveDelivery(t *testing.T) {
	srv := startTestServer(t, nil)
	addr := srv.Addr().String()
	keep := dialMQTT(t, addr, mqtt.ProtocolMQTT50)
	keep.connect("rap-keep", "", "", nil)
	clear := dialMQTT(t, addr, mqtt.ProtocolMQTT50)
	clear.connect("rap-clear", "", "", nil)
	overlap := dialMQTT(t, addr, mqtt.ProtocolMQTT50)
	overlap.connect("rap-overlap", "", "", nil)
	pub := dialMQTT(t, addr, mqtt.ProtocolMQTT50)
	pub.connect("rap-pub", "", "", nil)
	subscribeV5(t, keep, 1, 0, mqtt.Subscription{TopicFilter: "rap/t", QoS: 1, RetainAsPublished: true})
	subscribeV5(t, clear, 1, 0, mqtt.Subscription{TopicFilter: "rap/t", QoS: 1})
	subscribeV5(t, overlap, 1, 0, mqtt.Subscription{TopicFilter: "rap/t", QoS: 1},
		mqtt.Subscription{TopicFilter: "rap/#", QoS: 1, RetainAsPublished: true})

	publishQoS1(t, pub, 1, "rap/t", true)
	for _, tc := range []struct {
		name string
		c    *testClient
		want bool
	}{{"RAP=1", keep, true}, {"RAP=0", clear, false}, {"overlap, one RAP=1", overlap, true}} {
		got := recvPublishes(t, tc.c, 300*time.Millisecond)
		if len(got) != 1 || got[0].Retain != tc.want {
			t.Fatalf("%s: got %d publishes, retain=%v; want 1, retain=%v", tc.name, len(got), len(got) == 1 && got[0].Retain, tc.want)
		}
	}

	// A message published without RETAIN is never forwarded with it.
	publishQoS1(t, pub, 2, "rap/t", false)
	if got := recvPublishes(t, keep, 300*time.Millisecond); len(got) != 1 || got[0].Retain {
		t.Fatalf("RAP=1, published retain=0: got %+v", got)
	}

	// The retained replay on a new subscription keeps RETAIN=1 whatever RAP is.
	late := dialMQTT(t, addr, mqtt.ProtocolMQTT50)
	late.connect("rap-late", "", "", nil)
	subscribeV5(t, late, 1, 0, mqtt.Subscription{TopicFilter: "rap/t", QoS: 1})
	if got := recvPublishes(t, late, 300*time.Millisecond); len(got) != 1 || !got[0].Retain {
		t.Fatalf("retained replay: got %+v", got)
	}
}

func TestServer_SubscriptionIdentifiersOfEveryMatchingFilter(t *testing.T) {
	srv := startTestServer(t, nil)
	addr := srv.Addr().String()
	sub := dialMQTT(t, addr, mqtt.ProtocolMQTT50)
	sub.connect("sid-sub", "", "", nil)
	pub := dialMQTT(t, addr, mqtt.ProtocolMQTT50)
	pub.connect("sid-pub", "", "", nil)
	subscribeV5(t, sub, 1, 5, mqtt.Subscription{TopicFilter: "sid/+", QoS: 1})
	subscribeV5(t, sub, 2, 9, mqtt.Subscription{TopicFilter: "sid/a", QoS: 1})
	subscribeV5(t, sub, 3, 0, mqtt.Subscription{TopicFilter: "sid/#", QoS: 1})

	for _, tc := range []struct {
		topic string
		want  []uint32
	}{{"sid/a", []uint32{5, 9}}, {"sid/b", []uint32{5}}, {"sid/b/c", nil}} {
		publishQoS1(t, pub, 1, tc.topic, false)
		got := recvPublishes(t, sub, 300*time.Millisecond)
		if len(got) != 1 {
			t.Fatalf("%s: got %d publishes, want 1", tc.topic, len(got))
		}
		ids := slices.Sorted(slices.Values(got[0].Properties.SubscriptionIdentifiers))
		if !slices.Equal(ids, tc.want) {
			t.Fatalf("%s: subscription identifiers %v, want %v", tc.topic, ids, tc.want)
		}
	}

	// Re-subscribing without an identifier removes it from that filter.
	subscribeV5(t, sub, 4, 0, mqtt.Subscription{TopicFilter: "sid/+", QoS: 1})
	publishQoS1(t, pub, 2, "sid/a", false)
	got := recvPublishes(t, sub, 300*time.Millisecond)
	if len(got) != 1 || !slices.Equal(got[0].Properties.SubscriptionIdentifiers, []uint32{9}) {
		t.Fatalf("after replacing sid/+ without an identifier: got %+v", got)
	}
}

// connectWindowOfOne connects a v5 client whose Receive Maximum holds every
// QoS 1 delivery after the first until it is acknowledged.
func connectWindowOfOne(t *testing.T, addr, clientID string, expiry uint32) *testClient {
	t.Helper()
	c := dialMQTT(t, addr, mqtt.ProtocolMQTT50)
	one := uint16(1)
	props := mqtt.Properties{ReceiveMaximum: &one}
	if expiry != 0 {
		props.SessionExpiryInterval = &expiry
	}
	c.send(&mqtt.ConnectPacket{ProtocolName: "MQTT", ProtocolLevel: mqtt.ProtocolMQTT50, CleanStart: true, ClientID: clientID, KeepAlive: 30, Properties: props})
	if ack := c.mustRecv(2 * time.Second).(*mqtt.ConnAckPacket); ack.ReasonCode != mqtt.ConnAckAccepted {
		t.Fatalf("CONNACK %#x", ack.ReasonCode)
	}
	return c
}

// A message held behind the window is delivered with the options its filter
// has when it leaves, not when it was routed.
func assertOptionsResolveAtDelivery(t *testing.T, addr string, expiry uint32) {
	t.Helper()
	sub := connectWindowOfOne(t, addr, "late-sub", expiry)
	pub := dialMQTT(t, addr, mqtt.ProtocolMQTT50)
	pub.connect("late-pub", "", "", nil)
	subscribeV5(t, sub, 1, 5, mqtt.Subscription{TopicFilter: "late/t", QoS: 1})
	publishQoS1(t, pub, 1, "late/t", true)
	publishQoS1(t, pub, 2, "late/t", true)
	first := sub.mustRecv(2 * time.Second).(*mqtt.PublishPacket)
	if first.Retain || !slices.Equal(first.Properties.SubscriptionIdentifiers, []uint32{5}) {
		t.Fatalf("first: retain=%v ids=%v, want false [5]", first.Retain, first.Properties.SubscriptionIdentifiers)
	}
	subscribeV5(t, sub, 2, 7, mqtt.Subscription{TopicFilter: "late/t", QoS: 1, RetainAsPublished: true, RetainHandling: 2})
	sub.send(&mqtt.PubAckPacket{PacketID: first.PacketID})
	second := sub.mustRecv(2 * time.Second).(*mqtt.PublishPacket)
	if !second.Retain || !slices.Equal(second.Properties.SubscriptionIdentifiers, []uint32{7}) {
		t.Fatalf("held message: retain=%v ids=%v, want true [7] from the current subscription", second.Retain, second.Properties.SubscriptionIdentifiers)
	}
}

func TestServer_SubscriptionOptionsResolveAtDelivery(t *testing.T) {
	assertOptionsResolveAtDelivery(t, startTestServer(t, nil).Addr().String(), 0)
}

func TestServer_DurableSubscriptionOptionsResolveAtDelivery(t *testing.T) {
	_, gateway := newRegisteredMQTTTestGateway(t, 0)
	assertOptionsResolveAtDelivery(t, gateway.Addr().String(), 60)
}

// Retain Handling as RabbitMQ 4.4 applies it (rabbit_mqtt_processor
// SUBSCRIBE): a subscription whose options are all unchanged gets retained
// messages only with 0; a new filter or changed options get them unless 2.
func TestServer_RetainHandling(t *testing.T) {
	srv := startTestServer(t, nil)
	addr := srv.Addr().String()
	pub := dialMQTT(t, addr, mqtt.ProtocolMQTT50)
	pub.connect("rh-pub", "", "", nil)
	publishQoS1(t, pub, 1, "rh/t", true)
	_ = recvPublishes(t, pub, 100*time.Millisecond)
	sub := dialMQTT(t, addr, mqtt.ProtocolMQTT50)
	sub.connect("rh-sub", "", "", nil)
	for i, step := range []struct {
		name string
		id   uint32
		s    mqtt.Subscription
		want int
	}{
		{"new filter, 1", 0, mqtt.Subscription{TopicFilter: "rh/t", QoS: 1, RetainHandling: 1}, 1},
		{"unchanged, 1", 0, mqtt.Subscription{TopicFilter: "rh/t", QoS: 1, RetainHandling: 1}, 0},
		{"new identifier, 1", 3, mqtt.Subscription{TopicFilter: "rh/t", QoS: 1, RetainHandling: 1}, 1},
		{"changed QoS, 1", 3, mqtt.Subscription{TopicFilter: "rh/t", QoS: 0, RetainHandling: 1}, 1},
		{"changed to 0", 3, mqtt.Subscription{TopicFilter: "rh/t", QoS: 0}, 1},
		{"unchanged, 0", 3, mqtt.Subscription{TopicFilter: "rh/t", QoS: 0}, 1},
		{"changed to 2", 3, mqtt.Subscription{TopicFilter: "rh/t", QoS: 0, RetainHandling: 2}, 0},
		{"new filter, 2", 0, mqtt.Subscription{TopicFilter: "rh/#", QoS: 1, RetainHandling: 2}, 0},
	} {
		subscribeV5(t, sub, uint16(i+1), step.id, step.s)
		if got := recvPublishes(t, sub, 300*time.Millisecond); len(got) != step.want {
			t.Fatalf("%s: %d retained messages, want %d", step.name, len(got), step.want)
		}
	}
}

// A persistent session's shared QoS 2 delivery is recorded as the PUBLISH it
// sends, so the record carries the resolved RETAIN and identifier.
func TestServer_DurableSharedQoS2CarriesResolvedOptions(t *testing.T) {
	_, gateway := newRegisteredMQTTTestGateway(t, 0)
	addr := gateway.Addr().String()
	sub := connectWindowOfOne(t, addr, "q2-sub", 60)
	subscribeV5(t, sub, 1, 4, mqtt.Subscription{TopicFilter: "$share/g/q2/t", QoS: 2})
	pub := dialMQTT(t, addr, mqtt.ProtocolMQTT50)
	pub.connect("q2-pub", "", "", nil)
	pub.send(&mqtt.PublishPacket{QoS: 2, PacketID: 1, Retain: true, Topic: "q2/t", Payload: []byte("x")})
	got := sub.mustRecv(2 * time.Second).(*mqtt.PublishPacket)
	if got.QoS != 2 || got.Retain || !slices.Equal(got.Properties.SubscriptionIdentifiers, []uint32{4}) {
		t.Fatalf("shared QoS 2: qos=%d retain=%v ids=%v, want 2 false [4]", got.QoS, got.Retain, got.Properties.SubscriptionIdentifiers)
	}
}

// RabbitMQ 4.4 binds a session's QoS 0 filters to its QoS 0 queue and its
// QoS 1 filters to its QoS 1 queue (rabbit_mqtt_processor queue_name/2,
// add_subscription/4). Overlapping filters of mixed QoS therefore give one
// delivery per queue the message lands in, each at that queue's QoS, with the
// identifiers, Retain As Published and No Local of that queue's filters only
// (binding_keys per queue; maybe_add_subscription_ids/3, retain/3,
// drop_local/2).
func TestServer_OverlappingFiltersDeliverOncePerQoSQueue(t *testing.T) {
	srv := startTestServer(t, nil)
	addr := srv.Addr().String()
	sub := dialMQTT(t, addr, mqtt.ProtocolMQTT50)
	sub.connect("mix-sub", "", "", nil)
	pub := dialMQTT(t, addr, mqtt.ProtocolMQTT50)
	pub.connect("mix-pub", "", "", nil)
	subscribeV5(t, sub, 1, 1, mqtt.Subscription{TopicFilter: "mix/#", QoS: 0, RetainAsPublished: true})
	subscribeV5(t, sub, 2, 2, mqtt.Subscription{TopicFilter: "mix/a", QoS: 1})
	subscribeV5(t, sub, 3, 3, mqtt.Subscription{TopicFilter: "mix/+", QoS: 1})
	byQoS := func(got []*mqtt.PublishPacket) []*mqtt.PublishPacket {
		slices.SortFunc(got, func(a, b *mqtt.PublishPacket) int { return int(a.QoS) - int(b.QoS) })
		return got
	}

	publishQoS1(t, pub, 1, "mix/a", true)
	got := byQoS(recvPublishes(t, sub, 300*time.Millisecond))
	if len(got) != 2 {
		t.Fatalf("mix/a: got %d publishes, want 2 (QoS 0 queue and QoS 1 queue)", len(got))
	}
	ids1 := slices.Sorted(slices.Values(got[1].Properties.SubscriptionIdentifiers))
	if got[0].QoS != 0 || !got[0].Retain || !slices.Equal(got[0].Properties.SubscriptionIdentifiers, []uint32{1}) ||
		got[1].QoS != 1 || got[1].Retain || !slices.Equal(ids1, []uint32{2, 3}) {
		t.Fatalf("mix/a: qos0 retain=%v ids=%v, qos1 retain=%v ids=%v; want qos0 true [1], qos1 false [2 3]",
			got[0].Retain, got[0].Properties.SubscriptionIdentifiers, got[1].Retain, ids1)
	}

	publishQoS1(t, pub, 2, "mix/b/c", false)
	if got := recvPublishes(t, sub, 300*time.Millisecond); len(got) != 1 || got[0].QoS != 0 {
		t.Fatalf("mix/b/c matches the QoS 0 filter only: got %d publishes", len(got))
	}

	// No Local is per queue: the QoS 1 queue's only filter has it, the QoS 0
	// queue's does not, so the publisher gets its own message once, at QoS 0.
	subscribeV5(t, sub, 4, 0, mqtt.Subscription{TopicFilter: "self/#", QoS: 0})
	subscribeV5(t, sub, 5, 0, mqtt.Subscription{TopicFilter: "self/a", QoS: 1, NoLocal: true})
	publishQoS1(t, sub, 6, "self/a", false)
	if got := recvPublishes(t, sub, 300*time.Millisecond); len(got) != 1 || got[0].QoS != 0 {
		t.Fatalf("No Local on the QoS 1 queue only: got %d publishes (want 1 at QoS 0)", len(got))
	}
}

// RabbitMQ 4.4 replays a retained message on SUBSCRIBE by looking up the
// filter itself as a topic: "Wildcards are currently not supported when
// fetching retained messages" (rabbit_mqtt_processor send_retained_message/3,
// rabbit_mqtt_retainer:fetch/2). A wildcard filter gets no retained message;
// live publishes still reach it.
func TestServer_RetainedReplayIsExactFilterOnly(t *testing.T) {
	srv := startTestServer(t, nil)
	addr := srv.Addr().String()
	pub := dialMQTT(t, addr, mqtt.ProtocolMQTT50)
	pub.connect("rx-pub", "", "", nil)
	publishQoS1(t, pub, 1, "rx/a", true)
	_ = recvPublishes(t, pub, 100*time.Millisecond)
	sub := dialMQTT(t, addr, mqtt.ProtocolMQTT50)
	sub.connect("rx-sub", "", "", nil)
	for i, filter := range []string{"rx/#", "rx/+", "+/a", "#"} {
		subscribeV5(t, sub, uint16(i+1), 0, mqtt.Subscription{TopicFilter: filter, QoS: 1})
		if got := recvPublishes(t, sub, 200*time.Millisecond); len(got) != 0 {
			t.Fatalf("wildcard %q: %d retained messages, want 0", filter, len(got))
		}
	}
	subscribeV5(t, sub, 9, 0, mqtt.Subscription{TopicFilter: "rx/a", QoS: 1})
	if got := recvPublishes(t, sub, 300*time.Millisecond); len(got) != 1 || !got[0].Retain || got[0].Topic != "rx/a" {
		t.Fatalf("exact filter: got %+v, want the retained rx/a", got)
	}
}
