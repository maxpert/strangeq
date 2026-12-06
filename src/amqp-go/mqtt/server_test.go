package mqtt_test

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"testing"
	"time"

	"github.com/maxpert/amqp-go/auth"
	"github.com/maxpert/amqp-go/internal/clusterauth"
	"github.com/maxpert/amqp-go/internal/clustermqtt"
	"github.com/maxpert/amqp-go/mqtt"
	"golang.org/x/crypto/bcrypt"
)

// Compile-time check that *auth.RaftAuthenticator satisfies mqtt.Authenticator.
var _ mqtt.Authenticator = (*auth.RaftAuthenticator)(nil)

type directSubmitter struct {
	machine *clusterauth.Machine
}

func (d *directSubmitter) Submit(_ context.Context, cmd []byte) ([]byte, error) {
	return d.machine.Apply(cmd), nil
}

func newTestRaftAuth(t *testing.T) *auth.RaftAuthenticator {
	t.Helper()
	m := clusterauth.NewMachine(nil)
	return auth.NewRaftAuthenticator(m, &directSubmitter{machine: m})
}

func upsertTestUser(t *testing.T, ra *auth.RaftAuthenticator, username, password string, acls []clusterauth.TopicACL) {
	t.Helper()
	hash, err := bcrypt.GenerateFromPassword([]byte(password), bcrypt.MinCost)
	if err != nil {
		t.Fatalf("bcrypt: %v", err)
	}
	err = ra.UpsertUserPrehashed(context.Background(), clusterauth.UserRecord{
		Username:     username,
		PasswordHash: string(hash),
		TopicACLs:    acls,
	})
	if err != nil {
		t.Fatalf("UpsertUserPrehashed(%s): %v", username, err)
	}
}

type testClient struct {
	t     *testing.T
	conn  net.Conn
	br    *bufio.Reader
	level byte
}

func dialMQTT(t *testing.T, addr string, level byte) *testClient {
	t.Helper()
	conn, err := net.DialTimeout("tcp", addr, 2*time.Second)
	if err != nil {
		t.Fatalf("net.Dial(%s): %v", addr, err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	return &testClient{
		t:     t,
		conn:  conn,
		br:    bufio.NewReader(conn),
		level: level,
	}
}

func (c *testClient) send(pkt mqtt.Packet) {
	c.t.Helper()
	_ = c.conn.SetWriteDeadline(time.Now().Add(2 * time.Second))
	if err := mqtt.WritePacket(c.conn, pkt, c.level); err != nil {
		c.t.Fatalf("WritePacket(%T): %v", pkt, err)
	}
}

func (c *testClient) recv(timeout time.Duration) (mqtt.Packet, error) {
	_ = c.conn.SetReadDeadline(time.Now().Add(timeout))
	return mqtt.ReadPacket(c.br, c.level, mqtt.DefaultMaxPacketSize)
}

func (c *testClient) mustRecv(timeout time.Duration) mqtt.Packet {
	c.t.Helper()
	pkt, err := c.recv(timeout)
	if err != nil {
		c.t.Fatalf("ReadPacket: %v", err)
	}
	return pkt
}

func (c *testClient) connect(clientID, user, pass string, will *mqtt.ConnectPacket) *mqtt.ConnAckPacket {
	c.t.Helper()
	cp := &mqtt.ConnectPacket{
		ProtocolName:  "MQTT",
		ProtocolLevel: c.level,
		CleanStart:    true,
		ClientID:      clientID,
		KeepAlive:     30,
	}
	if user != "" {
		cp.UsernameFlag = true
		cp.Username = user
		cp.PasswordFlag = true
		cp.Password = []byte(pass)
	}
	if will != nil {
		cp.WillFlag = will.WillFlag
		cp.WillTopic = will.WillTopic
		cp.WillPayload = will.WillPayload
		cp.WillQoS = will.WillQoS
		cp.WillRetain = will.WillRetain
	}
	c.send(cp)
	pkt := c.mustRecv(2 * time.Second)
	ack, ok := pkt.(*mqtt.ConnAckPacket)
	if !ok {
		c.t.Fatalf("expected ConnAckPacket, got %T", pkt)
	}
	return ack
}

func startTestServer(t *testing.T, authenticator mqtt.Authenticator) *mqtt.Server {
	t.Helper()
	srv := mqtt.NewServer(mqtt.Config{
		Address:       "127.0.0.1:0",
		Authenticator: authenticator,
	})
	if err := srv.Start(); err != nil {
		t.Fatalf("Start: %v", err)
	}
	t.Cleanup(func() { _ = srv.Stop() })
	return srv
}

func TestServer_RaftAuthAndACLEnforcement(t *testing.T) {
	ra := newTestRaftAuth(t)
	upsertTestUser(t, ra, "sensor", "sensor-pw", []clusterauth.TopicACL{
		{Action: clusterauth.ActionPublish, Permission: clusterauth.PermAllow, Topic: "devices/${username}/#"},
		{Action: clusterauth.ActionSubscribe, Permission: clusterauth.PermAllow, Topic: "cmd/${username}/+"},
	})
	upsertTestUser(t, ra, "admin", "admin-pw", []clusterauth.TopicACL{
		{Action: clusterauth.ActionAll, Permission: clusterauth.PermAllow, Topic: "#"},
	})

	srv := startTestServer(t, ra)
	addr := srv.Addr().String()

	// 1. Bad credentials rejected (MQTT 3.1.1 and 5.0).
	bad311 := dialMQTT(t, addr, mqtt.ProtocolMQTT311)
	ack := bad311.connect("bad-1", "sensor", "wrong-pw", nil)
	if ack.ReasonCode != mqtt.ConnAckBadUsernameOrPass {
		t.Fatalf("3.1.1 bad auth ReasonCode = 0x%02x, want 0x%02x", ack.ReasonCode, mqtt.ConnAckBadUsernameOrPass)
	}

	bad50 := dialMQTT(t, addr, mqtt.ProtocolMQTT50)
	ack = bad50.connect("bad-2", "sensor", "wrong-pw", nil)
	if ack.ReasonCode != mqtt.ReasonBadUserNameOrPassword {
		t.Fatalf("5.0 bad auth ReasonCode = 0x%02x, want 0x%02x", ack.ReasonCode, mqtt.ReasonBadUserNameOrPassword)
	}

	// 2. Admin subscribes to '#' to observe delivered publishes.
	admin := dialMQTT(t, addr, mqtt.ProtocolMQTT311)
	if ack := admin.connect("admin-1", "admin", "admin-pw", nil); ack.ReasonCode != mqtt.ConnAckAccepted {
		t.Fatalf("admin connect failed: 0x%02x", ack.ReasonCode)
	}
	admin.send(&mqtt.SubscribePacket{
		PacketID:      1,
		Subscriptions: []mqtt.Subscription{{TopicFilter: "#", QoS: 1}},
	})
	subAck := admin.mustRecv(2 * time.Second).(*mqtt.SubAckPacket)
	if len(subAck.ReasonCodes) != 1 || subAck.ReasonCodes[0] != 1 {
		t.Fatalf("admin SUBACK = %v, want [1]", subAck.ReasonCodes)
	}

	// 3. MQTT 3.1.1 sensor: allowed subscribe succeeds, denied subscribe returns 0x80.
	s311 := dialMQTT(t, addr, mqtt.ProtocolMQTT311)
	if ack := s311.connect("sensor-311", "sensor", "sensor-pw", nil); ack.ReasonCode != mqtt.ConnAckAccepted {
		t.Fatalf("sensor 3.1.1 connect failed: 0x%02x", ack.ReasonCode)
	}
	s311.send(&mqtt.SubscribePacket{
		PacketID: 2,
		Subscriptions: []mqtt.Subscription{
			{TopicFilter: "cmd/sensor/+", QoS: 1},
			{TopicFilter: "secret/#", QoS: 1},
		},
	})
	subAck311 := s311.mustRecv(2 * time.Second).(*mqtt.SubAckPacket)
	if !bytes.Equal(subAck311.ReasonCodes, []byte{1, mqtt.SubAckFailure}) {
		t.Fatalf("3.1.1 SUBACK codes = %x, want [01 80]", subAck311.ReasonCodes)
	}

	// 4. MQTT 5.0 sensor: denied subscribe returns 0x87 (Not Authorized), denied QoS 1 publish returns PUBACK 0x87.
	s50 := dialMQTT(t, addr, mqtt.ProtocolMQTT50)
	if ack := s50.connect("sensor-50", "sensor", "sensor-pw", nil); ack.ReasonCode != mqtt.ReasonSuccess {
		t.Fatalf("sensor 5.0 connect failed: 0x%02x", ack.ReasonCode)
	}
	s50.send(&mqtt.SubscribePacket{
		PacketID: 3,
		Subscriptions: []mqtt.Subscription{
			{TopicFilter: "cmd/sensor/+", QoS: 1},
			{TopicFilter: "secret/#", QoS: 1},
		},
	})
	subAck50 := s50.mustRecv(2 * time.Second).(*mqtt.SubAckPacket)
	if !bytes.Equal(subAck50.ReasonCodes, []byte{1, mqtt.ReasonNotAuthorized}) {
		t.Fatalf("5.0 SUBACK codes = %x, want [01 87]", subAck50.ReasonCodes)
	}

	// Denied publish in MQTT 5.0 returns PUBACK with ReasonNotAuthorized and is NOT routed.
	s50.send(&mqtt.PublishPacket{QoS: 1, PacketID: 10, Topic: "secret/data", Payload: []byte("nope")})
	pubAckDenied := s50.mustRecv(2 * time.Second).(*mqtt.PubAckPacket)
	if pubAckDenied.PacketID != 10 || pubAckDenied.ReasonCode != mqtt.ReasonNotAuthorized {
		t.Fatalf("denied PUBACK = %+v, want PacketID=10 ReasonNotAuthorized", pubAckDenied)
	}

	// Allowed publish succeeds and reaches admin.
	s50.send(&mqtt.PublishPacket{QoS: 1, PacketID: 11, Topic: "devices/sensor/temp", Payload: []byte("23.4")})
	pubAckOK := s50.mustRecv(2 * time.Second).(*mqtt.PubAckPacket)
	if pubAckOK.PacketID != 11 || pubAckOK.ReasonCode != mqtt.ReasonSuccess {
		t.Fatalf("allowed PUBACK = %+v, want PacketID=11 ReasonSuccess", pubAckOK)
	}

	delivered := admin.mustRecv(2 * time.Second).(*mqtt.PublishPacket)
	if delivered.Topic != "devices/sensor/temp" || string(delivered.Payload) != "23.4" {
		t.Fatalf("admin received unexpected publish: %+v", delivered)
	}
}

func TestServer_QoS0QoS1QoS2AndDedup(t *testing.T) {
	srv := startTestServer(t, nil)
	addr := srv.Addr().String()

	sub := dialMQTT(t, addr, mqtt.ProtocolMQTT311)
	if ack := sub.connect("sub-1", "", "", nil); ack.ReasonCode != mqtt.ConnAckAccepted {
		t.Fatalf("sub connect: 0x%02x", ack.ReasonCode)
	}
	sub.send(&mqtt.SubscribePacket{
		PacketID:      1,
		Subscriptions: []mqtt.Subscription{{TopicFilter: "work/#", QoS: 2}},
	})
	_ = sub.mustRecv(2 * time.Second).(*mqtt.SubAckPacket)

	pub := dialMQTT(t, addr, mqtt.ProtocolMQTT311)
	if ack := pub.connect("pub-1", "", "", nil); ack.ReasonCode != mqtt.ConnAckAccepted {
		t.Fatalf("pub connect: 0x%02x", ack.ReasonCode)
	}

	// QoS 0 fast path.
	pub.send(&mqtt.PublishPacket{QoS: 0, Topic: "work/q0", Payload: []byte("m0")})
	got0 := sub.mustRecv(2 * time.Second).(*mqtt.PublishPacket)
	if got0.QoS != 0 || got0.Topic != "work/q0" || string(got0.Payload) != "m0" {
		t.Fatalf("QoS 0 mismatch: %+v", got0)
	}

	// QoS 1: publisher receives PUBACK, subscriber receives QoS 1 PUBLISH and ACKs.
	pub.send(&mqtt.PublishPacket{QoS: 1, PacketID: 11, Topic: "work/q1", Payload: []byte("m1")})
	ack1 := pub.mustRecv(2 * time.Second).(*mqtt.PubAckPacket)
	if ack1.PacketID != 11 {
		t.Fatalf("PUBACK PacketID = %d, want 11", ack1.PacketID)
	}
	got1 := sub.mustRecv(2 * time.Second).(*mqtt.PublishPacket)
	if got1.QoS != 1 || got1.PacketID == 0 || string(got1.Payload) != "m1" {
		t.Fatalf("QoS 1 delivery mismatch: %+v", got1)
	}
	sub.send(&mqtt.PubAckPacket{PacketID: got1.PacketID})

	// QoS 2: 4-way handshake with duplicate PUBLISH packet-ID deduplication.
	pub.send(&mqtt.PublishPacket{QoS: 2, PacketID: 77, Topic: "work/q2", Payload: []byte("m2-once")})
	rec1 := pub.mustRecv(2 * time.Second).(*mqtt.PubRecPacket)
	if rec1.PacketID != 77 {
		t.Fatalf("PUBREC PacketID = %d, want 77", rec1.PacketID)
	}
	// Re-send duplicate PUBLISH with same PacketID before PUBREL.
	pub.send(&mqtt.PublishPacket{Dup: true, QoS: 2, PacketID: 77, Topic: "work/q2", Payload: []byte("m2-once")})
	rec2 := pub.mustRecv(2 * time.Second).(*mqtt.PubRecPacket)
	if rec2.PacketID != 77 {
		t.Fatalf("duplicate PUBREC PacketID = %d, want 77", rec2.PacketID)
	}
	// Complete PUBREL -> PUBCOMP.
	pub.send(&mqtt.PubRelPacket{PacketID: 77})
	comp := pub.mustRecv(2 * time.Second).(*mqtt.PubCompPacket)
	if comp.PacketID != 77 {
		t.Fatalf("PUBCOMP PacketID = %d, want 77", comp.PacketID)
	}

	// Subscriber receives QoS 2 publish and completes PUBREC -> PUBREL -> PUBCOMP.
	got2 := sub.mustRecv(2 * time.Second).(*mqtt.PublishPacket)
	if got2.QoS != 2 || got2.PacketID == 0 || string(got2.Payload) != "m2-once" {
		t.Fatalf("QoS 2 delivery mismatch: %+v", got2)
	}
	sub.send(&mqtt.PubRecPacket{PacketID: got2.PacketID})
	subRel := sub.mustRecv(2 * time.Second).(*mqtt.PubRelPacket)
	if subRel.PacketID != got2.PacketID {
		t.Fatalf("subscriber PUBREL PacketID = %d, want %d", subRel.PacketID, got2.PacketID)
	}
	sub.send(&mqtt.PubCompPacket{PacketID: got2.PacketID})

	// Confirm NO duplicate QoS 2 message was delivered to subscriber.
	if extra, err := sub.recv(150 * time.Millisecond); err == nil {
		t.Fatalf("unexpected duplicate delivery to subscriber: %+v", extra)
	}
}

func TestServer_RetainedReplayAndClear(t *testing.T) {
	srv := startTestServer(t, nil)
	addr := srv.Addr().String()

	pub := dialMQTT(t, addr, mqtt.ProtocolMQTT311)
	pub.connect("ret-pub", "", "", nil)
	pub.send(&mqtt.PublishPacket{QoS: 1, Retain: true, PacketID: 1, Topic: "cfg/app/v1", Payload: []byte("enabled")})
	_ = pub.mustRecv(2 * time.Second).(*mqtt.PubAckPacket)

	// New subscriber gets retained replay immediately after SUBACK. RabbitMQ
	// replays to the exact filter only (send_retained_message/3).
	sub1 := dialMQTT(t, addr, mqtt.ProtocolMQTT311)
	sub1.connect("ret-sub1", "", "", nil)
	sub1.send(&mqtt.SubscribePacket{
		PacketID:      2,
		Subscriptions: []mqtt.Subscription{{TopicFilter: "cfg/app/v1", QoS: 1}},
	})
	_ = sub1.mustRecv(2 * time.Second).(*mqtt.SubAckPacket)
	replayed := sub1.mustRecv(2 * time.Second).(*mqtt.PublishPacket)
	if !replayed.Retain || replayed.Topic != "cfg/app/v1" || string(replayed.Payload) != "enabled" {
		t.Fatalf("unexpected retained replay: %+v", replayed)
	}

	// Empty payload clears retained message.
	pub.send(&mqtt.PublishPacket{QoS: 1, Retain: true, PacketID: 2, Topic: "cfg/app/v1", Payload: nil})
	_ = pub.mustRecv(2 * time.Second).(*mqtt.PubAckPacket)

	sub2 := dialMQTT(t, addr, mqtt.ProtocolMQTT311)
	sub2.connect("ret-sub2", "", "", nil)
	sub2.send(&mqtt.SubscribePacket{
		PacketID:      3,
		Subscriptions: []mqtt.Subscription{{TopicFilter: "cfg/app/v1", QoS: 1}},
	})
	_ = sub2.mustRecv(2 * time.Second).(*mqtt.SubAckPacket)
	if pkt, err := sub2.recv(150 * time.Millisecond); err == nil {
		t.Fatalf("expected no retained replay after clear, got %+v", pkt)
	}
}

func TestServer_SharedSubscriptionsRoundRobin(t *testing.T) {
	srv := startTestServer(t, nil)
	addr := srv.Addr().String()

	w1 := dialMQTT(t, addr, mqtt.ProtocolMQTT50)
	w1.connect("worker-1", "", "", nil)
	w1.send(&mqtt.SubscribePacket{
		PacketID:      1,
		Subscriptions: []mqtt.Subscription{{TopicFilter: "$share/workers/sensors/+", QoS: 0}},
	})
	_ = w1.mustRecv(2 * time.Second).(*mqtt.SubAckPacket)

	w2 := dialMQTT(t, addr, mqtt.ProtocolMQTT50)
	w2.connect("worker-2", "", "", nil)
	w2.send(&mqtt.SubscribePacket{
		PacketID:      1,
		Subscriptions: []mqtt.Subscription{{TopicFilter: "$share/workers/sensors/+", QoS: 0}},
	})
	_ = w2.mustRecv(2 * time.Second).(*mqtt.SubAckPacket)

	pub := dialMQTT(t, addr, mqtt.ProtocolMQTT50)
	pub.connect("pub-shared", "", "", nil)
	for i := 0; i < 6; i++ {
		pub.send(&mqtt.PublishPacket{QoS: 1, PacketID: uint16(i + 1), Topic: "sensors/temp", Payload: []byte("tick")})
		_ = pub.mustRecv(2 * time.Second).(*mqtt.PubAckPacket)
	}

	drain := func(c *testClient) int {
		n := 0
		for {
			pkt, err := c.recv(200 * time.Millisecond)
			if err != nil {
				return n
			}
			if _, ok := pkt.(*mqtt.PublishPacket); ok {
				n++
			}
		}
	}

	c1 := drain(w1)
	c2 := drain(w2)
	if c1 != 3 || c2 != 3 {
		t.Fatalf("shared subscription counts = (w1=%d, w2=%d), want (3, 3)", c1, c2)
	}
}

func TestServer_ClientIDTakeoverSuppressesLWT(t *testing.T) {
	srv := startTestServer(t, nil)
	addr := srv.Addr().String()

	mon := dialMQTT(t, addr, mqtt.ProtocolMQTT311)
	mon.connect("monitor", "", "", nil)
	mon.send(&mqtt.SubscribePacket{
		PacketID:      1,
		Subscriptions: []mqtt.Subscription{{TopicFilter: "status/#", QoS: 1}},
	})
	_ = mon.mustRecv(2 * time.Second).(*mqtt.SubAckPacket)

	// First client connects with LWT.
	c1 := dialMQTT(t, addr, mqtt.ProtocolMQTT311)
	c1.connect("same-id", "", "", &mqtt.ConnectPacket{
		WillFlag:    true,
		WillTopic:   "status/same-id",
		WillPayload: []byte("offline"),
		WillQoS:     1,
	})

	// Second client takes over "same-id".
	c2 := dialMQTT(t, addr, mqtt.ProtocolMQTT311)
	if ack := c2.connect("same-id", "", "", nil); ack.ReasonCode != mqtt.ConnAckAccepted {
		t.Fatalf("takeover connect failed: 0x%02x", ack.ReasonCode)
	}

	// Old client's connection must be closed.
	if _, err := c1.recv(1 * time.Second); err == nil {
		t.Fatal("expected old taken-over client connection to close")
	}

	// Monitor must NOT receive old client's LWT.
	if pkt, err := mon.recv(200 * time.Millisecond); err == nil {
		t.Fatalf("takeover unexpectedly fired old client LWT: %+v", pkt)
	}
}

func TestServer_LWTGracefulVsUngracefulAndKickClient(t *testing.T) {
	srv := startTestServer(t, nil)
	addr := srv.Addr().String()

	mon := dialMQTT(t, addr, mqtt.ProtocolMQTT311)
	mon.connect("monitor", "", "", nil)
	mon.send(&mqtt.SubscribePacket{
		PacketID:      1,
		Subscriptions: []mqtt.Subscription{{TopicFilter: "status/#", QoS: 0}},
	})
	_ = mon.mustRecv(2 * time.Second).(*mqtt.SubAckPacket)

	// 1. Graceful DISCONNECT suppresses LWT.
	graceful := dialMQTT(t, addr, mqtt.ProtocolMQTT311)
	graceful.connect("graceful-1", "", "", &mqtt.ConnectPacket{
		WillFlag:    true,
		WillTopic:   "status/graceful-1",
		WillPayload: []byte("should-not-fire"),
	})
	graceful.send(&mqtt.DisconnectPacket{})
	_ = graceful.conn.Close()

	if pkt, err := mon.recv(150 * time.Millisecond); err == nil {
		t.Fatalf("graceful disconnect unexpectedly fired LWT: %+v", pkt)
	}

	// 2. Ungraceful TCP close fires LWT.
	ungraceful := dialMQTT(t, addr, mqtt.ProtocolMQTT311)
	ungraceful.connect("crash-1", "", "", &mqtt.ConnectPacket{
		WillFlag:    true,
		WillTopic:   "status/crash-1",
		WillPayload: []byte("crashed"),
	})
	_ = ungraceful.conn.Close()

	lwt := mon.mustRecv(2 * time.Second).(*mqtt.PublishPacket)
	if lwt.Topic != "status/crash-1" || string(lwt.Payload) != "crashed" {
		t.Fatalf("unexpected LWT publish: %+v", lwt)
	}

	// 3. KickClient forcefully disconnects live client for HTTP revocation.
	kicked := dialMQTT(t, addr, mqtt.ProtocolMQTT50)
	kicked.connect("revoked-1", "", "", nil)
	if !srv.KickClient("revoked-1") {
		t.Fatal("KickClient(revoked-1) returned false, want true")
	}
	if srv.KickClient("nonexistent") {
		t.Fatal("KickClient(nonexistent) returned true, want false")
	}
	// MQTT 5.0 kicked client receives administrative DISCONNECT and then EOF.
	pkt, err := kicked.recv(1 * time.Second)
	if err == nil {
		disc, ok := pkt.(*mqtt.DisconnectPacket)
		if !ok || disc.ReasonCode != mqtt.ReasonAdministrativeAction {
			t.Fatalf("expected administrative DISCONNECT, got %+v", pkt)
		}
		if _, err := kicked.recv(1 * time.Second); err == nil {
			t.Fatal("expected connection close after KickClient")
		}
	}
}

func TestServer_WildcardSubscribeEnforcesNarrowerDenyACL(t *testing.T) {
	ra := newTestRaftAuth(t)
	upsertTestUser(t, ra, "admin", "admin-pw", []clusterauth.TopicACL{
		{Action: clusterauth.ActionAll, Permission: clusterauth.PermAllow, Topic: "#"},
	})
	upsertTestUser(t, ra, "viewer", "viewer-pw", []clusterauth.TopicACL{
		{Action: clusterauth.ActionSubscribe, Permission: clusterauth.PermDeny, Topic: "devices/s1/admin/#"},
		{Action: clusterauth.ActionSubscribe, Permission: clusterauth.PermAllow, Topic: "devices/s1/#"},
	})

	srv := startTestServer(t, ra)
	addr := srv.Addr().String()

	// Seed both allowed and denied retained messages.
	admin := dialMQTT(t, addr, mqtt.ProtocolMQTT50)
	if ack := admin.connect("admin-acl", "admin", "admin-pw", nil); ack.ReasonCode != mqtt.ReasonSuccess {
		t.Fatalf("admin connect failed: 0x%02x", ack.ReasonCode)
	}
	admin.send(&mqtt.PublishPacket{QoS: 1, Retain: true, PacketID: 1, Topic: "devices/s1/admin/secret", Payload: []byte("ret-secret")})
	_ = admin.mustRecv(2 * time.Second).(*mqtt.PubAckPacket)
	admin.send(&mqtt.PublishPacket{QoS: 1, Retain: true, PacketID: 2, Topic: "devices/s1/telemetry", Payload: []byte("ret-ok")})
	_ = admin.mustRecv(2 * time.Second).(*mqtt.PubAckPacket)

	// Viewer subscribes to broader wildcard devices/s1/#.
	viewer := dialMQTT(t, addr, mqtt.ProtocolMQTT50)
	if ack := viewer.connect("viewer-1", "viewer", "viewer-pw", nil); ack.ReasonCode != mqtt.ReasonSuccess {
		t.Fatalf("viewer connect failed: 0x%02x", ack.ReasonCode)
	}
	viewer.send(&mqtt.SubscribePacket{
		PacketID:      1,
		Subscriptions: []mqtt.Subscription{{TopicFilter: "devices/s1/#", QoS: 1}},
	})
	subAck := viewer.mustRecv(2 * time.Second).(*mqtt.SubAckPacket)
	if len(subAck.ReasonCodes) != 1 || subAck.ReasonCodes[0] != mqtt.ReasonGrantedQoS1 {
		t.Fatalf("viewer SUBACK = %v, want [1]", subAck.ReasonCodes)
	}

	// A wildcard filter gets no retained replay, as in RabbitMQ
	// (send_retained_message/3); the exact denied topic gets none either.
	if extra, err := viewer.recv(150 * time.Millisecond); err == nil {
		t.Fatalf("wildcard filter received a retained message: %+v", extra)
	}
	viewer.send(&mqtt.SubscribePacket{
		PacketID:      2,
		Subscriptions: []mqtt.Subscription{{TopicFilter: "devices/s1/telemetry", QoS: 1}},
	})
	_ = viewer.mustRecv(2 * time.Second).(*mqtt.SubAckPacket)
	retPkt := viewer.mustRecv(2 * time.Second).(*mqtt.PublishPacket)
	if !retPkt.Retain || retPkt.Topic != "devices/s1/telemetry" || string(retPkt.Payload) != "ret-ok" {
		t.Fatalf("unexpected retained replay: topic=%q payload=%q retain=%v", retPkt.Topic, retPkt.Payload, retPkt.Retain)
	}
	viewer.send(&mqtt.PubAckPacket{PacketID: retPkt.PacketID})

	// Publish live denied message followed by live allowed message.
	admin.send(&mqtt.PublishPacket{QoS: 1, PacketID: 3, Topic: "devices/s1/admin/secret", Payload: []byte("live-secret")})
	_ = admin.mustRecv(2 * time.Second).(*mqtt.PubAckPacket)
	admin.send(&mqtt.PublishPacket{QoS: 1, PacketID: 4, Topic: "devices/s1/telemetry", Payload: []byte("live-ok")})
	_ = admin.mustRecv(2 * time.Second).(*mqtt.PubAckPacket)

	livePkt := viewer.mustRecv(2 * time.Second).(*mqtt.PublishPacket)
	if livePkt.Topic != "devices/s1/telemetry" || string(livePkt.Payload) != "live-ok" {
		t.Fatalf("expected only allowed live publish, got topic=%q payload=%q", livePkt.Topic, livePkt.Payload)
	}
	viewer.send(&mqtt.PubAckPacket{PacketID: livePkt.PacketID})

	if extra, err := viewer.recv(150 * time.Millisecond); err == nil {
		t.Fatalf("viewer unexpectedly received extra live message: %+v", extra)
	}
}

func TestServer_StopPromptWithIdlePreConnectTCP(t *testing.T) {
	srv := mqtt.NewServer(mqtt.Config{
		Address:        "127.0.0.1:0",
		ConnectTimeout: 30 * time.Second,
	})
	if err := srv.Start(); err != nil {
		t.Fatalf("Start: %v", err)
	}

	// Open an idle raw TCP connection without sending CONNECT.
	rawConn, err := net.DialTimeout("tcp", srv.Addr().String(), 2*time.Second)
	if err != nil {
		t.Fatalf("Dial: %v", err)
	}
	defer rawConn.Close()

	// Give acceptLoop a moment to accept and enter handleConn's pre-CONNECT read.
	time.Sleep(50 * time.Millisecond)

	stopped := make(chan error, 1)
	go func() {
		stopped <- srv.Stop()
	}()

	select {
	case err := <-stopped:
		if err != nil {
			t.Fatalf("Stop returned error: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("Server.Stop() deadlocked waiting for idle pre-CONNECT TCP connection")
	}
}

func TestServer_PreAuthOversizedConnectRejected(t *testing.T) {
	srv := startTestServer(t, nil)
	conn, err := net.DialTimeout("tcp", srv.Addr().String(), 2*time.Second)
	if err != nil {
		t.Fatalf("Dial: %v", err)
	}
	defer conn.Close()

	// Send only the 4-byte fixed header of a CONNECT claiming 128 KiB remaining length
	// (0x80 0x80 0x08 = 131072), exceeding the 64 KiB pre-auth limit.
	hdr := []byte{mqtt.PacketCONNECT << 4, 0x80, 0x80, 0x08}
	_ = conn.SetWriteDeadline(time.Now().Add(2 * time.Second))
	if _, err := conn.Write(hdr); err != nil {
		t.Fatalf("Write header: %v", err)
	}

	_ = conn.SetReadDeadline(time.Now().Add(2 * time.Second))
	buf := make([]byte, 16)
	if n, err := conn.Read(buf); err == nil {
		t.Fatalf("expected server to close connection on oversized pre-auth CONNECT, read %d bytes", n)
	}
}

// TestServer_ConnectOnlyProperties checks the broker's answer to the MQTT 5.0
// CONNECT-only properties, matching RabbitMQ 4.4: Request Problem Information
// and Request Response Information are accepted with any value (omq sends
// 0x17 on every CONNECT), Authentication Data without a method is ignored,
// and an Authentication Method gets CONNACK Bad authentication method (0x8C)
// and a close (rabbit_mqtt_processor:check_extended_auth/1).
func TestServer_ConnectOnlyProperties(t *testing.T) {
	srv := startTestServer(t, nil)

	t.Run("request information and method-less authentication data accepted", func(t *testing.T) {
		c := dialMQTT(t, srv.Addr().String(), mqtt.ProtocolMQTT50)
		// CONNECT, MQTT 5.0, Clean Start, keep alive 30, properties
		// {0x17: 2, 0x19: 1, 0x16: 0xAB}, client ID "rpi".
		raw := []byte{mqtt.PacketCONNECT << 4, 24,
			0x00, 0x04, 'M', 'Q', 'T', 'T', mqtt.ProtocolMQTT50, 0x02, 0x00, 30,
			0x08, 0x17, 0x02, 0x19, 0x01, 0x16, 0x00, 0x01, 0xAB,
			0x00, 0x03, 'r', 'p', 'i'}
		_ = c.conn.SetWriteDeadline(time.Now().Add(2 * time.Second))
		if _, err := c.conn.Write(raw); err != nil {
			t.Fatalf("Write CONNECT: %v", err)
		}
		ack, ok := c.mustRecv(2 * time.Second).(*mqtt.ConnAckPacket)
		if !ok || ack.ReasonCode != mqtt.ReasonSuccess {
			t.Fatalf("CONNACK = %+v, want Success", ack)
		}
		// Request Problem Information is honoured trivially: the CONNACK
		// carries no Response Information, Reason String or User Property.
		if ack.Properties.ReasonString != "" || len(ack.Properties.UserProperties) != 0 {
			t.Fatalf("CONNACK properties = %+v, want no Reason String or User Property", ack.Properties)
		}
	})

	// RabbitMQ runs check_extended_auth/1 before check_credentials/4, so a
	// CONNECT without a username on a server that requires credentials still
	// gets 0x8C, not Bad user name or password (0x86). The method is binary
	// to RabbitMQ, so invalid UTF-8 and a NUL get 0x8C too.
	ra := newTestRaftAuth(t)
	upsertTestUser(t, ra, "alice", "secret", nil)
	withAuth := startTestServer(t, ra)
	for _, tc := range []struct {
		name   string
		srv    *mqtt.Server
		method string
	}{
		{"authentication method refused", srv, "SCRAM-SHA-256"},
		{"non-UTF-8 authentication method refused", srv, "\xff\x00"},
		{"authentication method refused before credentials", withAuth, "SCRAM-SHA-256"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := dialMQTT(t, tc.srv.Addr().String(), mqtt.ProtocolMQTT50)
			method := tc.method
			c.send(&mqtt.ConnectPacket{ProtocolName: "MQTT", ProtocolLevel: mqtt.ProtocolMQTT50, CleanStart: true,
				ClientID: "enhanced", KeepAlive: 30, AuthenticationMethod: &method})
			ack, ok := c.mustRecv(2 * time.Second).(*mqtt.ConnAckPacket)
			if !ok || ack.ReasonCode != mqtt.ReasonBadAuthenticationMethod {
				t.Fatalf("CONNACK = %+v, want Bad authentication method (0x8C)", ack)
			}
			if pkt, err := c.recv(2 * time.Second); err == nil {
				t.Fatalf("expected close after CONNACK 0x8C, read %T", pkt)
			}
		})
	}
}

type mqttApplySubmitter struct{ machine *clustermqtt.Machine }

func (s mqttApplySubmitter) SubmitMQTT(_ context.Context, cmd []byte) ([]byte, error) {
	return s.machine.Apply(cmd), nil
}

// claimFailingStore is a real cluster session store whose claims fail with err.
type claimFailingStore struct {
	*mqtt.ClusterSessionStore
	err error
}

func (s claimFailingStore) ClaimSession(context.Context, mqtt.ClaimSessionRequest) (mqtt.ClaimSessionResult, error) {
	return mqtt.ClaimSessionResult{}, s.err
}

// A CONNECT whose claim a later claim superseded is closed with no CONNACK,
// as RabbitMQ ends a displaced connection; any other claim failure answers
// 0x88 Server unavailable.
func TestServer_ConnectSupersededDuringClaimClosesWithoutConnAck(t *testing.T) {
	for _, tc := range []struct {
		name string
		err  error
		want []byte // the bytes read before the server closes
	}{
		{"superseded", fmt.Errorf("mqtt: ensure offline queue: %w", mqtt.ErrSessionQueueSuperseded), nil},
		{"other claim error", errors.New("injected claim failure"),
			[]byte{mqtt.PacketCONNACK << 4, 3, 0x00, mqtt.ReasonServerUnavailable, 0x00}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			machine := clustermqtt.NewMachine(nil)
			store, err := mqtt.NewClusterSessionStore(mqtt.ClusterStoreConfig{
				NodeID: 1, Machine: machine, Submitter: mqttApplySubmitter{machine: machine},
			})
			if err != nil {
				t.Fatalf("NewClusterSessionStore: %v", err)
			}
			srv := mqtt.NewServer(mqtt.Config{Address: "127.0.0.1:0", PersistentStore: claimFailingStore{store, tc.err}})
			if err := srv.Start(); err != nil {
				t.Fatalf("Start: %v", err)
			}
			t.Cleanup(func() { _ = srv.Stop() })

			c := dialMQTT(t, srv.Addr().String(), mqtt.ProtocolMQTT50)
			c.send(&mqtt.ConnectPacket{ProtocolName: "MQTT", ProtocolLevel: mqtt.ProtocolMQTT50, CleanStart: true,
				ClientID: "displaced", KeepAlive: 30})
			_ = c.conn.SetReadDeadline(time.Now().Add(2 * time.Second))
			got, err := io.ReadAll(c.br)
			if err != nil || !bytes.Equal(got, tc.want) {
				t.Fatalf("read before close = % x (err %v), want % x", got, err, tc.want)
			}
		})
	}
}
