package main

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net"
	"net/http"
	"path/filepath"
	"testing"
	"time"

	"github.com/maxpert/amqp-go/auth"
	"github.com/maxpert/amqp-go/config"
	"github.com/maxpert/amqp-go/internal/cluster"
	"github.com/maxpert/amqp-go/internal/clusterqueue"
	"github.com/maxpert/amqp-go/internal/clusterraft"
	"github.com/maxpert/amqp-go/mqtt"
	"github.com/maxpert/amqp-go/server"
	"github.com/maxpert/amqp-go/server/management"
	"go.uber.org/zap"
)

func mqttDialAndConnect(t *testing.T, addr, clientID, username, password string) (net.Conn, *bufio.Reader, *mqtt.ConnAckPacket) {
	t.Helper()
	conn, err := net.DialTimeout("tcp", addr, 5*time.Second)
	if err != nil {
		t.Fatalf("mqtt dial %s: %v", addr, err)
	}
	br := bufio.NewReader(conn)
	if err := conn.SetDeadline(time.Now().Add(5 * time.Second)); err != nil {
		_ = conn.Close()
		t.Fatalf("set deadline: %v", err)
	}
	connect := &mqtt.ConnectPacket{
		ProtocolName:  "MQTT",
		ProtocolLevel: mqtt.ProtocolMQTT50,
		CleanStart:    true,
		UsernameFlag:  true,
		PasswordFlag:  true,
		KeepAlive:     30,
		ClientID:      clientID,
		Username:      username,
		Password:      []byte(password),
	}
	if err := mqtt.WritePacket(conn, connect, mqtt.ProtocolMQTT50); err != nil {
		_ = conn.Close()
		t.Fatalf("write CONNECT: %v", err)
	}
	pkt, err := mqtt.ReadPacket(br, mqtt.ProtocolMQTT50, mqtt.DefaultMaxPacketSize)
	if err != nil {
		_ = conn.Close()
		t.Fatalf("read CONNACK: %v", err)
	}
	connAck, ok := pkt.(*mqtt.ConnAckPacket)
	if !ok {
		_ = conn.Close()
		t.Fatalf("expected CONNACK, got %T", pkt)
	}
	return conn, br, connAck
}

func TestMQTTHTTPAuthEndToEnd(t *testing.T) {
	dir := t.TempDir()
	hotPayloads := clusterqueue.NewShardedHotPayloadCache(clusterqueue.NodeHotPayloadBytes)

	node, err := cluster.OpenLocal(cluster.Config{
		Directory:       filepath.Join(dir, "cluster"),
		Shards:          1,
		EnableAuthGroup: true,
		NewMachine: func(shard uint64) clusterraft.Machine {
			return server.NewClusterHotPayloadMachine(hotPayloads.ForShard(shard))
		},
	})
	if err != nil {
		t.Fatalf("cluster.OpenLocal: %v", err)
	}
	t.Cleanup(func() {
		if err := node.Close(); err != nil {
			t.Errorf("node.Close: %v", err)
		}
	})

	if node.AuthMachine() == nil {
		t.Fatal("expected non-nil AuthMachine when EnableAuthGroup is true")
	}

	raftAuth := auth.NewRaftAuthenticator(node.AuthMachine(), clusterAuthSubmitter{node: node})

	// Seed a Bearer API key with administrator privileges directly through Raft.
	const bearerToken = "sq_live_e2e_test_admin_token_0123456789"
	seedCtx, cancelSeed := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancelSeed()
	if err := raftAuth.CreateAPIKey(seedCtx, "key-e2e", "e2e-provisioner", bearerToken, []string{"administrator"}, []string{"auth:write"}, 0); err != nil {
		t.Fatalf("CreateAPIKey: %v", err)
	}

	// Start real management.Server on an ephemeral loopback port.
	cfg := config.DefaultConfig()
	cfg.Security.AuthenticationEnabled = true
	cfg.Management.Enabled = true
	cfg.Management.Address = "127.0.0.1"
	cfg.Management.Port = 0
	cfg.Management.Authentication = config.ManagementAuthenticationInherit

	mgmtSrv, err := management.New(management.Options{
		Config:        cfg,
		Cluster:       node,
		Authenticator: raftAuth,
		Logger:        zap.NewNop(),
	})
	if err != nil {
		t.Fatalf("management.New: %v", err)
	}
	if err := mgmtSrv.Start(); err != nil {
		t.Fatalf("management.Start: %v", err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = mgmtSrv.Shutdown(ctx)
	})

	// Start real mqtt.Server on an ephemeral loopback port backed by raftAuth.
	mqttSrv := mqtt.NewServer(mqtt.Config{
		Address:       "127.0.0.1:0",
		MaxPacketSize: cfg.MQTT.MaxPacketSize,
		Authenticator: raftAuth,
	})
	if err := mqttSrv.Start(); err != nil {
		t.Fatalf("mqtt.Start: %v", err)
	}
	t.Cleanup(func() {
		_ = mqttSrv.Stop()
	})

	// Wire the live revocation hook exactly as amqp-server main() does.
	node.SetAuthOnChange(newAuthRevocationHook(node.AuthMachine(), mqttSrv, mgmtSrv))

	mgmtBase := "http://" + mgmtSrv.Addr().String()
	mqttAddr := mqttSrv.Addr().String()
	httpClient := &http.Client{Timeout: 5 * time.Second}

	doAuthReq := func(method, path string, body any) *http.Response {
		t.Helper()
		var rdr io.Reader
		if body != nil {
			raw, err := json.Marshal(body)
			if err != nil {
				t.Fatalf("marshal body: %v", err)
			}
			rdr = bytes.NewReader(raw)
		}
		req, err := http.NewRequest(method, mgmtBase+path, rdr)
		if err != nil {
			t.Fatalf("NewRequest %s %s: %v", method, path, err)
		}
		req.Header.Set("Authorization", "Bearer "+bearerToken)
		if body != nil {
			req.Header.Set("Content-Type", "application/json")
		}
		resp, err := httpClient.Do(req)
		if err != nil {
			t.Fatalf("HTTP %s %s: %v", method, path, err)
		}
		return resp
	}

	// 1. Provision sensor-42 with inline ordered MQTT topic ACLs via Bearer API key.
	putResp := doAuthReq(http.MethodPut, "/api/strangeq/auth/users/sensor-42", map[string]any{
		"password": "sensor-42-secret",
		"tags":     []string{"device"},
		"topic_acls": []map[string]any{
			{"action": "publish", "permission": "deny", "topic": "devices/${username}/admin/#"},
			{"action": "publish", "permission": "allow", "topic": "devices/${username}/#"},
			{"action": "subscribe", "permission": "allow", "topic": "devices/${username}/#"},
		},
	})
	putBody, _ := io.ReadAll(putResp.Body)
	_ = putResp.Body.Close()
	if putResp.StatusCode != http.StatusCreated && putResp.StatusCode != http.StatusOK {
		t.Fatalf("PUT sensor-42: got status %d, body: %s", putResp.StatusCode, string(putBody))
	}

	// 2. Connect subscriber and publisher as sensor-42 over real TCP.
	subConn, subReader, subAck := mqttDialAndConnect(t, mqttAddr, "sensor-42-sub", "sensor-42", "sensor-42-secret")
	defer subConn.Close()
	if subAck.ReasonCode != mqtt.ConnAckAccepted {
		t.Fatalf("subscriber CONNACK reason = 0x%02x, want 0x00", subAck.ReasonCode)
	}

	if err := mqtt.WritePacket(subConn, &mqtt.SubscribePacket{
		PacketID: 1,
		Subscriptions: []mqtt.Subscription{
			{TopicFilter: "devices/sensor-42/#", QoS: 1},
		},
	}, mqtt.ProtocolMQTT50); err != nil {
		t.Fatalf("write SUBSCRIBE: %v", err)
	}
	pkt, err := mqtt.ReadPacket(subReader, mqtt.ProtocolMQTT50, mqtt.DefaultMaxPacketSize)
	if err != nil {
		t.Fatalf("read SUBACK: %v", err)
	}
	sa, ok := pkt.(*mqtt.SubAckPacket)
	if !ok || len(sa.ReasonCodes) != 1 || sa.ReasonCodes[0] != 1 {
		t.Fatalf("unexpected SUBACK: %#v", pkt)
	}

	pubConn, pubReader, pubAck := mqttDialAndConnect(t, mqttAddr, "sensor-42-pub", "sensor-42", "sensor-42-secret")
	defer pubConn.Close()
	if pubAck.ReasonCode != mqtt.ConnAckAccepted {
		t.Fatalf("publisher CONNACK reason = 0x%02x, want 0x00", pubAck.ReasonCode)
	}

	// 3. Allowed publish: devices/sensor-42/temp must succeed and be delivered to subscriber.
	if err := mqtt.WritePacket(pubConn, &mqtt.PublishPacket{
		Topic:    "devices/sensor-42/temp",
		QoS:      1,
		PacketID: 10,
		Payload:  []byte("22.5C"),
	}, mqtt.ProtocolMQTT50); err != nil {
		t.Fatalf("write allowed PUBLISH: %v", err)
	}
	ackPkt, err := mqtt.ReadPacket(pubReader, mqtt.ProtocolMQTT50, mqtt.DefaultMaxPacketSize)
	if err != nil {
		t.Fatalf("read PUBACK for allowed publish: %v", err)
	}
	pa, ok := ackPkt.(*mqtt.PubAckPacket)
	if !ok || pa.PacketID != 10 || pa.ReasonCode != mqtt.ReasonSuccess {
		t.Fatalf("expected PUBACK ReasonSuccess for allowed publish, got %#v", ackPkt)
	}

	delivPkt, err := mqtt.ReadPacket(subReader, mqtt.ProtocolMQTT50, mqtt.DefaultMaxPacketSize)
	if err != nil {
		t.Fatalf("read delivered PUBLISH: %v", err)
	}
	deliv, ok := delivPkt.(*mqtt.PublishPacket)
	if !ok || deliv.Topic != "devices/sensor-42/temp" || string(deliv.Payload) != "22.5C" {
		t.Fatalf("unexpected delivered PUBLISH: %#v", delivPkt)
	}

	// 4. Denied publish: devices/sensor-42/admin/reset must be rejected by DENY ACL and never delivered.
	if err := mqtt.WritePacket(pubConn, &mqtt.PublishPacket{
		Topic:    "devices/sensor-42/admin/reset",
		QoS:      1,
		PacketID: 11,
		Payload:  []byte("reboot"),
	}, mqtt.ProtocolMQTT50); err != nil {
		t.Fatalf("write denied PUBLISH: %v", err)
	}
	denyAckPkt, err := mqtt.ReadPacket(pubReader, mqtt.ProtocolMQTT50, mqtt.DefaultMaxPacketSize)
	if err != nil {
		t.Fatalf("read PUBACK for denied publish: %v", err)
	}
	denyPA, ok := denyAckPkt.(*mqtt.PubAckPacket)
	if !ok || denyPA.PacketID != 11 || denyPA.ReasonCode != mqtt.ReasonNotAuthorized {
		t.Fatalf("expected PUBACK ReasonNotAuthorized (0x87) for denied publish, got %#v", denyAckPkt)
	}

	// Send a sentinel allowed message to prove the denied message was never queued to the subscriber.
	if err := mqtt.WritePacket(pubConn, &mqtt.PublishPacket{
		Topic:    "devices/sensor-42/ping",
		QoS:      1,
		PacketID: 12,
		Payload:  []byte("ok"),
	}, mqtt.ProtocolMQTT50); err != nil {
		t.Fatalf("write sentinel PUBLISH: %v", err)
	}
	if _, err := mqtt.ReadPacket(pubReader, mqtt.ProtocolMQTT50, mqtt.DefaultMaxPacketSize); err != nil {
		t.Fatalf("read sentinel PUBACK: %v", err)
	}
	sentinelPkt, err := mqtt.ReadPacket(subReader, mqtt.ProtocolMQTT50, mqtt.DefaultMaxPacketSize)
	if err != nil {
		t.Fatalf("read sentinel PUBLISH: %v", err)
	}
	sentinel, ok := sentinelPkt.(*mqtt.PublishPacket)
	if !ok || sentinel.Topic != "devices/sensor-42/ping" {
		t.Fatalf("expected sentinel devices/sensor-42/ping (proving admin/reset was blocked), got %#v", sentinelPkt)
	}

	// 5. A different user may use the revoked user's name as its ClientID.
	otherResp := doAuthReq(http.MethodPut, "/api/strangeq/auth/users/other-sensor", map[string]any{
		"password": "other-sensor-secret",
	})
	_ = otherResp.Body.Close()
	if otherResp.StatusCode != http.StatusCreated {
		t.Fatalf("PUT other-sensor: got status %d", otherResp.StatusCode)
	}
	otherConn, otherReader, otherAck := mqttDialAndConnect(t, mqttAddr, "sensor-42", "other-sensor", "other-sensor-secret")
	defer otherConn.Close()
	if otherAck.ReasonCode != mqtt.ConnAckAccepted {
		t.Fatalf("other-sensor CONNACK = 0x%02x, want 0x00", otherAck.ReasonCode)
	}

	// 6. Revoking sensor-42 disconnects both of its active connections.
	delResp := doAuthReq(http.MethodDelete, "/api/strangeq/auth/users/sensor-42", nil)
	delBody, _ := io.ReadAll(delResp.Body)
	_ = delResp.Body.Close()
	if delResp.StatusCode != http.StatusNoContent {
		t.Fatalf("DELETE sensor-42: got status %d, body: %s", delResp.StatusCode, string(delBody))
	}

	for _, client := range []struct {
		conn   net.Conn
		reader *bufio.Reader
	}{{subConn, subReader}, {pubConn, pubReader}} {
		if err := client.conn.SetReadDeadline(time.Now().Add(3 * time.Second)); err != nil {
			t.Fatal(err)
		}
		packet, err := mqtt.ReadPacket(client.reader, mqtt.ProtocolMQTT50, mqtt.DefaultMaxPacketSize)
		if err == nil {
			if disc, ok := packet.(*mqtt.DisconnectPacket); !ok || disc.ReasonCode != mqtt.ReasonAdministrativeAction {
				t.Fatalf("expected administrative DISCONNECT or EOF, got %#v", packet)
			}
		} else if err != io.EOF {
			t.Fatalf("waiting for revocation: %v", err)
		}
	}

	if err := mqtt.WritePacket(otherConn, &mqtt.PingReqPacket{}, mqtt.ProtocolMQTT50); err != nil {
		t.Fatalf("unrelated client ping: %v", err)
	}
	packet, err := mqtt.ReadPacket(otherReader, mqtt.ProtocolMQTT50, mqtt.DefaultMaxPacketSize)
	if _, ok := packet.(*mqtt.PingRespPacket); err != nil || !ok {
		t.Fatalf("unrelated client ping reply = %#v, %v", packet, err)
	}

	revokedConn, _, revokedAck := mqttDialAndConnect(t, mqttAddr, "sensor-42-after-delete", "sensor-42", "sensor-42-secret")
	_ = revokedConn.Close()
	if revokedAck.ReasonCode != mqtt.ReasonBadUserNameOrPassword {
		t.Fatalf("expected CONNACK ReasonBadUserNameOrPassword after DELETE, got 0x%02x", revokedAck.ReasonCode)
	}
}
