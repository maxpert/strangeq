package mqtt_test

import (
	"context"
	"fmt"
	"path/filepath"
	"testing"
	"time"

	"github.com/maxpert/amqp-go/internal/cluster"
	"github.com/maxpert/amqp-go/internal/clusterauth"
	"github.com/maxpert/amqp-go/internal/clusterqueue"
	"github.com/maxpert/amqp-go/internal/clusterraft"
	"github.com/maxpert/amqp-go/mqtt"
	"github.com/maxpert/amqp-go/server"
	"github.com/stretchr/testify/require"
)

func connectPersistent(t *testing.T, c *testClient, clientID, username, password string) *mqtt.ConnAckPacket {
	t.Helper()
	c.send(&mqtt.ConnectPacket{
		ProtocolName: "MQTT", ProtocolLevel: c.level, ClientID: clientID,
		CleanStart: false, KeepAlive: 30,
		UsernameFlag: username != "", PasswordFlag: password != "",
		Username: username, Password: []byte(password),
	})
	ack, ok := c.mustRecv(5 * time.Second).(*mqtt.ConnAckPacket)
	if !ok {
		t.Fatalf("CONNECT reply = %T, want CONNACK", ack)
	}
	return ack
}

// newDurableMQTTServer starts a gateway over node; prefetch 0 is the default mqtt.prefetch.
func newDurableMQTTServer(t *testing.T, node *cluster.Node, authenticator mqtt.Authenticator, prefetch int) *mqtt.Server {
	t.Helper()
	_, nodeID := node.Identity()
	queueStore := mqtt.NewClusterQueueStore(server.NewClusterBroker(node))
	store, err := mqtt.NewClusterSessionStore(mqtt.ClusterStoreConfig{
		NodeID: nodeID, Machine: node.MQTTMachine(), Submitter: node,
		OfflineQueues: queueStore,
	})
	require.NoError(t, err)
	node.SetMQTTOnChange(store.OnChange)
	store.Refresh()
	_, err = store.RecoverOwnedSessions(context.Background(), time.Now().UnixNano())
	require.NoError(t, err)
	srv := mqtt.NewServer(mqtt.Config{
		Address: "127.0.0.1:0", PersistentStore: store, Authenticator: authenticator, Prefetch: prefetch,
	})
	require.NoError(t, srv.Start())
	return srv
}

func TestClusteredMQTTPersistenceSurvivesBrokerRestart(t *testing.T) {
	dir := t.TempDir()
	cache := clusterqueue.NewShardedHotPayloadCache(clusterqueue.NodeHotPayloadBytes)
	cfg := cluster.Config{
		Directory: filepath.Join(dir, "cluster"), Shards: 1,
		EnableMQTTGroup: true, ProcessDurability: true,
		NewMachine: func(shard uint64) clusterraft.Machine {
			return server.NewClusterHotPayloadMachine(cache.ForShard(shard))
		},
	}
	node, err := cluster.OpenLocal(cfg)
	require.NoError(t, err)

	srv := newDurableMQTTServer(t, node, nil, 0)
	sub := dialMQTT(t, srv.Addr().String(), mqtt.ProtocolMQTT311)
	ack := connectPersistent(t, sub, "durable-client", "", "")
	require.Equal(t, mqtt.ConnAckAccepted, ack.ReasonCode)
	require.False(t, ack.SessionPresent)
	sub.send(&mqtt.SubscribePacket{PacketID: 1, Subscriptions: []mqtt.Subscription{{TopicFilter: "jobs/+", QoS: 1}}})
	_ = sub.mustRecv(5 * time.Second).(*mqtt.SubAckPacket)
	sub.send(&mqtt.DisconnectPacket{})
	require.Eventually(t, func() bool {
		session, ok := node.MQTTMachine().Session("durable-client")
		return ok && !session.Connected
	}, 5*time.Second, 20*time.Millisecond)

	pub := dialMQTT(t, srv.Addr().String(), mqtt.ProtocolMQTT311)
	pub.connect("publisher", "", "", nil)
	pub.send(&mqtt.PublishPacket{Topic: "jobs/one", Payload: []byte("persisted"), QoS: 1, PacketID: 7})
	_ = pub.mustRecv(5 * time.Second).(*mqtt.PubAckPacket)
	pub.send(&mqtt.PublishPacket{Topic: "config/current", Payload: []byte("v2"), QoS: 1, Retain: true, PacketID: 8})
	_ = pub.mustRecv(5 * time.Second).(*mqtt.PubAckPacket)
	pub.send(&mqtt.DisconnectPacket{})

	require.NoError(t, srv.Stop())
	require.NoError(t, node.Close())

	cache = clusterqueue.NewShardedHotPayloadCache(clusterqueue.NodeHotPayloadBytes)
	cfg.NewMachine = func(shard uint64) clusterraft.Machine {
		return server.NewClusterHotPayloadMachine(cache.ForShard(shard))
	}
	node, err = cluster.OpenLocal(cfg)
	require.NoError(t, err)
	t.Cleanup(func() { _ = node.Close() })
	srv = newDurableMQTTServer(t, node, nil, 0)
	t.Cleanup(func() { _ = srv.Stop() })

	reconnected := dialMQTT(t, srv.Addr().String(), mqtt.ProtocolMQTT311)
	ack = connectPersistent(t, reconnected, "durable-client", "", "")
	require.True(t, ack.SessionPresent)
	delivery := reconnected.mustRecv(5 * time.Second).(*mqtt.PublishPacket)
	require.Equal(t, "jobs/one", delivery.Topic)
	require.Equal(t, []byte("persisted"), delivery.Payload)
	require.Equal(t, byte(1), delivery.QoS)
	// Drop the transport before PUBACK. The AMQP delivery must be requeued,
	// not lost merely because it was written to the MQTT socket once.
	require.NoError(t, reconnected.conn.Close())
	require.Eventually(t, func() bool {
		session, ok := node.MQTTMachine().Session("durable-client")
		return ok && !session.Connected
	}, 5*time.Second, 20*time.Millisecond)

	again := dialMQTT(t, srv.Addr().String(), mqtt.ProtocolMQTT311)
	ack = connectPersistent(t, again, "durable-client", "", "")
	require.True(t, ack.SessionPresent)
	redelivered := again.mustRecv(5 * time.Second).(*mqtt.PublishPacket)
	require.Equal(t, "jobs/one", redelivered.Topic)
	require.Equal(t, []byte("persisted"), redelivered.Payload)
	again.send(&mqtt.PubAckPacket{PacketID: redelivered.PacketID})
	again.send(&mqtt.PingReqPacket{})
	_ = again.mustRecv(5 * time.Second).(*mqtt.PingRespPacket)
	require.NoError(t, again.conn.Close())
	require.Eventually(t, func() bool {
		session, ok := node.MQTTMachine().Session("durable-client")
		return ok && !session.Connected
	}, 5*time.Second, 20*time.Millisecond)
	settled := dialMQTT(t, srv.Addr().String(), mqtt.ProtocolMQTT311)
	ack = connectPersistent(t, settled, "durable-client", "", "")
	require.True(t, ack.SessionPresent)
	if pkt, err := settled.recv(250 * time.Millisecond); err == nil {
		t.Fatalf("settled offline delivery replayed unexpectedly: %T", pkt)
	}

	retainedSub := dialMQTT(t, srv.Addr().String(), mqtt.ProtocolMQTT311)
	retainedSub.connect("retained-reader", "", "", nil)
	retainedSub.send(&mqtt.SubscribePacket{PacketID: 2, Subscriptions: []mqtt.Subscription{{TopicFilter: "config/current", QoS: 1}}})
	_ = retainedSub.mustRecv(5 * time.Second).(*mqtt.SubAckPacket)
	retained := retainedSub.mustRecv(5 * time.Second).(*mqtt.PublishPacket)
	require.Equal(t, "config/current", retained.Topic)
	require.Equal(t, []byte("v2"), retained.Payload)
	require.True(t, retained.Retain)
}

func TestClusteredMQTTOfflineReplayRefillsAndChecksCurrentACL(t *testing.T) {
	node, err := cluster.OpenLocal(cluster.Config{
		Directory: t.TempDir(), Shards: 1, EnableMQTTGroup: true, ProcessDurability: true,
		NewMachine: func(uint64) clusterraft.Machine { return server.NewClusterHotPayloadMachine(nil) },
	})
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, node.Close()) })

	ra := newTestRaftAuth(t)
	upsertTestUser(t, ra, "reader", "secret", []clusterauth.TopicACL{
		{Action: "subscribe", Permission: "allow", Topic: "jobs/#"},
	})
	upsertTestUser(t, ra, "writer", "secret", []clusterauth.TopicACL{
		{Action: "publish", Permission: "allow", Topic: "jobs/#"},
	})
	srv := newDurableMQTTServer(t, node, ra, 0)
	t.Cleanup(func() { require.NoError(t, srv.Stop()) })

	sub := dialMQTT(t, srv.Addr().String(), mqtt.ProtocolMQTT311)
	const clientID = "backlog-reader"
	require.False(t, connectPersistent(t, sub, clientID, "reader", "secret").SessionPresent)
	sub.send(&mqtt.SubscribePacket{
		PacketID: 1, Subscriptions: []mqtt.Subscription{{TopicFilter: "jobs/#", QoS: 1}},
	})
	require.IsType(t, &mqtt.SubAckPacket{}, sub.mustRecv(5*time.Second))
	sub.send(&mqtt.DisconnectPacket{})
	require.Eventually(t, func() bool {
		session, ok := node.MQTTMachine().Session(clientID)
		return ok && !session.Connected
	}, 5*time.Second, 20*time.Millisecond)

	pub := dialMQTT(t, srv.Addr().String(), mqtt.ProtocolMQTT311)
	pub.connect("backlog-writer", "writer", "secret", nil)
	// The first replay batch is now forbidden. The client should receive the
	// following public messages, spanning more than one replay window.
	const privateCount, publicCount = 16, 17
	for i := range privateCount + publicCount {
		topic := "jobs/private"
		if i >= privateCount {
			topic = "jobs/public"
		}
		pub.send(&mqtt.PublishPacket{Topic: topic, Payload: fmt.Appendf(nil, "%d", i), QoS: 1, PacketID: uint16(i + 1)})
		require.IsType(t, &mqtt.PubAckPacket{}, pub.mustRecv(5*time.Second))
	}
	require.NoError(t, ra.SetTopicACLs(context.Background(), "reader", []clusterauth.TopicACL{
		{Action: "subscribe", Permission: "deny", Topic: "jobs/private"},
		{Action: "subscribe", Permission: "allow", Topic: "jobs/#"},
	}))

	resumed := dialMQTT(t, srv.Addr().String(), mqtt.ProtocolMQTT311)
	require.True(t, connectPersistent(t, resumed, clientID, "reader", "secret").SessionPresent)
	for i := privateCount; i < privateCount+publicCount; i++ {
		delivery, ok := resumed.mustRecv(5 * time.Second).(*mqtt.PublishPacket)
		require.True(t, ok)
		require.Equal(t, "jobs/public", delivery.Topic)
		require.Equal(t, fmt.Sprintf("%d", i), string(delivery.Payload))
		resumed.send(&mqtt.PubAckPacket{PacketID: delivery.PacketID})
	}
	resumed.send(&mqtt.PingReqPacket{})
	require.IsType(t, &mqtt.PingRespPacket{}, resumed.mustRecv(5*time.Second))
}
