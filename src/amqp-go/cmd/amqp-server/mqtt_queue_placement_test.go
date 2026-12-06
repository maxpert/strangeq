package main

import (
	"bufio"
	"fmt"
	"net"
	"testing"
	"time"

	"github.com/maxpert/amqp-go/internal/cluster"
	"github.com/maxpert/amqp-go/internal/clustermqtt"
	"github.com/maxpert/amqp-go/mqtt"
	"github.com/maxpert/amqp-go/server"
	"github.com/stretchr/testify/require"
)

// RabbitMQ's default queue_leader_locator is client-local: the queue backing an
// MQTT session is led by the node the client connected to. Each persistent
// session claimed through node N must get a queue whose shard N leads.
func TestMQTTSessionQueueLeaderIsTheClientsNode(t *testing.T) {
	fixtures := newTestCluster(t, 3, 3, 32)
	for _, fixture := range fixtures {
		_, err := openCluster(fixture.config, true)
		require.NoError(t, err)
	}
	nodes := make([]*cluster.Node, len(fixtures))
	for i, fixture := range fixtures {
		node, err := openCluster(fixture.config, false)
		require.NoError(t, err)
		nodes[i] = node
		t.Cleanup(func() { require.NoError(t, node.Close()) })
	}
	for _, node := range nodes {
		require.Eventually(t, func() bool { return node.Ready() == nil }, 10*time.Second, 20*time.Millisecond)
	}
	// The reconciler moves each shard to its preferred leader after start-up.
	// A declare that meets such a move is replayed (ensureSessionQueue), which
	// TestClusterSessionStoreReplaysAnUncertainSessionQueueDeclare proves with
	// the move placed exactly on the declare; this test is about placement,
	// so it connects once every node leads the shards it prefers.
	for _, node := range nodes {
		_, nodeID := node.Identity()
		require.Eventually(t, func() bool {
			_, preferred := node.PreferredLocalShards()
			statuses := node.LocalGroupStatuses()
			for _, shard := range preferred {
				if statuses[shard].Leader != nodeID {
					return false
				}
			}
			return len(preferred) > 0
		}, 10*time.Second, 20*time.Millisecond, "node %d must lead the shards it prefers", nodeID)
	}
	gateways := make([]*mqtt.Server, len(nodes))
	for i, node := range nodes {
		cfg := mqtt.Config{Address: "127.0.0.1:0"}
		gateway, err := newMQTTGateway(&cfg, node, server.NewClusterBroker(node))
		require.NoError(t, err)
		require.NoError(t, gateway.Start())
		gateways[i] = gateway
		t.Cleanup(func() {
			node.SetMQTTLiveReceiver(nil)
			require.NoError(t, gateway.Stop())
		})
	}

	const perNode = 4
	for i, gateway := range gateways {
		_, nodeID := nodes[i].Identity()
		for k := range perNode {
			clientID := fmt.Sprintf("placed-%d-%d", nodeID, k)
			conn := connectPersistentMQTT(t, gateway.Addr().String(), clientID)
			t.Cleanup(func() { _ = conn.Close() })
			session, ok := nodes[i].MQTTMachine().Session(clientID)
			require.True(t, ok)
			queue := clustermqtt.SessionQueueName(clientID, session.QueueGeneration)
			_, preferred, ok := nodes[i].LocalQueueShardStatus(queue)
			require.True(t, ok)
			require.Equal(t, nodeID, preferred, "%s connected to node %d: its queue's preferred leader", clientID, nodeID)
			require.Eventually(t, func() bool {
				status, _, ok := nodes[i].LocalQueueShardStatus(queue)
				return ok && status.Leader == nodeID
			}, 10*time.Second, 20*time.Millisecond, "%s connected to node %d: its queue's leader", clientID, nodeID)
		}
	}
}

// connectPersistentMQTT connects an MQTT 5 client whose session outlives the
// connection, so the broker backs it with a durable queue.
func connectPersistentMQTT(t *testing.T, addr, clientID string) net.Conn {
	t.Helper()
	conn, err := net.DialTimeout("tcp", addr, 5*time.Second)
	require.NoError(t, err)
	require.NoError(t, conn.SetDeadline(time.Now().Add(10*time.Second)))
	expiry := uint32(3600)
	require.NoError(t, mqtt.WritePacket(conn, &mqtt.ConnectPacket{
		ProtocolName: "MQTT", ProtocolLevel: mqtt.ProtocolMQTT50, CleanStart: true, KeepAlive: 30,
		ClientID: clientID, Properties: mqtt.Properties{SessionExpiryInterval: &expiry},
	}, mqtt.ProtocolMQTT50))
	packet, err := mqtt.ReadPacket(bufio.NewReader(conn), mqtt.ProtocolMQTT50, mqtt.DefaultMaxPacketSize)
	require.NoError(t, err)
	ack, ok := packet.(*mqtt.ConnAckPacket)
	require.True(t, ok, "%T", packet)
	require.Equal(t, mqtt.ConnAckAccepted, ack.ReasonCode)
	return conn
}
