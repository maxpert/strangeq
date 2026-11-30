package mqtt_test

import (
	"fmt"
	"path/filepath"
	"testing"
	"time"

	"github.com/maxpert/amqp-go/internal/cluster"
	"github.com/maxpert/amqp-go/internal/clusterqueue"
	"github.com/maxpert/amqp-go/internal/clusterraft"
	"github.com/maxpert/amqp-go/mqtt"
	"github.com/maxpert/amqp-go/server"
	"github.com/stretchr/testify/require"
)

func TestLivePersistentQoS1ReplaysAfterBrokerRestart(t *testing.T) {
	directory := filepath.Join(t.TempDir(), "cluster")
	open := func() (*cluster.Node, *mqtt.Server) {
		cache := clusterqueue.NewShardedHotPayloadCache()
		node, err := cluster.OpenLocal(cluster.Config{
			Directory: directory, Shards: 1, EnableMQTTGroup: true, ProcessDurability: true,
			NewMachine: func(shard uint64) clusterraft.Machine {
				return server.NewClusterHotPayloadMachine(cache.ForShard(shard))
			},
		})
		require.NoError(t, err)
		return node, newDurableMQTTServer(t, node, nil)
	}

	node, gateway := open()
	subscriber := dialMQTT(t, gateway.Addr().String(), mqtt.ProtocolMQTT311)
	require.False(t, connectPersistent(t, subscriber, "live-restart", "", "").SessionPresent)
	subscriber.send(&mqtt.SubscribePacket{
		PacketID: 1, Subscriptions: []mqtt.Subscription{{TopicFilter: "jobs/#", QoS: 1}},
	})
	require.IsType(t, &mqtt.SubAckPacket{}, subscriber.mustRecv(5*time.Second))

	publisher := dialMQTT(t, gateway.Addr().String(), mqtt.ProtocolMQTT311)
	publisher.connect("publisher", "", "", nil)
	const count = 8
	for i := 0; i < count; i++ {
		payload := []byte(fmt.Sprintf("unacknowledged-%d", i))
		publisher.send(&mqtt.PublishPacket{Topic: "jobs/one", Payload: payload, QoS: 1, PacketID: uint16(i + 1)})
		require.IsType(t, &mqtt.PubAckPacket{}, publisher.mustRecv(5*time.Second))
		first := subscriber.mustRecv(5 * time.Second).(*mqtt.PublishPacket)
		require.Equal(t, payload, first.Payload)
	}
	// Deliberately omit PUBACK before restarting the broker.

	require.NoError(t, gateway.Stop())
	require.NoError(t, node.Close())
	node, gateway = open()
	t.Cleanup(func() {
		require.NoError(t, gateway.Stop())
		require.NoError(t, node.Close())
	})

	resumed := dialMQTT(t, gateway.Addr().String(), mqtt.ProtocolMQTT311)
	require.True(t, connectPersistent(t, resumed, "live-restart", "", "").SessionPresent)
	for i := 0; i < count; i++ {
		replayed := resumed.mustRecv(5 * time.Second).(*mqtt.PublishPacket)
		require.Equal(t, "jobs/one", replayed.Topic)
		require.Equal(t, []byte(fmt.Sprintf("unacknowledged-%d", i)), replayed.Payload)
		resumed.send(&mqtt.PubAckPacket{PacketID: replayed.PacketID})
	}

	// A packet after the PUBACKs proves the read loop accepted them. Shutdown
	// must settle that batch before it releases the remaining reservations.
	resumed.send(&mqtt.PingReqPacket{})
	require.IsType(t, &mqtt.PingRespPacket{}, resumed.mustRecv(5*time.Second))
	require.NoError(t, gateway.Stop())
	require.NoError(t, node.Close())
	node, gateway = open()

	resumed = dialMQTT(t, gateway.Addr().String(), mqtt.ProtocolMQTT311)
	require.True(t, connectPersistent(t, resumed, "live-restart", "", "").SessionPresent)
	publisher = dialMQTT(t, gateway.Addr().String(), mqtt.ProtocolMQTT311)
	publisher.connect("publisher", "", "", nil)
	publisher.send(&mqtt.PublishPacket{Topic: "jobs/one", Payload: []byte("after-settlement"), QoS: 1, PacketID: 1})
	require.IsType(t, &mqtt.PubAckPacket{}, publisher.mustRecv(5*time.Second))
	next := resumed.mustRecv(5 * time.Second).(*mqtt.PublishPacket)
	require.Equal(t, []byte("after-settlement"), next.Payload)

}
