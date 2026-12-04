package main

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	"github.com/maxpert/amqp-go/internal/cluster"
	"github.com/maxpert/amqp-go/internal/clustermqtt"
	"github.com/maxpert/amqp-go/internal/clusterqueue"
	"github.com/maxpert/amqp-go/mqtt"
	"github.com/maxpert/amqp-go/server"
	amqp "github.com/rabbitmq/amqp091-go"
	"github.com/stretchr/testify/require"
)

// gatewayDowns is the number of GatewayDown commands node applied, summed
// over its groups.
func gatewayDowns(t *testing.T, node *cluster.Node) uint64 {
	t.Helper()
	telemetry, ok := node.Telemetry()
	require.True(t, ok)
	return telemetry.Queue.AppliedEntries[clusterqueue.GatewayDown]
}

// A persistent session whose gateway node dies resumes on another gateway as
// in RabbitMQ: the messages the dead connection held come first, flagged DUP,
// then the rest, each exactly once. The old session is released by
// GatewayDown (the gateway was proven dead), not by its lease running out, so
// no wall-clock bound is asserted.
func TestMQTTTakeoverFromADeadGatewayRedeliversInFlightFirst(t *testing.T) {
	nodes, gateways := startMQTTPeerFixture(t)
	const clientID, topic, window = "dead-gateway-takeover", "nodedown/takeover", 3
	old, _ := connectPushClient(t, gateways[1], clientID, true, window)
	old.subscribe(topic)
	waitMQTTSubscription(t, nodes, clientID)
	want := publishPushMessages(t, gateways[0], topic, 2*window+1)
	held := old.recvPublishes(window)
	require.Equal(t, want[:window], payloads(held))
	require.Zero(t, gatewayDowns(t, nodes[0]))

	require.NoError(t, nodes[1].Close())
	require.NoError(t, old.conn.Close())

	replacement, present := connectPushClient(t, gateways[0], clientID, false, window)
	require.True(t, present)
	// The old session holds its flights until its gateway is proven dead;
	// each read's 10 s is a hang guard, not a bound on that.
	got := replacement.readAcked(len(want))
	replacement.expectNothingBefore(gateways[0], topic, "nothing more")
	require.Equal(t, want, payloads(got), "each message once, the dead connection's first")
	for i, p := range got {
		require.Equal(t, i < window, p.Dup, "%s: DUP only on what the dead connection held", p.Payload)
	}
	require.NotZero(t, gatewayDowns(t, nodes[0]), "the old session went by GatewayDown")
	rec, ok := nodes[0].MQTTMachine().Session(clientID)
	require.True(t, ok)
	queue := clustermqtt.SessionQueueName(clientID, rec.QueueGeneration)
	store := mqtt.NewClusterQueueStore(server.NewClusterBroker(nodes[0]))
	require.Eventually(t, func() bool {
		ready, unacked, err := store.QueueDepth(t.Context(), queue)
		return err == nil && ready == 0 && unacked == 0
	}, 10*time.Second, 20*time.Millisecond, "depth 0 after the PUBACKs")
}

// receiveDeliveries reads n deliveries, failing if one takes longer than 10 s.
func receiveDeliveries(t *testing.T, deliveries <-chan amqp.Delivery, n int) []amqp.Delivery {
	t.Helper()
	out := make([]amqp.Delivery, 0, n)
	for len(out) < n {
		select {
		case d := <-deliveries:
			out = append(out, d)
		case <-time.After(10 * time.Second):
			t.Fatalf("received %d of %d deliveries", len(out), n)
		}
	}
	return out
}

// A consumer whose node dies gives its unacknowledged deliveries back, as in
// RabbitMQ when a consumer's connection closes: the consumer on the live node
// receives them, flagged redelivered, once it has acked its own. Ten distinct
// messages in all, five of them flagged, none twice.
func TestConsumerOnADeadNodeReturnsItsDeliveries(t *testing.T) {
	const queue, prefetch = "nodedown-consumer", 5
	env := &pushEnv{t: t, nodes: newTestCluster(t, 3, 3, 1)}
	env.brokers = make([]*server.ClusterBroker, len(env.nodes))
	for i := range env.nodes {
		_, err := openCluster(env.nodes[i].config, true)
		require.NoError(t, err)
	}
	env.startAll()
	// Both consumers are on followers, so the queue's leader survives.
	_, leader := env.gateway(queue)
	live, dead := &env.nodes[(leader+1)%3], &env.nodes[(leader+2)%3]

	adminConn := live.dial(t)
	admin := openClusterChannel(t, adminConn)
	consDeclare(t, admin, queue, nil)
	consume := func(node *testClusterBroker, tag string) <-chan amqp.Delivery {
		ch := openClusterChannel(t, node.dial(t))
		require.NoError(t, ch.Qos(prefetch, 0, false))
		deliveries, err := ch.Consume(queue, tag, false, false, false, false, nil)
		require.NoError(t, err)
		return deliveries
	}
	liveDeliveries, deadDeliveries := consume(live, "live"), consume(dead, "dead")
	require.Eventually(t, func() bool {
		q, err := admin.QueueDeclarePassive(queue, true, false, false, false, nil)
		return err == nil && q.Consumers == 2
	}, 5*time.Second, 20*time.Millisecond)
	require.NoError(t, consPublish(admin, queue, 0, 2*prefetch, 16))

	own := receiveDeliveries(t, liveDeliveries, prefetch)
	held := receiveDeliveries(t, deadDeliveries, prefetch)
	require.Zero(t, gatewayDowns(t, live.node))
	require.NoError(t, dead.node.Close())

	seen := map[int]bool{}
	for _, d := range append(append([]amqp.Delivery(nil), own...), held...) {
		require.False(t, d.Redelivered)
		require.False(t, seen[consSeq(d)], "seq %d delivered twice", consSeq(d))
		seen[consSeq(d)] = true
	}
	for _, d := range own {
		require.NoError(t, d.Ack(false))
	}
	returned := receiveDeliveries(t, liveDeliveries, prefetch)
	var want, got []int
	for i := range held {
		want = append(want, consSeq(held[i]))
		got = append(got, consSeq(returned[i]))
		require.True(t, returned[i].Redelivered, "seq %d is flagged", consSeq(returned[i]))
		require.NoError(t, returned[i].Ack(false))
	}
	require.ElementsMatch(t, want, got, "the dead consumer's deliveries, each once")
	consExpectNone(t, adminConn, queue, liveDeliveries, true, "after all ten")
	require.NotZero(t, gatewayDowns(t, live.node), "the dead consumer's session went by GatewayDown")
	require.Eventually(t, func() bool {
		ready, unacked, err := env.brokers[(leader+1)%3].NamedQueueDepth(t.Context(), queue)
		return err == nil && ready == 0 && unacked == 0
	}, 5*time.Second, 20*time.Millisecond, "depth 0 after the acks")
}

// submitCounter counts the commands a broker submits to its node.
type submitCounter struct {
	*cluster.Node
	calls atomic.Int64
}

func (s *submitCounter) Submit(ctx context.Context, key string, data []byte) ([]byte, error) {
	s.calls.Add(1)
	return s.Node.Submit(ctx, key, data)
}

// A gateway's store calls against its closed node fail on their first
// attempt: a closed node is unavailable for good, so retrying until the call's
// deadline only holds the gateway's shutdown (seconds per connection). The
// calls carry no deadline of their own, and each submits exactly once.
func TestStoreCallsOnAClosedNodeFailFast(t *testing.T) {
	nodes, _ := startMQTTPeerFixture(t)
	counter := &submitCounter{Node: nodes[1]}
	broker := server.NewClusterBroker(counter)
	store := mqtt.NewClusterQueueStore(broker)
	const queue = "\x00mqtt.closed-node"
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	require.NoError(t, store.EnsureQueue(ctx, queue, nil))
	push, err := broker.OpenQueuePush(ctx, queue, 4, func() {})
	require.NoError(t, err)
	require.NoError(t, nodes[1].Close())

	calls := t.Context()
	for name, call := range map[string]func() error{
		"enqueue": func() error {
			return store.Enqueue(calls, queue, mqtt.OfflineMessage{Topic: "t", Payload: []byte("x"), QoS: 1}, 0)
		},
		"depth": func() error { _, _, err := store.QueueDepth(calls, queue); return err },
		"push close": func() error {
			return push.Close(calls)
		},
	} {
		before := counter.calls.Load()
		result := make(chan error, 1)
		go func() { result <- call() }()
		var err error
		select {
		case err = <-result:
		case <-time.After(10 * time.Second):
			t.Fatalf("%s against a closed node is still retrying after %d submits", name, counter.calls.Load()-before)
		}
		require.ErrorIs(t, err, cluster.ErrClosed, name)
		require.EqualValues(t, 1, counter.calls.Load()-before, "%s against a closed node is not retried: %v", name, err)
	}
}
