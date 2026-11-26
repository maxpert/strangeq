package main

import (
	"testing"
	"time"

	"github.com/maxpert/amqp-go/server"
	amqp "github.com/rabbitmq/amqp091-go"
	"github.com/stretchr/testify/require"
)

// Dead letters that can never leave (an at-least-once dead-letter exchange with
// no binding keeps them staged) must not throttle publishers once they stop
// draining. The depth gate paces by pending dead letters only while they are
// falling; otherwise a source consumer on the publisher's own node, whose claims
// refreshed the shared progress clock, held its publishers to a fraction of the
// routed rate while publishers elsewhere ran free.
func TestUnroutableDeadLettersDoNotThrottlePublishers(t *testing.T) {
	if testing.Short() {
		t.Skip("runs two 3-node load phases")
	}
	const (
		size    = 32 << 10
		warmup  = 1500 * time.Millisecond
		measure = 4 * time.Second
	)
	nodes := newTestCluster(t, 3, 3, 8)
	for i := range nodes {
		nodes[i].config.Cluster.JournalQuotaBytes = 4 << 30
		nodes[i].config.ResourceAlarms.CheckIntervalMS = 250
		_, err := openCluster(nodes[i].config, true)
		require.NoError(t, err)
	}
	for i := range nodes {
		nodes[i].start(t, false)
	}
	setup := openClusterChannel(t, waitQueue(t, &nodes[0], "dlunroutable-ready", false))
	for i := range nodes {
		waitClusterBroker(t, &nodes[i])
	}

	// phase publishes from node 0 into a source whose consumer, also on node 0,
	// rejects every message, and returns the confirms per second it measured.
	phase := func(name string, bound bool) float64 {
		source, dlq, dlx := name+"-source", name+"-dlq", name+"-dlx"
		require.NoError(t, setup.ExchangeDeclare(dlx, "direct", true, false, false, false, nil))
		_, err := setup.QueueDeclare(source, true, false, false, false, clusterDeadLetterArguments(dlx, "dead"))
		require.NoError(t, err)
		if bound {
			_, err = setup.QueueDeclare(dlq, true, false, false, false, nil)
			require.NoError(t, err)
			require.NoError(t, setup.QueueBind(dlq, "dead", dlx, false, nil))
			ch := openClusterChannel(t, nodes[2].dial(t))
			require.NoError(t, ch.Qos(256, 0, false))
			deliveries, err := ch.Consume(dlq, "", false, false, false, false, nil)
			require.NoError(t, err)
			go func() {
				for d := range deliveries {
					_ = d.Ack(false)
				}
			}()
		}
		ch := openClusterChannel(t, nodes[0].dial(t))
		require.NoError(t, ch.Qos(256, 0, false))
		deliveries, err := ch.Consume(source, "", false, false, false, false, nil)
		require.NoError(t, err)
		go func() {
			for d := range deliveries {
				_ = d.Reject(false)
			}
		}()

		stop := make(chan struct{})
		pubs := make([]*proofPublisher, 2)
		for i := range pubs {
			conn, err := amqp.Dial(nodes[0].amqpURL())
			require.NoError(t, err)
			pch, err := conn.Channel()
			require.NoError(t, err)
			pubs[i] = proofStartPublisher(t, pch, source, size, 0, 512, 0, stop)
			t.Cleanup(func() { go func() { _ = conn.Close() }() })
		}
		acked := func() (n int64) {
			for _, p := range pubs {
				n += p.acked.Load()
			}
			return n
		}
		time.Sleep(warmup)
		before, started := acked(), time.Now()
		time.Sleep(measure)
		rate := float64(acked()-before) / time.Since(started).Seconds()
		close(stop)
		for i := range nodes {
			require.Zero(t, nodes[i].broker.AlarmState()&server.AlarmDisk, "%s: a disk alarm raised on node %d", name, i+1)
		}
		return rate
	}

	routed := phase("dlunroutable-routed", true)
	unroutable := phase("dlunroutable-unbound", false)
	t.Logf("confirms/s: routed %.0f, unroutable %.0f", routed, unroutable)
	require.Positive(t, routed)
	require.GreaterOrEqual(t, unroutable, 0.8*routed, "dead letters that cannot leave throttled the publishers")
}
