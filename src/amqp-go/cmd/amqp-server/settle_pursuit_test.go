package main

import (
	"fmt"
	"testing"
	"time"

	"github.com/maxpert/amqp-go/server"
	amqp "github.com/rabbitmq/amqp091-go"
	"github.com/stretchr/testify/require"
)

// A consumer rejecting into a dead-letter exchange keeps its rejects through a
// quorum outage longer than the commit bound and through the death of the
// queue's leader with rejects in flight. RabbitMQ never cancels a consumer for a
// slow commit: its client resends pending settlements until they apply. So no
// basic.cancel reaches the client, the channel stays open, and every confirmed
// message is dead-lettered exactly once. The commit bound is shortened, and the
// outage lasts until the survivor's rejects have been pursued past it twice.
func TestRejectsOutliveAQuorumOutage(t *testing.T) {
	rejectThrough(t, func(nodes []testClusterBroker, leader, survivor int, resume func()) {
		var stopped []int
		for i := range nodes {
			if i != survivor {
				nodes[i].close(t)
				stopped = append(stopped, i)
			}
		}
		resume()
		// Past the commit bound, and far short of the 30 s session lease.
		broker := nodes[survivor].broker.Broker.(*server.ClusterBroker)
		require.Eventually(t, func() bool {
			n, oldest := broker.SessionsInPursuit()
			return n > 0 && oldest >= 2*settleBound
		}, 30*time.Second, time.Millisecond, "a reject is pursued past the commit bound")
		for _, i := range stopped {
			nodes[i].start(t, false)
		}
	})
}

// The same, through the death of the queue's leader with rejects in flight.
func TestRejectsOutliveALeaderKill(t *testing.T) {
	rejectThrough(t, func(nodes []testClusterBroker, leader, _ int, resume func()) {
		resume()
		nodes[leader].close(t)
	})
}

// settleBound replaces the 4 s commit bound one attempt of a settlement waits.
const settleBound = 250 * time.Millisecond

// rejectThrough consumes a dead-lettering quorum queue from a node that is not
// its leader, rejecting every delivery. Once half the messages have been
// delivered the consumer waits for outage to call resume, and then rejects the
// rest, a prefetch's worth at once, while outage goes on.
func rejectThrough(t *testing.T, outage func(nodes []testClusterBroker, leader, survivor int, resume func())) {
	const source, target, total, half = "pursuit-source", "pursuit-target", 64, 32
	nodes := newTestCluster(t, 3, 3, 4)
	for i := range nodes {
		_, err := openCluster(nodes[i].config, true)
		require.NoError(t, err)
	}
	for i := range nodes {
		nodes[i].start(t, false)
	}
	setup := openClusterChannel(t, waitQueue(t, &nodes[0], "pursuit-ready", false))
	for i := range nodes {
		waitClusterBroker(t, &nodes[i])
		nodes[i].broker.Broker.(*server.ClusterBroker).SetSettleAttemptBound(settleBound)
	}
	_, err := setup.QueueDeclare(target, true, false, false, false, nil)
	require.NoError(t, err)
	_, err = setup.QueueDeclare(source, true, false, false, false, clusterDeadLetterArguments("", target))
	require.NoError(t, err)
	leader := waitShardLeader(t, nodes, source, -1, true)
	survivor := (leader + 1) % len(nodes)

	conn := nodes[survivor].dial(t)
	publisher := openClusterChannel(t, conn)
	require.NoError(t, publisher.Confirm(false))
	want := make(map[string]bool, total)
	for i := range total {
		body := fmt.Sprintf("pursued-%d", i)
		publishClusterConfirm(t, publisher, source, body)
		want[clusterMessageID(body)] = true
	}

	consumer := openClusterChannel(t, conn)
	require.NoError(t, consumer.Qos(8, 0, false))
	cancels := consumer.NotifyCancel(make(chan string, 1))
	closes := consumer.NotifyClose(make(chan *amqp.Error, 1))
	deliveries, err := consumer.Consume(source, "rejector", false, false, false, false, nil)
	require.NoError(t, err)
	halfway, resumed := make(chan struct{}), make(chan struct{})
	go func() {
		delivered := 0
		for d := range deliveries {
			if delivered++; delivered == half {
				close(halfway)
				<-resumed
			}
			_ = d.Reject(false)
		}
	}()
	select {
	case <-halfway:
	case <-time.After(30 * time.Second):
		t.Fatal("half the messages were not delivered")
	}
	outage(nodes, leader, survivor, func() { close(resumed) })

	require.Eventually(t, func() bool {
		ready, unacked, ok := dlDepth(t, &nodes[survivor], target)
		return ok && ready == total && unacked == 0
	}, 60*time.Second, 100*time.Millisecond, "every confirmed message is dead-lettered")
	drained := func() bool {
		ready, unacked, ok := dlDepth(t, &nodes[survivor], source)
		return ok && ready == 0 && unacked == 0
	}
	require.Eventually(t, drained, 10*time.Second, 50*time.Millisecond, "the source is empty")
	select {
	case tag := <-cancels:
		t.Fatalf("the broker cancelled consumer %q", tag)
	case err := <-closes:
		t.Fatalf("the channel closed: %v", err)
	default:
	}

	reader := openClusterChannel(t, nodes[survivor].dial(t))
	seen := make(map[string]int, total)
	for range total {
		message, ok, err := reader.Get(target, false)
		require.NoError(t, err)
		require.True(t, ok)
		seen[message.MessageId]++
		require.NoError(t, message.Ack(false))
	}
	_, ok, err := reader.Get(target, false)
	require.NoError(t, err)
	require.False(t, ok, "no message is dead-lettered twice")
	for id := range want {
		require.Equal(t, 1, seen[id], "%s is dead-lettered exactly once", id)
	}
	require.Len(t, seen, total)
}
