package main

import (
	"encoding/binary"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/maxpert/amqp-go/internal/cluster"
	"github.com/maxpert/amqp-go/internal/clusterqueue"
	"github.com/maxpert/amqp-go/mqtt"
	"github.com/maxpert/amqp-go/server"
	"github.com/stretchr/testify/require"
)

// A publisher whose subscriber's queue is over its mark is paced: the gateway
// stops reading it, as RabbitMQ's credit flow blocks a publishing connection
// whose queue is behind, and as the AMQP producer-only reader gate does. The
// subscriber is held, so nothing drains: the publisher parks, and what the
// gateway has taken from it stays near the queue's 8 MiB mark (128 messages of
// 64 KiB) instead of the whole burst. Released, the subscriber gets every
// message once and in order, and the publisher every acknowledgment.
func TestMQTTPublisherIsPacedToItsSubscribersQueue(t *testing.T) {
	const (
		total   = 400
		payload = 64 << 10
		topic   = "paced/one"
		mark    = (8 << 20) / payload // the cluster depth gate's byte mark
		// The mark, the subscriber's window that left Ready, and what is taken
		// before a verdict arrives: the queue's pending batches and the
		// reader's own window, each four publish batches of bytes.
		bound = mark + mqtt.DefaultPrefetch + 2*4*clusterqueue.MaxPublishBatchBytes/payload
	)
	// The held subscriber is not a stalled one, and a parked publisher stays
	// parked: only the queue's depth decides.
	_, gateways := startMQTTPeerFixtureWithSubmitter(t, nil,
		func(node *cluster.Node) server.ClusterSubmitter { return node },
		func(broker *server.ClusterBroker, gateway *mqtt.Server) {
			broker.SetDepthStallWindow(time.Hour)
			gateway.SetPublisherPaceLiveness(time.Hour)
		})

	sub, _ := connectPushClient(t, gateways[1], "paced-subscriber", true, 0)
	sub.subscribe(topic)

	pub, _ := connectPushClient(t, gateways[0], "paced-publisher", true, 0)
	require.NoError(t, pub.conn.SetWriteDeadline(time.Time{}))
	var acked atomic.Int64
	written := make(chan error, 1)
	go func() {
		body := make([]byte, payload)
		for i := range total {
			binary.BigEndian.PutUint32(body, uint32(i))
			p := &mqtt.PublishPacket{Topic: topic, QoS: 1, PacketID: uint16(i + 1), Payload: body}
			if err := mqtt.WritePacket(pub.conn, p, mqtt.ProtocolMQTT50); err != nil {
				written <- err
				return
			}
		}
		written <- nil
	}()
	go func() {
		for {
			_ = pub.conn.SetReadDeadline(time.Now().Add(30 * time.Second))
			packet, err := mqtt.ReadPacket(pub.r, mqtt.ProtocolMQTT50, mqtt.DefaultMaxPacketSize)
			if err != nil {
				return
			}
			if _, ok := packet.(*mqtt.PubAckPacket); ok {
				acked.Add(1)
			}
		}
	}()

	view := func() mqtt.ClientView {
		for _, v := range gateways[0].ClientViews() {
			if v.ClientID == "paced-publisher" {
				return v
			}
		}
		return mqtt.ClientView{}
	}
	// Either the gateway parks the publisher, or it takes the whole burst.
	require.Eventually(t, func() bool { return view().Flow || acked.Load() == total },
		30*time.Second, time.Millisecond)
	parked := view()
	require.True(t, parked.Flow, "the publisher is parked while its subscriber's queue is over the mark (%d of %d acknowledged)", acked.Load(), total)
	// Parked, the gateway takes nothing more, and it has acknowledged every
	// publish it took before it parked.
	require.LessOrEqual(t, parked.Published, uint64(bound), "the gateway took no more than the mark and its batches")
	require.Eventually(t, func() bool { return uint64(acked.Load()) == parked.Published },
		10*time.Second, time.Millisecond, "every publish taken before the park is acknowledged")
	require.Equal(t, parked.Published, view().Published, "a parked publisher is not read")
	require.True(t, view().Flow, "the publisher stays parked while its subscriber is held")

	for i := range total {
		p, ok := sub.recv(10 * time.Second).(*mqtt.PublishPacket)
		require.True(t, ok)
		require.Equal(t, uint32(i), binary.BigEndian.Uint32(p.Payload), "in order, exactly once")
		sub.send(&mqtt.PubAckPacket{PacketID: p.PacketID})
	}
	require.NoError(t, <-written)
	require.Eventually(t, func() bool { return acked.Load() == total }, 10*time.Second, time.Millisecond)
}

// A session with subscriptions is never parked, even when it publishes to its
// own queue over the mark: it must keep reading the acknowledgments that drain
// that queue, as an AMQP connection with a consumer keeps its reader.
func TestMQTTSubscribingPublisherIsNeverPaced(t *testing.T) {
	const (
		total     = 400
		payload   = 64 << 10
		topic     = "loop/one"
		drainStep = 4 * time.Millisecond
	)
	_, gateways := startMQTTPeerFixture(t)
	c, _ := connectPushClient(t, gateways[1], "loop", true, 0)
	c.subscribe(topic)
	require.NoError(t, c.conn.SetWriteDeadline(time.Time{}))
	var writeMu sync.Mutex
	write := func(p mqtt.Packet) error {
		writeMu.Lock()
		defer writeMu.Unlock()
		return mqtt.WritePacket(c.conn, p, mqtt.ProtocolMQTT50)
	}
	written := make(chan error, 1)
	go func() {
		body := make([]byte, payload)
		for i := range total {
			binary.BigEndian.PutUint32(body, uint32(i))
			if err := write(&mqtt.PublishPacket{Topic: topic, QoS: 1, PacketID: uint16(i + 1), Payload: body}); err != nil {
				written <- err
				return
			}
		}
		written <- nil
	}()

	flow := watchFlow(t, gateways[1], "loop")
	acked, delivered := 0, 0
	for acked < total || delivered < total {
		switch p := c.recv(10 * time.Second).(type) {
		case *mqtt.PubAckPacket:
			acked++
		case *mqtt.PublishPacket:
			require.Equal(t, uint32(delivered), binary.BigEndian.Uint32(p.Payload), "in order, exactly once")
			delivered++
			time.Sleep(drainStep)
			require.NoError(t, write(&mqtt.PubAckPacket{PacketID: p.PacketID}))
		default:
			t.Fatalf("unexpected %T", p)
		}
	}
	require.NoError(t, <-written)
	require.False(t, flow(), "a subscribing session is never parked")
}

// watchFlow samples clientID's flow state on gateway until the test ends and
// reports whether it was ever set.
func watchFlow(t *testing.T, gateway *mqtt.Server, clientID string) func() bool {
	t.Helper()
	var seen atomic.Bool
	stop, done := make(chan struct{}), make(chan struct{})
	go func() {
		defer close(done)
		tick := time.NewTicker(time.Millisecond)
		defer tick.Stop()
		for {
			select {
			case <-stop:
				return
			case <-tick.C:
			}
			for _, view := range gateway.ClientViews() {
				if view.ClientID == clientID && view.Flow {
					seen.Store(true)
				}
			}
		}
	}()
	var once sync.Once
	finish := func() bool {
		once.Do(func() { close(stop); <-done })
		return seen.Load()
	}
	t.Cleanup(func() { finish() })
	return finish
}
