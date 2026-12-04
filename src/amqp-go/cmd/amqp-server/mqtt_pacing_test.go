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

// On a lone node the subscriber reads its queue in claimed pages, through a
// session the machine does not count as a consumer, and its publisher is paced
// all the same: the subscriber takes a few messages, so its queue is being
// drained, and then stops. The publisher parks near the mark, and the rest
// arrives once and in order when the subscriber resumes.
func TestMQTTPublisherIsPacedToItsSubscribersQueueOnALoneNode(t *testing.T) {
	const (
		total   = 600
		taken   = 40 // what the subscriber acknowledges before it stops
		payload = 64 << 10
		topic   = "paced/alone"
		mark    = (8 << 20) / payload
		bound   = taken + mark + mqtt.DefaultPrefetch + 2*4*clusterqueue.MaxPublishBatchBytes/payload
	)
	fixture := newTestCluster(t, 1, 1, 1)[0]
	_, err := openCluster(fixture.config, true)
	require.NoError(t, err)
	node, err := openCluster(fixture.config, false)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, node.Close()) })
	require.Eventually(t, func() bool { return node.Ready() == nil }, 10*time.Second, 20*time.Millisecond)
	broker := server.NewClusterBroker(node)
	require.False(t, broker.SupportsQueuePush(), "a lone node serves claims")
	gateway, err := newMQTTGateway(&mqtt.Config{Address: "127.0.0.1:0"}, node, broker)
	require.NoError(t, err)
	broker.SetDepthStallWindow(time.Hour)
	gateway.SetPublisherPaceLiveness(time.Hour)
	require.NoError(t, gateway.Start())
	t.Cleanup(func() {
		node.SetMQTTLiveReceiver(nil)
		require.NoError(t, gateway.Stop())
	})

	sub, _ := connectPushClient(t, gateway, "alone-subscriber", true, 0)
	sub.subscribe(topic)
	pub, _ := connectPushClient(t, gateway, "alone-publisher", true, 0)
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
	receive := func(from, to int) {
		for i := from; i < to; i++ {
			p, ok := sub.recv(10 * time.Second).(*mqtt.PublishPacket)
			require.True(t, ok)
			require.Equal(t, uint32(i), binary.BigEndian.Uint32(p.Payload), "in order, exactly once")
			sub.send(&mqtt.PubAckPacket{PacketID: p.PacketID})
		}
	}
	receive(0, taken)

	view := func() mqtt.ClientView {
		for _, v := range gateway.ClientViews() {
			if v.ClientID == "alone-publisher" {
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
	require.LessOrEqual(t, parked.Published, uint64(bound), "the gateway took no more than the mark and its batches")
	require.Eventually(t, func() bool { return uint64(acked.Load()) == parked.Published },
		10*time.Second, time.Millisecond, "every publish taken before the park is acknowledged")
	require.Equal(t, parked.Published, view().Published, "a parked publisher is not read")

	receive(taken, total)
	require.NoError(t, <-written)
	require.Eventually(t, func() bool { return acked.Load() == total }, 10*time.Second, time.Millisecond)
}

// A session with subscriptions is never parked, even when it publishes to its
// own queue over the mark: it must keep reading the acknowledgments that drain
// that queue, as an AMQP connection with a consumer keeps its reader. The
// session acknowledges none of its deliveries until every publish is
// acknowledged, so its queue holds the burst, far over the mark, while it
// publishes: a parked session would never get its last PUBACK. The session
// that does not drain is not a stalled one, and a parked session stays
// parked: only the exemption keeps it reading.
func TestMQTTSubscribingPublisherIsNeverPaced(t *testing.T) {
	const (
		total   = 400
		payload = 64 << 10
		topic   = "loop/one"
		inbound = 8 // the session's receive maximum: the rest of the burst stays Ready
	)
	_, gateways := startMQTTPeerFixtureWithSubmitter(t, nil,
		func(node *cluster.Node) server.ClusterSubmitter { return node },
		func(broker *server.ClusterBroker, gateway *mqtt.Server) {
			broker.SetDepthStallWindow(time.Hour)
			gateway.SetPublisherPaceLiveness(time.Hour)
		})
	c, _ := connectPushClient(t, gateways[1], "loop", true, inbound)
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

	var held []*mqtt.PublishPacket
	for acked := 0; acked < total; {
		switch p := c.recv(10 * time.Second).(type) {
		case *mqtt.PubAckPacket:
			acked++
		case *mqtt.PublishPacket:
			held = append(held, p)
		default:
			t.Fatalf("unexpected %T", p)
		}
	}
	require.NoError(t, <-written)
	require.LessOrEqual(t, len(held), inbound, "the receive maximum holds the rest of the burst in the queue")
	var view *mqtt.ClientView
	for _, v := range gateways[1].ClientViews() {
		if v.ClientID == "loop" {
			view = &v
		}
	}
	require.NotNil(t, view)
	require.False(t, view.Flow, "a subscribing session is never parked")
	require.EqualValues(t, total, view.Published)

	for delivered := 0; delivered < total; delivered++ {
		var p *mqtt.PublishPacket
		if delivered < len(held) {
			p = held[delivered]
		} else {
			var ok bool
			p, ok = c.recv(10 * time.Second).(*mqtt.PublishPacket)
			require.True(t, ok)
		}
		require.Equal(t, uint32(delivered), binary.BigEndian.Uint32(p.Payload), "in order, exactly once")
		require.NoError(t, write(&mqtt.PubAckPacket{PacketID: p.PacketID}))
	}
}
