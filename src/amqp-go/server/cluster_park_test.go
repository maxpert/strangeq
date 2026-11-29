package server

import (
	"context"
	"fmt"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/maxpert/amqp-go/broker"
	"github.com/maxpert/amqp-go/config"
	"github.com/maxpert/amqp-go/protocol"
	amqp "github.com/rabbitmq/amqp091-go"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap"
)

func TestClusterPublishOnConsumingConnectionNacksInsteadOfParking(t *testing.T) {
	const queue = "mixed-conn"
	b := NewClusterBroker(&localClusterMachine{capMessages: shardTestMessages})
	_, err := b.DeclareQueue(queue, true, false, false, nil)
	require.NoError(t, err)
	fillShard(t, b, queue)
	srv := &Server{Broker: b, Log: zap.NewNop(), Config: config.DefaultConfig()}
	conn, output := newPipeConnWithFrames(t)
	publisher := protocol.NewChannel(1, conn)
	conn.Channels.Store(publisher.ID, publisher)
	publisher.ConfirmMode.Store(true)
	consumer := protocol.NewChannel(2, conn)
	consumer.Mutex.Lock()
	consumer.Consumers["c"] = &protocol.Consumer{ID: "c", Tag: "c", Queue: queue, Messages: make(chan *protocol.Delivery, 1)}
	consumer.Mutex.Unlock()
	conn.Channels.Store(consumer.ID, consumer)

	var nacked atomic.Int64
	go func() {
		for frame := range output {
			if frame.Type == protocol.FrameMethod && len(frame.Payload) >= 4 &&
				uint16(frame.Payload[2])<<8|uint16(frame.Payload[3]) == protocol.BasicNack {
				nacked.Add(1)
			}
		}
	}()

	burst := &clusterPublishBurst{server: srv, broker: b, conn: conn}
	for i := range 3 {
		body := fmt.Sprintf("%d", i) + strings.Repeat("x", 64<<10)
		require.NoError(t, srv.processCompleteMessageWithBurst(conn, publisher.ID, makeDurablePendingMessage("", queue, body), burst))
	}
	finished := make(chan error, 1)
	go func() { finished <- burst.flush() }()
	select {
	case err := <-finished:
		require.NoError(t, err)
	case <-time.After(40 * time.Second):
		t.Fatal("a publish on a consuming connection waited for room its own acks would free")
	}
	require.Eventually(t, func() bool { return nacked.Load() > 0 }, 2*time.Second, 5*time.Millisecond)
	require.False(t, conn.DepthBackpressure.Load(), "a connection that never waits never gates its reader")
}

func TestClusterParkedProducerStaysConnectedUntilShardDrains(t *testing.T) {
	if testing.Short() {
		t.Skip("holds a producer parked for 40 s")
	}
	const queue, messages, bodySize = "parked", 300, 256 << 10
	b := NewClusterBroker(&localClusterMachine{capMessages: shardTestMessages})
	_, err := b.DeclareQueue(queue, true, false, false, nil)
	require.NoError(t, err)
	full := make([]byte, 64<<10)
	for range 2000 {
		if _, err := b.PublishMessageAdmitted("", queue, &protocol.Message{Body: full}); err != nil {
			require.ErrorIs(t, err, broker.ErrMaxLengthExceeded)
			break
		}
	}

	cfg := config.DefaultConfig()
	cfg.Network.Address = "127.0.0.1:0"
	cfg.Storage.Path = t.TempDir()
	srv, err := NewServerBuilder().WithConfig(cfg).WithUnifiedBroker(b).Build()
	require.NoError(t, err)
	done := make(chan error, 1)
	go func() { done <- srv.Start() }()
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		_ = srv.Shutdown(ctx)
		<-done
	})
	require.Eventually(t, srv.IsListening, time.Second, 10*time.Millisecond)
	srv.Mutex.RLock()
	endpoint := "amqp://guest:guest@" + srv.Listener.Addr().String() + "/"
	srv.Mutex.RUnlock()

	connection, err := amqp.DialConfig(endpoint, amqp.Config{Heartbeat: time.Second})
	require.NoError(t, err)
	defer connection.Close()
	closed := connection.NotifyClose(make(chan *amqp.Error, 1))
	ch, err := connection.Channel()
	require.NoError(t, err)
	require.NoError(t, ch.Confirm(false))
	confirms := ch.NotifyPublish(make(chan amqp.Confirmation, messages))

	body := []byte(strings.Repeat("p", bodySize))
	go func() {
		for range messages {
			if err := ch.PublishWithContext(context.Background(), "", queue, false, false,
				amqp.Publishing{DeliveryMode: amqp.Persistent, Body: body}); err != nil {
				return
			}
		}
	}()

	require.Eventually(t, func() bool {
		srv.Mutex.RLock()
		defer srv.Mutex.RUnlock()
		for _, c := range srv.Connections {
			if c.DepthBackpressure.Load() {
				return true
			}
		}
		return false
	}, 10*time.Second, 50*time.Millisecond, "the reader is gated while the producer waits for room")

	select {
	case err := <-closed:
		t.Fatalf("parked producer lost its connection: %v", err)
	case <-time.After(40 * time.Second):
	}

	var acked atomic.Int64
	go func() {
		for c := range confirms {
			if c.Ack {
				acked.Add(1)
			}
		}
	}()
	require.Eventually(t, func() bool {
		for {
			message, _, _, err := b.GetMessageForGetOwned(queue, true, "drain")
			if err != nil || message == nil {
				break
			}
		}
		return acked.Load() == messages
	}, 60*time.Second, 100*time.Millisecond, "every publish completes once the shard drains")
}
