package server

import (
	"context"
	"fmt"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/maxpert/amqp-go/broker"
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
	srv := &Server{Broker: b, Log: zap.NewNop(), Config: testConfig()}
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

// A producer parked on a full shard keeps its connection for as long as the
// shard stays full: 40 s of a synctest bubble's clock is forty heartbeat
// windows with the reader gated. Once the shard drains every publish completes.
func TestClusterParkedProducerStaysConnectedUntilShardDrains(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const queue, messages, bodySize = "parked", 300, 256 << 10
		b := NewClusterBroker(&localClusterMachine{capMessages: shardTestMessages})
		_, err := b.DeclareQueue(queue, true, false, false, nil)
		require.NoError(t, err)
		fillShardReadable(t, b, queue)
		srv := pipeServer(t, b, nil)
		parkedProducerDrains(t, srv, b, queue, messages, bodySize, func(*amqp.Connection) {
			time.Sleep(40 * time.Second)
		})
	})
}

// fillShardReadable fills queue's shard with 64 KiB messages a get can read
// until it refuses one for capacity.
func fillShardReadable(t *testing.T, b *ClusterBroker, queue string) {
	t.Helper()
	body := make([]byte, 64<<10)
	for range 2000 {
		if _, err := b.PublishMessageAdmitted("", queue, &protocol.Message{Body: body}); err != nil {
			require.ErrorIs(t, err, broker.ErrMaxLengthExceeded)
			return
		}
	}
	t.Fatal("shard never reached capacity")
}

// parkedProducerDrains publishes messages of bodySize with confirms on a
// connection to srv, requires the reader to be gated, runs hold on the
// connection, requires the connection to have survived it, and then drains
// queue until every publish is confirmed. It runs inside a synctest bubble.
func parkedProducerDrains(t *testing.T, srv *Server, b *ClusterBroker, queue string, messages, bodySize int, hold func(*amqp.Connection)) {
	t.Helper()
	connection := dialPipeAMQP(t, srv, time.Second)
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
	synctest.Wait()
	require.True(t, anyReaderGated(srv), "the reader is gated while the producer waits for room")

	hold(connection)
	synctest.Wait()
	select {
	case err := <-closed:
		t.Fatalf("parked producer lost its connection: %v", err)
	default:
	}

	t.Cleanup(func() { b.RequeueGetDeliveries("drain") }) // ends the get session's renewals
	acked := 0
	for acked < messages {
		for {
			message, _, _, err := b.GetMessageForGetOwned(queue, true, "drain")
			require.NoError(t, err)
			if message == nil {
				break
			}
		}
		time.Sleep(capacityBackoffMax) // past every parked publish's next probe
		synctest.Wait()
		progressed := false
		for drained := false; !drained; {
			select {
			case c := <-confirms:
				require.True(t, c.Ack, "publish %d was refused", c.DeliveryTag)
				acked++
				progressed = true
			case err := <-closed:
				t.Fatalf("connection lost while the shard drained: %v", err)
			default:
				drained = true
			}
		}
		require.True(t, progressed, "every publish completes once the shard drains (%d of %d confirmed)", acked, messages)
	}
}
