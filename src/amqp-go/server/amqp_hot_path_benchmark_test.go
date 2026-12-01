package server

import (
	"net"
	"runtime"
	"testing"
	"time"

	"github.com/maxpert/amqp-go/protocol"
)

// amqpHotPathDiscardConn keeps the delivery benchmark on the real
// encode-and-write path without adding pipe readers or scheduler noise.
type amqpHotPathDiscardConn struct{ net.Conn }

func (amqpHotPathDiscardConn) Write(p []byte) (int, error)      { return len(p), nil }
func (amqpHotPathDiscardConn) SetWriteDeadline(time.Time) error { return nil }

// BenchmarkAMQPDeliveryAck1KiB measures the common small-message delivery
// path, including the per-channel wire-tag bookkeeping consumed by a later
// basic.ack. The 64 KiB zero-copy delivery path has separate benchmarks; this
// case intentionally stays below the writev threshold and reports body-byte
// throughput for a representative 1 KiB message.
func BenchmarkAMQPDeliveryAck1KiB(b *testing.B) {
	srv := makeTestServer()
	conn := protocol.NewConnection(amqpHotPathDiscardConn{})
	ch := protocol.NewChannel(1, conn)
	conn.Channels.Store(uint16(1), ch)

	body := make([]byte, 1024)
	delivery := makeDelivery(1, body)
	deliveries := []*protocol.Delivery{delivery}

	b.ReportAllocs()
	b.SetBytes(int64(len(body)))
	b.ResetTimer()

	for i := 0; b.Loop(); i++ {
		if err := srv.sendBatchedDeliveries(conn, 1, "bench-consumer", deliveries); err != nil {
			b.Fatal(err)
		}
		// sendBatchedDeliveries minted wire tags from 1 in order. Resolving and
		// removing the tag is the channel-local hot part of single basic.ack
		// handling; broker settlement is deliberately outside this focused case.
		if _, ok := ch.TakeWireTag(uint64(i + 1)); !ok {
			b.Fatalf("wire tag %d was not tracked", i+1)
		}
	}
}

// BenchmarkAMQPPublisherConfirmFold measures the per-publish synchronization
// performed when a durability completion advances the publisher-confirm
// frontier. Socket serialization/flushing is batch-granular and intentionally
// excluded so this isolates the operation paid for by every confirmed publish.
func BenchmarkAMQPPublisherConfirmFold(b *testing.B) {
	b.Run("InOrder", func(b *testing.B) {
		ch := protocol.NewChannel(1, nil)
		tag := uint64(0)

		b.ReportAllocs()
		b.ResetTimer()

		for b.Loop() {
			tag++
			ch.AdvanceConfirmDurable(ch.MarkConfirmTagDurable(tag))
		}
	})

	// OneTagGap models two adjacent durability completions arriving in the
	// opposite order. Each operation resolves two distinct publish tags: the
	// higher tag is buffered, then filling the one-tag gap folds both forward.
	b.Run("OneTagGap", func(b *testing.B) {
		ch := protocol.NewChannel(1, nil)
		next := uint64(1)

		b.ReportAllocs()
		b.ResetTimer()

		for b.Loop() {
			ch.AdvanceConfirmDurable(ch.MarkConfirmTagDurable(next + 1))
			ch.AdvanceConfirmDurable(ch.MarkConfirmTagDurable(next))
			next += 2
		}
	})
}

// BenchmarkConsumerDeliveryLoop1KiB drives the whole per-connection delivery
// loop (forwarder, fan-in, batching, write) for one auto-ack consumer, so a
// change to the loop's per-delivery or per-batch work shows up here. One
// operation is one 1 KiB delivery handed to the consumer and written.
func BenchmarkConsumerDeliveryLoop1KiB(b *testing.B) {
	srv := makeTestServer()
	conn := protocol.NewConnection(amqpHotPathDiscardConn{})
	ch := protocol.NewChannel(1, conn)
	consumer := &protocol.Consumer{ID: "bench", Tag: "bench", Queue: "q", NoAck: true,
		Messages: make(chan *protocol.Delivery, 1024), Cancel: make(chan struct{}, 1)}
	ch.Consumers[consumer.Tag] = consumer
	conn.Channels.Store(uint16(1), ch)
	conn.ConsumersDirty.Store(true)
	rt := srv.runtimeFor(conn)
	done := make(chan struct{})
	go func() {
		srv.consumerDeliveryLoop(rt)
		close(done)
	}()
	body := make([]byte, 1024)

	b.ReportAllocs()
	b.SetBytes(int64(len(body)))
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		consumer.Messages <- &protocol.Delivery{Message: &protocol.Message{Body: body}, ConsumerID: consumer.ID, NoAck: true}
	}
	for srv.messagesDelivered.Load() < int64(b.N) {
		runtime.Gosched()
	}
	b.StopTimer()
	close(conn.Done)
	<-done
}
