package server

import (
	"context"
	"runtime"
	"testing"

	amqp "github.com/rabbitmq/amqp091-go"
)

// BenchmarkClusterProcessPublishConsume64KiB drives the 64 KiB scoreboard
// shape end to end on the production single-node path: an AMQP client over
// loopback publishes persistent 64 KiB bodies with confirms (a window of 64
// outstanding) through the frame reader and the cluster publish burst, and an
// auto-ack consumer on a second connection receives them. One operation is
// one message published, confirmed and delivered. B/msg counts the client too
// (the same on both sides of an A/B).
func BenchmarkClusterProcessPublishConsume64KiB(b *testing.B) {
	const (
		queue  = "bench.e2e"
		size   = 64 << 10
		window = 64
	)
	endpoint := startProcessClusterServer(b)
	publisher, err := amqp.Dial(endpoint)
	if err != nil {
		b.Fatal(err)
	}
	defer publisher.Close()
	consumer, err := amqp.Dial(endpoint)
	if err != nil {
		b.Fatal(err)
	}
	defer consumer.Close()
	pch, err := publisher.Channel()
	if err != nil {
		b.Fatal(err)
	}
	if _, err := pch.QueueDeclare(queue, true, false, false, false, nil); err != nil {
		b.Fatal(err)
	}
	if err := pch.Confirm(false); err != nil {
		b.Fatal(err)
	}
	confirms := pch.NotifyPublish(make(chan amqp.Confirmation, window))
	cch, err := consumer.Channel()
	if err != nil {
		b.Fatal(err)
	}
	deliveries, err := cch.Consume(queue, "bench", true, false, false, false, nil)
	if err != nil {
		b.Fatal(err)
	}
	body := make([]byte, size)
	ctx := context.Background()
	var before, after runtime.MemStats

	b.SetBytes(size)
	b.ReportAllocs()
	runtime.GC()
	runtime.ReadMemStats(&before)
	b.ResetTimer()
	outstanding, received := 0, 0
	for i := 0; i < b.N; i++ {
		if outstanding == window {
			if c := <-confirms; !c.Ack {
				b.Fatal("publish nacked")
			}
			outstanding--
		}
		if err := pch.PublishWithContext(ctx, "", queue, false, false,
			amqp.Publishing{DeliveryMode: amqp.Persistent, Body: body}); err != nil {
			b.Fatal(err)
		}
		outstanding++
		for drained := false; !drained; {
			select {
			case <-deliveries:
				received++
			default:
				drained = true
			}
		}
	}
	for ; outstanding > 0; outstanding-- {
		if c := <-confirms; !c.Ack {
			b.Fatal("publish nacked")
		}
	}
	for ; received < b.N; received++ {
		<-deliveries
	}
	b.StopTimer()
	runtime.ReadMemStats(&after)
	count := float64(b.N)
	b.ReportMetric(float64(after.TotalAlloc-before.TotalAlloc)/count, "B/msg")
	b.ReportMetric(float64(after.NumGC-before.NumGC)/b.Elapsed().Seconds(), "gc/s")
	b.ReportMetric(count/b.Elapsed().Seconds(), "msg/s")
}
