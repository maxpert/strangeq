package main

import (
	"bytes"
	"context"
	"encoding/binary"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/maxpert/amqp-go/internal/clusterqueue"
	amqp "github.com/rabbitmq/amqp091-go"
	"github.com/stretchr/testify/require"
)

// Helpers for the dead-letter tests of this package: a confirming publisher, a
// DLQ depth read and a DLQ consumer that checks every dead letter's body and
// x-death headers.

// dlDepth reads ready and unacknowledged counts through the replicated state.
func dlDepth(t *testing.T, n *testClusterBroker, queue string) (ready, unacked uint64, ok bool) {
	t.Helper()
	request, err := clusterqueue.EncodeCommand(clusterqueue.QueueCommand{Kind: clusterqueue.DescribeQueue, Queue: queue})
	require.NoError(t, err)
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	raw, err := n.node.Submit(ctx, queue, request)
	if err != nil {
		return 0, 0, false
	}
	response, err := clusterqueue.DecodeResponse(raw)
	if err != nil || response.Err() != nil {
		return 0, 0, false
	}
	return response.Queue.Ready, response.Queue.Unacknowledged, true
}

// dlDrained reports that the queue holds nothing: no ready or unacknowledged
// message, and no dead letter that no destination holds yet. A drained source
// makes no further dead-letter copy, and a drained DLQ has had every copy it
// was given delivered and acked.
func dlDrained(t *testing.T, n *testClusterBroker, queue string) bool {
	t.Helper()
	request, err := clusterqueue.EncodeCommand(clusterqueue.QueueCommand{Kind: clusterqueue.DescribeQueue, Queue: queue})
	require.NoError(t, err)
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	raw, err := n.node.Submit(ctx, queue, request)
	if err != nil {
		return false
	}
	response, err := clusterqueue.DecodeResponse(raw)
	if err != nil || response.Err() != nil {
		return false
	}
	q := response.Queue
	return q.Ready+q.Unacknowledged+q.DeadLettering == 0
}

// dlConsumer consumes the DLQ and acks, checking the body and the dead-letter
// metadata of every delivery against what the rejecting consumer produced.
type dlConsumer struct {
	mu         sync.Mutex
	seen       map[uint64]int
	total      atomic.Int64
	corrupt    atomic.Int64
	mismatches atomic.Int64
	firstBad   atomic.Value

	// redelivered counts deliveries flagged redelivered of a sequence already
	// seen. A redelivery is the broker returning an unacked copy, not a second
	// stored copy, so it is left out of seen.
	redelivered atomic.Int64
}

func dlAsInt(v interface{}) (int64, bool) {
	switch n := v.(type) {
	case int64:
		return n, true
	case int32:
		return int64(n), true
	case int:
		return int64(n), true
	}
	return 0, false
}

// dlHeaderProblem returns "" when the delivery carries the exact RabbitMQ
// dead-letter metadata for a first rejection from dl-source, else a description.
func dlHeaderProblem(d *amqp.Delivery, source, dlx string) string {
	if d.Exchange != dlx || d.RoutingKey != "dead" {
		return "exchange/routing key " + d.Exchange + "/" + d.RoutingKey
	}
	if d.DeliveryMode != amqp.Persistent {
		return "delivery mode not persistent"
	}
	if d.Headers["x-first-death-queue"] != source || d.Headers["x-first-death-reason"] != "rejected" {
		return "x-first-death-queue/reason mismatch"
	}
	deaths, ok := d.Headers["x-death"].([]interface{})
	if !ok || len(deaths) < 1 {
		return "x-death missing"
	}
	death, ok := deaths[0].(amqp.Table)
	if !ok {
		return "x-death[0] is not a table"
	}
	return dlDeathProblem(death, source)
}

// dlDeathProblem checks the first x-death entry of a first rejection from
// source.
func dlDeathProblem(death amqp.Table, source string) string {
	if count, ok := dlAsInt(death["count"]); !ok || count != 1 {
		return "x-death count"
	}
	if death["reason"] != "rejected" || death["queue"] != source {
		return "x-death reason/queue mismatch"
	}
	keys, ok := death["routing-keys"].([]interface{})
	if !ok || len(keys) != 1 || keys[0] != source {
		return "x-death routing-keys"
	}
	return ""
}

func dlStartConsumer(t testing.TB, ch *amqp.Channel, queue, source, dlx string, size, prefetch int) *dlConsumer {
	t.Helper()
	require.NoError(t, ch.Qos(prefetch, 0, false))
	deliveries, err := ch.Consume(queue, "", false, false, false, false, nil)
	require.NoError(t, err)
	c := &dlConsumer{seen: map[uint64]int{}}
	go func() {
		var pending uint64
		flush := time.NewTicker(50 * time.Millisecond)
		defer flush.Stop()
		expect := make([]byte, size)
		for {
			select {
			case d, ok := <-deliveries:
				if !ok {
					return
				}
				if len(d.Body) != size {
					c.corrupt.Add(1)
				} else if seq := binary.BigEndian.Uint64(d.Body); !bytes.Equal(backlogBody(expect, seq), d.Body) {
					c.corrupt.Add(1)
				} else {
					c.mu.Lock()
					if d.Redelivered && c.seen[seq] > 0 {
						c.redelivered.Add(1)
					} else {
						c.seen[seq]++
					}
					c.mu.Unlock()
				}
				if problem := dlHeaderProblem(&d, source, dlx); problem != "" {
					if c.mismatches.Add(1) == 1 {
						c.firstBad.Store(problem)
					}
				}
				c.total.Add(1)
				pending = d.DeliveryTag
				if c.total.Load()%64 == 0 {
					_ = ch.Ack(pending, true)
					pending = 0
				}
			case <-flush.C:
				if pending != 0 {
					_ = ch.Ack(pending, true)
					pending = 0
				}
			}
		}
	}()
	return c
}

// missing counts the sequences in [0, confirmed) the consumer has not seen.
func (c *dlConsumer) missing(confirmed int64) (n int64) {
	c.mu.Lock()
	defer c.mu.Unlock()
	for seq := range uint64(confirmed) {
		if c.seen[seq] == 0 {
			n++
		}
	}
	return n
}

// proofPublisher publishes sequence-numbered bodies on one confirm channel.
// count == 0 means publish until stop closes. A publish parked by the broker
// blocks inside the client write, so tests end it by closing the connection.
type proofPublisher struct {
	sent, acked, nacked atomic.Int64
}

func proofStartPublisher(t testing.TB, ch *amqp.Channel, queue string, size, count, window int, stop <-chan struct{}) *proofPublisher {
	t.Helper()
	require.NoError(t, ch.Confirm(false))
	confirms := ch.NotifyPublish(make(chan amqp.Confirmation, 4096))
	p := &proofPublisher{}
	go func() {
		for c := range confirms {
			if c.Ack {
				p.acked.Add(1)
			} else {
				p.nacked.Add(1)
			}
		}
	}()
	go func() {
		body := make([]byte, size)
		for seq := 0; count == 0 || seq < count; seq++ {
			for p.sent.Load()-p.acked.Load()-p.nacked.Load() >= int64(window) {
				select {
				case <-stop:
					return
				case <-time.After(time.Millisecond):
				}
			}
			select {
			case <-stop:
				return
			default:
			}
			backlogBody(body, uint64(seq))
			err := ch.PublishWithContext(context.Background(), "", queue, false, false, amqp.Publishing{DeliveryMode: amqp.Persistent, Body: body})
			if err != nil {
				return
			}
			p.sent.Add(1)
		}
	}()
	return p
}
