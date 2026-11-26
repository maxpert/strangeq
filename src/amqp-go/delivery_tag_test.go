package main

import (
	"fmt"
	"sync/atomic"
	"testing"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"

	"github.com/maxpert/amqp-go/config"
	"github.com/maxpert/amqp-go/server"
)

// ============================================================================
// Delivery-tag keyspace / per-channel sequence across queues.
//
// Scenario under test: one connection, one channel, two queues, two manual-ack
// consumers, interleaved publish, interleaved settlement.
//
// What this suite pins down:
//
//   - Single acks are exact: the wire delivery tag is unique per delivery, so
//     queue A's messages and queue B's messages never share a delivery-tag
//     ledger slot, and a per-queue ring sequence collision cannot occur
//     (TestDeliveryTag_InterleavedSingleAckExactSettle).
//
//   - Delivery tags on a channel spanning 2+ queues form a per-channel 1-based
//     sequence, as AMQP 0.9.1 requires, not the interleaved global msgID space
//     (TestDeliveryTag_PerChannelDeliveryTagSequence). A cumulative ack
//     (multiple=true) settles every earlier unacked delivery on the channel,
//     across queues, not only the owning consumer's queue
//     (TestDeliveryTag_CumulativeMultiAckAcrossQueues). Both rely on
//     per-channel wire-tag remapping.
//
// Note on observability: the amqp091 client demultiplexes a channel's frames
// into one Go channel per consumer, so a test cannot observe the raw single
// TCP wire order across consumers. The per-channel-sequence test instead pins
// the tag values (a 1-based dense sequence), which is observable and which a
// global-msgID scheme violates once the global counter is advanced.
// ============================================================================

var deliveryTagPortCounter atomic.Int64

// ackDrain is the settle time allowed for the asynchronous ack processor
// (conn.AckQueue / ackProcessor) to drain a just-sent ack before the client
// closes the channel. Without it, channel teardown (UnregisterConsumer ->
// requeue of still-unacked deliveries) races the pending ack. This isolates the
// settlement behaviour under test from that unrelated close-ordering race.
const ackDrain = 750 * time.Millisecond

func deliveryTagServer(t *testing.T) (string, func()) {
	t.Helper()
	port := 18500 + int(deliveryTagPortCounter.Add(1))
	addr := fmt.Sprintf("127.0.0.1:%d", port)
	cfg := config.DefaultConfig()
	cfg.Network.Address = addr
	cfg.Storage.Path = t.TempDir()

	srv, err := server.NewServerBuilder().WithConfig(cfg).Build()
	if err != nil {
		t.Fatalf("Build failed: %v", err)
	}
	waitForListening(t, srv)
	return fmt.Sprintf("amqp://guest:guest@%s/", addr), func() { testShutdownServer(t, srv) }
}

// deliveryTagCollect pulls exactly want deliveries out of the two consumer channels.
func deliveryTagCollect(t *testing.T, chA, chB <-chan amqp.Delivery, want int, timeout time.Duration) []amqp.Delivery {
	t.Helper()
	got := make([]amqp.Delivery, 0, want)
	deadline := time.After(timeout)
	for len(got) < want {
		select {
		case d, ok := <-chA:
			if !ok {
				t.Fatalf("consumer A channel closed after %d/%d", len(got), want)
			}
			got = append(got, d)
		case d, ok := <-chB:
			if !ok {
				t.Fatalf("consumer B channel closed after %d/%d", len(got), want)
			}
			got = append(got, d)
		case <-deadline:
			t.Fatalf("timed out collecting deliveries: got %d/%d", len(got), want)
		}
	}
	return got
}

func parseIdx(body string) int {
	for i := len(body) - 1; i >= 0; i-- {
		if body[i] == '-' {
			var idx int
			fmt.Sscanf(body[i+1:], "%d", &idx)
			return idx
		}
	}
	return -1
}

// deliveryTagWarmGlobalTag advances the broker's global msgID counter by fully
// publishing+consuming (auto-ack) n messages on a throwaway queue. This
// deliberately decouples the broker's global msgID space from the tag values a
// fresh channel will observe, so a per-channel 1-based sequence is
// distinguishable from raw global msgIDs.
func deliveryTagWarmGlobalTag(t *testing.T, uri string, n int) {
	t.Helper()
	conn, err := amqp.Dial(uri)
	if err != nil {
		t.Fatalf("warmup dial: %v", err)
	}
	defer conn.Close()
	ch, err := conn.Channel()
	if err != nil {
		t.Fatalf("warmup channel: %v", err)
	}
	q := "dtag-warmup"
	if _, err := ch.QueueDeclare(q, false, false, false, false, nil); err != nil {
		t.Fatalf("warmup declare: %v", err)
	}
	for i := 0; i < n; i++ {
		if err := ch.Publish("", q, false, false, amqp.Publishing{Body: []byte("w")}); err != nil {
			t.Fatalf("warmup publish: %v", err)
		}
	}
	deliv, err := ch.Consume(q, "warm", true, false, false, false, nil)
	if err != nil {
		t.Fatalf("warmup consume: %v", err)
	}
	deadline := time.After(10 * time.Second)
	for got := 0; got < n; {
		select {
		case <-deliv:
			got++
		case <-deadline:
			t.Fatalf("warmup drained only %d/%d", got, n)
		}
	}
}

// TestDeliveryTag_PerChannelDeliveryTagSequence asserts that the delivery tags handed
// to a single channel consuming from two queues form a per-channel 1-based
// sequence (values {1..N}) rather than the interleaved global msgID space.
//
// The wire delivery tag must be the per-channel sequence, not the broker's
// global msgID. After warming the global counter to `warm`, global msgIDs would
// give tags {warm+1 .. warm+N}, so min != 1 and max != N. The broker mints a
// per-channel monotonic sequence, which yields {1..N}.
func TestDeliveryTag_PerChannelDeliveryTagSequence(t *testing.T) {
	uri, stop := deliveryTagServer(t)
	defer stop()

	const warm = 500
	deliveryTagWarmGlobalTag(t, uri, warm)

	conn, err := amqp.Dial(uri)
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	defer conn.Close()
	ch, err := conn.Channel()
	if err != nil {
		t.Fatalf("channel: %v", err)
	}
	if err := ch.Qos(10000, 0, false); err != nil {
		t.Fatalf("qos: %v", err)
	}

	qA := "dtag-seq-A"
	qB := "dtag-seq-B"
	for _, q := range []string{qA, qB} {
		if _, err := ch.QueueDeclare(q, false, false, false, false, nil); err != nil {
			t.Fatalf("declare %s: %v", q, err)
		}
	}
	const perQueue = 50
	for i := 0; i < perQueue; i++ {
		for _, q := range []string{qA, qB} {
			body := fmt.Sprintf("%s-%d", q, i)
			if err := ch.Publish("", q, false, false, amqp.Publishing{Body: []byte(body)}); err != nil {
				t.Fatalf("publish: %v", err)
			}
		}
	}

	consA, err := ch.Consume(qA, "cA", false, false, false, false, nil)
	if err != nil {
		t.Fatalf("consume A: %v", err)
	}
	consB, err := ch.Consume(qB, "cB", false, false, false, false, nil)
	if err != nil {
		t.Fatalf("consume B: %v", err)
	}

	const total = perQueue * 2
	got := deliveryTagCollect(t, consA, consB, total, 10*time.Second)

	seen := map[uint64]int{}
	var maxTag uint64
	for _, d := range got {
		seen[d.DeliveryTag]++
		if d.DeliveryTag > maxTag {
			maxTag = d.DeliveryTag
		}
		_ = d.Ack(false)
	}

	// Anti-collision: every delivery carries a distinct tag.
	if len(seen) != total {
		t.Errorf("expected %d distinct delivery tags, got %d (duplicate tags => keyspace collision)", total, len(seen))
	}
	// Per-channel 1-based sequence: tags are exactly {1..total}, not
	// {warm+1 .. warm+total}.
	for tag := uint64(1); tag <= total; tag++ {
		if seen[tag] == 0 {
			t.Errorf("delivery tag %d missing: channel tags are not the 1-based per-channel sequence {1..%d} (max observed=%d). Pre-fix the tags are the global msgID space starting near %d.",
				tag, total, maxTag, warm+1)
			break
		}
	}
	if maxTag != total {
		t.Errorf("max delivery tag = %d, want %d (a per-channel 1-based sequence). A larger value means raw global msgIDs are leaking onto the wire.", maxTag, total)
	}
}

// TestDeliveryTag_InterleavedSingleAckExactSettle verifies interleaved single acks
// across two queues each settle exactly their own message. A per-queue
// collision cannot occur: delivery tags are unique, so a single ack never
// settles the wrong message.
func TestDeliveryTag_InterleavedSingleAckExactSettle(t *testing.T) {
	uri, stop := deliveryTagServer(t)
	defer stop()

	qA := "dtag-single-A"
	qB := "dtag-single-B"
	const perQueue = 40

	conn, err := amqp.Dial(uri)
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	ch, err := conn.Channel()
	if err != nil {
		t.Fatalf("channel: %v", err)
	}
	if err := ch.Qos(10000, 0, false); err != nil {
		t.Fatalf("qos: %v", err)
	}
	for _, q := range []string{qA, qB} {
		if _, err := ch.QueueDeclare(q, false, false, false, false, nil); err != nil {
			t.Fatalf("declare %s: %v", q, err)
		}
	}
	for i := 0; i < perQueue; i++ {
		for _, q := range []string{qA, qB} {
			body := fmt.Sprintf("%s-%d", q, i)
			if err := ch.Publish("", q, false, false, amqp.Publishing{Body: []byte(body)}); err != nil {
				t.Fatalf("publish: %v", err)
			}
		}
	}

	consA, err := ch.Consume(qA, "cA", false, false, false, false, nil)
	if err != nil {
		t.Fatalf("consume A: %v", err)
	}
	consB, err := ch.Consume(qB, "cB", false, false, false, false, nil)
	if err != nil {
		t.Fatalf("consume B: %v", err)
	}
	got := deliveryTagCollect(t, consA, consB, perQueue*2, 10*time.Second)

	// Ack only even-index bodies within each queue; leave odd ones un-acked.
	acked := map[string]bool{}
	for _, d := range got {
		body := string(d.Body)
		if parseIdx(body)%2 == 0 {
			if err := d.Ack(false); err != nil {
				t.Fatalf("ack %q: %v", body, err)
			}
			acked[body] = true
		}
	}
	if len(acked) != perQueue { // even indices 0..38 in each of 2 queues
		t.Fatalf("expected to ack %d bodies, acked %d", perQueue, len(acked))
	}

	// Let the async ack processor drain the settled tags before teardown, so the
	// close-time requeue only sees genuinely un-acked deliveries.
	time.Sleep(ackDrain)
	_ = ch.Close()
	_ = conn.Close()
	time.Sleep(300 * time.Millisecond)

	conn2, err := amqp.Dial(uri)
	if err != nil {
		t.Fatalf("dial2: %v", err)
	}
	defer conn2.Close()
	ch2, err := conn2.Channel()
	if err != nil {
		t.Fatalf("channel2: %v", err)
	}
	if err := ch2.Qos(10000, 0, false); err != nil {
		t.Fatalf("qos2: %v", err)
	}
	c2A, err := ch2.Consume(qA, "c2A", false, false, false, false, nil)
	if err != nil {
		t.Fatalf("consume2 A: %v", err)
	}
	c2B, err := ch2.Consume(qB, "c2B", false, false, false, false, nil)
	if err != nil {
		t.Fatalf("consume2 B: %v", err)
	}

	seen := map[string]int{}
	deadline := time.After(3 * time.Second)
	expected := perQueue
loop:
	for len(seen) < expected {
		select {
		case d := <-c2A:
			seen[string(d.Body)]++
			_ = d.Ack(false)
		case d := <-c2B:
			seen[string(d.Body)]++
			_ = d.Ack(false)
		case <-deadline:
			break loop
		}
	}

	for body := range acked {
		if seen[body] > 0 {
			t.Errorf("body %q was acked but got redelivered %d time(s): an ack settled the WRONG message", body, seen[body])
		}
	}
	missing, dups := 0, 0
	for i := 0; i < perQueue; i++ {
		if i%2 == 0 {
			continue
		}
		for _, q := range []string{qA, qB} {
			body := fmt.Sprintf("%s-%d", q, i)
			switch seen[body] {
			case 0:
				missing++
				t.Errorf("un-acked body %q was LOST (not redelivered)", body)
			case 1:
			default:
				dups++
				t.Errorf("un-acked body %q was redelivered %d times (double-settle/duplicate)", body, seen[body])
			}
		}
	}
	if missing == 0 && dups == 0 {
		t.Logf("single-ack interleaved: all %d un-acked bodies redelivered exactly once; no acked body reappeared", expected)
	}
}

// TestDeliveryTag_CumulativeMultiAckAcrossQueues issues one cumulative ack
// (multiple=true) on the highest delivery tag the channel has observed and
// asserts every earlier still-unacked delivery on the channel, from both
// queues, is settled, exactly as a RabbitMQ channel behaves.
//
// The cumulative ack must not go only to the single consumer that owns the tag
// and enumerate only that consumer's queue (GetUnackedTags is per-queue and
// per-consumer). Otherwise the other queue's earlier deliveries stay unacked
// and are redelivered on reconnect, observed as the whole of queue A (or B)
// reappearing.
func TestDeliveryTag_CumulativeMultiAckAcrossQueues(t *testing.T) {
	uri, stop := deliveryTagServer(t)
	defer stop()

	qA := "dtag-multi-A"
	qB := "dtag-multi-B"
	const perQueue = 30

	conn, err := amqp.Dial(uri)
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	ch, err := conn.Channel()
	if err != nil {
		t.Fatalf("channel: %v", err)
	}
	if err := ch.Qos(10000, 0, false); err != nil {
		t.Fatalf("qos: %v", err)
	}
	for _, q := range []string{qA, qB} {
		if _, err := ch.QueueDeclare(q, false, false, false, false, nil); err != nil {
			t.Fatalf("declare %s: %v", q, err)
		}
	}
	for i := 0; i < perQueue; i++ {
		for _, q := range []string{qA, qB} {
			body := fmt.Sprintf("%s-%d", q, i)
			if err := ch.Publish("", q, false, false, amqp.Publishing{Body: []byte(body)}); err != nil {
				t.Fatalf("publish: %v", err)
			}
		}
	}

	consA, err := ch.Consume(qA, "cA", false, false, false, false, nil)
	if err != nil {
		t.Fatalf("consume A: %v", err)
	}
	consB, err := ch.Consume(qB, "cB", false, false, false, false, nil)
	if err != nil {
		t.Fatalf("consume B: %v", err)
	}
	got := deliveryTagCollect(t, consA, consB, perQueue*2, 10*time.Second)

	var maxDelivery amqp.Delivery
	var maxTag uint64
	for _, d := range got {
		if d.DeliveryTag >= maxTag {
			maxTag = d.DeliveryTag
			maxDelivery = d
		}
	}

	// Cumulative ack: settle every unacked delivery on the channel up to and
	// including maxTag. On a spec-conformant channel this settles all
	// 2*perQueue messages regardless of source queue.
	if err := maxDelivery.Ack(true); err != nil {
		t.Fatalf("cumulative ack: %v", err)
	}

	// Let the async ack processor drain the cumulative ack before teardown, so
	// the close-time requeue only sees genuinely un-acked deliveries (see
	// ackDrain doc). This isolates the settlement fix from the ack/close race.
	time.Sleep(ackDrain)
	_ = ch.Close()
	_ = conn.Close()
	time.Sleep(300 * time.Millisecond)

	conn2, err := amqp.Dial(uri)
	if err != nil {
		t.Fatalf("dial2: %v", err)
	}
	defer conn2.Close()
	ch2, err := conn2.Channel()
	if err != nil {
		t.Fatalf("channel2: %v", err)
	}
	if err := ch2.Qos(10000, 0, false); err != nil {
		t.Fatalf("qos2: %v", err)
	}
	c2A, err := ch2.Consume(qA, "c2A", false, false, false, false, nil)
	if err != nil {
		t.Fatalf("consume2 A: %v", err)
	}
	c2B, err := ch2.Consume(qB, "c2B", false, false, false, false, nil)
	if err != nil {
		t.Fatalf("consume2 B: %v", err)
	}

	redelivered := map[string]int{}
	deadline := time.After(2 * time.Second)
	done := false
	for !done {
		select {
		case d := <-c2A:
			redelivered[string(d.Body)]++
			_ = d.Ack(false)
		case d := <-c2B:
			redelivered[string(d.Body)]++
			_ = d.Ack(false)
		case <-deadline:
			done = true
		}
	}

	if len(redelivered) != 0 {
		t.Errorf("cumulative multi-ack on tag %d (body %q, consumer %s) failed to settle %d message(s) that a spec-conformant channel would have settled; they were redelivered: %v",
			maxTag, string(maxDelivery.Body), maxDelivery.ConsumerTag, len(redelivered), redelivered)
	} else {
		t.Logf("cumulative multi-ack on tag %d settled all %d channel deliveries; nothing redelivered", maxTag, perQueue*2)
	}
}

// TestDeliveryTag_AckAllWithDeliveryTagZero exercises basic.ack(delivery-tag=0,
// multiple=true), which the spec defines as "acknowledge every outstanding
// delivery on the channel", across all consumers/queues.
//
// Without the guard, wire tags being 1-based means a cumulative
// settle bounded by tag 0 matches nothing and ack-all silently no-ops; every
// delivery is requeued at channel close and redelivered.
func TestDeliveryTag_AckAllWithDeliveryTagZero(t *testing.T) {
	uri, stop := deliveryTagServer(t)
	defer stop()

	qA := "dtag-ackall-A"
	qB := "dtag-ackall-B"
	const perQueue = 20

	conn, err := amqp.Dial(uri)
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	ch, err := conn.Channel()
	if err != nil {
		t.Fatalf("channel: %v", err)
	}
	if err := ch.Qos(10000, 0, false); err != nil {
		t.Fatalf("qos: %v", err)
	}
	for _, q := range []string{qA, qB} {
		if _, err := ch.QueueDeclare(q, false, false, false, false, nil); err != nil {
			t.Fatalf("declare %s: %v", q, err)
		}
	}
	for i := 0; i < perQueue; i++ {
		for _, q := range []string{qA, qB} {
			if err := ch.Publish("", q, false, false, amqp.Publishing{Body: []byte(fmt.Sprintf("%s-%d", q, i))}); err != nil {
				t.Fatalf("publish: %v", err)
			}
		}
	}

	consA, err := ch.Consume(qA, "cA", false, false, false, false, nil)
	if err != nil {
		t.Fatalf("consume A: %v", err)
	}
	consB, err := ch.Consume(qB, "cB", false, false, false, false, nil)
	if err != nil {
		t.Fatalf("consume B: %v", err)
	}
	_ = deliveryTagCollect(t, consA, consB, perQueue*2, 10*time.Second)

	// Ack-all: delivery-tag 0 + multiple=true settles every outstanding
	// delivery on the channel.
	if err := ch.Ack(0, true); err != nil {
		t.Fatalf("ack-all: %v", err)
	}

	time.Sleep(ackDrain)
	_ = ch.Close()
	_ = conn.Close()
	time.Sleep(300 * time.Millisecond)

	conn2, err := amqp.Dial(uri)
	if err != nil {
		t.Fatalf("dial2: %v", err)
	}
	defer conn2.Close()
	ch2, err := conn2.Channel()
	if err != nil {
		t.Fatalf("channel2: %v", err)
	}
	if err := ch2.Qos(10000, 0, false); err != nil {
		t.Fatalf("qos2: %v", err)
	}
	c2A, err := ch2.Consume(qA, "c2A", false, false, false, false, nil)
	if err != nil {
		t.Fatalf("consume2 A: %v", err)
	}
	c2B, err := ch2.Consume(qB, "c2B", false, false, false, false, nil)
	if err != nil {
		t.Fatalf("consume2 B: %v", err)
	}

	redelivered := map[string]int{}
	deadline := time.After(2 * time.Second)
	for done := false; !done; {
		select {
		case d := <-c2A:
			redelivered[string(d.Body)]++
			_ = d.Ack(false)
		case d := <-c2B:
			redelivered[string(d.Body)]++
			_ = d.Ack(false)
		case <-deadline:
			done = true
		}
	}

	if len(redelivered) != 0 {
		t.Errorf("ack-all (tag 0, multiple=true) failed to settle %d message(s); redelivered: %v", len(redelivered), redelivered)
	}
}
