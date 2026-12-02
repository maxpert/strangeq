package server

import (
	"bytes"
	"context"
	"encoding/binary"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/maxpert/amqp-go/internal/bufpool"
	"github.com/maxpert/amqp-go/internal/cluster"
	"github.com/maxpert/amqp-go/internal/clusterqueue"
	"github.com/maxpert/amqp-go/internal/clusterraft"
	"github.com/maxpert/amqp-go/protocol"
	amqp "github.com/rabbitmq/amqp091-go"
	"github.com/stretchr/testify/require"
)

// startProcessClusterServer serves the production single-node shape (process
// durability, hot payload cache) on a loopback listener.
func startProcessClusterServer(t testing.TB) string {
	t.Helper()
	hotPayloads := clusterqueue.NewShardedHotPayloadCache()
	node, err := cluster.OpenLocal(cluster.Config{
		Directory: t.TempDir(), Shards: 1, ProcessDurability: true,
		NewMachine: func(shard uint64) clusterraft.Machine {
			return NewClusterHotPayloadMachine(hotPayloads.ForShard(shard))
		},
	})
	require.NoError(t, err)
	cfg := testConfig()
	cfg.Network.Address = "127.0.0.1:0"
	cfg.Storage.Path = t.TempDir()
	srv, err := NewServerBuilder().WithConfig(cfg).WithUnifiedBroker(NewClusterBroker(node)).Build()
	require.NoError(t, err)
	started := make(chan error, 1)
	go func() { started <- srv.Start() }()
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		_ = srv.Shutdown(ctx)
		<-started
		require.NoError(t, node.Close())
	})
	require.Eventually(t, srv.IsListening, 5*time.Second, 10*time.Millisecond)
	srv.Mutex.RLock()
	defer srv.Mutex.RUnlock()
	return "amqp://guest:guest@" + srv.Listener.Addr().String() + "/"
}

// distinctBody fills a body so that any byte from another message, a reused
// buffer or poison is a mismatch.
func distinctBody(n, index int) []byte {
	body := bytes.Repeat([]byte{byte(index*7 + 1)}, n)
	binary.BigEndian.PutUint32(body, uint32(index))
	binary.BigEndian.PutUint32(body[n-4:], uint32(index))
	return body
}

// Large single-frame bodies on the cluster burst path are retired to the
// frame reader's pool once the burst has answered them. Every committed body
// must still be the published bytes (a release before the burst's last read
// shows up as poison or another message's bytes under race/poolpoison), and
// the retired payloads must come back out of the reader.
func TestClusterBurstRetiresLargeBodiesAfterTheLastRead(t *testing.T) {
	const (
		queue      = "body.pool"
		messages   = 48
		size       = 64 << 10
		multiFrame = 200 << 10
	)
	connection, err := amqp.Dial(startProcessClusterServer(t))
	require.NoError(t, err)
	defer connection.Close()
	ch, err := connection.Channel()
	require.NoError(t, err)
	_, err = ch.QueueDeclare(queue, true, false, false, false, nil)
	require.NoError(t, err)
	require.NoError(t, ch.Confirm(false))
	confirms := ch.NotifyPublish(make(chan amqp.Confirmation, messages))
	// The last message spans two body frames at the default 128 KiB frame-max;
	// its first frame's payload is the only one in the 128 KiB class.
	bodyOf := func(i int) []byte {
		if i == messages-1 {
			return distinctBody(multiFrame, i)
		}
		return distinctBody(size, i)
	}
	for i := range messages {
		require.NoError(t, ch.PublishWithContext(context.Background(), "", queue, false, false,
			amqp.Publishing{DeliveryMode: amqp.Persistent, Body: bodyOf(i)}))
	}
	for range messages {
		select {
		case confirm := <-confirms:
			require.True(t, confirm.Ack)
		case <-time.After(10 * time.Second):
			t.Fatal("publish was not confirmed")
		}
	}
	for i := range messages {
		delivery, ok, err := ch.Get(queue, true)
		require.NoError(t, err)
		require.True(t, ok, "message %d missing", i)
		require.True(t, bytes.Equal(bodyOf(i), delivery.Body), "message %d body differs from what was published", i)
	}

	if !bufpool.Poisoned {
		t.Log("pool poison is off (no race/poolpoison tag): the reuse probe below needs it")
		return
	}
	// Reused storage is poisoned past a probe frame's length; a fresh
	// allocation is zero there. 60 KiB shares the class of the single-frame
	// bodies, 126 KiB that of the multi-frame body's first frame.
	for _, probe := range []struct {
		size int
		what string
	}{
		{60 << 10, "the burst's single-frame bodies were not retired to the reader's pool"},
		{126 << 10, "the multi-frame body's frame payloads were not retired after assembly"},
	} {
		wire := protocol.AppendFrame(nil, protocol.FrameBody, 1, make([]byte, probe.size))
		frame, err := protocol.ReadFrameOptimizedWithLimit(bytes.NewReader(wire), 0)
		require.NoError(t, err)
		tail := frame.Payload[probe.size:cap(frame.Payload)]
		require.NotEmpty(t, tail)
		require.Equal(t, bytes.Repeat([]byte{0xA5}, len(tail)), tail, probe.what)
	}
}

// bodyPoolEdgeSizes straddle the reader pool's bounds (32 KiB smallest class,
// 128 KiB largest) and the largest single-frame body at the default frame-max
// (131072 - 8): 131065 and 204800 span two body frames.
var bodyPoolEdgeSizes = []int{32<<10 - 1, 32 << 10, 32<<10 + 1, 64 << 10, 131064, 131065, 200 << 10}

// requireExactQueue gets want's bodies from queue, in order, byte for byte,
// and then requires the queue to be empty.
func requireExactQueue(t *testing.T, ch *amqp.Channel, queue string, want [][]byte) {
	t.Helper()
	for i, w := range want {
		d, ok, err := ch.Get(queue, true)
		require.NoError(t, err)
		require.True(t, ok, "%s: message %d missing", queue, i)
		if bytes.Equal(w, d.Body) {
			continue
		}
		first := 0
		for first < min(len(w), len(d.Body)) && w[first] == d.Body[first] {
			first++
		}
		got := "end of body"
		if first < len(d.Body) {
			got = fmt.Sprintf("%#x", d.Body[first])
		}
		t.Fatalf("%s: message %d differs: want len %d, got len %d, first difference at %d (got %s)",
			queue, i, len(w), len(d.Body), first, got)
	}
	_, ok, err := ch.Get(queue, true)
	require.NoError(t, err)
	require.False(t, ok, "%s: extra message", queue)
}

// churnLargeBodies keeps a second connection publishing 64 KiB bodies through
// the burst until stop closes, so retired reader payloads are reused at once:
// a premature release then shows up as another message's bytes, which a
// production build (no poison) also sees.
func churnLargeBodies(t *testing.T, url, queue string, stop <-chan struct{}, wg *sync.WaitGroup) {
	t.Helper()
	conn, err := amqp.Dial(url)
	require.NoError(t, err)
	ch, err := conn.Channel()
	require.NoError(t, err)
	_, err = ch.QueueDeclare(queue, true, false, false, false, nil)
	require.NoError(t, err)
	body := bytes.Repeat([]byte{0xEE}, 64<<10)
	wg.Add(1)
	go func() {
		defer wg.Done()
		defer conn.Close()
		for i := 1; ; i++ {
			select {
			case <-stop:
				return
			default:
			}
			_ = ch.PublishWithContext(context.Background(), "", queue, false, false, amqp.Publishing{Body: body})
			if i%64 == 0 {
				_, _ = ch.QueuePurge(queue, false)
			}
		}
	}()
}

// Pooled bodies are retired only after the burst's last read on every route a
// publish can take: fanout to several queues, an alternate exchange, a headers
// exchange, a mandatory basic.return, and a transaction committed while other
// bursts recycle the pool. Every body that comes back, whether stored or
// returned, must be exactly the published bytes at every pool size edge.
func TestClusterBurstPooledBodiesSurviveEveryRoute(t *testing.T) {
	url := startProcessClusterServer(t)
	stop := make(chan struct{})
	var churn sync.WaitGroup
	churnLargeBodies(t, url, "route.churn", stop, &churn)
	defer func() { close(stop); churn.Wait() }()

	conn, err := amqp.Dial(url)
	require.NoError(t, err)
	defer conn.Close()
	ch, err := conn.Channel()
	require.NoError(t, err)
	declareQueue := func(queue, exchange string, args amqp.Table) {
		_, err := ch.QueueDeclare(queue, true, false, false, false, nil)
		require.NoError(t, err)
		require.NoError(t, ch.QueueBind(queue, "", exchange, false, args))
	}
	require.NoError(t, ch.ExchangeDeclare("route.fanout", "fanout", true, false, false, false, nil))
	fanoutQueues := []string{"route.fanout.1", "route.fanout.2", "route.fanout.3"}
	for _, q := range fanoutQueues {
		declareQueue(q, "route.fanout", nil)
	}
	require.NoError(t, ch.ExchangeDeclare("route.alternate", "fanout", true, false, false, false, nil))
	declareQueue("route.alternate.q", "route.alternate", nil)
	require.NoError(t, ch.ExchangeDeclare("route.direct", "direct", true, false, false, false,
		amqp.Table{"alternate-exchange": "route.alternate"}))
	require.NoError(t, ch.ExchangeDeclare("route.headers", "headers", true, false, false, false, nil))
	declareQueue("route.headers.q", "route.headers", amqp.Table{"x-match": "all", "k": "v"})
	require.NoError(t, ch.ExchangeDeclare("route.unroutable", "direct", true, false, false, false, nil))

	require.NoError(t, ch.Confirm(false))
	confirms := ch.NotifyPublish(make(chan amqp.Confirmation, 4096))
	returns := ch.NotifyReturn(make(chan amqp.Return, 4096))
	awaitAcks := func(n int) {
		for range n {
			select {
			case c := <-confirms:
				require.True(t, c.Ack)
			case <-time.After(30 * time.Second):
				t.Fatal("publish was not confirmed")
			}
		}
	}

	// Each route gets a run of publishes per size so the burst batches them;
	// route r's message i carries index r<<16|i, unique across the test.
	routes := []struct {
		exchange, key string
		mandatory     bool
		headers       amqp.Table
		run           int
		want          [][]byte
	}{
		{exchange: "route.fanout", run: 3},
		{exchange: "route.direct", key: "nomatch", run: 3},
		{exchange: "route.headers", headers: amqp.Table{"k": "v"}, run: 2},
		{exchange: "route.unroutable", key: "nobody", mandatory: true, run: 3},
	}
	published := 0
	for range 6 {
		for _, size := range bodyPoolEdgeSizes {
			for r := range routes {
				route := &routes[r]
				for range route.run {
					body := distinctBody(size, r<<16|len(route.want))
					route.want = append(route.want, body)
					require.NoError(t, ch.PublishWithContext(context.Background(), route.exchange, route.key, route.mandatory, false,
						amqp.Publishing{DeliveryMode: amqp.Persistent, Headers: route.headers, Body: body}))
					published++
				}
			}
		}
	}
	awaitAcks(published)
	// A basic.return precedes its publish's confirm.
	returned := routes[3].want
	require.Len(t, returns, len(returned))
	for i, w := range returned {
		ret := <-returns
		require.True(t, bytes.Equal(w, ret.Body), "basic.return %d body differs (want len %d, got len %d)", i, len(w), len(ret.Body))
	}

	// A transaction's publishes are buffered on the channel, never staged in a
	// burst, while ch's bursts recycle the pool between them.
	tch, err := conn.Channel()
	require.NoError(t, err)
	_, err = tch.QueueDeclare("route.tx", true, false, false, false, nil)
	require.NoError(t, err)
	require.NoError(t, tch.Tx())
	var txWant [][]byte
	for _, size := range bodyPoolEdgeSizes {
		for range 3 {
			body := distinctBody(size, 4<<16|len(txWant))
			txWant = append(txWant, body)
			require.NoError(t, tch.PublishWithContext(context.Background(), "", "route.tx", false, false,
				amqp.Publishing{DeliveryMode: amqp.Persistent, Body: body}))
			require.NoError(t, ch.PublishWithContext(context.Background(), "", "route.churn", false, false,
				amqp.Publishing{Body: bytes.Repeat([]byte{0xDD}, size)}))
		}
	}
	awaitAcks(len(txWant))
	require.NoError(t, tch.TxCommit())

	for _, q := range fanoutQueues {
		requireExactQueue(t, ch, q, routes[0].want)
	}
	requireExactQueue(t, ch, "route.alternate.q", routes[1].want)
	requireExactQueue(t, ch, "route.headers.q", routes[2].want)
	requireExactQueue(t, ch, "route.tx", txWant)
	t.Logf("fanout=%d alternate=%d headers=%d returned=%d tx=%d",
		len(routes[0].want), len(routes[1].want), len(routes[2].want), len(returned), len(txWant))
}
