package server

import (
	"context"
	"fmt"
	"net"
	"sync/atomic"
	"testing"
	"time"

	"github.com/maxpert/amqp-go/protocol"
	amqp "github.com/rabbitmq/amqp091-go"
	"github.com/stretchr/testify/require"
)

func endedRecords(b *ClusterBroker) int {
	b.mu.Lock()
	defer b.mu.Unlock()
	return len(b.ended)
}

// retainUnsent registers a consumer on ch and claims n deliveries for it that
// never get a wire tag, as when they sit in Messages or the writer drops them.
func retainUnsent(t *testing.T, h *frameHarness, ch *protocol.Channel, id, queue string, n int) {
	t.Helper()
	consumer := &protocol.Consumer{ID: id, Tag: id, Channel: ch, Queue: queue, PrefetchCount: 100,
		Messages: make(chan *protocol.Delivery, 100), Cancel: make(chan struct{}, 1)}
	require.NoError(t, h.b.registerConsumer(queue, consumer.ID, consumer))
	h.b.mu.Lock()
	entry := h.b.consumers[consumer.ID]
	h.b.mu.Unlock()
	result, err := entry.nextManualClaims(context.Background())
	require.NoError(t, err)
	require.Len(t, result.Deliveries, n)
	for _, d := range result.Deliveries {
		h.b.retain(entry.session, d.Attempt, consumer.ID)
	}
}

// Deliveries that never reached a wire tag are remembered as ended when the
// consumer goes away, and the channel's teardown must forget them too.
func TestEndedRecordsOfUnsentDeliveriesGoWithTheChannel(t *testing.T) {
	rt := &settleRuntime{}
	h := newFrameHarness(t, rt.noCapabilities(), 100)
	h.declare("jobs", nil)
	h.declare("jobs2", nil)
	h.publish("jobs", "m0", "m1", "m2", "m3", "m4")
	h.publish("jobs2", "n0", "n1", "n2")
	other := protocol.NewChannel(2, h.conn)
	h.conn.Channels.Store(other.ID, other)

	retainUnsent(t, h, h.ch, "c1", "jobs", 5)
	retainUnsent(t, h, other, "c2", "jobs2", 3)
	require.NoError(t, h.b.UnregisterConsumer("c1"))
	require.NoError(t, h.b.UnregisterConsumer("c2"))
	require.Equal(t, 8, endedRecords(h.b))

	h.b.releaseChannelSessions(h.ch)
	require.Equal(t, 3, endedRecords(h.b), "only the other channel's records stay")
	h.b.releaseChannelSessions(other)
	require.Zero(t, endedRecords(h.b))
}

// A late settlement of a remembered delivery clears its record, and the
// channel's teardown then has nothing left for it.
func TestEndedRecordClearedBySettleStaysClearedAtTeardown(t *testing.T) {
	rt := &settleRuntime{}
	h := newFrameHarness(t, rt.noCapabilities(), 100)
	h.declare("jobs", nil)
	h.publish("jobs", "m0", "m1")
	h.registerManualConsumer("jobs", 2)
	require.NoError(t, h.b.UnregisterConsumer("manual"))
	require.Equal(t, 2, endedRecords(h.b))
	require.True(t, h.b.ignoreEnded(h.entryTag(0)))
	require.Equal(t, 1, endedRecords(h.b))
	h.b.releaseChannelSessions(h.ch)
	require.Zero(t, endedRecords(h.b))
	h.b.mu.Lock()
	require.Empty(t, h.b.endedByChannel, "the per-channel index goes with the records")
	h.b.mu.Unlock()
}

func (h *frameHarness) entryTag(i int) uint64 {
	h.t.Helper()
	ref, ok := h.ch.ResolveWireTag(h.tags[i])
	require.True(h.t, ok)
	return ref.MsgID
}

// stallConn stops delivering reads to the client once armed, so the broker's
// writer and its buffers fill up behind a client that stopped reading.
type stallConn struct {
	net.Conn
	armed   atomic.Bool
	release chan struct{}
}

func (c *stallConn) Read(p []byte) (int, error) {
	if c.armed.Load() {
		<-c.release
	}
	return c.Conn.Read(p)
}

// Several clients each read one delivery at prefetch 100 and then vanish with
// the rest of what the broker pushed them still buffered or unwritten. No
// record may be left once every connection is gone.
func TestEndedRecordsDoNotLeakAcrossConnections(t *testing.T) {
	rt := &settleRuntime{applies: true}
	b := NewClusterBroker(rt)
	_, err := b.DeclareQueue("jobs", true, false, false, nil)
	require.NoError(t, err)
	body := make([]byte, 32<<10)
	for range 700 {
		require.NoError(t, b.PublishMessage("", "jobs", &protocol.Message{Body: body}))
	}
	url := startSettleServer(t, b)
	var conns []*stallConn
	for round := range 6 {
		var stall *stallConn
		conn, err := amqp.DialConfig(url, amqp.Config{Dial: func(network, addr string) (net.Conn, error) {
			c, err := net.DialTimeout(network, addr, time.Second)
			stall = &stallConn{Conn: c, release: make(chan struct{})}
			return stall, err
		}})
		require.NoError(t, err)
		conns = append(conns, stall)
		ch, err := conn.Channel()
		require.NoError(t, err)
		require.NoError(t, ch.Qos(100, 0, false))
		msgs, err := ch.Consume("jobs", fmt.Sprintf("c%d", round), false, false, false, false, nil)
		require.NoError(t, err)
		select {
		case <-msgs:
		case <-time.After(5 * time.Second):
			t.Fatal("no delivery")
		}
		stall.armed.Store(true)
	}
	// Let the writers fill their sockets and the buffers behind them.
	time.Sleep(500 * time.Millisecond)
	for _, c := range conns {
		close(c.release)
		require.NoError(t, c.Conn.Close())
	}
	require.Eventually(t, func() bool {
		info, err := b.describe(context.Background(), "jobs")
		return err == nil && info.Unacknowledged == 0 && endedRecords(b) == 0
	}, 15*time.Second, 10*time.Millisecond, "ended records left after every connection closed")
	require.Zero(t, endedRecords(b))
}
