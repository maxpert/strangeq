package mqtt

import (
	"bytes"
	"context"
	"encoding/json"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// RabbitMQ drops a QoS 0 message for a live subscriber only when more than
// mailbox_soft_limit are queued and the socket is busy.
func TestLiveSubscriptionDropsOnlyWhenBusyAboveSoftLimit(t *testing.T) {
	var dropped atomic.Uint64
	sub := newLiveSubscription("#", &dropped)
	msg := &LiveMessage{Topic: "t"}
	for i := 0; i < 4*liveQueueSoftLimit; i++ {
		require.True(t, sub.offer(msg), "an idle subscriber never drops (message %d)", i)
	}
	batch, open := sub.Take(nil)
	require.True(t, open)
	require.Len(t, batch, 4*liveQueueSoftLimit)

	for i := 0; i <= liveQueueSoftLimit; i++ {
		require.True(t, sub.offer(msg), "a busy subscriber queues up to the soft limit (message %d)", i)
	}
	require.Zero(t, dropped.Load())
	require.False(t, sub.offer(msg), "a busy subscriber over the soft limit drops")
	require.EqualValues(t, 1, dropped.Load(), "the drop is counted")
	sub.Written()
	require.True(t, sub.offer(msg), "a completed write ends the drop")

	sub.close()
	require.False(t, sub.offer(msg))
	require.EqualValues(t, 1, dropped.Load(), "a closed subscription is not a backlog drop")
	_, open = sub.Take(nil)
	require.False(t, open)
}

// A message matching 16 subscribers is one shared value whose event is
// encoded once.
func TestLiveFanOutSharesOneEncodedEvent(t *testing.T) {
	srv := NewServer(Config{Address: "127.0.0.1:0"})
	subs := make([]*LiveSubscription, 16)
	for i := range subs {
		sub, cancel, err := srv.SubscribeEphemeral("fan/#")
		require.NoError(t, err)
		t.Cleanup(cancel)
		subs[i] = sub
	}
	payload := []byte(`{"n":1}`)
	require.Equal(t, len(subs), srv.routeEphemeral("fan/out", payload, 0))
	payload[0] = 'X' // the publisher's buffer is not shared with subscribers

	var first *LiveMessage
	for _, sub := range subs {
		batch, open := sub.Take(nil)
		require.True(t, open)
		require.Len(t, batch, 1)
		if first == nil {
			first = batch[0]
		}
		require.Same(t, first, batch[0])
	}
	event := first.SSEEvent()
	require.True(t, strings.HasPrefix(string(event), "event: message\ndata: "))
	require.True(t, strings.HasSuffix(string(event), "}\n\n"))
	var data SSEMessage
	require.NoError(t, json.Unmarshal(bytes.TrimPrefix(bytes.TrimSpace(event), []byte("event: message\ndata: ")), &data))
	require.Equal(t, SSEMessage{Topic: "fan/out", Payload: `{"n":1}`, PayloadEncoding: "utf8", TimestampUnixNS: first.TimestampUnixNS}, data)
	allocs := testing.AllocsPerRun(10, func() {
		for range subs {
			_ = first.SSEEvent()
		}
	})
	require.Zero(t, allocs, "subscribers reuse the encoded event")
}

type countingWriter struct {
	mu     sync.Mutex
	writes int
	buf    bytes.Buffer
}

func (w *countingWriter) Write(p []byte) (int, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.writes++
	return w.buf.Write(p)
}

// Everything queued when the streamer wakes goes out in one write and one
// flush, filtered per subscriber.
func TestStreamSSEWritesOneBufferPerDrain(t *testing.T) {
	sub := newLiveSubscription("#", new(atomic.Uint64))
	const queued = 50
	for i := 0; i < queued; i++ {
		topic := "keep"
		if i%10 == 0 {
			topic = "deny"
		}
		require.True(t, sub.offer(&LiveMessage{Topic: topic, Payload: []byte("x")}))
	}
	w := &countingWriter{}
	flushes := 0
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan struct{})
	go func() {
		defer close(done)
		StreamSSE(ctx, nil, w, func() { flushes++; cancel() }, sub, func(m *LiveMessage) bool { return m.Topic == "keep" })
	}()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		// The streamer never flushed: stop it and let the counts fail.
		cancel()
		<-done
	}
	require.Equal(t, 1, w.writes)
	require.Equal(t, 1, flushes)
	require.Equal(t, queued-queued/10, strings.Count(w.buf.String(), "event: message\n"))
	require.NotContains(t, w.buf.String(), "deny")
}
