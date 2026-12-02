package mqtt

import (
	"context"
	"encoding/json"
	"io"
	"strings"
	"sync"
	"sync/atomic"
)

// liveQueueSoftLimit is RabbitMQ's MQTT mailbox_soft_limit (default 200,
// deps/rabbitmq_mqtt/Makefile). A QoS 0 message for a live subscriber is
// dropped only when more than this many are queued and the subscriber's
// last write has not completed (rabbit_mqtt_processor.erl, drop_qos0_message).
const liveQueueSoftLimit = 200

// LiveMessage is a live MQTT publish delivered to ephemeral in-process
// subscribers (e.g. HTTP SSE). One value is shared by every subscriber it
// matched and must not be modified.
type LiveMessage struct {
	Topic           string
	Payload         []byte
	QoS             uint8
	Retain          bool
	TimestampUnixNS int64

	sseOnce sync.Once
	sse     []byte
}

// SSEMessage is the JSON data of a live message's server-sent event.
type SSEMessage struct {
	Topic           string `json:"topic"`
	Payload         string `json:"payload"`
	PayloadEncoding string `json:"payload_encoding"`
	QoS             uint8  `json:"qos"`
	TimestampUnixNS int64  `json:"timestamp_unix_ns"`
}

// SSEEvent returns the message's server-sent event. It is encoded once and
// shared by every subscriber the message reached.
func (m *LiveMessage) SSEEvent() []byte {
	m.sseOnce.Do(func() {
		payload, encoding := encodeHTTPPayload(m.Payload)
		var b strings.Builder
		b.WriteString("event: message\ndata: ")
		enc := json.NewEncoder(&b)
		enc.SetEscapeHTML(false)
		if enc.Encode(SSEMessage{
			Topic: m.Topic, Payload: payload, PayloadEncoding: encoding,
			QoS: m.QoS, TimestampUnixNS: m.TimestampUnixNS,
		}) != nil {
			return
		}
		// Encode ends the JSON with a newline; one more ends the event.
		b.WriteByte('\n')
		m.sse = []byte(b.String())
	})
	return m.sse
}

// LiveSubscription is an ephemeral subscriber's queue. Publishers never
// wait for it: like a RabbitMQ QoS 0 queue it has no flow control, and it
// drops a message only under RabbitMQ's rule (liveQueueSoftLimit).
type LiveSubscription struct {
	filter  string
	ready   chan struct{}
	dropped *atomic.Uint64

	mu     sync.Mutex
	queue  []*LiveMessage
	busy   bool
	closed bool
}

// newLiveSubscription counts each message it drops in dropped.
func newLiveSubscription(filter string, dropped *atomic.Uint64) *LiveSubscription {
	return &LiveSubscription{filter: filter, ready: make(chan struct{}, 1), dropped: dropped}
}

func (l *LiveSubscription) offer(m *LiveMessage) bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.closed {
		return false
	}
	if l.busy && len(l.queue) > liveQueueSoftLimit {
		l.dropped.Add(1)
		return false
	}
	l.queue = append(l.queue, m)
	l.signal()
	return true
}

func (l *LiveSubscription) signal() {
	select {
	case l.ready <- struct{}{}:
	default:
	}
}

// Ready receives after messages are queued or the subscription closes.
func (l *LiveSubscription) Ready() <-chan struct{} { return l.ready }

// Take appends every queued message to batch and marks the subscriber busy
// until Written. It reports false once the subscription is closed.
func (l *LiveSubscription) Take(batch []*LiveMessage) ([]*LiveMessage, bool) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.closed {
		return batch, false
	}
	batch = append(batch, l.queue...)
	clear(l.queue)
	l.queue = l.queue[:0]
	l.busy = len(batch) != 0
	return batch, true
}

// Written reports that the batch from the last Take reached the socket.
func (l *LiveSubscription) Written() {
	l.mu.Lock()
	l.busy = false
	l.mu.Unlock()
}

func (l *LiveSubscription) close() {
	l.mu.Lock()
	l.closed = true
	clear(l.queue)
	l.queue = nil
	l.mu.Unlock()
	l.signal()
}

// StreamSSE writes sub's messages to w as server-sent events until ctx is
// done, stop closes, a write fails or the subscription closes. Each wake
// drains everything queued into one write and one flush. allow, when set,
// filters messages per subscriber.
func StreamSSE(ctx context.Context, stop <-chan struct{}, w io.Writer, flush func(), sub *LiveSubscription, allow func(*LiveMessage) bool) {
	var batch []*LiveMessage
	var buf []byte
	for {
		select {
		case <-ctx.Done():
			return
		case <-stop:
			return
		case <-sub.Ready():
		}
		var open bool
		if batch, open = sub.Take(batch[:0]); !open {
			return
		}
		buf = buf[:0]
		for _, m := range batch {
			if allow == nil || allow(m) {
				buf = append(buf, m.SSEEvent()...)
			}
		}
		clear(batch)
		if len(buf) != 0 {
			if _, err := w.Write(buf); err != nil {
				return
			}
			flush()
		}
		sub.Written()
	}
}
