package main

import (
	"bufio"
	"bytes"
	"context"
	"encoding/base64"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math/bits"
	"net/http"
	"net/url"
	"os"
	"sync"
	"sync/atomic"
	"time"

	hdrhistogram "github.com/HdrHistogram/hdrhistogram-go"
	"github.com/maxpert/amqp-go/mqtt"
)

const (
	latencyMinMicros = 1
	latencyMaxMicros = 30_000_000
	// quietPeriod ends an at-most-once drain: once every expected message is
	// either received or this long has passed without a delivery, the rest
	// is loss.
	quietPeriod = 2 * time.Second
)

// seqSet is the set of sequence numbers seen for one stream, as a bitset,
// with next = the lowest sequence (from 1) not yet in the set.
type seqSet struct {
	words []uint64
	next  uint64
}

func newSeqSet() seqSet { return seqSet{next: 1} }

func (s *seqSet) has(seq uint64) bool {
	w := seq >> 6
	return w < uint64(len(s.words)) && s.words[w]&(1<<(seq&63)) != 0
}

// add reports whether seq was new.
func (s *seqSet) add(seq uint64) bool {
	if s.has(seq) {
		return false
	}
	w := seq >> 6
	for uint64(len(s.words)) <= w {
		s.words = append(s.words, 0)
	}
	s.words[w] |= 1 << (seq & 63)
	for s.has(s.next) {
		s.next++
	}
	return true
}

// missing is the number of sequences in [1, upTo] not in the set.
func (s *seqSet) missing(upTo uint64) uint64 {
	if s.next > upTo {
		return 0
	}
	var present uint64
	for seq := s.next; seq <= upTo; {
		w := seq >> 6
		if w >= uint64(len(s.words)) {
			break
		}
		word := s.words[w] >> (seq & 63)
		span := 64 - seq&63
		if rest := upTo - seq + 1; rest < span {
			word &= 1<<rest - 1
			span = rest
		}
		present += uint64(bits.OnesCount64(word))
		seq += span
	}
	return upTo - s.next + 1 - present
}

type streamState struct {
	seen seqSet
	max  uint64
}

// deliveryTracker is one subscriber's view of every publisher stream.
// Duplicates and reordering (a sequence arriving after a higher one) are
// counted for every mode; a gap is loss, never a reorder.
type deliveryTracker struct {
	mu                    sync.Mutex
	streams               []streamState
	expected              []uint64
	measureStart, end     time.Time
	received, unique      uint64
	duplicates, reordered uint64
	consumedInWindow      uint64
	position              uint64 // sum of per-stream highest sequence
	sched, actual         *hdrhistogram.Histogram
	expectedBody          []byte
	// progress is what lag counts as consumed: unique deliveries, or for an
	// at-most-once subscriber the position (so loss does not read as lag).
	progress    atomic.Uint64
	uniqueCount atomic.Uint64
	total       atomic.Uint64 // every delivery, duplicates included
	lastReceive atomic.Int64
	atMostOnce  bool
}

func newDeliveryTracker(streams int, measureStart, end time.Time, atMostOnce bool) *deliveryTracker {
	t := &deliveryTracker{
		streams: make([]streamState, streams), measureStart: measureStart, end: end,
		sched:      hdrhistogram.New(latencyMinMicros, latencyMaxMicros, 3),
		actual:     hdrhistogram.New(latencyMinMicros, latencyMaxMicros, 3),
		atMostOnce: atMostOnce,
	}
	for i := range t.streams {
		t.streams[i].seen = newSeqSet()
	}
	return t
}

func inWindow(t, start, end time.Time) bool { return !t.Before(start) && t.Before(end) }

func recordMicros(h *hdrhistogram.Histogram, d time.Duration) {
	us := min(max(d.Microseconds(), latencyMinMicros), latencyMaxMicros)
	_ = h.RecordValue(us)
}

func (t *deliveryTracker) observe(stream int, seq uint64, sched, actual, now time.Time) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.received++
	t.total.Store(t.received)
	t.lastReceive.Store(now.UnixNano())
	s := &t.streams[stream]
	if !s.seen.add(seq) {
		t.duplicates++
		return
	}
	t.unique++
	t.uniqueCount.Store(t.unique)
	if seq < s.max {
		t.reordered++
	} else {
		t.position += seq - s.max
		s.max = seq
	}
	if inWindow(now, t.measureStart, t.end) {
		t.consumedInWindow++
	}
	if inWindow(sched, t.measureStart, t.end) {
		recordMicros(t.sched, now.Sub(sched))
		recordMicros(t.actual, now.Sub(actual))
	}
	if t.atMostOnce {
		t.progress.Store(t.position)
	} else {
		t.progress.Store(t.unique)
	}
}

func (t *deliveryTracker) setExpected(expected []uint64) {
	t.mu.Lock()
	t.expected = append([]uint64(nil), expected...)
	t.mu.Unlock()
}

func (t *deliveryTracker) complete() bool {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.expected == nil {
		return false
	}
	for i, e := range t.expected {
		if t.streams[i].seen.next <= e {
			return false
		}
	}
	return true
}

type deliveryStats struct {
	missing, duplicates, reordered, consumedInWindow uint64
	expected                                         uint64 // summed over streams
}

func (t *deliveryTracker) snapshot() deliveryStats {
	t.mu.Lock()
	defer t.mu.Unlock()
	s := deliveryStats{duplicates: t.duplicates, reordered: t.reordered, consumedInWindow: t.consumedInWindow}
	for i, e := range t.expected {
		s.missing += t.streams[i].seen.missing(e)
		s.expected += e
	}
	return s
}

// mergeLatency adds this tracker's histograms into the run's.
func (t *deliveryTracker) mergeLatency(sched, actual *hdrhistogram.Histogram) {
	t.mu.Lock()
	defer t.mu.Unlock()
	sched.Merge(t.sched)
	actual.Merge(t.actual)
}

// deliver verifies one delivered payload and records it.
func (b *bench) deliver(t *deliveryTracker, topic string, payload []byte) error {
	now := time.Now()
	if topic != b.cfg.topic || len(payload) != b.cfg.size {
		return fmt.Errorf("unexpected delivery topic=%q bytes=%d", topic, len(payload))
	}
	stream := binary.BigEndian.Uint64(payload[:8])
	seq := binary.BigEndian.Uint64(payload[8:16])
	if stream >= uint64(len(b.published)) || seq == 0 || seq > b.published[stream].Load() {
		return fmt.Errorf("invalid message identity stream=%d sequence=%d", stream, seq)
	}
	sched, err := checkedInt64(binary.BigEndian.Uint64(payload[16:24]), "scheduled timestamp")
	if err != nil {
		return err
	}
	actual, err := checkedInt64(binary.BigEndian.Uint64(payload[24:32]), "send timestamp")
	if err != nil {
		return err
	}
	if b.cfg.randomBody {
		if t.expectedBody == nil {
			t.expectedBody = make([]byte, b.cfg.size-payloadHeader)
		}
		fillPayloadBody(t.expectedBody, stream, seq)
		if !bytes.Equal(payload[payloadHeader:], t.expectedBody) {
			return fmt.Errorf("invalid message body stream=%d sequence=%d", stream, seq)
		}
	}
	t.observe(int(stream), seq, time.Unix(0, sched), time.Unix(0, actual), now)
	return nil
}

// subscriber is one consumer of the topic: an MQTT session over TCP or
// WebSocket, or a StrangeQ SSE stream.
type subscriber struct {
	tracker  *deliveryTracker
	mqtt     *client       // MQTT subscribers
	sse      io.ReadCloser // SSE response body
	cancel   context.CancelFunc
	stopping atomic.Bool
	done     chan struct{}
	err      error // receive error, valid after done; nil when stopped by us
}

func (s *subscriber) finished() bool {
	select {
	case <-s.done:
		return true
	default:
		return false
	}
}

func (b *bench) openSubscriber(index int, suffix string) (*subscriber, error) {
	cfg := b.cfg
	s := &subscriber{done: make(chan struct{})}
	if cfg.subTransport == "sse" {
		ctx, cancel := context.WithCancel(context.Background())
		body, err := openSSE(ctx, cfg.subEndpoint, cfg.topic)
		if err != nil {
			cancel()
			return nil, err
		}
		s.sse, s.cancel = body, cancel
		return s, nil
	}
	c, err := dialClient(cfg.subTransport, cfg.subEndpoint, cfg.wsPath,
		fmt.Sprintf("mqtt-window-sub-%d-%s", index, suffix), 60)
	if err != nil {
		return nil, err
	}
	if err := subscribe(c, cfg.topic, byte(cfg.subQoS)); err != nil {
		_ = c.Close()
		return nil, err
	}
	s.mqtt = c
	return s, nil
}

func subscribe(c *client, topic string, qos byte) error {
	if err := c.conn.SetDeadline(time.Now().Add(dialTimeout)); err != nil {
		return err
	}
	if err := c.writePacket(&mqtt.SubscribePacket{
		PacketID: 1, Subscriptions: []mqtt.Subscription{{TopicFilter: topic, QoS: qos}},
	}); err != nil {
		return err
	}
	packet, err := c.read()
	if err != nil {
		return err
	}
	subAck, ok := packet.(*mqtt.SubAckPacket)
	if !ok || len(subAck.ReasonCodes) != 1 || subAck.ReasonCodes[0] != qos {
		return fmt.Errorf("SUBACK: %T %+v", packet, packet)
	}
	return c.conn.SetDeadline(time.Time{})
}

// receive runs until the subscriber fails or is stopped.
func (b *bench) receive(s *subscriber) {
	var err error
	if s.mqtt != nil {
		err = b.receiveMQTT(s)
	} else {
		err = readSSE(bufio.NewReaderSize(s.sse, 64<<10), func(data []byte) error {
			return b.deliverSSE(s.tracker, data)
		})
	}
	if !s.stopping.Load() {
		s.err = err
	}
	close(s.done)
}

func (b *bench) receiveMQTT(s *subscriber) error {
	for {
		packet, err := s.mqtt.read()
		if err != nil {
			return err
		}
		publish, ok := packet.(*mqtt.PublishPacket)
		if !ok || publish.QoS != byte(b.cfg.subQoS) {
			return fmt.Errorf("unexpected subscriber packet %T %+v", packet, packet)
		}
		if err := b.deliver(s.tracker, publish.Topic, publish.Payload); err != nil {
			return err
		}
		if publish.QoS == 1 {
			if err := s.mqtt.writePacket(&mqtt.PubAckPacket{PacketID: publish.PacketID}); err != nil {
				return err
			}
		}
	}
}

// stop ends the receive loop, then for MQTT sends DISCONNECT with Session
// Expiry Interval 0 so both brokers delete the session queue at once.
func (s *subscriber) stop() error {
	s.stopping.Store(true)
	if s.mqtt != nil {
		_ = s.mqtt.conn.SetReadDeadline(time.Now())
	} else {
		s.cancel()
	}
	<-s.done
	return s.close()
}

// close ends a subscriber whose receive loop is not running.
func (s *subscriber) close() error {
	if s.mqtt == nil {
		s.cancel()
		return s.sse.Close()
	}
	return errors.Join(endSession(s.mqtt), s.mqtt.Close())
}

// abandon drops the connection at once (stall): no DISCONNECT.
func (s *subscriber) abandon() {
	s.stopping.Store(true)
	if s.mqtt != nil {
		_ = s.mqtt.Close()
		return
	}
	s.cancel()
	_ = s.sse.Close()
}

func endSession(c *client) error {
	if err := c.conn.SetWriteDeadline(time.Now().Add(2 * time.Second)); err != nil {
		return err
	}
	zero := uint32(0)
	return c.writePacket(&mqtt.DisconnectPacket{
		ReasonCode: mqtt.ReasonSuccess, Properties: mqtt.Properties{SessionExpiryInterval: &zero},
	})
}

// openSSE subscribes with GET /subscribe?filter=<topic>. StrangeQ registers
// the subscription before it writes the response header, so a 200 means
// the stream is live.
func openSSE(ctx context.Context, endpoint, topic string) (io.ReadCloser, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet,
		"http://"+endpoint+"/subscribe?filter="+url.QueryEscape(topic), nil)
	if err != nil {
		return nil, err
	}
	setBasicAuth(req)
	req.Header.Set("Accept", "text/event-stream")
	resp, err := (&http.Client{Transport: &http.Transport{DisableCompression: true}}).Do(req)
	if err != nil {
		return nil, err
	}
	if resp.StatusCode != http.StatusOK {
		snippet, _ := io.ReadAll(io.LimitReader(resp.Body, 512))
		_ = resp.Body.Close()
		return nil, fmt.Errorf("SSE subscribe: %s %s", resp.Status, bytes.TrimSpace(snippet))
	}
	return resp.Body, nil
}

func setBasicAuth(req *http.Request) {
	username, password := os.Getenv("MQTT_BENCH_USERNAME"), os.Getenv("MQTT_BENCH_PASSWORD")
	if username != "" || password != "" {
		req.SetBasicAuth(username, password)
	}
}

// readSSE parses a text/event-stream (WHATWG HTML 9.2.6) and hands the data
// of every "message" event to handle.
func readSSE(r *bufio.Reader, handle func(data []byte) error) error {
	var data []byte
	event, hasData := "", false
	for {
		line, err := r.ReadBytes('\n')
		if err != nil {
			return err
		}
		line = bytes.TrimSuffix(bytes.TrimSuffix(line, []byte("\n")), []byte("\r"))
		if len(line) == 0 {
			if hasData && (event == "" || event == "message") {
				if err := handle(data); err != nil {
					return err
				}
			}
			data, event, hasData = data[:0], "", false
			continue
		}
		if line[0] == ':' {
			continue
		}
		field, value, _ := bytes.Cut(line, []byte(":"))
		value = bytes.TrimPrefix(value, []byte(" "))
		switch string(field) {
		case "event":
			event = string(value)
		case "data":
			if hasData {
				data = append(data, '\n')
			}
			data, hasData = append(data, value...), true
		}
	}
}

type sseMessage struct {
	Topic           string `json:"topic"`
	Payload         string `json:"payload"`
	PayloadEncoding string `json:"payload_encoding"`
}

// deliverSSE decodes the payload as StrangeQ encodes it: base64 when the
// bytes are not valid UTF-8, the string itself otherwise.
func (b *bench) deliverSSE(t *deliveryTracker, data []byte) error {
	var msg sseMessage
	if err := json.Unmarshal(data, &msg); err != nil {
		return fmt.Errorf("SSE data: %w", err)
	}
	var payload []byte
	switch msg.PayloadEncoding {
	case "base64":
		decoded, err := base64.StdEncoding.DecodeString(msg.Payload)
		if err != nil {
			return fmt.Errorf("SSE payload: %w", err)
		}
		payload = decoded
	case "utf8":
		payload = []byte(msg.Payload)
	default:
		return fmt.Errorf("SSE payload_encoding %q", msg.PayloadEncoding)
	}
	return b.deliver(t, msg.Topic, payload)
}
