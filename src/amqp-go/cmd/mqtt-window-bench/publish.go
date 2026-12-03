package main

import (
	"bytes"
	"encoding/base64"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"math/bits"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/maxpert/amqp-go/mqtt"
)

const lagPoll = 200 * time.Microsecond

// publishDueAt is the paced send time of a stream's sequence: the aggregate
// rate is spread evenly over the streams, interleaved.
func (b *bench) publishDueAt(stream, sequence uint64) (time.Time, error) {
	streams, rate := uint64(len(b.published)), uint64(b.cfg.rate)
	base := sequence - 1
	if base > (math.MaxUint64-stream)/streams {
		return time.Time{}, errors.New("publish schedule exceeds uint64 range")
	}
	ordinal := base*streams + stream
	hi, lo := bits.Mul64(ordinal, uint64(time.Second))
	if hi >= rate {
		return time.Time{}, errors.New("publish schedule exceeds duration range")
	}
	nanoseconds, _ := bits.Div64(hi, lo, rate)
	if nanoseconds > math.MaxInt64 {
		return time.Time{}, errors.New("publish schedule exceeds duration range")
	}
	return b.begin.Add(time.Duration(nanoseconds)), nil
}

// waitDue sleeps until the sequence is due; false when it falls at or after
// the window end.
func (b *bench) waitDue(stream, sequence uint64) (bool, error) {
	due, err := b.publishDueAt(stream, sequence)
	if err != nil || !due.Before(b.end) {
		return false, err
	}
	if delay := time.Until(due); delay > 0 {
		time.Sleep(delay)
	}
	return true, nil
}

// dueCount is how many messages from sequence on are due at now (at least
// one, at most limit): with -rate only due messages are batched, so a slow
// acknowledgement never turns into a burst of future messages.
func (b *bench) dueCount(stream, sequence uint64, limit int, now time.Time) (int, error) {
	if b.cfg.rate == 0 {
		return limit, nil
	}
	count := 1
	for count < limit {
		due, err := b.publishDueAt(stream, sequence+uint64(count))
		if err != nil {
			return 0, err
		}
		if due.After(now) || !due.Before(b.end) {
			break
		}
		count++
	}
	return count, nil
}

// stamp writes the 32-byte header: stream, sequence, scheduled and actual
// send time (Unix ns). Scheduled is the pacer's due time under -rate, else
// the actual send time. It also counts the message as published.
func (b *bench) stamp(payload []byte, stream, sequence uint64) error {
	actual := time.Now()
	scheduled := actual
	if b.cfg.rate > 0 {
		due, err := b.publishDueAt(stream, sequence)
		if err != nil {
			return err
		}
		scheduled = due
	}
	binary.BigEndian.PutUint64(payload[:8], stream)
	binary.BigEndian.PutUint64(payload[8:16], sequence)
	if b.cfg.randomBody {
		copy(payload[payloadHeader:], b.payloadBody(stream, sequence))
	}
	binary.BigEndian.PutUint64(payload[16:24], uint64(scheduled.UnixNano()))
	binary.BigEndian.PutUint64(payload[24:32], uint64(actual.UnixNano()))
	b.published[stream].Store(sequence)
	b.sent.Add(1)
	if inWindow(actual, b.measureStart, b.end) {
		b.sentInWindow.Add(1)
	}
	return nil
}

func (b *bench) confirm(now time.Time) {
	b.confirmed.Add(1)
	if inWindow(now, b.measureStart, b.end) {
		b.confirmedInWindow.Add(1)
	}
}

// awaitLag pauses while acked - received exceeds -max-lag.
func (b *bench) awaitLag() {
	if b.cfg.maxLag == 0 {
		return
	}
	for b.lag() > int64(b.cfg.maxLag) && time.Now().Before(b.end) {
		time.Sleep(lagPoll)
	}
}

// publisher is one paced stream of sequences 1, 2, ...; acked is the
// contiguous confirmed prefix the subscribers must receive.
type publisher interface {
	run() error
	ackedPrefix() uint64
}

// mqttPublisher keeps up to -window QoS 1 PUBLISHes in flight. PUBACKs may
// arrive in any order (MQTT 5 4.6 orders the client, not the server); a
// PUBACK for a packet id that is not outstanding is an error.
type mqttPublisher struct {
	b           *bench
	c           *client
	stream      uint64
	mu          sync.Mutex
	outstanding map[uint16]uint64 // packet id -> sequence
	free        []uint16
	acked       seqSet
	freed       chan struct{}
	readDone    chan struct{}
	readErr     error
	stopping    atomic.Bool
}

func newMQTTPublisher(b *bench, c *client, stream uint64) *mqttPublisher {
	p := &mqttPublisher{
		b: b, c: c, stream: stream, outstanding: make(map[uint16]uint64, b.cfg.window),
		acked: newSeqSet(), freed: make(chan struct{}, 1), readDone: make(chan struct{}),
	}
	for id := b.cfg.window; id >= 1; id-- {
		p.free = append(p.free, uint16(id))
	}
	return p
}

func (p *mqttPublisher) ackedPrefix() uint64 {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.acked.next - 1
}

func (p *mqttPublisher) handleAck(packet mqtt.Packet, now time.Time) error {
	ack, ok := packet.(*mqtt.PubAckPacket)
	if !ok {
		return fmt.Errorf("publisher got %T, want PUBACK", packet)
	}
	if ack.ReasonCode >= 0x80 {
		p.b.nacked.Add(1)
		return fmt.Errorf("PUBACK id=%d reason=%#x", ack.PacketID, ack.ReasonCode)
	}
	p.mu.Lock()
	sequence, ok := p.outstanding[ack.PacketID]
	if !ok {
		p.mu.Unlock()
		return fmt.Errorf("PUBACK for packet id %d, which is not outstanding", ack.PacketID)
	}
	delete(p.outstanding, ack.PacketID)
	p.free = append(p.free, ack.PacketID)
	p.acked.add(sequence)
	p.mu.Unlock()
	p.b.confirm(now)
	select {
	case p.freed <- struct{}{}:
	default:
	}
	return nil
}

func (p *mqttPublisher) readAcks() {
	defer close(p.readDone)
	for {
		packet, err := p.c.read()
		if err == nil {
			err = p.handleAck(packet, time.Now())
		}
		if err != nil {
			if !p.stopping.Load() {
				p.readErr = err
			}
			return
		}
	}
}

// waitFree blocks until at least one packet id is free.
func (p *mqttPublisher) waitFree() (int, error) {
	for {
		p.mu.Lock()
		n := len(p.free)
		p.mu.Unlock()
		if n > 0 {
			return n, nil
		}
		select {
		case <-p.freed:
		case <-p.readDone:
			return 0, p.ackReaderError()
		}
	}
}

func (p *mqttPublisher) ackReaderError() error {
	if p.readErr != nil {
		return p.readErr
	}
	return errors.New("PUBACK reader stopped")
}

// appendBatch stamps count messages from sequence on and appends their
// PUBLISH packets, each under a free packet id.
func (p *mqttPublisher) appendBatch(wire, payload []byte, sequence uint64, count int) ([]byte, error) {
	for i := range count {
		seq := sequence + uint64(i)
		p.mu.Lock()
		id := p.free[len(p.free)-1]
		p.free = p.free[:len(p.free)-1]
		p.outstanding[id] = seq
		p.mu.Unlock()
		if err := p.b.stamp(payload, p.stream, seq); err != nil {
			return wire, err
		}
		var err error
		wire, err = p.c.appendPacket(wire, &mqtt.PublishPacket{
			Topic: p.b.cfg.topic, QoS: 1, PacketID: id, Payload: payload,
		})
		if err != nil {
			return wire, err
		}
	}
	return wire, nil
}

func (p *mqttPublisher) run() error {
	go p.readAcks()
	err := p.publish()
	if err == nil {
		err = p.awaitOutstanding()
	}
	p.stopping.Store(true)
	_ = p.c.conn.SetReadDeadline(time.Now())
	<-p.readDone
	return err
}

func (p *mqttPublisher) publish() error {
	b := p.b
	payload := make([]byte, b.cfg.size)
	wire := make([]byte, 0, b.cfg.window*(b.cfg.size+64))
	sequence := uint64(1)
	for time.Now().Before(b.end) {
		b.awaitLag()
		free, err := p.waitFree()
		if err != nil {
			return err
		}
		if b.cfg.rate > 0 {
			if due, err := b.waitDue(p.stream, sequence); !due {
				return err
			}
		} else if !time.Now().Before(b.end) {
			return nil
		}
		count, err := b.dueCount(p.stream, sequence, free, time.Now())
		if err != nil {
			return err
		}
		if wire, err = p.appendBatch(wire[:0], payload, sequence, count); err != nil {
			return err
		}
		if err := p.c.flush(wire); err != nil {
			return err
		}
		sequence += uint64(count)
	}
	return nil
}

func (p *mqttPublisher) awaitOutstanding() error {
	for {
		p.mu.Lock()
		n := len(p.outstanding)
		p.mu.Unlock()
		if n == 0 {
			return nil
		}
		select {
		case <-p.freed:
		case <-p.readDone:
			return p.ackReaderError()
		}
	}
}

// httpPublisher is one keep-alive HTTP connection publishing one paced
// stream; -window of them per -publishers.
type httpPublisher struct {
	b      *bench
	client *http.Client
	stream uint64
	acked  atomic.Uint64
	url    string
	api    string
}

func newHTTPPublisher(b *bench, stream uint64) *httpPublisher {
	path := "/publish"
	if b.cfg.httpAPI == "rabbitmq-mgmt" {
		path = "/api/exchanges/%2F/amq.topic/publish"
	}
	return &httpPublisher{
		b: b, stream: stream, api: b.cfg.httpAPI, url: "http://" + b.cfg.pubEndpoint + path,
		client: &http.Client{
			Timeout: b.cfg.drainTimeout + 10*time.Second,
			Transport: &http.Transport{
				MaxConnsPerHost: 1, MaxIdleConnsPerHost: 1, DisableCompression: true,
			},
		},
	}
}

func (h *httpPublisher) ackedPrefix() uint64 { return h.acked.Load() }

// mqttToAMQP is RabbitMQ's MQTT topic to AMQP routing key mapping: '/' and
// '.' swap.
func mqttToAMQP(topic string) string {
	return strings.Map(func(r rune) rune {
		switch r {
		case '/':
			return '.'
		case '.':
			return '/'
		}
		return r
	}, topic)
}

type strangeqPublish struct {
	Topic           string `json:"topic"`
	Payload         string `json:"payload"`
	PayloadEncoding string `json:"payload_encoding"`
	QoS             int    `json:"qos"`
}

type rabbitPublish struct {
	RoutingKey      string         `json:"routing_key"`
	Payload         string         `json:"payload"`
	PayloadEncoding string         `json:"payload_encoding"`
	Properties      map[string]int `json:"properties"`
}

func (h *httpPublisher) body(payload []byte) ([]byte, error) {
	encoded := base64.StdEncoding.EncodeToString(payload)
	if h.api == "rabbitmq-mgmt" {
		return json.Marshal(rabbitPublish{
			RoutingKey: mqttToAMQP(h.b.cfg.topic), Payload: encoded, PayloadEncoding: "base64",
			Properties: map[string]int{"delivery_mode": 2},
		})
	}
	return json.Marshal(strangeqPublish{
		Topic: h.b.cfg.topic, Payload: encoded, PayloadEncoding: "base64", QoS: 1,
	})
}

// post publishes one message. StrangeQ acknowledges with any 2xx; the
// RabbitMQ management API with 200 and {"routed": true} (it publishes with
// confirms and mandatory; routed:false means no queue took the message).
func (h *httpPublisher) post(body []byte) error {
	req, err := http.NewRequestWithContext(h.b.abort, http.MethodPost, h.url, bytes.NewReader(body))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	setBasicAuth(req)
	resp, err := h.client.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	reply, err := io.ReadAll(io.LimitReader(resp.Body, 64<<10))
	if err != nil {
		return err
	}
	if h.api == "rabbitmq-mgmt" {
		var routed struct {
			Routed *bool `json:"routed"`
		}
		if resp.StatusCode != http.StatusOK || json.Unmarshal(reply, &routed) != nil || routed.Routed == nil {
			h.b.nacked.Add(1)
			return fmt.Errorf("HTTP publish: %s %s", resp.Status, bytes.TrimSpace(reply))
		}
		if !*routed.Routed {
			h.b.nacked.Add(1)
			return errors.New(`HTTP publish: routed:false (no queue bound for the routing key)`)
		}
		return nil
	}
	if resp.StatusCode/100 != 2 {
		h.b.nacked.Add(1)
		return fmt.Errorf("HTTP publish: %s %s", resp.Status, bytes.TrimSpace(reply))
	}
	return nil
}

func (h *httpPublisher) run() error {
	defer h.client.CloseIdleConnections()
	b := h.b
	payload := make([]byte, b.cfg.size)
	for sequence := uint64(1); time.Now().Before(b.end); sequence++ {
		b.awaitLag()
		if b.cfg.rate > 0 {
			if due, err := b.waitDue(h.stream, sequence); !due {
				return err
			}
		} else if !time.Now().Before(b.end) {
			return nil
		}
		if err := b.stamp(payload, h.stream, sequence); err != nil {
			return err
		}
		body, err := h.body(payload)
		if err != nil {
			return err
		}
		if err := h.post(body); err != nil {
			return err
		}
		h.acked.Store(sequence)
		b.confirm(time.Now())
	}
	return nil
}
