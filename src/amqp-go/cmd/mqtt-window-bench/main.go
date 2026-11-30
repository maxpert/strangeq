// mqtt-window-bench measures MQTT 5 QoS 1 with a fixed publisher pipeline.
// It intentionally uses the repository codec rather than a client library so
// PUBACK ordering and the exact in-flight window are part of the workload.
package main

import (
	"bufio"
	"bytes"
	"encoding/binary"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"math/rand/v2"
	"net"
	"os"
	"sort"
	"sync"
	"time"

	"github.com/maxpert/amqp-go/mqtt"
)

const (
	protocol       = mqtt.ProtocolMQTT50
	payloadBytes   = 1024
	payloadHeader  = 24
	maxPacketBytes = 16 << 20
)

type config struct {
	endpoint, topic                string
	duration, warmup, drainTimeout time.Duration
	publishers, window, rate       int
	randomBody                     bool
}

type result struct {
	Publishers         int     `json:"publishers"`
	Window             int     `json:"window"`
	OfferedRate        int     `json:"offered_rate"`
	MessageBytes       int     `json:"message_bytes"`
	RandomBody         bool    `json:"random_body,omitempty"`
	MeasurementSeconds float64 `json:"measurement_seconds"`
	ConfirmedInWindow  uint64  `json:"confirmed_in_window"`
	ConfirmedRate      float64 `json:"confirmed_rate"`
	DeliveredInWindow  uint64  `json:"delivered_in_window"`
	DeliveredRate      float64 `json:"delivered_rate"`
	Acknowledged       uint64  `json:"acknowledged_total"`
	Received           uint64  `json:"received_total"`
	ReceivedUnique     uint64  `json:"received_unique"`
	Missing            uint64  `json:"missing"`
	Duplicates         uint64  `json:"duplicates"`
	Reordered          uint64  `json:"reordered"`
	Drained            bool    `json:"drained"`
	WorkSeconds        float64 `json:"work_seconds"`
	DrainSeconds       float64 `json:"drain_seconds"`
	ElapsedSeconds     float64 `json:"work_and_drain_seconds"`
	EndToEndRate       float64 `json:"end_to_end_rate"`
	P99Milliseconds    float64 `json:"p99_ms"`
}

type client struct {
	net.Conn
	reader         *bufio.Reader
	receiveMaximum uint16
}

func dialClient(endpoint, id string, expiry uint32) (*client, error) {
	conn, err := net.DialTimeout("tcp", endpoint, 8*time.Second)
	if err != nil {
		return nil, err
	}
	c := &client{Conn: conn, reader: bufio.NewReader(conn), receiveMaximum: ^uint16(0)}
	if err := conn.SetDeadline(time.Now().Add(8 * time.Second)); err != nil {
		_ = conn.Close()
		return nil, err
	}
	username, password := os.Getenv("MQTT_BENCH_USERNAME"), os.Getenv("MQTT_BENCH_PASSWORD")
	p := &mqtt.ConnectPacket{
		ProtocolName: "MQTT", ProtocolLevel: protocol, CleanStart: true,
		ClientID: id, KeepAlive: 60, Properties: mqtt.Properties{SessionExpiryInterval: &expiry},
		UsernameFlag: username != "" || password != "", Username: username,
		PasswordFlag: password != "", Password: []byte(password),
	}
	if err := mqtt.WritePacket(conn, p, protocol); err != nil {
		_ = conn.Close()
		return nil, err
	}
	reply, err := c.read()
	if err != nil {
		_ = conn.Close()
		return nil, err
	}
	ack, ok := reply.(*mqtt.ConnAckPacket)
	if !ok || ack.ReasonCode != mqtt.ReasonSuccess {
		_ = conn.Close()
		return nil, fmt.Errorf("CONNACK: %T reason %#x", reply, reasonCode(reply))
	}
	if ack.Properties.ReceiveMaximum != nil {
		c.receiveMaximum = *ack.Properties.ReceiveMaximum
	}
	if err := conn.SetDeadline(time.Time{}); err != nil {
		_ = conn.Close()
		return nil, err
	}
	return c, nil
}

func reasonCode(p mqtt.Packet) byte {
	switch p := p.(type) {
	case *mqtt.ConnAckPacket:
		return p.ReasonCode
	case *mqtt.PubAckPacket:
		return p.ReasonCode
	default:
		return 0xff
	}
}

func (c *client) read() (mqtt.Packet, error) {
	return mqtt.ReadPacket(c.reader, protocol, maxPacketBytes)
}

func writeAll(w io.Writer, data []byte) error {
	for len(data) > 0 {
		n, err := w.Write(data)
		if err != nil {
			return err
		}
		if n == 0 {
			return io.ErrShortWrite
		}
		data = data[n:]
	}
	return nil
}

type deliveryTracker struct {
	mu                           sync.Mutex
	seen                         []map[uint64]struct{}
	next, expected               []uint64
	received, unique, duplicates uint64
	reordered, deliveredInWindow uint64
	latencies                    []time.Duration
	done                         chan struct{}
	doneOnce                     sync.Once
}

func newDeliveryTracker(publishers int) *deliveryTracker {
	t := &deliveryTracker{
		seen: make([]map[uint64]struct{}, publishers), next: make([]uint64, publishers),
		done: make(chan struct{}),
	}
	for i := range t.seen {
		t.seen[i] = make(map[uint64]struct{})
		t.next[i] = 1
	}
	return t
}

func (t *deliveryTracker) observe(publisher int, sequence uint64, latency time.Duration, inWindow bool) bool {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.received++
	if _, exists := t.seen[publisher][sequence]; sequence < t.next[publisher] || exists {
		t.duplicates++
		return t.completeLocked()
	}
	if inWindow {
		t.deliveredInWindow++
		t.latencies = append(t.latencies, latency)
	}
	t.unique++
	if sequence != t.next[publisher] {
		t.seen[publisher][sequence] = struct{}{}
		t.reordered++
	} else {
		t.next[publisher]++
		for {
			if _, exists := t.seen[publisher][t.next[publisher]]; !exists {
				break
			}
			delete(t.seen[publisher], t.next[publisher])
			t.next[publisher]++
		}
	}
	return t.completeLocked()
}

func (t *deliveryTracker) setExpected(expected []uint64) {
	t.mu.Lock()
	t.expected = append([]uint64(nil), expected...)
	t.completeLocked()
	t.mu.Unlock()
}

func (t *deliveryTracker) completeLocked() bool {
	if t.expected == nil {
		return false
	}
	for i, expected := range t.expected {
		if t.next[i] <= expected {
			return false
		}
	}
	t.doneOnce.Do(func() { close(t.done) })
	return true
}

type deliveryStats struct {
	received, unique, missing, duplicates, reordered, inWindow uint64
	p99                                                        time.Duration
}

func (t *deliveryTracker) snapshot() deliveryStats {
	t.mu.Lock()
	defer t.mu.Unlock()
	s := deliveryStats{
		received: t.received, unique: t.unique, duplicates: t.duplicates,
		reordered: t.reordered, inWindow: t.deliveredInWindow,
	}
	for publisher, expected := range t.expected {
		if t.next[publisher] > expected {
			continue
		}
		missing := expected - t.next[publisher] + 1
		for sequence := range t.seen[publisher] {
			if sequence <= expected {
				missing--
			}
		}
		s.missing += missing
	}
	if len(t.latencies) > 0 {
		latencies := append([]time.Duration(nil), t.latencies...)
		sort.Slice(latencies, func(i, j int) bool { return latencies[i] < latencies[j] })
		index := (len(latencies)*99+99)/100 - 1 // nearest-rank percentile
		s.p99 = latencies[index]
	}
	return s
}

func fillPayloadBody(body []byte, publisher, sequence uint64) {
	var seed [32]byte
	binary.LittleEndian.PutUint64(seed[:8], publisher)
	binary.LittleEndian.PutUint64(seed[8:16], sequence)
	_, _ = rand.NewChaCha8(seed).Read(body)
}

func receiveLoop(sub *client, cfg config, measureStart, measureEnd time.Time, tracker *deliveryTracker) error {
	var expectedBody [payloadBytes - payloadHeader]byte
	for {
		packet, err := sub.read()
		if err != nil {
			return err
		}
		publish, ok := packet.(*mqtt.PublishPacket)
		if !ok || publish.Topic != cfg.topic || publish.QoS != 1 || len(publish.Payload) != payloadBytes {
			return fmt.Errorf("unexpected subscriber packet %T", packet)
		}
		publisher := binary.BigEndian.Uint64(publish.Payload[:8])
		sequence := binary.BigEndian.Uint64(publish.Payload[8:16])
		sent := int64(binary.BigEndian.Uint64(publish.Payload[16:24]))
		if publisher >= uint64(cfg.publishers) || sequence == 0 {
			return fmt.Errorf("invalid message identity publisher=%d sequence=%d", publisher, sequence)
		}
		if cfg.randomBody {
			fillPayloadBody(expectedBody[:], publisher, sequence)
			if !bytes.Equal(publish.Payload[payloadHeader:], expectedBody[:]) {
				return fmt.Errorf("invalid message body publisher=%d sequence=%d", publisher, sequence)
			}
		}
		now := time.Now()
		if err := mqtt.WritePacket(sub, &mqtt.PubAckPacket{PacketID: publish.PacketID}, protocol); err != nil {
			return err
		}
		if tracker.observe(int(publisher), sequence, now.Sub(time.Unix(0, sent)), !now.Before(measureStart) && now.Before(measureEnd)) {
			return nil
		}
	}
}

type publisherResult struct {
	acked, confirmed uint64
	err              error
}

func publishLoop(c *client, cfg config, publisher int, topic string, begin, measureStart, end time.Time) publisherResult {
	var out publisherResult
	payload := make([]byte, payloadBytes)
	binary.BigEndian.PutUint64(payload[:8], uint64(publisher))
	wire := make([]byte, 0, cfg.window*(payloadBytes+64))
	dueAt := func(sequence uint64) time.Time {
		ordinal := (sequence-1)*uint64(cfg.publishers) + uint64(publisher)
		return begin.Add(time.Duration(ordinal * uint64(time.Second) / uint64(cfg.rate)))
	}
	for time.Now().Before(end) {
		if cfg.rate > 0 {
			due := dueAt(out.acked + 1)
			if !due.Before(end) {
				break
			}
			if delay := time.Until(due); delay > 0 {
				time.Sleep(delay)
			}
		}
		wire = wire[:0]
		batch := 0
		for batch < cfg.window {
			sequence := out.acked + uint64(batch) + 1
			if cfg.rate > 0 && !dueAt(sequence).Before(end) {
				break
			}
			binary.BigEndian.PutUint64(payload[8:16], sequence)
			if cfg.randomBody {
				fillPayloadBody(payload[payloadHeader:], uint64(publisher), sequence)
			}
			binary.BigEndian.PutUint64(payload[16:24], uint64(time.Now().UnixNano()))
			frame, err := mqtt.EncodePacket(&mqtt.PublishPacket{
				Topic: topic, QoS: 1, PacketID: uint16(batch + 1), Payload: payload,
			}, protocol)
			if err != nil {
				out.err = err
				return out
			}
			wire = append(wire, frame...)
			batch++
		}
		if batch == 0 {
			break
		}
		if err := writeAll(c, wire); err != nil {
			out.err = err
			return out
		}
		for slot := 1; slot <= batch; slot++ {
			packet, err := c.read()
			if err != nil {
				out.err = err
				return out
			}
			ack, ok := packet.(*mqtt.PubAckPacket)
			if !ok || ack.PacketID != uint16(slot) || ack.ReasonCode >= 0x80 {
				out.err = fmt.Errorf("PUBACK %d: got %T id=%d reason=%#x", slot, packet, packetID(packet), reasonCode(packet))
				return out
			}
			out.acked++
			now := time.Now()
			if !now.Before(measureStart) && now.Before(end) {
				out.confirmed++
			}
		}
	}
	return out
}

func packetID(p mqtt.Packet) uint16 {
	if ack, ok := p.(*mqtt.PubAckPacket); ok {
		return ack.PacketID
	}
	return 0
}

func run(cfg config) (result, error) {
	if cfg.publishers < 1 || cfg.publishers > 64 || cfg.window < 1 || cfg.window > 256 || cfg.rate < 0 {
		return result{}, errors.New("publishers must be 1..64, window 1..256, and rate >= 0")
	}
	if cfg.duration <= 0 || cfg.warmup < 0 || cfg.drainTimeout <= 0 {
		return result{}, errors.New("duration and drain-timeout must be positive; warmup cannot be negative")
	}
	suffix := fmt.Sprint(time.Now().UnixNano())
	if cfg.topic == "" {
		cfg.topic = "strangeq-bench/window/" + suffix
	}

	sub, err := dialClient(cfg.endpoint, "mqtt-window-sub-"+suffix, 60)
	if err != nil {
		return result{}, fmt.Errorf("connect subscriber: %w", err)
	}
	defer sub.Close()
	if err := sub.SetDeadline(time.Now().Add(8 * time.Second)); err != nil {
		return result{}, err
	}
	if err := mqtt.WritePacket(sub, &mqtt.SubscribePacket{
		PacketID: 1, Subscriptions: []mqtt.Subscription{{TopicFilter: cfg.topic, QoS: 1}},
	}, protocol); err != nil {
		return result{}, err
	}
	packet, err := sub.read()
	if err != nil {
		return result{}, err
	}
	subAck, ok := packet.(*mqtt.SubAckPacket)
	if !ok || len(subAck.ReasonCodes) != 1 || subAck.ReasonCodes[0] != mqtt.ReasonGrantedQoS1 {
		return result{}, fmt.Errorf("SUBACK: %T %+v", packet, packet)
	}
	if err := sub.SetDeadline(time.Time{}); err != nil {
		return result{}, err
	}

	publishers := make([]*client, cfg.publishers)
	defer func() {
		for _, c := range publishers {
			if c != nil {
				_ = c.Close()
			}
		}
	}()
	for i := range publishers {
		publishers[i], err = dialClient(cfg.endpoint, fmt.Sprintf("mqtt-window-pub-%d-%s", i, suffix), 0)
		if err != nil {
			return result{}, fmt.Errorf("connect publisher %d: %w", i, err)
		}
		if cfg.window > int(publishers[i].receiveMaximum) {
			return result{}, fmt.Errorf("publisher %d: broker Receive Maximum %d is below requested window %d", i, publishers[i].receiveMaximum, cfg.window)
		}
	}

	begin := time.Now()
	measureStart, end := begin.Add(cfg.warmup), begin.Add(cfg.warmup+cfg.duration)
	ioDeadline := end.Add(cfg.drainTimeout + 10*time.Second)
	for _, c := range publishers {
		if err := c.SetDeadline(ioDeadline); err != nil {
			return result{}, err
		}
	}
	tracker := newDeliveryTracker(cfg.publishers)
	receiverDone := make(chan error, 1)
	go func() { receiverDone <- receiveLoop(sub, cfg, measureStart, end, tracker) }()

	pubResults := make([]publisherResult, cfg.publishers)
	var wg sync.WaitGroup
	for i, c := range publishers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			pubResults[i] = publishLoop(c, cfg, i, cfg.topic, begin, measureStart, end)
		}()
	}
	wg.Wait()
	workEnd := time.Now()
	expected := make([]uint64, cfg.publishers)
	var acknowledged, confirmed uint64
	for i, p := range pubResults {
		if p.err != nil {
			_ = sub.Close()
			return result{}, fmt.Errorf("publisher %d: %w", i, p.err)
		}
		expected[i] = p.acked
		acknowledged += p.acked
		confirmed += p.confirmed
	}
	tracker.setExpected(expected)

	drained := false
	var receiverErr error
	receiverJoined := false
	timer := time.NewTimer(cfg.drainTimeout)
	select {
	case <-tracker.done:
		drained = true
	case receiverErr = <-receiverDone:
		receiverJoined = true
		if receiverErr == nil {
			drained = true
		}
	case <-timer.C:
	}
	if !timer.Stop() {
		select {
		case <-timer.C:
		default:
		}
	}
	_ = sub.Close()
	if !receiverJoined {
		receiverErr = <-receiverDone
	}
	finished := time.Now()
	if receiverErr != nil && !drained && !errors.Is(receiverErr, net.ErrClosed) && !errors.Is(receiverErr, io.EOF) {
		return result{}, fmt.Errorf("subscriber: %w", receiverErr)
	}

	stats := tracker.snapshot()
	elapsed := finished.Sub(begin).Seconds()
	out := result{
		Publishers: cfg.publishers, Window: cfg.window, OfferedRate: cfg.rate,
		MessageBytes: payloadBytes, RandomBody: cfg.randomBody, MeasurementSeconds: cfg.duration.Seconds(),
		ConfirmedInWindow: confirmed, ConfirmedRate: float64(confirmed) / cfg.duration.Seconds(),
		DeliveredInWindow: stats.inWindow, DeliveredRate: float64(stats.inWindow) / cfg.duration.Seconds(),
		Acknowledged: acknowledged, Received: stats.received, ReceivedUnique: stats.unique,
		Missing: stats.missing, Duplicates: stats.duplicates, Reordered: stats.reordered,
		Drained: drained, WorkSeconds: workEnd.Sub(begin).Seconds(),
		DrainSeconds: finished.Sub(workEnd).Seconds(), ElapsedSeconds: elapsed,
		P99Milliseconds: float64(stats.p99) / float64(time.Millisecond),
	}
	if elapsed > 0 {
		out.EndToEndRate = float64(stats.unique) / elapsed
	}
	return out, nil
}

func main() {
	cfg := config{}
	flag.Usage = func() {
		fmt.Fprintf(flag.CommandLine.Output(), "Usage: %s [flags]\n", os.Args[0])
		fmt.Fprintln(flag.CommandLine.Output(), "MQTT 5 QoS 1, one persistent subscriber, ordered publisher windows, 1 KiB messages.")
		fmt.Fprintln(flag.CommandLine.Output(), "Credentials: MQTT_BENCH_USERNAME and MQTT_BENCH_PASSWORD.")
		flag.PrintDefaults()
	}
	flag.StringVar(&cfg.endpoint, "endpoint", "127.0.0.1:1883", "MQTT TCP endpoint")
	flag.StringVar(&cfg.topic, "topic", "", "topic (default: unique per run)")
	flag.DurationVar(&cfg.duration, "duration", 5*time.Second, "measurement duration")
	flag.DurationVar(&cfg.warmup, "warmup", 2*time.Second, "warmup duration")
	flag.DurationVar(&cfg.drainTimeout, "drain-timeout", 25*time.Second, "maximum subscriber drain time")
	flag.IntVar(&cfg.publishers, "publishers", 1, "publisher connections")
	flag.IntVar(&cfg.window, "window", 16, "ordered PUBACK pipeline per publisher")
	flag.IntVar(&cfg.rate, "rate", 0, "maximum aggregate offered messages/second (0 is unlimited)")
	flag.BoolVar(&cfg.randomBody, "random-body", false, "generate and verify a reproducible pseudorandom body for each message")
	flag.Parse()

	out, err := run(cfg)
	if err != nil {
		fmt.Fprintln(os.Stderr, "mqtt-window-bench:", err)
		os.Exit(1)
	}
	if err := json.NewEncoder(os.Stdout).Encode(out); err != nil {
		fmt.Fprintln(os.Stderr, "mqtt-window-bench:", err)
		os.Exit(1)
	}
	if !out.Drained || out.Acknowledged == 0 || out.ReceivedUnique != out.Acknowledged ||
		out.Missing != 0 || out.Duplicates != 0 || out.Reordered != 0 {
		fmt.Fprintln(os.Stderr, "mqtt-window-bench: delivery verification failed")
		os.Exit(1)
	}
}
