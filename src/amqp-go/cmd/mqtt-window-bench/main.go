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
	"math"
	"math/bits"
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
	payloadHeader  = 24
	maxPacketBytes = 16 << 20
	// maxPayloadBytes keeps a PUBLISH well inside the subscriber's packet limit.
	maxPayloadBytes = 1 << 20
)

type config struct {
	endpoint, topic                string
	duration, warmup, drainTimeout time.Duration
	publishers, window, rate, size int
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
	P50Milliseconds    float64 `json:"p50_ms"`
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
	p50, p99                                                   time.Duration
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
		s.p50 = nearestRank(latencies, 50)
		s.p99 = nearestRank(latencies, 99)
	}
	return s
}

// nearestRank is the pct-th percentile of a non-empty ascending slice: the
// smallest sample with at least pct% of the samples at or below it.
func nearestRank(sorted []time.Duration, pct int) time.Duration {
	return sorted[(len(sorted)*pct+99)/100-1]
}

func fillPayloadBody(body []byte, publisher, sequence uint64) {
	var seed [32]byte
	binary.LittleEndian.PutUint64(seed[:8], publisher)
	binary.LittleEndian.PutUint64(seed[8:16], sequence)
	_, _ = rand.NewChaCha8(seed).Read(body)
}

type benchmarkNumbers struct {
	publishers uint64
	rate       uint64
}

func validateConfig(cfg *config) (benchmarkNumbers, error) {
	if cfg.publishers < 1 || cfg.publishers > 64 || cfg.window < 1 || cfg.window > 256 || cfg.rate < 0 {
		return benchmarkNumbers{}, errors.New("publishers must be 1..64, window 1..256, and rate >= 0")
	}
	if cfg.duration <= 0 || cfg.warmup < 0 || cfg.drainTimeout <= 0 {
		return benchmarkNumbers{}, errors.New("duration and drain-timeout must be positive; warmup cannot be negative")
	}
	if cfg.size < payloadHeader || cfg.size > maxPayloadBytes {
		return benchmarkNumbers{}, fmt.Errorf("size must be %d..%d bytes", payloadHeader, maxPayloadBytes)
	}
	return benchmarkNumbers{publishers: uint64(cfg.publishers), rate: uint64(cfg.rate)}, nil
}

func checkedInt64(value uint64, field string) (int64, error) {
	if value > math.MaxInt64 {
		return 0, fmt.Errorf("%s exceeds signed 64-bit range: %d", field, value)
	}
	return int64(value), nil
}

func checkedInt(value uint64, field string) (int, error) {
	if value > math.MaxInt {
		return 0, fmt.Errorf("%s exceeds int range: %d", field, value)
	}
	return int(value), nil
}

func receiveLoop(
	sub *client,
	cfg *config,
	numbers benchmarkNumbers,
	measureStart, measureEnd time.Time,
	tracker *deliveryTracker,
) error {
	expectedBody := make([]byte, cfg.size-payloadHeader)
	for {
		packet, err := sub.read()
		if err != nil {
			return err
		}
		publish, publisher, sequence, sent, err := decodeDelivery(packet, cfg, numbers)
		if err != nil {
			return err
		}
		if cfg.randomBody {
			fillPayloadBody(expectedBody, publisher, sequence)
			if !bytes.Equal(publish.Payload[payloadHeader:], expectedBody) {
				return fmt.Errorf("invalid message body publisher=%d sequence=%d", publisher, sequence)
			}
		}
		now := time.Now()
		if err := mqtt.WritePacket(sub, &mqtt.PubAckPacket{PacketID: publish.PacketID}, protocol); err != nil {
			return err
		}
		publisherIndex, err := checkedInt(publisher, "publisher")
		if err != nil {
			return err
		}
		inWindow := !now.Before(measureStart) && now.Before(measureEnd)
		if tracker.observe(publisherIndex, sequence, now.Sub(time.Unix(0, sent)), inWindow) {
			return nil
		}
	}
}

func decodeDelivery(
	packet mqtt.Packet,
	cfg *config,
	numbers benchmarkNumbers,
) (publish *mqtt.PublishPacket, publisher, sequence uint64, sent int64, err error) {
	publish, ok := packet.(*mqtt.PublishPacket)
	if !ok || publish.Topic != cfg.topic || publish.QoS != 1 || len(publish.Payload) != cfg.size {
		return nil, 0, 0, 0, fmt.Errorf("unexpected subscriber packet %T", packet)
	}
	publisher = binary.BigEndian.Uint64(publish.Payload[:8])
	sequence = binary.BigEndian.Uint64(publish.Payload[8:16])
	if publisher >= numbers.publishers || sequence == 0 {
		return nil, 0, 0, 0, fmt.Errorf(
			"invalid message identity publisher=%d sequence=%d", publisher, sequence)
	}
	sent, err = checkedInt64(binary.BigEndian.Uint64(publish.Payload[16:24]), "publish timestamp")
	return publish, publisher, sequence, sent, err
}

type publisherResult struct {
	acked, confirmed uint64
	err              error
}

func publishLoop(
	c *client,
	cfg *config,
	numbers benchmarkNumbers,
	publisher uint64,
	topic string,
	begin, measureStart, end time.Time,
) publisherResult {
	var out publisherResult
	payload := make([]byte, cfg.size)
	binary.BigEndian.PutUint64(payload[:8], publisher)
	wire := make([]byte, 0, cfg.window*(cfg.size+64))
	for time.Now().Before(end) {
		if numbers.rate > 0 {
			due, err := waitUntilPublishDue(begin, end, numbers, publisher, out.acked+1)
			if err != nil {
				out.err = err
				return out
			}
			if !due {
				break
			}
		}
		var batch int
		var err error
		wire, batch, err = appendPublishBatch(wire[:0], payload, cfg, numbers, publisher, topic, begin, end, out.acked)
		if err != nil {
			out.err = err
			return out
		}
		if batch == 0 {
			break
		}
		if err := writeAll(c, wire); err != nil {
			out.err = err
			return out
		}
		acked, confirmed, err := readPublishAcks(c, batch, measureStart, end)
		out.acked += acked
		out.confirmed += confirmed
		if err != nil {
			out.err = err
			return out
		}
	}
	return out
}

func publishDueAt(
	begin time.Time,
	numbers benchmarkNumbers,
	publisher, sequence uint64,
) (time.Time, error) {
	base := sequence - 1
	if base > (math.MaxUint64-publisher)/numbers.publishers {
		return time.Time{}, errors.New("publish schedule exceeds uint64 range")
	}
	ordinal := base*numbers.publishers + publisher
	hi, lo := bits.Mul64(ordinal, uint64(time.Second))
	if hi >= numbers.rate {
		return time.Time{}, errors.New("publish schedule exceeds duration range")
	}
	nanoseconds, _ := bits.Div64(hi, lo, numbers.rate)
	if nanoseconds > math.MaxInt64 {
		return time.Time{}, errors.New("publish schedule exceeds duration range")
	}
	return begin.Add(time.Duration(nanoseconds)), nil
}

func waitUntilPublishDue(
	begin, end time.Time,
	numbers benchmarkNumbers,
	publisher, sequence uint64,
) (bool, error) {
	due, err := publishDueAt(begin, numbers, publisher, sequence)
	if err != nil {
		return false, err
	}
	if !due.Before(end) {
		return false, nil
	}
	if delay := time.Until(due); delay > 0 {
		time.Sleep(delay)
	}
	return true, nil
}

func appendPublishBatch(
	wire, payload []byte,
	cfg *config,
	numbers benchmarkNumbers,
	publisher uint64,
	topic string,
	begin, end time.Time,
	acked uint64,
) (out []byte, count int, err error) {
	batch := 0
	sequence := acked + 1
	packetID := uint16(1)
	for batch < cfg.window {
		if numbers.rate > 0 {
			due, dueErr := publishDueAt(begin, numbers, publisher, sequence)
			if dueErr != nil {
				return wire, 0, dueErr
			}
			if !due.Before(end) {
				break
			}
		}
		binary.BigEndian.PutUint64(payload[8:16], sequence)
		if cfg.randomBody {
			fillPayloadBody(payload[payloadHeader:], publisher, sequence)
		}
		binary.BigEndian.PutUint64(payload[16:24], uint64(time.Now().UnixNano()))
		frame, err := mqtt.EncodePacket(&mqtt.PublishPacket{
			Topic: topic, QoS: 1, PacketID: packetID, Payload: payload,
		}, protocol)
		if err != nil {
			return wire, 0, err
		}
		wire = append(wire, frame...)
		batch++
		sequence++
		packetID++
	}
	return wire, batch, nil
}

func readPublishAcks(
	c *client,
	batch int,
	measureStart, end time.Time,
) (acked, confirmed uint64, err error) {
	packetID := uint16(1)
	for remaining := batch; remaining > 0; remaining-- {
		packet, err := c.read()
		if err != nil {
			return acked, confirmed, err
		}
		ack, ok := packet.(*mqtt.PubAckPacket)
		if !ok || ack.PacketID != packetID || ack.ReasonCode >= 0x80 {
			return acked, confirmed, fmt.Errorf(
				"PUBACK %d: got %T id=%d reason=%#x", packetID, packet, packetIDFromPacket(packet), reasonCode(packet))
		}
		acked++
		packetID++
		now := time.Now()
		if !now.Before(measureStart) && now.Before(end) {
			confirmed++
		}
	}
	return acked, confirmed, nil
}

func packetIDFromPacket(p mqtt.Packet) uint16 {
	if ack, ok := p.(*mqtt.PubAckPacket); ok {
		return ack.PacketID
	}
	return 0
}

func run(input *config) (result, error) {
	cfg := *input
	numbers, err := validateConfig(&cfg)
	if err != nil {
		return result{}, err
	}
	suffix := fmt.Sprint(time.Now().UnixNano())
	if cfg.topic == "" {
		cfg.topic = "strangeq-bench/window/" + suffix
	}

	sub, err := openSubscriber(&cfg, suffix)
	if err != nil {
		return result{}, err
	}
	defer sub.Close()
	publishers, err := openPublishers(&cfg, suffix)
	if err != nil {
		return result{}, err
	}
	defer closeClients(publishers)
	return runWindow(&cfg, numbers, sub, publishers)
}

func openSubscriber(cfg *config, suffix string) (*client, error) {
	sub, err := dialClient(cfg.endpoint, "mqtt-window-sub-"+suffix, 60)
	if err != nil {
		return nil, fmt.Errorf("connect subscriber: %w", err)
	}
	if err := sub.SetDeadline(time.Now().Add(8 * time.Second)); err != nil {
		_ = sub.Close()
		return nil, err
	}
	if err := mqtt.WritePacket(sub, &mqtt.SubscribePacket{
		PacketID: 1, Subscriptions: []mqtt.Subscription{{TopicFilter: cfg.topic, QoS: 1}},
	}, protocol); err != nil {
		_ = sub.Close()
		return nil, err
	}
	packet, err := sub.read()
	if err != nil {
		_ = sub.Close()
		return nil, err
	}
	subAck, ok := packet.(*mqtt.SubAckPacket)
	if !ok || len(subAck.ReasonCodes) != 1 || subAck.ReasonCodes[0] != mqtt.ReasonGrantedQoS1 {
		_ = sub.Close()
		return nil, fmt.Errorf("SUBACK: %T %+v", packet, packet)
	}
	if err := sub.SetDeadline(time.Time{}); err != nil {
		_ = sub.Close()
		return nil, err
	}
	return sub, nil
}

func openPublishers(cfg *config, suffix string) ([]*client, error) {
	publishers := make([]*client, cfg.publishers)
	for i := range publishers {
		var err error
		publishers[i], err = dialClient(cfg.endpoint, fmt.Sprintf("mqtt-window-pub-%d-%s", i, suffix), 0)
		if err != nil {
			closeClients(publishers)
			return nil, fmt.Errorf("connect publisher %d: %w", i, err)
		}
		if cfg.window > int(publishers[i].receiveMaximum) {
			closeClients(publishers)
			return nil, fmt.Errorf(
				"publisher %d: broker Receive Maximum %d is below requested window %d",
				i, publishers[i].receiveMaximum, cfg.window)
		}
	}
	return publishers, nil
}

func closeClients(clients []*client) {
	for _, c := range clients {
		if c != nil {
			_ = c.Close()
		}
	}
}

func runWindow(cfg *config, numbers benchmarkNumbers, sub *client, publishers []*client) (result, error) {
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
	go func() { receiverDone <- receiveLoop(sub, cfg, numbers, measureStart, end, tracker) }()

	pubResults := make([]publisherResult, cfg.publishers)
	var wg sync.WaitGroup
	publisherID := uint64(0)
	for i, c := range publishers {
		wg.Add(1)
		id := publisherID
		go func() {
			defer wg.Done()
			pubResults[i] = publishLoop(c, cfg, numbers, id, cfg.topic, begin, measureStart, end)
		}()
		publisherID++
	}
	wg.Wait()
	workEnd := time.Now()
	expected, acknowledged, confirmed, err := collectPublisherResults(pubResults)
	if err != nil {
		_ = sub.Close()
		return result{}, err
	}
	tracker.setExpected(expected)

	drained, receiverErr := awaitSubscriberDrain(sub, tracker, receiverDone, cfg.drainTimeout)
	finished := time.Now()
	if receiverErr != nil && !drained && !errors.Is(receiverErr, net.ErrClosed) && !errors.Is(receiverErr, io.EOF) {
		return result{}, fmt.Errorf("subscriber: %w", receiverErr)
	}

	return resultFrom(cfg, tracker.snapshot(), begin, workEnd, finished, acknowledged, confirmed, drained), nil
}

func resultFrom(
	cfg *config,
	stats deliveryStats,
	begin, workEnd, finished time.Time,
	acknowledged, confirmed uint64,
	drained bool,
) result {
	elapsed := finished.Sub(begin).Seconds()
	out := result{
		Publishers: cfg.publishers, Window: cfg.window, OfferedRate: cfg.rate,
		MessageBytes: cfg.size, RandomBody: cfg.randomBody, MeasurementSeconds: cfg.duration.Seconds(),
		ConfirmedInWindow: confirmed, ConfirmedRate: float64(confirmed) / cfg.duration.Seconds(),
		DeliveredInWindow: stats.inWindow, DeliveredRate: float64(stats.inWindow) / cfg.duration.Seconds(),
		Acknowledged: acknowledged, Received: stats.received, ReceivedUnique: stats.unique,
		Missing: stats.missing, Duplicates: stats.duplicates, Reordered: stats.reordered,
		Drained: drained, WorkSeconds: workEnd.Sub(begin).Seconds(),
		DrainSeconds: finished.Sub(workEnd).Seconds(), ElapsedSeconds: elapsed,
		P50Milliseconds: float64(stats.p50) / float64(time.Millisecond),
		P99Milliseconds: float64(stats.p99) / float64(time.Millisecond),
	}
	if elapsed > 0 {
		out.EndToEndRate = float64(stats.unique) / elapsed
	}
	return out
}

func collectPublisherResults(
	results []publisherResult,
) (expected []uint64, acknowledged, confirmed uint64, err error) {
	expected = make([]uint64, len(results))
	for i, publisher := range results {
		if publisher.err != nil {
			return nil, 0, 0, fmt.Errorf("publisher %d: %w", i, publisher.err)
		}
		expected[i] = publisher.acked
		acknowledged += publisher.acked
		confirmed += publisher.confirmed
	}
	return expected, acknowledged, confirmed, nil
}

func awaitSubscriberDrain(
	sub *client,
	tracker *deliveryTracker,
	receiverDone <-chan error,
	timeout time.Duration,
) (bool, error) {
	drained := false
	receiverJoined := false
	var receiverErr error
	timer := time.NewTimer(timeout)
	select {
	case <-tracker.done:
		drained = true
	case receiverErr = <-receiverDone:
		receiverJoined = true
		drained = receiverErr == nil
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
	return drained, receiverErr
}

func main() {
	cfg := config{}
	flag.Usage = func() {
		fmt.Fprintf(flag.CommandLine.Output(), "Usage: %s [flags]\n", os.Args[0])
		fmt.Fprintln(flag.CommandLine.Output(), "MQTT 5 QoS 1, one persistent subscriber, ordered publisher windows.")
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
	flag.IntVar(&cfg.size, "size", 1024, "message bytes, including the 24-byte publisher/sequence/timestamp header")
	flag.IntVar(&cfg.rate, "rate", 0, "maximum aggregate offered messages/second (0 is unlimited)")
	flag.BoolVar(&cfg.randomBody, "random-body", false, "generate and verify a reproducible pseudorandom body for each message")
	flag.Parse()

	out, err := run(&cfg)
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
