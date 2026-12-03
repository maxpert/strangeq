package main

import (
	"crypto/rand"
	"encoding/binary"
	"fmt"
	"math/bits"
	mrand "math/rand/v2"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"
)

// plan is the resolved queue layout for a run: N source queues, the optional
// DLQs behind them, and the exchange producers publish to. Producer i and
// consumer j both use queue index i % N (round-robin).
type plan struct {
	queues   []string
	dlqs     []string // one per source queue, nil unless dlx
	exchange string   // publish exchange; "" is the default exchange
	fanout   bool
	durable  bool
	dlx      bool
	qtype    string // "", classic, quorum or stream: sent as x-queue-type when set
	// readers is the number of consumers of each stream (1 for other types):
	// every one of them reads every message.
	readers int64
	// offset is the consumers' x-stream-offset, or "" for none.
	offset string
}

// queueNames returns base for n==1 and base-1..base-n otherwise.
func queueNames(base string, n int) []string {
	if n <= 1 {
		return []string{base}
	}
	out := make([]string, n)
	for i := range out {
		out[i] = fmt.Sprintf("%s-%d", base, i+1)
	}
	return out
}

func (c benchConfig) nQueues() int {
	if c.queues < 1 {
		return 1
	}
	return c.queues
}

// roleName normalises the zero value (tests build benchConfig directly) to "all".
func (c benchConfig) roleName() string {
	if c.role == "" {
		return roleAll
	}
	return c.role
}

func (c benchConfig) runsProducers() bool { return c.roleName() != roleConsumer }
func (c benchConfig) runsConsumers() bool { return c.roleName() != roleProducer }

// isPersistent is -persistent when given, else -durable.
func (c benchConfig) isPersistent() bool {
	if c.persistent != nil {
		return *c.persistent
	}
	return c.durable
}

func (c benchConfig) nDLQConsumers() int {
	if c.dlqConsumers > 0 {
		return c.dlqConsumers
	}
	return c.consumers
}

func (c benchConfig) plan() plan {
	p := plan{
		queues:   queueNames(c.queue, c.nQueues()),
		exchange: c.exchange,
		fanout:   c.fanout,
		durable:  c.durable,
		dlx:      c.dlx,
		qtype:    c.queueType,
		readers:  1,
	}
	if c.queueType == "stream" {
		p.readers = int64(c.consumers / c.nQueues())
		p.offset = c.streamOffset
	}
	if c.fanout && p.exchange == "" {
		p.exchange = c.queue + "-fanout"
	}
	if c.dlx {
		p.dlqs = make([]string, len(p.queues))
		for i := range p.dlqs {
			p.dlqs[i] = fmt.Sprintf("%s-dlq-%d", c.queue, i+1)
		}
	}
	return p
}

// copies is how many copies of each accepted message the consumers see: one
// per fanout queue, times the readers of each stream.
func (p plan) copies() int64 {
	n := p.readers
	if n < 1 {
		n = 1
	}
	if p.fanout {
		n *= int64(len(p.queues))
	}
	return n
}

// consumeArgs are the source consumers' basic.consume arguments: an absolute
// offset travels as a long, every other spec as a string, as RabbitMQ parses
// them (rabbit_stream_queue:parse_offset_arg/1).
func (p plan) consumeArgs() amqp.Table {
	if p.offset == "" {
		return nil
	}
	if n, err := strconv.ParseInt(p.offset, 10, 64); err == nil {
		return amqp.Table{"x-stream-offset": n}
	}
	return amqp.Table{"x-stream-offset": p.offset}
}

func (p plan) routingKey(qi int) string {
	if p.fanout {
		return ""
	}
	return p.queues[qi]
}

func (p plan) typeArgs() amqp.Table {
	if p.qtype == "" {
		return nil
	}
	return amqp.Table{"x-queue-type": p.qtype}
}

// declare is idempotent: producers and consumers each run it for the queue
// they use, so either side can start first. The DLQ is declared before its
// source, and a fanout exchange is bound to the queue.
func (p plan) declare(ch *amqp.Channel, qi int) error {
	var args amqp.Table
	if p.dlx {
		if _, err := ch.QueueDeclare(p.dlqs[qi], p.durable, false, false, false, p.typeArgs()); err != nil {
			return err
		}
		args = amqp.Table{
			"x-dead-letter-exchange":    "",
			"x-dead-letter-routing-key": p.dlqs[qi],
		}
		// at-least-once is a quorum queue argument: a classic queue refuses
		// x-dead-letter-strategy on RabbitMQ and StrangeQ alike.
		if p.qtype == "quorum" {
			args["x-dead-letter-strategy"] = "at-least-once"
			args["x-overflow"] = "reject-publish"
		}
		if p.qtype != "" {
			args["x-queue-type"] = p.qtype
		}
	} else {
		args = p.typeArgs()
	}
	if _, err := ch.QueueDeclare(p.queues[qi], p.durable, false, false, false, args); err != nil {
		return err
	}
	if p.fanout {
		if err := ch.ExchangeDeclare(p.exchange, amqp.ExchangeFanout, p.durable, false, false, false, nil); err != nil {
			return err
		}
		return ch.QueueBind(p.queues[qi], "", p.exchange, false, nil)
	}
	return nil
}

// bodyRing is how many random bodies a producer cycles through.
const bodyRing = 256

// bodySource yields message bodies of at least latencyStampBytes. The default
// is the zero-filled body the tool has always sent. random fills bodyRing
// bodies once per producer from a ChaCha8 stream seeded from crypto/rand and
// cycles through them, writing the producer's message count XOR a random salt
// of the body's slot after the two send times, so every body of a run is
// distinct and its bytes stay uniform. Filling a 64 KiB
// body per message cost 32 us, about half the time of a publisher at 14k msg/s;
// the count costs a few ns. Reusing a body is safe: amqp091 copies it into its
// frame writer before PublishWithContext returns.
type bodySource struct {
	ring [][]byte
	salt []uint64 // per ring slot; nil for the default body
	n    uint64
}

func newBodySource(random bool, size int) *bodySource {
	size = max(size, latencyStampBytes)
	if !random {
		return &bodySource{ring: [][]byte{make([]byte, size)}}
	}
	var seed [32]byte
	if _, err := rand.Read(seed[:]); err != nil {
		panic(fmt.Sprintf("perftest: crypto/rand: %v", err))
	}
	rnd := mrand.NewChaCha8(seed)
	b := &bodySource{ring: make([][]byte, bodyRing), salt: make([]uint64, bodyRing)}
	for i := range b.ring {
		b.ring[i] = make([]byte, size)
		_, _ = rnd.Read(b.ring[i])
		b.salt[i] = rnd.Uint64()
	}
	return b
}

// next is the next body. A random body carries its salted message count,
// little-endian so a body too short for all 8 bytes keeps the low ones.
func (b *bodySource) next() []byte {
	slot := b.n % uint64(len(b.ring))
	body := b.ring[slot]
	if b.salt != nil && len(body) > actualStampBytes {
		var count [8]byte
		binary.LittleEndian.PutUint64(count[:], b.salt[slot]^b.n)
		copy(body[actualStampBytes:], count[:])
	}
	b.n++
	return body
}

// stamped is the next body carrying its scheduled and actual send times.
func (b *bodySource) stamped(sched, sent time.Time) []byte {
	body := b.next()
	stampBody(body, sched, sent)
	return body
}

// seqSet is a growable bitset of per-producer message sequence numbers.
type seqSet struct {
	mu    sync.Mutex
	words []uint64
}

// add sets seq and reports whether it was already set.
func (s *seqSet) add(seq uint64) (already bool) {
	w, m := int(seq/64), uint64(1)<<(seq%64)
	s.mu.Lock()
	defer s.mu.Unlock()
	if w >= len(s.words) {
		s.words = append(s.words, make([]uint64, w+1-len(s.words)+1024)...)
	}
	already = s.words[w]&m != 0
	s.words[w] |= m
	return already
}

// reconciler matches confirmed publishes against dead-letter deliveries. A
// message id is "<runid>-<producer>-<seq>", seq being the confirm-mode
// publish sequence number of that producer's channel.
type reconciler struct {
	confirmed, seen []seqSet
	dups            atomic.Int64 // DLQ deliveries of an id already seen (at-least-once allows these)
	foreign         atomic.Int64 // deliveries whose id is not from this run
}

func newReconciler(producers int) *reconciler {
	return &reconciler{confirmed: make([]seqSet, producers), seen: make([]seqSet, producers)}
}

func messageID(producer int, seq uint64) string {
	return perftestRunID + "-" + strconv.Itoa(producer) + "-" + strconv.FormatUint(seq, 10)
}

func (r *reconciler) confirm(producer int, seq uint64) { r.confirmed[producer].add(seq) }

func (r *reconciler) deliver(id string) {
	rest, ok := strings.CutPrefix(id, perftestRunID+"-")
	if !ok {
		r.foreign.Add(1)
		return
	}
	ps, ss, ok := strings.Cut(rest, "-")
	p, err1 := strconv.Atoi(ps)
	seq, err2 := strconv.ParseUint(ss, 10, 64)
	if !ok || err1 != nil || err2 != nil || p < 0 || p >= len(r.seen) {
		r.foreign.Add(1)
		return
	}
	if r.seen[p].add(seq) {
		r.dups.Add(1)
	}
}

// reconcileResult: every confirmed message must reach a DLQ at least once.
type reconcileResult struct {
	confirmed  int64 // distinct confirmed ids
	reached    int64 // distinct ids seen in a DLQ (confirmed or not)
	missing    int64 // confirmed but never seen in a DLQ: loss
	unexpected int64 // seen in a DLQ but never confirmed (publish landed, confirm lost)
	duplicates int64
	foreign    int64
}

func (r *reconciler) result() reconcileResult {
	var out reconcileResult
	for p := range r.confirmed {
		c, s := &r.confirmed[p], &r.seen[p]
		c.mu.Lock()
		s.mu.Lock()
		for i := 0; i < len(c.words) || i < len(s.words); i++ {
			var cw, sw uint64
			if i < len(c.words) {
				cw = c.words[i]
			}
			if i < len(s.words) {
				sw = s.words[i]
			}
			out.confirmed += int64(bits.OnesCount64(cw))
			out.reached += int64(bits.OnesCount64(sw))
			out.missing += int64(bits.OnesCount64(cw &^ sw))
			out.unexpected += int64(bits.OnesCount64(sw &^ cw))
		}
		s.mu.Unlock()
		c.mu.Unlock()
	}
	out.duplicates = r.dups.Load()
	out.foreign = r.foreign.Load()
	return out
}

// validateStream checks the stream-only settings. RabbitMQ refuses a stream
// consumer with auto-ack or without a prefetch, and a non-durable stream; a
// stream never dead-letters. A prefill run replays the stream, so it reads from
// first. Consumers split evenly over the streams so each target is exact.
func (c benchConfig) validateStream() error {
	if c.queueType != "stream" {
		if c.streamOffset != "" {
			return fmt.Errorf("-stream-offset needs -queue-type stream")
		}
		return nil
	}
	switch {
	case !validStreamOffset(c.streamOffset):
		return fmt.Errorf("-stream-offset must be first, last, next, an offset >= 0 or an interval like 1h, got %q", c.streamOffset)
	case c.autoAck:
		return fmt.Errorf("-queue-type stream needs manual acks: RabbitMQ refuses auto-ack on a stream")
	case c.prefetch < 1:
		return fmt.Errorf("-queue-type stream needs -prefetch > 0: RabbitMQ refuses a stream consumer without one")
	case c.dlx:
		return fmt.Errorf("-queue-type stream does not dead-letter: not with -dlx")
	case !c.durable:
		return fmt.Errorf("-queue-type stream needs -durable: streams are always durable")
	case c.prefill > 0 && c.streamOffset != "first":
		return fmt.Errorf("-prefill on a stream replays it: use -stream-offset first")
	case c.runsConsumers() && c.consumers%c.nQueues() != 0:
		return fmt.Errorf("-consumers %d must be a multiple of -queues %d on streams: every consumer reads its whole stream", c.consumers, c.nQueues())
	}
	return nil
}

// validStreamOffset accepts what RabbitMQ 4.4 parses as an x-stream-offset
// (rabbit_stream_queue:parse_offset_arg/1, rabbit_amqqueue:check_max_age/1).
func validStreamOffset(s string) bool {
	switch s {
	case "", "first", "last", "next":
		return true
	}
	if n, err := strconv.ParseInt(s, 10, 64); err == nil {
		return n >= 0
	}
	i := 0
	for i < len(s) && s[i] >= '0' && s[i] <= '9' {
		i++
	}
	if i == 0 || i != len(s)-1 || !strings.ContainsRune("YMDhms", rune(s[i])) {
		return false
	}
	n, err := strconv.ParseInt(s[:i], 10, 64)
	return err == nil && n > 0
}
