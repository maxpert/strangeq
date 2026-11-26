package main

import (
	"crypto/rand"
	"fmt"
	"math/bits"
	mrand "math/rand/v2"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"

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
	qtype    string // "", classic or quorum: sent as x-queue-type when set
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

// fanoutFactor is how many copies of each accepted message the consumers see.
func (p plan) fanoutFactor() int64 {
	if p.fanout {
		return int64(len(p.queues))
	}
	return 1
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
		// at-least-once is quorum-only on RabbitMQ; StrangeQ needs it for its
		// replicated dead-lettering, so only an explicit classic drops it.
		if p.qtype != "classic" {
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

// bodySource yields message bodies. The default is the zero-filled body the
// tool has always sent. random refills one buffer per call from a per-producer
// ChaCha8 stream seeded once from crypto/rand, so there is no syscall per
// message. Reusing the buffer is safe: amqp091 copies the body into its frame
// writer before PublishWithContext returns.
type bodySource struct {
	buf []byte
	rnd *mrand.ChaCha8
}

func newBodySource(random bool, size int) *bodySource {
	b := &bodySource{buf: make([]byte, size)}
	if random {
		var seed [32]byte
		if _, err := rand.Read(seed[:]); err != nil {
			panic(fmt.Sprintf("perftest: crypto/rand: %v", err))
		}
		b.rnd = mrand.NewChaCha8(seed)
	}
	return b
}

func (b *bodySource) next() []byte {
	if b.rnd != nil {
		_, _ = b.rnd.Read(b.buf)
	}
	return b.buf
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
